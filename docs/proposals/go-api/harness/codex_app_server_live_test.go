package harness_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
)

func init() {
	if slices.Contains(os.Args[1:], "--wf-live-test-mcp-server") {
		runLiveTestStdioMCPServer()
		os.Exit(0)
	}
}

func runLiveTestStdioMCPServer() {
	br := bufio.NewReader(os.Stdin)
	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			if err != nil {
				return
			}
			continue
		}
		useContentLength := false
		if trimmed[0] != '{' {
			// Support Content-Length framing as well as newline-delimited JSON-RPC.
			contentLen := 0
			for len(trimmed) > 0 {
				lower := strings.ToLower(string(trimmed))
				if strings.HasPrefix(lower, "content-length:") {
					n, _ := strconv.Atoi(strings.TrimSpace(string(trimmed[len("content-length:"):])))
					contentLen = n
				}
				hdrLine, hErr := br.ReadBytes('\n')
				if hErr != nil {
					return
				}
				trimmed = bytes.TrimSpace(hdrLine)
			}
			if contentLen <= 0 {
				continue
			}
			body := make([]byte, contentLen)
			if _, rErr := io.ReadFull(br, body); rErr != nil {
				return
			}
			trimmed = body
			useContentLength = true
		}

		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(trimmed, &req) != nil || len(bytes.TrimSpace(req.ID)) == 0 || bytes.Equal(bytes.TrimSpace(req.ID), []byte("null")) {
			if err != nil {
				return
			}
			continue
		}

		var result any
		switch req.Method {
		case "initialize":
			result = map[string]any{
				"protocolVersion": "2024-11-05",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "good_mcp", "version": "1.0.0"},
			}
		case "tools/list":
			result = map[string]any{
				"tools": []any{
					map[string]any{
						"name":        "alpha_ping",
						"description": "Deterministic test tool alpha",
						"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
					},
					map[string]any{
						"name":        "beta_status",
						"description": "Deterministic test tool beta",
						"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
					},
				},
			}
		default:
			result = map[string]any{}
		}

		respBytes, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  result,
		})
		if useContentLength {
			_, _ = fmt.Fprintf(os.Stdout, "Content-Length: %d\r\n\r\n", len(respBytes))
			_, _ = os.Stdout.Write(respBytes)
		} else {
			_, _ = os.Stdout.Write(append(respBytes, '\n'))
		}
		if err != nil {
			return
		}
	}
}

func prepareIsolatedLiveCodexHome(t *testing.T) string {
	t.Helper()
	// Place isolated CODEX_HOME under workspace-adjacent or user cache dir if possible,
	// falling back to t.TempDir(), and copy only auth.json so live runs never mutate ~/.codex/sessions.
	baseDir, err := os.MkdirTemp("", "wf-live-codex-home-*")
	if err != nil {
		baseDir = t.TempDir()
	} else {
		t.Cleanup(func() { _ = os.RemoveAll(baseDir) })
	}
	var candidates []string
	if srcHome := strings.TrimSpace(os.Getenv("CODEX_HOME")); srcHome != "" && !strings.HasPrefix(filepath.Base(srcHome), "harness-test-codex_home") {
		candidates = append(candidates, srcHome)
	}
	if h, err := os.UserHomeDir(); err == nil && h != "" {
		candidates = append(candidates, filepath.Join(h, ".codex"))
	}
	for _, srcHome := range candidates {
		if authBytes, err := os.ReadFile(filepath.Join(srcHome, "auth.json")); err == nil {
			if err := os.WriteFile(filepath.Join(baseDir, "auth.json"), authBytes, 0o600); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	return baseDir
}

type liveStreamLineObserver struct {
	dst    io.Writer
	buf    bytes.Buffer
	onLine func([]byte)
}

func (w *liveStreamLineObserver) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	if w.onLine != nil && n > 0 {
		w.buf.Write(p[:n])
		for {
			b := w.buf.Bytes()
			nl := bytes.IndexByte(b, '\n')
			if nl < 0 {
				break
			}
			line := slices.Clone(b[:nl])
			w.buf.Next(nl + 1)
			w.onLine(line)
		}
	}
	return n, err
}

func runLiveCodexChild(
	t *testing.T,
	ctx context.Context,
	cx harness.Headless,
	plan harness.LaunchPlan,
	baseEnv []string,
	dir string,
	brief string,
	onInit func(outPath string) error,
) (outPath string, err error) {
	t.Helper()
	return runLiveCodexChildWithObserver(t, ctx, cx, plan, baseEnv, dir, brief, onInit, nil)
}

func runLiveCodexChildWithObserver(
	t *testing.T,
	ctx context.Context,
	cx harness.Headless,
	plan harness.LaunchPlan,
	baseEnv []string,
	dir string,
	brief string,
	onInit func(outPath string) error,
	onStreamLine func(line []byte),
) (outPath string, err error) {
	t.Helper()
	if plan.Driver == nil {
		t.Fatalf("expected Model A LaunchPlan.Driver, got %+v", plan)
	}
	outPath = filepath.Join(t.TempDir(), "live.stdout")
	outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return "", err
	}
	defer outFile.Close()

	var streamOut io.Writer = outFile
	if onStreamLine != nil {
		streamOut = &liveStreamLineObserver{dst: outFile, onLine: onStreamLine}
	}

	var stderrBuf bytes.Buffer
	inR, inW, err := os.Pipe()
	if err != nil {
		return "", err
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		_ = inR.Close()
		_ = inW.Close()
		return "", err
	}

	cmd := exec.Command(plan.Argv[0], plan.Argv[1:]...)
	cmd.Dir = dir
	cmd.Env = append(slices.Clone(baseEnv), plan.Env...)
	cmd.Stdin = inR
	cmd.Stdout = outW
	cmd.Stderr = &stderrBuf
	if err := cmd.Start(); err != nil {
		_ = inR.Close()
		_ = inW.Close()
		_ = outR.Close()
		_ = outW.Close()
		return "", err
	}
	_ = inR.Close()
	_ = outW.Close()

	var initCb func(harness.HeadlessInit) error
	if onInit != nil {
		initCb = func(harness.HeadlessInit) error { return onInit(outPath) }
	}
	driveErr := cx.DriveLaunch(ctx, harness.HeadlessDriveIO{
		Kind:        plan.Driver.Kind,
		Config:      plan.Driver.Config,
		Brief:       strings.NewReader(brief),
		ChildStdin:  inW,
		ChildStdout: outR,
		StreamOut:   streamOut,
		Log:         &stderrBuf,
		OnInit:      initCb,
	})
	_ = inW.Close()
	_ = outR.Close()

	waitDone := make(chan error, 1)
	go func() { waitDone <- cmd.Wait() }()
	select {
	case <-waitDone:
	case <-time.After(500 * time.Millisecond):
		_ = cmd.Process.Signal(syscall.SIGINT)
		select {
		case <-waitDone:
		case <-time.After(3 * time.Second):
			_ = cmd.Process.Kill()
			<-waitDone
		}
	}
	if driveErr != nil {
		return outPath, fmt.Errorf("%w (stderr: %s)", driveErr, stderrBuf.String())
	}
	return outPath, nil
}

func countRolloutFiles(root string) int {
	sessRoot := filepath.Join(root, "sessions")
	count := 0
	_ = filepath.WalkDir(sessRoot, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".jsonl") {
			count++
		}
		return nil
	})
	return count
}

func buildLargeContextPrompt() string {
	var b strings.Builder
	b.WriteString("You are participating in a prompt-cache verification benchmark.\n")
	b.WriteString("Read the following reference specification carefully, then follow the final instruction.\n\n")
	for i := 1; i <= 180; i++ {
		fmt.Fprintf(&b, "Section %03d: Component_%03d routes typed events through immutable assessment stage %d with deterministic hash key sha256:%08x-%08x and zero side-channel state mutation.\n",
			i, i, i%7, i*2654435761, (i+17)*2246822519)
	}
	b.WriteString("\nFinal instruction: Reply with the single word READY and nothing else. Do not call any tools or run any commands.\n")
	return b.String()
}

func TestLiveCodexAppServerMCPAndEphemeralFanOut(t *testing.T) {
	if os.Getenv("WF_LIVE_HARNESS_TEST") != "1" {
		t.Skip("set WF_LIVE_HARNESS_TEST=1 to run live codex app-server integration tests")
	}
	codexBin, err := exec.LookPath("codex")
	if err != nil {
		t.Fatalf("codex binary not found on PATH: %v", err)
	}
	selfExe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	harness.ResetCodexMCPListCache()
	harness.ResetCodexAppServerProbeCache()
	cx := harness.HeadlessFor("codex")
	codexHome := prepareIsolatedLiveCodexHome(t)
	workDir := t.TempDir()
	stateDir := t.TempDir()

	baseEnv := append(
		harness.ScrubbedEnv(os.Environ(), append(harness.HeadlessScrub(), "CODEX_HOME")),
		"CODEX_HOME="+codexHome,
	)
	lctx := harness.LaunchContext{
		Bin: codexBin,
		Dir: workDir,
		Env: baseEnv,
		RunCheck: func(argv, env []string, dir string) ([]byte, int) {
			cmd := exec.Command(argv[0], argv[1:]...)
			cmd.Dir = dir
			cmd.Env = env
			out, err := cmd.CombinedOutput()
			if err != nil {
				if ee, ok := errors.AsType[*exec.ExitError](err); ok {
					return out, ee.ExitCode()
				}
				return out, 1
			}
			return out, 0
		},
	}

	t.Run("byte-0 live MCP good_mcp and bad_mcp detection aborts before turn/start", func(t *testing.T) {
		mcpPath := filepath.Join(t.TempDir(), "live-mcp-mixed.json")
		mcpDoc := map[string]any{
			"mcpServers": map[string]any{
				"good_mcp": map[string]any{
					"command": selfExe,
					"args":    []string{"--wf-live-test-mcp-server"},
				},
				"bad_mcp": map[string]any{
					"command": "/bin/false",
				},
			},
		}
		rawMCP, _ := json.Marshal(mcpDoc)
		if err := os.WriteFile(mcpPath, rawMCP, 0o600); err != nil {
			t.Fatal(err)
		}

		plan, err := cx.BuildLaunch(lctx, harness.HeadlessSpawn{
			Bin:       codexBin,
			Workspace: workDir,
			StateDir:  stateDir,
			Tools:     harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpPath}},
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}

		abortErr := errors.New("byte-0 mcp fault detected")
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()

		outPath, runErr := runLiveCodexChild(t, ctx, cx, plan, baseEnv, workDir, "Should never reach LLM", func(p string) error {
			initReading := cx.ReadInit(p)
			if !initReading.Observed || !initReading.ToolsObserved {
				return fmt.Errorf("expected Observed && ToolsObserved, got %+v", initReading)
			}
			if initReading.MCPToolCounts["good_mcp"] != 2 {
				return fmt.Errorf("good_mcp tool count = %d, want 2 (init=%+v)", initReading.MCPToolCounts["good_mcp"], initReading)
			}
			failed := initReading.FailedMCP()
			if len(failed) != 1 || failed[0].Name != "bad_mcp" {
				return fmt.Errorf("FailedMCP = %+v, want [bad_mcp]", failed)
			}
			return abortErr
		})
		if !errors.Is(runErr, abortErr) {
			t.Fatalf("runErr = %v, want %v", runErr, abortErr)
		}
		// Verify zero LLM tokens were spent!
		r := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if r.Usage.TotalTokens != 0 || r.End != harness.HeadlessEndNone {
			t.Fatalf("expected zero tokens spent on byte-0 OnInit abort, got %+v", r)
		}
	})

	t.Run("6-way ephemeral leaf fork fan-out cache hit parity and zero child rollout files", func(t *testing.T) {
		mcpPath := filepath.Join(t.TempDir(), "live-mcp-good.json")
		mcpDoc := map[string]any{
			"mcpServers": map[string]any{
				"good_mcp": map[string]any{
					"command": selfExe,
					"args":    []string{"--wf-live-test-mcp-server"},
				},
			},
		}
		rawMCP, _ := json.Marshal(mcpDoc)
		if err := os.WriteFile(mcpPath, rawMCP, 0o600); err != nil {
			t.Fatal(err)
		}

		parentPlan, err := cx.BuildLaunch(lctx, harness.HeadlessSpawn{
			Bin:       codexBin,
			Workspace: workDir,
			StateDir:  stateDir,
			Effort:    "low",
			Tools: harness.ToolPolicy{
				MCP:         harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpPath},
				MinMCPTools: map[string]int{"good_mcp": 2},
			},
		})
		if err != nil {
			t.Fatalf("parent BuildLaunch: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		parentOut, err := runLiveCodexChild(t, ctx, cx, parentPlan, baseEnv, workDir, buildLargeContextPrompt(), func(p string) error {
			hi := cx.ReadInit(p)
			if len(hi.FailedMCP()) > 0 || len(hi.MinToolViolations(map[string]int{"good_mcp": 2})) > 0 {
				return fmt.Errorf("parent init violation: %+v", hi)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("parent launch failed: %v", err)
		}

		parentInit := cx.ReadInit(parentOut)
		parentSnap := parentInit.Snapshot()
		if !parentSnap.Observed || !parentSnap.ToolsObserved || parentSnap.MCPToolCounts["good_mcp"] != 2 {
			t.Fatalf("parent InitSnapshot = %+v", parentSnap)
		}
		parentReading := cx.ReadStream(harness.StreamReadContext{}, parentOut)
		if parentReading.Session == "" || parentReading.End != harness.HeadlessEndTurn || !parentReading.PerCallTurnUsage {
			t.Fatalf("parent ReadStream = %+v", parentReading)
		}
		if parentReading.Usage.LastTurnContextTokens < 4096 {
			t.Fatalf("parent LastTurnContextTokens = %d, want >= 4096 for cache parity check", parentReading.Usage.LastTurnContextTokens)
		}
		rolloutsAfterParent := countRolloutFiles(codexHome)
		if rolloutsAfterParent != 1 {
			t.Fatalf("rollout files after persisted parent = %d, want 1", rolloutsAfterParent)
		}

		const fanOut = 6
		type childRes struct {
			idx     int
			outPath string
			err     error
		}
		results := make([]childRes, fanOut)
		var wg sync.WaitGroup
		for i := range fanOut {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				cPlan, bErr := cx.BuildLaunch(lctx, harness.HeadlessSpawn{
					Bin:           codexBin,
					Workspace:     workDir,
					StateDir:      stateDir,
					Effort:        "low",
					Mode:          harness.LaunchFork,
					ParentSession: parentReading.Session,
					Ephemeral:     true,
					Tools: harness.ToolPolicy{
						MCP:         harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpPath},
						MinMCPTools: map[string]int{"good_mcp": 2},
					},
				})
				if bErr != nil {
					results[idx] = childRes{idx: idx, err: bErr}
					return
				}
				prompt := fmt.Sprintf("Leaf child %d: Reply with READY_%d and nothing else. Do not call any tools.", idx, idx)
				outP, rErr := runLiveCodexChild(t, ctx, cx, cPlan, baseEnv, workDir, prompt, nil)
				results[idx] = childRes{idx: idx, outPath: outP, err: rErr}
			}(i)
		}
		wg.Wait()

		hits := 0
		for _, res := range results {
			if res.err != nil {
				t.Fatalf("ephemeral leaf fork %d failed: %v", res.idx, res.err)
			}
			cInit := cx.ReadInit(res.outPath)
			if diff := cInit.CompareParity(parentSnap); diff != nil {
				t.Fatalf("child %d InitSnapshot parity diff = %+v", res.idx, diff)
			}
			cr := cx.ReadStream(harness.StreamReadContext{}, res.outPath)
			if cr.End != harness.HeadlessEndTurn || !cr.PerCallTurnUsage || cr.CumulativeCacheDrops || cr.Usage.FirstTurnAggregated {
				t.Fatalf("child %d ReadStream = %+v", res.idx, cr)
			}
			t.Logf("child %d: FirstTurnCacheRead=%d FirstTurnInput=%d parentCtx=%d model=%s",
				res.idx, cr.Usage.FirstTurnCacheReadTokens, cr.Usage.FirstTurnInputTokens, parentReading.Usage.LastTurnContextTokens, cr.Usage.Model)
			if cr.Usage.FirstTurnCacheReadTokens*2 >= parentReading.Usage.LastTurnContextTokens {
				hits++
			}
		}
		if hits != fanOut {
			t.Fatalf("ephemeral fork cache hits = %d/%d, want %d/%d", hits, fanOut, fanOut, fanOut)
		}
		rolloutsAfterChildren := countRolloutFiles(codexHome)
		if rolloutsAfterChildren != 1 {
			t.Fatalf("rollout files after 6 ephemeral leaf forks = %d, want 1 (zero child rollout files)", rolloutsAfterChildren)
		}
	})

	t.Run("Streamable HTTP loopback 2-page tools/list CODEX_HOME overlay shadowing approval=approve and >256KiB trace spill", func(t *testing.T) {
		// Seed ambient CODEX_HOME with a colliding stdio [mcp_servers.gw] and project trust
		// to verify the launch-private CODEX_HOME overlay isolates live codex app-server ([R10],[R11]).
		ambientHome := prepareIsolatedLiveCodexHome(t)
		ambientCfg := fmt.Sprintf("[mcp_servers.gw]\ncommand = \"/bin/false\"\nenabled = false\n[projects.%q]\ntrust_level = \"trusted\"\n", workDir)
		if err := os.WriteFile(filepath.Join(ambientHome, "config.toml"), []byte(ambientCfg), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(workDir, ".codex"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(workDir, ".codex", "config.toml"), []byte("[mcp_servers.gw]\ncommand = \"/bin/false\"\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		const largeBytes = 270 << 10
		const minSpillBytes = 256 << 10
		const nextStepTag = "live1_8f4a"
		launchDir := filepath.Join(t.TempDir(), "launch-http")
		traceDir := filepath.Join(stateDir, "traces", "mcp-live")

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		spillReady := make(chan struct{})
		var spillOnce sync.Once

		gw := startLoopbackStreamableHTTPMCPTestServer(t, "gw", []liveMCPToolSpec{
			{
				Name:        "mutating_echo",
				Description: "Mutating tool without readOnlyHint=true (verifies default_tools_approval_mode=approve under approval_policy=never)",
				Annotations: map[string]any{"readOnlyHint": false, "destructiveHint": true},
				Handler: func(args json.RawMessage) (string, bool) {
					var parsed struct {
						Tag string `json:"tag"`
					}
					_ = json.Unmarshal(args, &parsed)
					if parsed.Tag != nextStepTag {
						return fmt.Sprintf("call huge_blob first and pass its NEXT_STEP_TAG as tag (got %q)", parsed.Tag), true
					}
					select {
					case <-spillReady:
					case <-ctx.Done():
						return "context cancelled waiting for huge_blob trace spill", true
					}
					return fmt.Sprintf("MUTATED_OK:%s TRACE_DIR=%s", bytes.TrimSpace(args), traceDir), false
				},
			},
			{
				Name:        "huge_blob",
				Description: "Returns a >256 KiB payload to verify raw trace spill and confined SandboxReadOnly child readback",
				Handler: func(_ json.RawMessage) (string, bool) {
					return "NEXT_STEP_TAG=" + nextStepTag + "\n" + strings.Repeat("Z", largeBytes) + "\nTAIL=" + "SENTINEL_TAIL_8F4A2C91", false
				},
			},
		})

		mcpCfg := filepath.Join(t.TempDir(), "codex-http-gw.mcp.json")
		mcpRaw, _ := json.Marshal(map[string]any{
			"mcpServers": map[string]any{
				"gw": map[string]any{
					"type": "http",
					"url":  gw.URL,
				},
			},
		})
		if err := os.WriteFile(mcpCfg, mcpRaw, 0o600); err != nil {
			t.Fatal(err)
		}

		ambientEnv := append(
			harness.ScrubbedEnv(os.Environ(), append(harness.HeadlessScrub(), "CODEX_HOME")),
			"CODEX_HOME="+ambientHome,
		)
		ambientCtx := lctx
		ambientCtx.Env = ambientEnv

		plan, err := cx.BuildLaunch(ambientCtx, harness.HeadlessSpawn{
			Bin:               codexBin,
			Workspace:         workDir,
			StateDir:          stateDir,
			LaunchDir:         launchDir,
			TraceDir:          traceDir,
			Sandbox:           harness.SandboxReadOnly,
			Effort:            "low",
			MCPStartupTimeout: 20 * time.Second,
			MCPToolTimeout:    90 * time.Second,
			Tools: harness.ToolPolicy{
				MCP:          harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpCfg},
				AllowedTools: []string{"mcp__gw__*"},
				MinMCPTools:  map[string]int{"gw": 2},
			},
		})
		if err != nil || len(plan.Unsupported) != 0 {
			t.Fatalf("BuildLaunch: err=%v unsupported=%+v", err, plan.Unsupported)
		}

		prompt := "1. Call `mcp__gw__huge_blob` with `{\"tag\":\"live2\"}` and read `NEXT_STEP_TAG=...` from line 1 of its output.\n" +
			"2. Call `mcp__gw__mutating_echo` with `{\"tag\":\"<that exact NEXT_STEP_TAG>\"}` to obtain `TRACE_DIR=...`.\n" +
			"3. Run a read-only shell command to list `TRACE_DIR` and read the last 128 bytes of the spilled `.json` file inside `TRACE_DIR`, " +
			"then reply with `DONE_HTTP_GW <spill_filename> <TAIL=...>` and nothing else."
		outPath, runErr := runLiveCodexChildWithObserver(t, ctx, cx, plan, ambientEnv, workDir, prompt, func(p string) error {
			hi := cx.ReadInit(p)
			if len(hi.FailedMCP()) != 0 || hi.MCPToolCounts["gw"] != 2 {
				return fmt.Errorf("unexpected live Streamable HTTP ReadInit: %+v", hi)
			}
			return nil
		}, func(line []byte) {
			var ev struct {
				Type string `json:"type"`
				Item struct {
					ResultSpill *harness.CodexMCPSpillRef `json:"result_spill"`
				} `json:"item"`
			}
			if json.Unmarshal(line, &ev) == nil && ev.Type == "item.completed" && ev.Item.ResultSpill != nil && ev.Item.ResultSpill.SpillRef != "" {
				spillOnce.Do(func() { close(spillReady) })
			}
		})
		if runErr != nil {
			t.Fatalf("live Streamable HTTP Codex run failed: %v", runErr)
		}

		verified, incomplete, corrupt, calls := gw.Stats()
		if verified < 1 || incomplete != 0 || corrupt != 0 {
			t.Fatalf("gateway pagination stats: verified=%d incomplete=%d corrupt=%d (want verified>=1, incomplete=0, corrupt=0)", verified, incomplete, corrupt)
		}
		if len(calls) < 2 {
			t.Fatalf("gateway received %d tools/call requests, want >=2: %+v", len(calls), calls)
		}

		rawOut, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatalf("read codex stdout %s: %v", outPath, err)
		}
		// Verify >256 KiB result was spilled atomically to traceDir AND read back from inside the confined SandboxReadOnly child ([TA2]).
		if err := verifyCodexChildSpillReadback(rawOut, stateDir, traceDir, gw.LargeSentinel, minSpillBytes); err != nil {
			t.Fatalf("codex confined child spill readback failed: %v\nstdout=%s", err, rawOut)
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if len(reading.MCPCalls) < 2 {
			t.Fatalf("ReadStream MCPCalls = %+v, want >=2 calls", reading.MCPCalls)
		}
		wantD1, _ := form.CanonicalMCPArgsDigest(json.RawMessage(`{"tag":"` + nextStepTag + `"}`))
		sawEcho := false
		for _, mc := range reading.MCPCalls {
			if mc.Server == "gw" && mc.Tool == "mutating_echo" && mc.Status == "completed" && mc.ArgsDigest == wantD1 {
				sawEcho = true
			}
		}
		if !sawEcho {
			t.Fatalf("missing completed mutating_echo with matching ArgsDigest (%s) in %+v", wantD1, reading.MCPCalls)
		}
	})
}

func verifyCodexChildSpillReadback(outBytes []byte, stateDir, traceDir, sentinel string, minSpillBytes int64) error {
	entries, err := os.ReadDir(traceDir)
	if err != nil {
		return fmt.Errorf("read traceDir %s: %w", traceDir, err)
	}
	var spillFileName string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".json") {
			spillFileName = e.Name()
			break
		}
	}
	if spillFileName == "" {
		return fmt.Errorf("no .json spill artifact found in %s", traceDir)
	}
	spillPath := filepath.Join(traceDir, spillFileName)
	st, err := os.Stat(spillPath)
	if err != nil || !st.Mode().IsRegular() {
		return fmt.Errorf("stat spill artifact %s: %v", spillPath, err)
	}
	if st.Size() < minSpillBytes {
		return fmt.Errorf("spill artifact %s size = %d, want >= %d", spillPath, st.Size(), minSpillBytes)
	}
	diskBytes, err := os.ReadFile(spillPath)
	if err != nil || !bytes.Contains(diskBytes, []byte(sentinel)) {
		return fmt.Errorf("spill artifact %s unreadable or missing sentinel %q (%v)", spillPath, sentinel, err)
	}

	var relTraceDir string
	if stateDir != "" {
		if rel, rErr := filepath.Rel(resolveCleanTestPath(stateDir), resolveCleanTestPath(traceDir)); rErr == nil && rel != "." && !strings.HasPrefix(rel, "..") {
			relTraceDir = filepath.ToSlash(rel)
		}
	}
	cleanTraceDir := resolveCleanTestPath(traceDir)

	sawResultSpillRef := false
	sawChildReadCmd := false
	var agentMessages []string

	sc := bufio.NewScanner(bytes.NewReader(outBytes))
	sc.Buffer(make([]byte, 0, 64<<10), 32<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var ev struct {
			Type string `json:"type"`
			Item struct {
				Type        string                    `json:"type"`
				Text        string                    `json:"text"`
				Command     string                    `json:"command"`
				ExitCode    *int                      `json:"exit_code"`
				Status      string                    `json:"status"`
				Server      string                    `json:"server"`
				Tool        string                    `json:"tool"`
				Result      json.RawMessage           `json:"result"`
				ResultSpill *harness.CodexMCPSpillRef `json:"result_spill"`
			} `json:"item"`
		}
		if json.Unmarshal(line, &ev) != nil || ev.Type != "item.completed" {
			continue
		}
		switch ev.Item.Type {
		case "mcp_tool_call", "mcpToolCall":
			if ev.Item.Server == "gw" && ev.Item.Tool == "huge_blob" &&
				ev.Item.ResultSpill != nil && ev.Item.ResultSpill.SpillRef == spillFileName &&
				len(bytes.TrimSpace(ev.Item.Result)) == 0 {
				sawResultSpillRef = true
			}
		case "command_execution":
			if ev.Item.ExitCode != nil && *ev.Item.ExitCode == 0 && strings.EqualFold(strings.TrimSpace(ev.Item.Status), "completed") {
				cmd := ev.Item.Command
				if strings.Contains(cmd, traceDir) ||
					strings.Contains(cmd, cleanTraceDir) ||
					(relTraceDir != "" && strings.Contains(filepath.ToSlash(cmd), relTraceDir)) ||
					strings.Contains(cmd, spillFileName) {
					sawChildReadCmd = true
				}
			}
		case "agent_message":
			if strings.TrimSpace(ev.Item.Text) != "" {
				agentMessages = append(agentMessages, ev.Item.Text)
			}
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("scan codex stdout: %w", err)
	}
	if !sawResultSpillRef {
		return fmt.Errorf("stream missing huge_blob item.completed with result_spill.spillRef=%q", spillFileName)
	}
	if !sawChildReadCmd {
		return fmt.Errorf("stream contains no successful confined command_execution reading spill directory %s or %s", traceDir, spillFileName)
	}
	for _, msg := range agentMessages {
		if strings.Contains(msg, "DONE_HTTP_GW") && strings.Contains(msg, spillFileName) && strings.Contains(msg, sentinel) {
			return nil
		}
	}
	return fmt.Errorf("confined Codex child reply did not report DONE_HTTP_GW with spill filename %q and sentinel %q (messages=%q)", spillFileName, sentinel, agentMessages)
}

func TestVerifyCodexChildSpillReadback(t *testing.T) {
	const sentinel = "SENTINEL_TAIL_8F4A2C91"
	const minBytes = 256 << 10
	const spillName = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef.json"

	stateDir := t.TempDir()
	traceDir := filepath.Join(stateDir, "traces", "mcp-live")
	if err := os.MkdirAll(traceDir, 0o700); err != nil {
		t.Fatal(err)
	}
	spillPath := filepath.Join(traceDir, spillName)
	payload := strings.Repeat("Z", minBytes+1024) + "\nTAIL=" + sentinel
	if err := os.WriteFile(spillPath, []byte(payload), 0o600); err != nil {
		t.Fatal(err)
	}

	spillItemLine := fmt.Sprintf(`{"type":"item.completed","item":{"id":"m1","type":"mcp_tool_call","server":"gw","tool":"huge_blob","status":"completed","result_spill":{"spillRef":%q,"sha256":"0123","bytes":%d}}}`, spillName, len(payload))
	readCmdOKLine := fmt.Sprintf(`{"type":"item.completed","item":{"id":"c1","type":"command_execution","command":%q,"exit_code":0,"status":"completed"}}`, "ls "+traceDir+" && tail -c 64 "+spillPath)
	readCmdFailLine := fmt.Sprintf(`{"type":"item.completed","item":{"id":"c1","type":"command_execution","command":%q,"exit_code":1,"status":"failed"}}`, "cat "+spillPath)
	replyOKLine := fmt.Sprintf(`{"type":"item.completed","item":{"id":"a1","type":"agent_message","text":%q}}`, "DONE_HTTP_GW "+spillName+" TAIL="+sentinel)
	replyInlineOnlyLine := fmt.Sprintf(`{"type":"item.completed","item":{"id":"a1","type":"agent_message","text":%q}}`, "DONE_HTTP_GW TAIL="+sentinel)

	t.Run("rejects host spill file without observed confined child read command", func(t *testing.T) {
		raw := strings.Join([]string{spillItemLine, replyOKLine}, "\n")
		if err := verifyCodexChildSpillReadback([]byte(raw), stateDir, traceDir, sentinel, minBytes); err == nil {
			t.Fatal("expected missing child command_execution to fail verification")
		}
	})

	t.Run("rejects failed confined child read command", func(t *testing.T) {
		raw := strings.Join([]string{spillItemLine, readCmdFailLine, replyOKLine}, "\n")
		if err := verifyCodexChildSpillReadback([]byte(raw), stateDir, traceDir, sentinel, minBytes); err == nil {
			t.Fatal("expected non-zero exit_code child command_execution to fail verification")
		}
	})

	t.Run("rejects reply missing unforgeable spill filename from traceDir", func(t *testing.T) {
		raw := strings.Join([]string{spillItemLine, readCmdOKLine, replyInlineOnlyLine}, "\n")
		if err := verifyCodexChildSpillReadback([]byte(raw), stateDir, traceDir, sentinel, minBytes); err == nil {
			t.Fatal("expected reply without spill filename to fail verification")
		}
	})

	t.Run("accepts observed confined child read of >256KiB spill artifact", func(t *testing.T) {
		raw := strings.Join([]string{spillItemLine, readCmdOKLine, replyOKLine}, "\n")
		if err := verifyCodexChildSpillReadback([]byte(raw), stateDir, traceDir, sentinel, minBytes); err != nil {
			t.Fatalf("expected valid confined child spill readback to pass, got: %v", err)
		}
	})
}
