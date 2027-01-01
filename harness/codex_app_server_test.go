package harness_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alepar/super/form"
	"github.com/alepar/super/harness"
	"github.com/alepar/super/mcpgw"
)

type fakeRPCFrame struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func runFakeCodexPeer(
	t *testing.T,
	ctx context.Context,
	plan harness.LaunchPlan,
	brief string,
	onInit func(outPath string, hi harness.HeadlessInit) error,
	peerFn func(t *testing.T, r *bufio.Reader, writeFrame func(v any), recorded *[]fakeRPCFrame),
) (outPath string, logText string, recorded []fakeRPCFrame, driveErr error) {
	t.Helper()
	if plan.Driver == nil {
		t.Fatal("expected non-nil LaunchPlan.Driver")
	}
	cx := harness.HeadlessFor("codex")

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	outPath = filepath.Join(t.TempDir(), "child.stdout")
	outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer outFile.Close()

	var logBuf bytes.Buffer
	var recMu sync.Mutex
	writeFrame := func(v any) {
		b, err := json.Marshal(v)
		if err != nil {
			t.Errorf("marshal fake peer frame: %v", err)
			return
		}
		b = append(b, '\n')
		_, _ = outW.Write(b)
	}

	peerDone := make(chan struct{})
	go func() {
		defer close(peerDone)
		defer outW.Close()
		defer inR.Close()
		br := bufio.NewReaderSize(inR, 64<<10)
		peerFn(t, br, writeFrame, &recorded)
	}()

	var initCb func(harness.HeadlessInit) error
	if onInit != nil {
		initCb = func(hi harness.HeadlessInit) error { return onInit(outPath, hi) }
	}
	driveErr = cx.DriveLaunch(ctx, harness.HeadlessDriveIO{
		Kind:        plan.Driver.Kind,
		Config:      plan.Driver.Config,
		Brief:       strings.NewReader(brief),
		ChildStdin:  inW,
		ChildStdout: outR,
		StreamOut:   outFile,
		Log:         &logBuf,
		OnInit:      initCb,
	})
	_ = inW.Close()
	_ = outR.Close()
	<-peerDone
	recMu.Lock()
	defer recMu.Unlock()
	return outPath, logBuf.String(), slices.Clone(recorded), driveErr
}

func readPeerFrame(r *bufio.Reader, recorded *[]fakeRPCFrame) (fakeRPCFrame, bool) {
	line, err := r.ReadBytes('\n')
	if len(bytes.TrimSpace(line)) == 0 && err != nil {
		return fakeRPCFrame{}, false
	}
	var f fakeRPCFrame
	if json.Unmarshal(bytes.TrimSpace(line), &f) != nil {
		return fakeRPCFrame{}, false
	}
	*recorded = append(*recorded, f)
	return f, true
}

func appServerProbeCtx(t *testing.T, extraEnv ...string) harness.LaunchContext {
	t.Helper()
	env := append([]string{"CODEX_HOME=" + t.TempDir()}, extraEnv...)
	return harness.LaunchContext{
		Dir: t.TempDir(),
		Env: env,
		RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
			if slices.Contains(argv, "app-server") && slices.Contains(argv, "--help") {
				return []byte("Usage: codex app-server [OPTIONS]\n      --stdio\n"), 0
			}
			if slices.Contains(argv, "mcp") && slices.Contains(argv, "list") {
				return []byte(`[{"name":"cfg_srv","enabled":true}]`), 0
			}
			return nil, 1
		},
	}
}

func TestCodexTransportSelectionProbeCacheAndSecretHygiene(t *testing.T) {
	harness.ResetCodexMCPListCache()
	harness.ResetCodexAppServerProbeCache()
	t.Cleanup(func() {
		harness.ResetCodexMCPListCache()
		harness.ResetCodexAppServerProbeCache()
	})

	cx := harness.HeadlessFor("codex")

	t.Run("probe cache hit mtime invalidation and fallback conditions", func(t *testing.T) {
		harness.ResetCodexAppServerProbeCache()
		binPath := filepath.Join(t.TempDir(), "codex")
		if err := os.WriteFile(binPath, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}

		var probes atomic.Int32
		probeOutput := "Usage: codex app-server\n      --stdio\n"
		probeExit := 0
		ctx := harness.LaunchContext{
			Bin: binPath,
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + t.TempDir()},
			RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
				if slices.Contains(argv, "app-server") {
					probes.Add(1)
					return []byte(probeOutput), probeExit
				}
				return []byte(`[]`), 0
			},
		}

		plan1, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{Bin: binPath, StateDir: "/s"})
		if err != nil {
			t.Fatalf("BuildLaunch 1: %v", err)
		}
		if plan1.Driver == nil || plan1.NoInitEvent || !slices.Contains(plan1.Argv, "app-server") || !slices.Contains(plan1.Argv, "--stdio") {
			t.Fatalf("expected app-server LaunchPlan, got %+v", plan1)
		}
		if probes.Load() != 1 {
			t.Fatalf("probes = %d, want 1", probes.Load())
		}

		// Second BuildLaunch hits cache (still 1 probe).
		plan2, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{Bin: binPath, StateDir: "/s"})
		if err != nil || plan2.Driver == nil {
			t.Fatalf("BuildLaunch 2: %+v, %v", plan2, err)
		}
		if probes.Load() != 1 {
			t.Fatalf("expected cached probe (1), got %d", probes.Load())
		}

		// Updating binary mtime invalidates cache; if older binary fails probe, falls back to exec.
		probeExit = 1
		future := time.Now().Add(3 * time.Second)
		if err := os.Chtimes(binPath, future, future); err != nil {
			t.Fatal(err)
		}
		planFallback, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{Bin: binPath, StateDir: "/s"})
		if err != nil {
			t.Fatalf("BuildLaunch after mtime bump: %v", err)
		}
		if probes.Load() != 2 || planFallback.Driver != nil || !planFallback.NoInitEvent || !slices.Contains(planFallback.Argv, "exec") {
			t.Fatalf("expected exec fallback after mtime invalidation: probes=%d plan=%+v", probes.Load(), planFallback)
		}

		// Profile forces fallback in auto mode, and errors in explicit app-server mode.
		probeExit = 0
		harness.ResetCodexAppServerProbeCache()
		profPlan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{Bin: binPath, StateDir: "/s", Profile: "review"})
		if err != nil || profPlan.Driver != nil || !profPlan.NoInitEvent || !slices.Contains(profPlan.Argv, "-p") {
			t.Fatalf("Profile auto fallback = %+v, %v", profPlan, err)
		}

		explicitAppCtx := ctx
		explicitAppCtx.Env = append(slices.Clone(ctx.Env), harness.CodexTransportVar+"=app-server")
		if _, err := cx.BuildLaunch(explicitAppCtx, harness.HeadlessSpawn{Bin: binPath, StateDir: "/s", Profile: "review"}); err == nil {
			t.Fatal("expected explicit app-server + Profile to return an error")
		}

		// SUPER_WF_CODEX_TRANSPORT=exec skips probing completely.
		probes.Store(0)
		execCtx := ctx
		execCtx.Env = append(slices.Clone(ctx.Env), harness.CodexTransportVar+"=EXEC")
		execPlan, err := cx.BuildLaunch(execCtx, harness.HeadlessSpawn{Bin: binPath, StateDir: "/s"})
		if err != nil || execPlan.Driver != nil || !execPlan.NoInitEvent || probes.Load() != 0 {
			t.Fatalf("exec transport = %+v, err=%v, probes=%d", execPlan, err, probes.Load())
		}

		// Invalid SUPER_WF_CODEX_TRANSPORT value fails fast.
		badCtx := ctx
		badCtx.Env = append(slices.Clone(ctx.Env), harness.CodexTransportVar+"=websocket")
		if _, err := cx.BuildLaunch(badCtx, harness.HeadlessSpawn{Bin: binPath, StateDir: "/s"}); err == nil {
			t.Fatal("expected invalid SUPER_WF_CODEX_TRANSPORT error")
		}
	})

	t.Run("zero secret leakage in Argv and Driver.Config", func(t *testing.T) {
		const (
			envSecret = "super_secret_stdio_token_value"
			hdrSecret = "super_secret_http_bearer_value"
		)
		mcpPath := filepath.Join(t.TempDir(), "mcp-secrets.json")
		mcpRaw := `{
			"mcpServers": {
				"local_srv": {
					"command": "/usr/bin/local-mcp",
					"env": {"MCP_API_SECRET": "` + envSecret + `"}
				},
				"remote_srv": {
					"url": "https://mcp.example.invalid/v1",
					"httpHeaders": {"Authorization": "Bearer ` + hdrSecret + `"}
				}
			}
		}`
		if err := os.WriteFile(mcpPath, []byte(mcpRaw), 0o600); err != nil {
			t.Fatal(err)
		}

		ctx := appServerProbeCtx(t)
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/workspace",
			StateDir:  "/state",
			Writable:  true,
			Model:     "gpt-6.3-astra",
			Effort:    "high",
			Tools: harness.ToolPolicy{
				MCP:         harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpPath},
				MinMCPTools: map[string]int{"local_srv": 2, "missing_srv": 1},
			},
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		if plan.Driver == nil || plan.NoInitEvent {
			t.Fatalf("expected app-server driver plan: %+v", plan)
		}
		// Under app-server, MinMCPTools is natively enforced via byte-0 thread.init (zero min-mcp-tools warnings).
		if len(plan.Unsupported) != 0 {
			t.Fatalf("unexpected Unsupported in app-server mode: %+v", plan.Unsupported)
		}
		argvText := strings.Join(plan.Argv, " ")
		cfgText := string(plan.Driver.Config)
		for _, secret := range []string{envSecret, hdrSecret} {
			if strings.Contains(argvText, secret) {
				t.Fatalf("plan.Argv leaked secret %q: %s", secret, argvText)
			}
			if strings.Contains(cfgText, secret) {
				t.Fatalf("plan.Driver.Config leaked secret %q: %s", secret, cfgText)
			}
		}
		envText := strings.Join(plan.Env, "\n")
		if !strings.Contains(envText, "MCP_API_SECRET="+envSecret) || !strings.Contains(envText, "Bearer "+hdrSecret) {
			t.Fatalf("plan.Env missing secret bindings: %v", plan.Env)
		}
	})
}

func TestCodexAppServerModesSandboxAndProtocolNormalization(t *testing.T) {
	cx := harness.HeadlessFor("codex")
	ctx := appServerProbeCtx(t)

	t.Run("fresh fork(ephemeral+excludeTurns) resume and sandbox mappings", func(t *testing.T) {
		cases := []struct {
			name        string
			req         harness.HeadlessSpawn
			wantMethod  string
			wantEph     bool
			wantExclude bool
			wantSandbox string
			wantPolType string
			wantRoots   []string
		}{
			{
				name: "fresh read-mostly default danger-full-access",
				req: harness.HeadlessSpawn{
					Workspace: "/w",
					StateDir:  "/s",
					Model:     "gpt-6.3-astra",
					Effort:    "medium",
				},
				wantMethod:  "thread/start",
				wantSandbox: "danger-full-access",
				wantPolType: "dangerFullAccess",
			},
			{
				name: "fresh explicit off maps to danger-full-access",
				req: harness.HeadlessSpawn{
					Workspace: "/w",
					StateDir:  "/s",
					Sandbox:   harness.SandboxOff,
					Model:     "gpt-6.3-astra",
					Effort:    "medium",
				},
				wantMethod:  "thread/start",
				wantSandbox: "danger-full-access",
				wantPolType: "dangerFullAccess",
			},
			{
				name: "ephemeral leaf fork writable explicit workspace-write",
				req: harness.HeadlessSpawn{
					Workspace:     "/w",
					StateDir:      "/s",
					Writable:      true,
					Sandbox:       harness.SandboxWorkspaceWrite,
					Mode:          harness.LaunchFork,
					ParentSession: "parent-thread-1",
					Ephemeral:     true,
					Model:         "gpt-6.3-astra",
					Effort:        "high",
				},
				wantMethod:  "thread/fork",
				wantEph:     true,
				wantExclude: true,
				wantSandbox: "workspace-write",
				wantPolType: "workspaceWrite",
				wantRoots:   []string{"/w", "/s"},
			},
			{
				name: "bridge seed fork forces read-only and non-ephemeral",
				req: harness.HeadlessSpawn{
					Workspace:     "/w",
					StateDir:      "/s",
					Writable:      true,
					Mode:          harness.LaunchBridgeSeed,
					ParentSession: "parent-thread-1",
					Ephemeral:     true,
					Model:         "gpt-6.3-mini",
				},
				wantMethod:  "thread/fork",
				wantEph:     false,
				wantExclude: true,
				wantSandbox: "read-only",
				wantPolType: "readOnly",
			},
			{
				name: "resume danger-full-access",
				req: harness.HeadlessSpawn{
					Workspace:     "/w",
					StateDir:      "/s",
					Mode:          harness.LaunchResume,
					ParentSession: "prior-thread-9",
					Sandbox:       harness.SandboxDangerFullAccess,
					Model:         "gpt-6.3-astra",
				},
				wantMethod:  "thread/resume",
				wantEph:     false,
				wantExclude: true,
				wantSandbox: "danger-full-access",
				wantPolType: "dangerFullAccess",
			},
			{
				name: "inherit sandbox omits sandbox overrides",
				req: harness.HeadlessSpawn{
					Workspace: "/w",
					StateDir:  "/s",
					Sandbox:   harness.SandboxInherit,
				},
				wantMethod:  "thread/start",
				wantSandbox: "",
				wantPolType: "",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				plan, err := cx.BuildLaunch(ctx, tc.req)
				if err != nil {
					t.Fatalf("BuildLaunch: %v", err)
				}
				var openParams map[string]any
				var turnParams map[string]any
				var sawUnsub bool

				outPath, _, _, driveErr := runFakeCodexPeer(t, context.Background(), plan, "Prompt body", nil,
					func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
						for {
							f, ok := readPeerFrame(r, rec)
							if !ok {
								return
							}
							switch f.Method {
							case "initialize":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"userAgent": "codex/0.179.0"}})
							case "initialized":
							case "thread/start", "thread/fork", "thread/resume":
								_ = json.Unmarshal(f.Params, &openParams)
								writeFrame(map[string]any{
									"id": f.ID,
									"result": map[string]any{
										"model":  "gpt-6.3-astra",
										"thread": map[string]any{"id": "child-tid-42"},
									},
								})
							case "mcpServerStatus/list":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
							case "turn/start":
								_ = json.Unmarshal(f.Params, &turnParams)
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
								// Include >64 KiB agentMessage and userMessage/hookPrompt to test large-line support & bridge filtering.
								bigReply := "READY " + strings.Repeat("a", 80<<10)
								writeFrame(map[string]any{
									"method": "item/completed",
									"params": map[string]any{"item": map[string]any{"id": "u1", "type": "userMessage"}},
								})
								writeFrame(map[string]any{
									"method": "item/completed",
									"params": map[string]any{"item": map[string]any{"id": "h1", "type": "hookPrompt"}},
								})
								writeFrame(map[string]any{
									"method": "item/completed",
									"params": map[string]any{"item": map[string]any{"id": "r1", "type": "reasoning", "summary": []string{"step 1", "step 2"}}},
								})
								writeFrame(map[string]any{
									"method": "item/completed",
									"params": map[string]any{"item": map[string]any{"id": "m1", "type": "agentMessage", "text": bigReply}},
								})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"turn": map[string]any{"id": "turn-1", "status": "completed", "items": []any{}}},
								})
							case "thread/unsubscribe":
								sawUnsub = true
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"status": "unsubscribed"}})
								return
							}
						}
					})
				if driveErr != nil {
					t.Fatalf("DriveLaunch: %v", driveErr)
				}
				if !sawUnsub {
					t.Error("expected thread/unsubscribe on clean completion")
				}
				if openParams == nil || turnParams == nil {
					t.Fatalf("missing openParams (%v) or turnParams (%v)", openParams, turnParams)
				}
				gotEph, _ := openParams["ephemeral"].(bool)
				if gotEph != tc.wantEph {
					t.Errorf("ephemeral = %v, want %v (params=%v)", gotEph, tc.wantEph, openParams)
				}
				gotExcl, _ := openParams["excludeTurns"].(bool)
				if gotExcl != tc.wantExclude {
					t.Errorf("excludeTurns = %v, want %v (params=%v)", gotExcl, tc.wantExclude, openParams)
				}
				gotSandbox, _ := openParams["sandbox"].(string)
				if gotSandbox != tc.wantSandbox {
					t.Errorf("open sandbox = %q, want %q", gotSandbox, tc.wantSandbox)
				}
				if tc.wantPolType == "" {
					if _, hasPol := turnParams["sandboxPolicy"]; hasPol {
						t.Errorf("expected nil sandboxPolicy on SandboxInherit, got %v", turnParams["sandboxPolicy"])
					}
				} else {
					pol, _ := turnParams["sandboxPolicy"].(map[string]any)
					if pol == nil || pol["type"] != tc.wantPolType {
						t.Fatalf("turn sandboxPolicy = %v, want type=%q", pol, tc.wantPolType)
					}
					if tc.wantPolType == "dangerFullAccess" {
						if _, hasNet := pol["networkAccess"]; hasNet {
							t.Errorf("dangerFullAccess must omit networkAccess, got %v", pol)
						}
					}
					if len(tc.wantRoots) > 0 {
						rawRoots, _ := pol["writableRoots"].([]any)
						var gotRoots []string
						for _, rr := range rawRoots {
							if s, ok := rr.(string); ok {
								gotRoots = append(gotRoots, s)
							}
						}
						if !slices.Equal(gotRoots, tc.wantRoots) {
							t.Errorf("writableRoots = %v, want %v", gotRoots, tc.wantRoots)
						}
					}
				}
				// Verify bridge stream check passes when only userMessage/hookPrompt/reasoning/agentMessage appeared!
				if !cx.Fork().Bridge().VerifyStream(outPath) {
					rawOut, _ := os.ReadFile(outPath)
					t.Fatalf("codexBridgeOK rejected clean 1-turn stream:\n%s", rawOut[:min(len(rawOut), 1024)])
				}
			})
		}
	})

	t.Run("MCP startup settlement pagination and synchronous OnInit zero-token abort", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}

		var listCalls int
		var sawTurnStart bool
		var sawUnsub bool
		abortSentinel := errors.New("byte-0 init policy aborted launch")

		outPath, _, _, driveErr := runFakeCodexPeer(t, context.Background(), plan, "Do not run",
			func(p string, directInit harness.HeadlessInit) error {
				if !directInit.Observed || !directInit.ToolsObserved || directInit.MCPToolCounts["good_srv"] != 2 {
					t.Errorf("OnInit direct HeadlessInit mismatch: %+v", directInit)
				}
				initReading := cx.ReadInit(p)
				if !initReading.Observed || !initReading.ToolsObserved {
					t.Errorf("OnInit saw unobserved HeadlessInit: %+v", initReading)
				}
				if initReading.MCPToolCounts["good_srv"] != 2 {
					t.Errorf("MCPToolCounts = %+v, want good_srv=2", initReading.MCPToolCounts)
				}
				wantFailed := []harness.HeadlessMCPServer{
					{Name: "auth_srv", Status: "needs-auth"},
					{Name: "broken_srv", Status: "failed"},
				}
				if !slices.Equal(directInit.FailedMCP(), wantFailed) || !slices.Equal(initReading.FailedMCP(), wantFailed) {
					t.Errorf("FailedMCP = direct %+v / stream %+v, want %+v", directInit.FailedMCP(), initReading.FailedMCP(), wantFailed)
				}
				return abortSentinel
			},
			func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"userAgent": "codex/0.179.0"}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": "tid-mcp"}}})
						writeFrame(map[string]any{"method": "mcpServer/startupStatus/updated", "params": map[string]any{"name": "good_srv", "status": "starting"}})
						writeFrame(map[string]any{"method": "mcpServer/startupStatus/updated", "params": map[string]any{"name": "broken_srv", "status": "starting"}})
					case "mcpServerStatus/list":
						var p struct {
							Cursor string `json:"cursor"`
						}
						_ = json.Unmarshal(f.Params, &p)
						if p.Cursor == "" {
							listCalls++
						}
						if listCalls == 1 {
							// First poll: servers still starting; emit transitions right after responding.
							writeFrame(map[string]any{
								"id": f.ID,
								"result": map[string]any{
									"data": []any{
										map[string]any{"name": "good_srv", "runtimeStatus": "starting", "tools": map[string]any{}},
										map[string]any{"name": "broken_srv", "runtimeStatus": "starting", "tools": map[string]any{}},
									},
								},
							})
							writeFrame(map[string]any{"method": "mcpServer/startupStatus/updated", "params": map[string]any{"name": "good_srv", "status": "ready"}})
							writeFrame(map[string]any{"method": "mcpServer/startupStatus/updated", "params": map[string]any{"name": "broken_srv", "status": "failed"}})
						} else if p.Cursor == "" {
							// Second poll, page 1 of 2:
							writeFrame(map[string]any{
								"id": f.ID,
								"result": map[string]any{
									"data": []any{
										map[string]any{
											"name":          "good_srv",
											"runtimeStatus": "connected",
											"tools": map[string]any{
												"ping":  map[string]any{"name": "ping"},
												"query": map[string]any{"name": "query"},
											},
										},
										map[string]any{"name": "off_srv", "runtimeStatus": "disabled", "tools": map[string]any{}},
									},
									"nextCursor": "page-2",
								},
							})
						} else {
							// Second poll, page 2 of 2:
							writeFrame(map[string]any{
								"id": f.ID,
								"result": map[string]any{
									"data": []any{
										map[string]any{"name": "broken_srv", "runtimeStatus": "failed", "tools": map[string]any{}, "toolsError": "handshake failed"},
										map[string]any{"name": "auth_srv", "runtimeStatus": "authenticationRequired", "tools": map[string]any{}},
									},
								},
							})
						}
					case "turn/start":
						sawTurnStart = true
					case "thread/unsubscribe":
						sawUnsub = true
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"status": "unsubscribed"}})
						return
					}
				}
			})

		if !errors.Is(driveErr, abortSentinel) {
			t.Fatalf("driveErr = %v, want %v", driveErr, abortSentinel)
		}
		if sawTurnStart {
			t.Fatal("turn/start MUST NOT be sent when OnInit fails")
		}
		if !sawUnsub {
			t.Error("expected best-effort thread/unsubscribe on OnInit abort")
		}
		if listCalls != 2 {
			t.Errorf("listCalls = %d, want 2 (initial starting poll + settled poll)", listCalls)
		}
		initAfter := cx.ReadInit(outPath)
		if !initAfter.Observed || initAfter.MCPToolCounts["good_srv"] != 2 {
			t.Fatalf("post-abort ReadInit = %+v", initAfter)
		}
	})

	t.Run("ServerRequest -32601 rejection item normalization multi-call token_usage and rate-limit error", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}

		var gotRejection fakeRPCFrame
		outPath, logText, _, driveErr := runFakeCodexPeer(t, context.Background(), plan, "Run tools", nil,
			func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					if f.Error != nil {
						gotRejection = f
						// After our ServerRequest is rejected, finish the turn with items, token_usage, and rate-limit failure.
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"item": map[string]any{
									"id":   "fc1",
									"type": "fileChange",
									"changes": []any{
										map[string]any{"path": "pkg/foo.go", "kind": map[string]any{"type": "update", "move_path": nil}},
									},
								},
							},
						})
						writeFrame(map[string]any{
							"method": "thread/tokenUsage/updated",
							"params": map[string]any{
								"threadId": "tid-tools",
								"turnId":   "turn-9",
								"tokenUsage": map[string]any{
									"last":               map[string]any{"inputTokens": 15000, "cachedInputTokens": 12000, "outputTokens": 90, "reasoningOutputTokens": 40, "totalTokens": 15090},
									"total":              map[string]any{"inputTokens": 15000, "cachedInputTokens": 12000, "outputTokens": 90, "reasoningOutputTokens": 40, "totalTokens": 15090},
									"modelContextWindow": 272000,
								},
							},
						})
						// Transient retry error (willRetry=true) should be logged, not emitted as terminal error.
						writeFrame(map[string]any{
							"method": "error",
							"params": map[string]any{
								"threadId":  "tid-tools",
								"turnId":    "turn-9",
								"willRetry": true,
								"error":     map[string]any{"message": "retrying 429", "codexErrorInfo": map[string]any{"httpConnectionFailed": map[string]any{"httpStatusCode": 429}}},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{
								"threadId": "tid-tools",
								"turn": map[string]any{
									"id":     "turn-9",
									"status": "failed",
									"items":  []any{},
									"error": map[string]any{
										"message":        "You have hit your ChatGPT usage limit",
										"codexErrorInfo": "usageLimitExceeded",
									},
								},
							},
						})
						continue
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": "tid-tools"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-9"}}})
						// Send unexpected interactive ServerRequest (id + method)!
						writeFrame(map[string]any{
							"id":     777,
							"method": "item/commandExecution/requestApproval",
							"params": map[string]any{"command": "rm -rf /"},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})

		if driveErr == nil {
			t.Fatal("expected non-nil driveErr on turn.status=failed")
		}
		if gotRejection.Error == nil || gotRejection.Error.Code != -32601 || string(bytes.TrimSpace(gotRejection.ID)) != "777" {
			t.Fatalf("ServerRequest rejection = %+v, want id=777 code=-32601", gotRejection)
		}
		if !strings.Contains(logText, "item/commandExecution/requestApproval") || !strings.Contains(logText, "willRetry=true") {
			t.Errorf("driver log missing expected diagnostics:\n%s", logText)
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndLimit || !strings.Contains(reading.Detail, "usage limit") {
			t.Fatalf("ReadStream End = (%q, %q), want HeadlessEndLimit", reading.End, reading.Detail)
		}
		if reading.LastTool != "file_change update pkg/foo.go" {
			t.Fatalf("LastTool = %q, want flattened PatchChangeKind 'file_change update pkg/foo.go'", reading.LastTool)
		}
		if !reading.PerCallTurnUsage || reading.Usage.InputTokens != 3000 || reading.Usage.CacheReadTokens != 12000 || reading.Usage.OutputTokens != 90 {
			t.Fatalf("partial usage before turn.failed = %+v", reading)
		}
		if cx.Fork().Bridge().VerifyStream(outPath) {
			t.Fatal("codexBridgeOK must reject stream containing file_change and turn.failed")
		}
	})

	t.Run("ctx cancellation mid-turn sends turn/interrupt and recovers partial usage", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		dCtx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sawInterrupt := make(chan fakeRPCFrame, 1)
		outPath, _, _, driveErr := runFakeCodexPeer(t, dCtx, plan, "Long turn", nil,
			func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": "tid-cancel"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-cancel-1"}}})
						writeFrame(map[string]any{
							"method": "thread/tokenUsage/updated",
							"params": map[string]any{
								"threadId": "tid-cancel",
								"turnId":   "turn-cancel-1",
								"tokenUsage": map[string]any{
									"last":  map[string]any{"inputTokens": 9000, "cachedInputTokens": 8000, "outputTokens": 55, "reasoningOutputTokens": 15, "totalTokens": 9055},
									"total": map[string]any{"inputTokens": 9000, "cachedInputTokens": 8000, "outputTokens": 55, "reasoningOutputTokens": 15, "totalTokens": 9055},
								},
							},
						})
						// Trigger cancel once Call 1 tokenUsage is flushed.
						time.AfterFunc(30*time.Millisecond, cancel)
					case "turn/interrupt":
						sawInterrupt <- f
						return
					}
				}
			})

		if !errors.Is(driveErr, context.Canceled) {
			t.Fatalf("driveErr = %v, want context.Canceled", driveErr)
		}
		select {
		case intr := <-sawInterrupt:
			if !strings.Contains(string(intr.Params), "tid-cancel") || !strings.Contains(string(intr.Params), "turn-cancel-1") {
				t.Fatalf("turn/interrupt params = %s", intr.Params)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("expected turn/interrupt before stdin close on ctx cancel")
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if !reading.PerCallTurnUsage || reading.Usage.InputTokens != 1000 || reading.Usage.CacheReadTokens != 8000 || reading.Usage.OutputTokens != 55 {
			t.Fatalf("partial usage after cancel = %+v", reading)
		}
	})

	t.Run("oversized 7000-tool thread.init reaches OnInit directly and decodes via ReadInit", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		const toolTotal = 7000
		abortSentinel := errors.New("missing required server on oversized init")
		var sawTurnStart bool
		var directSnap harness.InitSnapshot

		outPath, _, _, driveErr := runFakeCodexPeer(t, context.Background(), plan, "Do not run",
			func(_ string, directInit harness.HeadlessInit) error {
				if !directInit.Observed || !directInit.ToolsObserved || directInit.MCPToolCounts["good_srv"] != toolTotal {
					t.Errorf("directInit = (Observed=%v, ToolsObserved=%v, good_srv=%d), want %d",
						directInit.Observed, directInit.ToolsObserved, directInit.MCPToolCounts["good_srv"], toolTotal)
				}
				violations := directInit.MinToolViolations(map[string]int{"missing_srv": 1})
				if len(violations) != 1 || violations[0].Server != "missing_srv" {
					t.Errorf("MinToolViolations = %+v, want missing_srv violation", violations)
				}
				directSnap = directInit.Snapshot()
				return abortSentinel
			},
			func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"userAgent": "codex/0.179.0"}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": "tid-oversized"}}})
					case "mcpServerStatus/list":
						tools := make(map[string]any, toolTotal)
						for i := range toolTotal {
							name := "tool_" + strings.Repeat("x", 90) + "_" + string(rune('a'+(i%26))) + strconvFormatInt(i)
							tools[name] = map[string]any{"name": name}
						}
						writeFrame(map[string]any{
							"id": f.ID,
							"result": map[string]any{
								"data": []any{
									map[string]any{"name": "good_srv", "runtimeStatus": "connected", "tools": tools},
								},
							},
						})
					case "turn/start":
						sawTurnStart = true
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"status": "unsubscribed"}})
						return
					}
				}
			})

		if !errors.Is(driveErr, abortSentinel) {
			t.Fatalf("driveErr = %v, want %v", driveErr, abortSentinel)
		}
		if sawTurnStart {
			t.Fatal("turn/start MUST NOT be sent when OnInit fails on oversized init")
		}
		info, statErr := os.Stat(outPath)
		if statErr != nil || info.Size() <= 512<<10 {
			t.Fatalf("expected >512 KiB stdout stream for oversized thread.init, got size=%d err=%v", info.Size(), statErr)
		}
		streamInit := cx.ReadInit(outPath)
		if !streamInit.Observed || !streamInit.ToolsObserved || streamInit.MCPToolCounts["good_srv"] != toolTotal {
			t.Fatalf("ReadInit failed to decode >512 KiB thread.init: Observed=%v ToolsObserved=%v count=%d",
				streamInit.Observed, streamInit.ToolsObserved, streamInit.MCPToolCounts["good_srv"])
		}
		if streamInit.CompareParity(directSnap) != nil {
			t.Fatalf("ReadInit parity mismatch against direct OnInit snapshot: %+v", streamInit.CompareParity(directSnap))
		}
	})

	t.Run("scopes notifications strictly to opened threadId and active turnId window", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}

		outPath, _, _, driveErr := runFakeCodexPeer(t, context.Background(), plan, "Scoped turn",
			func(_ string, directInit harness.HeadlessInit) error {
				if len(directInit.FailedMCP()) != 0 {
					t.Errorf("foreign-thread startupStatus leaked into FailedMCP: %+v", directInit.FailedMCP())
				}
				return nil
			},
			func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": "tid-active"}}})
						// Foreign-thread MCP failure must NOT contaminate tid-active's thread.init.
						writeFrame(map[string]any{
							"method": "mcpServer/startupStatus/updated",
							"params": map[string]any{"threadId": "tid-foreign", "name": "foreign_broken_srv", "status": "failed"},
						})
						// Pre-turn/start notifications (even matching tid-active) must be ignored.
						writeFrame(map[string]any{
							"method": "turn/started",
							"params": map[string]any{"threadId": "tid-active", "turn": map[string]any{"id": "turn-pre"}},
						})
						writeFrame(map[string]any{
							"method": "thread/tokenUsage/updated",
							"params": map[string]any{
								"threadId": "tid-active",
								"turnId":   "turn-pre",
								"tokenUsage": map[string]any{
									"last":  map[string]any{"inputTokens": 99000, "cachedInputTokens": 0, "outputTokens": 999, "totalTokens": 99999},
									"total": map[string]any{"inputTokens": 99000, "cachedInputTokens": 0, "outputTokens": 999, "totalTokens": 99999},
								},
							},
						})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "tid-active",
								"turnId":   "turn-pre",
								"item":     map[string]any{"id": "pre-msg", "type": "agentMessage", "text": "PRE_TURN_NOISE"},
							},
						})
						writeFrame(map[string]any{
							"method": "error",
							"params": map[string]any{
								"threadId":  "tid-active",
								"turnId":    "turn-pre",
								"willRetry": false,
								"error":     map[string]any{"message": "PRE_TURN_ERROR", "codexErrorInfo": "usageLimitExceeded"},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-active", "turn": map[string]any{"id": "turn-pre", "status": "completed"}},
						})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{
							"id": f.ID,
							"result": map[string]any{
								"data": []any{
									map[string]any{"name": "good_srv", "runtimeStatus": "connected", "tools": map[string]any{"ping": map[string]any{"name": "ping"}}},
								},
							},
						})
					case "turn/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-active"}}})
						// Foreign threadId notifications during active turn -> ignored.
						writeFrame(map[string]any{
							"method": "thread/tokenUsage/updated",
							"params": map[string]any{
								"threadId": "tid-foreign",
								"turnId":   "turn-active",
								"tokenUsage": map[string]any{
									"last":  map[string]any{"inputTokens": 77000, "cachedInputTokens": 0, "outputTokens": 777, "totalTokens": 77777},
									"total": map[string]any{"inputTokens": 77000, "cachedInputTokens": 0, "outputTokens": 777, "totalTokens": 77777},
								},
							},
						})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "tid-foreign",
								"turnId":   "turn-active",
								"item":     map[string]any{"id": "foreign-msg", "type": "agentMessage", "text": "FOREIGN_THREAD_NOISE"},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-foreign", "turn": map[string]any{"id": "turn-active", "status": "failed"}},
						})
						// Mismatched turnId notifications on active thread -> ignored.
						writeFrame(map[string]any{
							"method": "thread/tokenUsage/updated",
							"params": map[string]any{
								"threadId": "tid-active",
								"turnId":   "turn-stale",
								"tokenUsage": map[string]any{
									"last":  map[string]any{"inputTokens": 55000, "cachedInputTokens": 0, "outputTokens": 555, "totalTokens": 55555},
									"total": map[string]any{"inputTokens": 55000, "cachedInputTokens": 0, "outputTokens": 555, "totalTokens": 55555},
								},
							},
						})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "tid-active",
								"turnId":   "turn-stale",
								"item":     map[string]any{"id": "stale-cmd", "type": "commandExecution", "command": "echo STALE"},
							},
						})
						writeFrame(map[string]any{
							"method": "error",
							"params": map[string]any{
								"threadId":  "tid-active",
								"turnId":    "turn-stale",
								"willRetry": false,
								"error":     map[string]any{"message": "STALE_TURN_LIMIT", "codexErrorInfo": "usageLimitExceeded"},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-active", "turn": map[string]any{"id": "turn-stale", "status": "failed"}},
						})

						// Valid active (tid-active, turn-active) notifications -> recorded!
						writeFrame(map[string]any{
							"method": "thread/tokenUsage/updated",
							"params": map[string]any{
								"threadId": "tid-active",
								"turnId":   "turn-active",
								"tokenUsage": map[string]any{
									"last":  map[string]any{"inputTokens": 5000, "cachedInputTokens": 4000, "outputTokens": 30, "reasoningOutputTokens": 10, "totalTokens": 5030},
									"total": map[string]any{"inputTokens": 5000, "cachedInputTokens": 4000, "outputTokens": 30, "reasoningOutputTokens": 10, "totalTokens": 5030},
								},
							},
						})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "tid-active",
								"turnId":   "turn-active",
								"item":     map[string]any{"id": "valid-msg", "type": "agentMessage", "text": "SCOPED_OK"},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{
								"threadId": "tid-active",
								"turn":     map[string]any{"id": "turn-active", "status": "completed", "items": []any{}},
							},
						})
					case "thread/unsubscribe":
						// Post-turn/completed notifications arriving before unsubscribe response -> ignored!
						writeFrame(map[string]any{
							"method": "thread/tokenUsage/updated",
							"params": map[string]any{
								"threadId": "tid-active",
								"turnId":   "turn-active",
								"tokenUsage": map[string]any{
									"last":  map[string]any{"inputTokens": 88000, "cachedInputTokens": 0, "outputTokens": 888, "totalTokens": 88888},
									"total": map[string]any{"inputTokens": 93000, "cachedInputTokens": 4000, "outputTokens": 918, "totalTokens": 93918},
								},
							},
						})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "tid-active",
								"turnId":   "turn-active",
								"item":     map[string]any{"id": "post-msg", "type": "agentMessage", "text": "POST_TURN_NOISE"},
							},
						})
						writeFrame(map[string]any{
							"method": "error",
							"params": map[string]any{
								"threadId":  "tid-active",
								"turnId":    "turn-active",
								"willRetry": false,
								"error":     map[string]any{"message": "POST_TURN_ERROR", "codexErrorInfo": "usageLimitExceeded"},
							},
						})
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"status": "unsubscribed"}})
						return
					}
				}
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndTurn {
			t.Fatalf("End = (%q, %q), want HeadlessEndTurn", reading.End, reading.Detail)
		}
		if reading.LastMessage != "SCOPED_OK" || reading.LastTool != "" {
			t.Fatalf("LastMessage=%q LastTool=%q, want SCOPED_OK and empty LastTool", reading.LastMessage, reading.LastTool)
		}
		if reading.Usage.InputTokens != 1000 || reading.Usage.CacheReadTokens != 4000 || reading.Usage.OutputTokens != 30 || reading.Usage.TotalTokens != 1030 || reading.Usage.LastTurnContextTokens != 5000 {
			t.Fatalf("Usage contaminated by out-of-scope notifications: %+v", reading.Usage)
		}
	})
}

func strconvFormatInt(n int) string {
	var buf [20]byte
	i := len(buf)
	if n == 0 {
		return "0"
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + (n % 10))
		n /= 10
	}
	return string(buf[i:])
}

func TestCodexAppServerRawMCPTraceSpillAndStartupTimeout(t *testing.T) {
	cx := harness.HeadlessFor("codex")
	ctx := appServerProbeCtx(t)

	t.Run("MCPStartupTimeout and TraceDir wire into Driver.Config across normal, ephemeral fork, and seed launches", func(t *testing.T) {
		traceDir := filepath.Join(t.TempDir(), "traces", "mcp")
		for _, mode := range []harness.LaunchMode{harness.LaunchFresh, harness.LaunchFork, harness.LaunchBridgeSeed} {
			parent := ""
			eph := false
			if mode == harness.LaunchFork {
				parent = "parent-tid"
				eph = true
			}
			plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
				Mode:              mode,
				ParentSession:     parent,
				Ephemeral:         eph,
				Workspace:         "/w",
				StateDir:          "/s",
				TraceDir:          traceDir,
				MCPStartupTimeout: 90 * time.Second, // > 30s codexMCPSettleDefault cap
			})
			if err != nil || plan.Driver == nil {
				t.Fatalf("BuildLaunch(mode=%q): plan=%+v err=%v", mode, plan, err)
			}
			var decoded struct {
				MCPStartupTimeout time.Duration `json:"mcpStartupTimeout"`
				TraceDir          string        `json:"traceDir"`
			}
			if err := json.Unmarshal(plan.Driver.Config, &decoded); err != nil {
				t.Fatalf("decode Driver.Config: %v", err)
			}
			if decoded.MCPStartupTimeout != 90*time.Second {
				t.Errorf("mode=%q mcpStartupTimeout = %v, want 90s", mode, decoded.MCPStartupTimeout)
			}
			if decoded.TraceDir != traceDir {
				t.Errorf("mode=%q traceDir = %q, want %q", mode, decoded.TraceDir, traceDir)
			}
		}

		// Custom short MCPStartupTimeout deterministically bounds the mcpServerStatus/list settle loop
		// well below the 30-second production default (F23).
		shortPlan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace:         "/w",
			StateDir:          "/s",
			MCPStartupTimeout: 30 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		stopAtInitErr := errors.New("stop-at-init")
		peerCtx, peerCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer peerCancel()
		var sawInit harness.HeadlessInit
		_, _, _, driveErr := runFakeCodexPeer(t, peerCtx, shortPlan, "hi",
			func(_ string, hi harness.HeadlessInit) error {
				sawInit = hi
				return stopAtInitErr
			},
			func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-slow-mcp"}}})
					case "mcpServerStatus/list":
						// Keep reporting starting so the driver stops once MCPStartupTimeout elapses.
						writeFrame(map[string]any{
							"id": f.ID,
							"result": map[string]any{
								"data": []any{map[string]any{"name": "slow_srv", "runtimeStatus": "starting", "tools": map[string]any{}}},
							},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})
		if !errors.Is(driveErr, stopAtInitErr) || peerCtx.Err() != nil || !sawInit.Observed || len(sawInit.FailedMCP()) != 1 || sawInit.FailedMCP()[0].Name != "slow_srv" {
			t.Fatalf("expected 30ms settle timeout surfacing starting server in OnInit before 3s deadline, got err=%v ctxErr=%v init=%+v", driveErr, peerCtx.Err(), sawInit)
		}
	})

	t.Run("ephemeral leaf fork preserves inline <=256KiB and spills >256KiB atomically (0600) with canonical digests", func(t *testing.T) {
		traceDir := filepath.Join(t.TempDir(), "traces", "mcp")
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Mode:          harness.LaunchFork,
			ParentSession: "parent-tid-1",
			Ephemeral:     true,
			Workspace:     "/w",
			StateDir:      "/s",
			TraceDir:      traceDir,
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}

		bigBlob := strings.Repeat("x", (256<<10)+4096)
		bigArgsObj := map[string]any{"z_blob": bigBlob, "a_index": 7}
		bigResultObj := map[string]any{"content": []any{map[string]any{"type": "text", "text": bigBlob + "_TAIL"}}}
		bigErrObj := map[string]any{"message": "ERR_" + bigBlob}

		outPath, _, _, driveErr := runFakeCodexPeer(t, context.Background(), plan, "Run MCP tools", nil,
			func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/fork":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "eph-tid-1"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-mcp"}}})
						// 1. Small inline MCP call (<= 256 KiB)
						writeFrame(map[string]any{
							"method": "item/started",
							"params": map[string]any{
								"threadId": "eph-tid-1",
								"turnId":   "turn-mcp",
								"item": map[string]any{
									"id":        "call-small",
									"type":      "mcpToolCall",
									"server":    "gw",
									"tool":      "small_echo",
									"status":    "inProgress",
									"arguments": map[string]any{"b": 2, "a": 1},
									"result":    nil,
									"error":     nil,
								},
							},
						})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "eph-tid-1",
								"turnId":   "turn-mcp",
								"item": map[string]any{
									"id":        "call-small",
									"type":      "mcpToolCall",
									"server":    "gw",
									"tool":      "small_echo",
									"status":    "completed",
									"arguments": map[string]any{"b": 2, "a": 1},
									"result":    map[string]any{"content": []any{map[string]any{"type": "text", "text": "ok"}}},
									"error":     nil,
								},
							},
						})
						// 2. Huge (> 256 KiB) arguments + result across item/started and item/completed (tests idempotent spill)
						writeFrame(map[string]any{
							"method": "item/started",
							"params": map[string]any{
								"threadId": "eph-tid-1",
								"turnId":   "turn-mcp",
								"item": map[string]any{
									"id":        "call-huge",
									"type":      "mcpToolCall",
									"server":    "gw",
									"tool":      "huge_fetch",
									"status":    "inProgress",
									"arguments": bigArgsObj,
								},
							},
						})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "eph-tid-1",
								"turnId":   "turn-mcp",
								"item": map[string]any{
									"id":        "call-huge",
									"type":      "mcpToolCall",
									"server":    "gw",
									"tool":      "huge_fetch",
									"status":    "completed",
									"arguments": bigArgsObj,
									"result":    bigResultObj,
								},
							},
						})
						// 3. Huge (> 256 KiB) error
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "eph-tid-1",
								"turnId":   "turn-mcp",
								"item": map[string]any{
									"id":        "call-huge-err",
									"type":      "mcpToolCall",
									"server":    "gw",
									"tool":      "huge_fail",
									"status":    "failed",
									"arguments": map[string]any{},
									"error":     bigErrObj,
								},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "eph-tid-1", "turn": map[string]any{"id": "turn-mcp", "status": "completed"}},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})
		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}

		// Inspect normalized stdout lines directly: spilled lines must stay compact and omit inline payloads.
		rawStdout, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		var sawSmallInline, sawHugeArgsSpill, sawHugeResSpill, sawHugeErrSpill bool
		for _, line := range bytes.Split(bytes.TrimSpace(rawStdout), []byte("\n")) {
			var ev struct {
				Type string `json:"type"`
				Item struct {
					ID             string                    `json:"id"`
					Arguments      json.RawMessage           `json:"arguments"`
					ArgumentsSpill *harness.CodexMCPSpillRef `json:"arguments_spill"`
					Result         json.RawMessage           `json:"result"`
					ResultSpill    *harness.CodexMCPSpillRef `json:"result_spill"`
					Error          json.RawMessage           `json:"error"`
					ErrorSpill     *harness.CodexMCPSpillRef `json:"error_spill"`
				} `json:"item"`
			}
			if json.Unmarshal(line, &ev) != nil {
				continue
			}
			switch ev.Item.ID {
			case "call-small":
				if ev.Type == "item.completed" {
					if len(ev.Item.Arguments) == 0 || len(ev.Item.Result) == 0 || ev.Item.ArgumentsSpill != nil || ev.Item.ResultSpill != nil {
						t.Fatalf("small call must stay inline without spill: %+v", ev.Item)
					}
					sawSmallInline = true
				}
			case "call-huge":
				if len(line) > codexTestMaxCompactLine {
					t.Fatalf("spilled stdout line was not kept compact (%d bytes)", len(line))
				}
				if len(ev.Item.Arguments) != 0 || len(ev.Item.Result) != 0 {
					t.Fatalf("spilled call must omit inline arguments/result: %s", line)
				}
				if ev.Item.ArgumentsSpill != nil {
					verifySpillBlobOnDisk(t, traceDir, *ev.Item.ArgumentsSpill)
					sawHugeArgsSpill = true
				}
				if ev.Type == "item.completed" && ev.Item.ResultSpill != nil {
					verifySpillBlobOnDisk(t, traceDir, *ev.Item.ResultSpill)
					sawHugeResSpill = true
				}
			case "call-huge-err":
				if len(ev.Item.Error) != 0 || ev.Item.ErrorSpill == nil {
					t.Fatalf("huge error must spill: %+v", ev.Item)
				}
				verifySpillBlobOnDisk(t, traceDir, *ev.Item.ErrorSpill)
				sawHugeErrSpill = true
			}
		}
		if !sawSmallInline || !sawHugeArgsSpill || !sawHugeResSpill || !sawHugeErrSpill {
			t.Fatalf("missing expected trace events: small=%v argsSpill=%v resSpill=%v errSpill=%v",
				sawSmallInline, sawHugeArgsSpill, sawHugeResSpill, sawHugeErrSpill)
		}

		// Verify ReadStream recovers MCPCalls with exact canonical digests even after deleting traceDir!
		if err := os.RemoveAll(traceDir); err != nil {
			t.Fatal(err)
		}
		reading := cx.ReadStream(harness.StreamReadContext{Ephemeral: true}, outPath)
		if len(reading.MCPCalls) != 3 {
			t.Fatalf("ReadStream MCPCalls = %+v, want 3 calls", reading.MCPCalls)
		}
		rawBigArgs, _ := json.Marshal(bigArgsObj)
		wantBigArgsDigest, _ := mcpgw.CanonicalMCPArgsDigest(rawBigArgs)
		rawBigRes, _ := json.Marshal(bigResultObj)
		wantBigResDigest, _ := mcpgw.CanonicalJSONDigest(rawBigRes)
		if reading.MCPCalls[1].StreamCallID != "call-huge" ||
			reading.MCPCalls[1].ArgsDigest != wantBigArgsDigest ||
			reading.MCPCalls[1].ResultDigest != wantBigResDigest ||
			reading.MCPCalls[1].Status != "completed" ||
			reading.MCPCalls[1].SeqIndex != 1 {
			t.Fatalf("ReadStream huge spilled call mismatch: got %+v wantArgs=%s wantRes=%s",
				reading.MCPCalls[1], wantBigArgsDigest, wantBigResDigest)
		}
		if reading.MCPCalls[2].StreamCallID != "call-huge-err" || reading.MCPCalls[2].Status != "error" || reading.MCPCalls[2].SeqIndex != 2 {
			t.Fatalf("ReadStream huge error call = %+v", reading.MCPCalls[2])
		}
	})

	t.Run("oversized >256KiB payload without TraceDir stays inline with zero data loss", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			TraceDir:  "", // no spill directory configured
		})
		if err != nil {
			t.Fatal(err)
		}
		bigText := strings.Repeat("y", (256<<10)+2048)
		bigRes := map[string]any{"content": []any{map[string]any{"type": "text", "text": bigText}}}
		outPath, _, _, driveErr := runFakeCodexPeer(t, context.Background(), plan, "Run inline", nil,
			func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-inline"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-inline"}}})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "tid-inline",
								"turnId":   "turn-inline",
								"item": map[string]any{
									"id":        "call-inline-huge",
									"type":      "mcpToolCall",
									"server":    "gw",
									"tool":      "huge_inline",
									"status":    "completed",
									"arguments": map[string]any{},
									"result":    bigRes,
								},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-inline", "turn": map[string]any{"id": "turn-inline", "status": "completed"}},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})
		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		rawStdout, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(rawStdout, []byte(bigText)) {
			t.Fatal("expected >256KiB payload preserved inline when TraceDir is empty")
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		rawBigRes, _ := json.Marshal(bigRes)
		wantResDigest, _ := form.CanonicalJSONDigest(rawBigRes)
		if len(reading.MCPCalls) != 1 || reading.MCPCalls[0].ResultDigest != wantResDigest {
			t.Fatalf("ReadStream inline >256KiB = %+v, want ResultDigest=%s", reading.MCPCalls, wantResDigest)
		}
	})
}

const codexTestMaxCompactLine = 4096

func verifySpillBlobOnDisk(t *testing.T, traceDir string, ref harness.CodexMCPSpillRef) {
	t.Helper()
	if ref.SHA256 == "" || ref.SpillRef != ref.SHA256+".json" || ref.CanonicalSHA256 == "" || ref.Bytes <= 256<<10 {
		t.Fatalf("invalid CodexMCPSpillRef: %+v", ref)
	}
	blobPath := filepath.Join(traceDir, ref.SpillRef)
	st, err := os.Stat(blobPath)
	if err != nil {
		t.Fatalf("stat spill blob %s: %v", blobPath, err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Errorf("spill blob %s perm = %#o, want 0600", blobPath, st.Mode().Perm())
	}
	data, err := os.ReadFile(blobPath)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(data)) != ref.Bytes {
		t.Errorf("spill blob len = %d, ref.Bytes = %d", len(data), ref.Bytes)
	}
	sum := sha256.Sum256(data)
	if gotHex := hex.EncodeToString(sum[:]); gotHex != ref.SHA256 {
		t.Errorf("spill blob sha256 = %s, want %s", gotHex, ref.SHA256)
	}
	canonDigest, err := mcpgw.CanonicalJSONDigest(data)
	if err != nil || canonDigest != ref.CanonicalSHA256 {
		t.Errorf("spill blob canonicalSha256 = (%s, %v), want %s", canonDigest, err, ref.CanonicalSHA256)
	}
}

func TestCodexAppServerStreamTouchAndSpillIgnorePlantedSymlinks(t *testing.T) {
	cx := harness.HeadlessFor("codex")
	ctx := appServerProbeCtx(t)

	extDir := t.TempDir()
	sentinel := filepath.Join(extDir, "sentinel.txt")
	wantBody := []byte("codex stream sentinel - must not be touched or overwritten\n")
	if err := os.WriteFile(sentinel, wantBody, 0o600); err != nil {
		t.Fatal(err)
	}
	fixed := time.Date(2024, 2, 3, 4, 5, 6, 0, time.UTC)
	if err := os.Chtimes(sentinel, fixed, fixed); err != nil {
		t.Fatal(err)
	}
	st0, err := os.Lstat(sentinel)
	if err != nil {
		t.Fatal(err)
	}
	wantMod := st0.ModTime()

	traceDir := filepath.Join(t.TempDir(), "trace")
	if err := os.MkdirAll(traceDir, 0o700); err != nil {
		t.Fatal(err)
	}
	plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
		Workspace: "/w",
		StateDir:  "/s",
		TraceDir:  traceDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	bigText := strings.Repeat("s", (256<<10)+1024)
	bigRes := map[string]any{"content": []any{map[string]any{"type": "text", "text": bigText}}}
	rawBigRes, err := json.Marshal(bigRes)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(rawBigRes)
	expectedSpillFile := filepath.Join(traceDir, hex.EncodeToString(sum[:])+".json")
	if err := os.Symlink(sentinel, expectedSpillFile); err != nil {
		t.Fatal(err)
	}

	// Replace outPath on disk with a symlink to sentinel as soon as OnInit fires,
	// before turn notifications trigger touchStream and MCP spill writes.
	outPath, _, _, driveErr := runFakeCodexPeer(t, context.Background(), plan, "Check symlink safety",
		func(streamPath string, _ harness.HeadlessInit) error {
			if err := os.Remove(streamPath); err != nil {
				return err
			}
			return os.Symlink(sentinel, streamPath)
		},
		func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
			for {
				f, ok := readPeerFrame(r, rec)
				if !ok {
					return
				}
				switch f.Method {
				case "initialize":
					writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
				case "thread/start":
					writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-sym"}}})
				case "mcpServerStatus/list":
					writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
				case "turn/start":
					writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-sym"}}})
					writeFrame(map[string]any{
						"method": "turn/plan/updated",
						"params": map[string]any{"threadId": "tid-sym", "turnId": "turn-sym"},
					})
					writeFrame(map[string]any{
						"method": "item/completed",
						"params": map[string]any{
							"threadId": "tid-sym",
							"turnId":   "turn-sym",
							"item": map[string]any{
								"id":        "call-sym",
								"type":      "mcpToolCall",
								"server":    "gw",
								"tool":      "spilled",
								"status":    "completed",
								"arguments": map[string]any{},
								"result":    bigRes,
							},
						},
					})
					writeFrame(map[string]any{
						"method": "turn/completed",
						"params": map[string]any{"threadId": "tid-sym", "turn": map[string]any{"id": "turn-sym", "status": "completed"}},
					})
				case "thread/unsubscribe":
					writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					return
				}
			}
		})
	if driveErr != nil {
		t.Fatalf("DriveLaunch: %v", driveErr)
	}

	// Verify outPath on disk is still the symlink we planted, while sentinel's bytes and mtime are untouched!
	if lst, err := os.Lstat(outPath); err != nil || lst.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("outPath lstat = %v, %v; expected planted symlink still at path", lst, err)
	}
	stAfter, err := os.Lstat(sentinel)
	if err != nil {
		t.Fatal(err)
	}
	if !stAfter.ModTime().Equal(wantMod) {
		t.Fatalf("sentinel mtime mutated by touchStream: got %v, want %v", stAfter.ModTime(), wantMod)
	}
	gotBody, err := os.ReadFile(sentinel)
	if err != nil || string(gotBody) != string(wantBody) {
		t.Fatalf("sentinel content mutated: got %q, err=%v", gotBody, err)
	}

	// Verify spill file replaced the planted symlink with a regular 0600 file.
	spillInfo, err := os.Lstat(expectedSpillFile)
	if err != nil || !spillInfo.Mode().IsRegular() {
		t.Fatalf("expectedSpillFile lstat = %v, %v; want regular file", spillInfo, err)
	}
}

func runFakeCodexLivePeer(
	t *testing.T,
	ctx context.Context,
	plan harness.LaunchPlan,
	brief string,
	settledPath string,
	messages <-chan harness.DriveMessageDelivery,
	peerFn func(t *testing.T, outPath string, r *bufio.Reader, writeFrame func(v any), recorded *[]fakeRPCFrame),
) (outPath string, logText string, recorded []fakeRPCFrame, driveErr error) {
	t.Helper()
	return runFakeCodexLivePeerWithProcs(t, ctx, plan, brief, settledPath, messages, 0, nil, peerFn)
}

func runFakeCodexLivePeerWithProcs(
	t *testing.T,
	ctx context.Context,
	plan harness.LaunchPlan,
	brief string,
	settledPath string,
	messages <-chan harness.DriveMessageDelivery,
	childPid int,
	observeProcs func() ([]harness.SupervisedProc, bool),
	peerFn func(t *testing.T, outPath string, r *bufio.Reader, writeFrame func(v any), recorded *[]fakeRPCFrame),
) (outPath string, logText string, recorded []fakeRPCFrame, driveErr error) {
	t.Helper()
	return runFakeCodexLivePeerWithProcsAndExe(t, ctx, plan, brief, settledPath, messages, childPid, observeProcs, nil, peerFn)
}

func runFakeCodexLivePeerWithProcsAndExe(
	t *testing.T,
	ctx context.Context,
	plan harness.LaunchPlan,
	brief string,
	settledPath string,
	messages <-chan harness.DriveMessageDelivery,
	childPid int,
	observeProcs func() ([]harness.SupervisedProc, bool),
	observeProcExe func(pid int, start uint64) (string, bool),
	peerFn func(t *testing.T, outPath string, r *bufio.Reader, writeFrame func(v any), recorded *[]fakeRPCFrame),
) (outPath string, logText string, recorded []fakeRPCFrame, driveErr error) {
	t.Helper()
	if plan.Driver == nil || !plan.Driver.LiveMessage {
		t.Fatalf("expected LaunchPlan.Driver with LiveMessage=true, got %+v", plan.Driver)
	}
	cx := harness.HeadlessFor("codex")

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	outPath = filepath.Join(t.TempDir(), "child.stdout")
	outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer outFile.Close()

	var logBuf bytes.Buffer
	var writeMu, recMu sync.Mutex
	writeFrame := func(v any) {
		b, err := json.Marshal(v)
		if err != nil {
			t.Errorf("marshal fake peer frame: %v", err)
			return
		}
		b = append(b, '\n')
		writeMu.Lock()
		_, _ = outW.Write(b)
		writeMu.Unlock()
	}

	peerDone := make(chan struct{})
	go func() {
		defer close(peerDone)
		defer outW.Close()
		defer inR.Close()
		br := bufio.NewReaderSize(inR, 64<<10)
		var localRec []fakeRPCFrame
		peerFn(t, outPath, br, writeFrame, &localRec)
		recMu.Lock()
		recorded = localRec
		recMu.Unlock()
	}()

	driveErr = cx.DriveLaunch(ctx, harness.HeadlessDriveIO{
		Kind:           plan.Driver.Kind,
		Config:         plan.Driver.Config,
		Brief:          strings.NewReader(brief),
		ChildStdin:     inW,
		ChildStdout:    outR,
		StreamOut:      outFile,
		Log:            &logBuf,
		SettledPath:    settledPath,
		Messages:       messages,
		ChildPid:       childPid,
		ObserveProcs:   observeProcs,
		ObserveProcExe: observeProcExe,
	})
	_ = inW.Close()
	_ = outR.Close()
	<-peerDone
	recMu.Lock()
	defer recMu.Unlock()
	return outPath, logBuf.String(), slices.Clone(recorded), driveErr
}

func countStreamEventType(t *testing.T, outPath, wantType string) int {
	t.Helper()
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read %s: %v", outPath, err)
	}
	n := 0
	for _, line := range bytes.Split(raw, []byte("\n")) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		var ev struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(trimmed, &ev) == nil && ev.Type == wantType {
			n++
		}
	}
	return n
}

func TestCodexAppServerLiveMessagingSteerInterruptFallbackAndSettledGuard(t *testing.T) {
	cx := harness.HeadlessFor("codex")
	if !cx.Spec().Capabilities.LiveMessage.Supported() {
		t.Fatalf("codex LiveMessage capability = %+v, want Supported", cx.Spec().Capabilities.LiveMessage)
	}
	ctx := appServerProbeCtx(t)

	t.Run("gentle turn/steer into active turn", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turnStartedReady := make(chan struct{})
		ackDone := make(chan harness.DriveMessageAck, 1)

		var steerParams struct {
			ThreadID       string `json:"threadId"`
			ExpectedTurnID string `json:"expectedTurnId"`
			Input          []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"input"`
		}

		go func() {
			<-turnStartedReady
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000001", Text: "Use fixture B instead."},
				Reply:   reply,
			}
			ackDone <- <-reply
		}()

		outPath, _, _, driveErr := runFakeCodexLivePeer(t, context.Background(), plan, "Initial brief", "", msgCh,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": "tid-steer"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
						close(turnStartedReady)
					case "turn/steer":
						_ = json.Unmarshal(f.Params, &steerParams)
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turnId": "turn-1"}})
						writeFrame(map[string]any{
							"method": "thread/tokenUsage/updated",
							"params": map[string]any{
								"threadId": "tid-steer",
								"turnId":   "turn-1",
								"tokenUsage": map[string]any{
									"last":  map[string]any{"inputTokens": 4000, "cachedInputTokens": 3000, "outputTokens": 80, "totalTokens": 4080},
									"total": map[string]any{"inputTokens": 4000, "cachedInputTokens": 3000, "outputTokens": 80, "totalTokens": 4080},
								},
							},
						})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{"item": map[string]any{"id": "m1", "type": "agentMessage", "text": "Steered cleanly"}},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-steer", "turn": map[string]any{"id": "turn-1", "status": "completed"}},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})
		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackDone
		if !ack.OK || ack.Delivery != "steered" || ack.ID != "m-0000000000000001" {
			t.Fatalf("ack = %+v, want OK=true Delivery=steered", ack)
		}
		if steerParams.ThreadID != "tid-steer" || steerParams.ExpectedTurnID != "turn-1" ||
			len(steerParams.Input) != 1 || steerParams.Input[0].Type != "text" || steerParams.Input[0].Text != "Use fixture B instead." {
			t.Fatalf("turn/steer params = %+v", steerParams)
		}
		if got := countStreamEventType(t, outPath, "turn.completed"); got != 1 {
			t.Fatalf("turn.completed count = %d, want 1", got)
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndTurn || reading.Usage.InputTokens != 1000 || reading.Usage.CacheReadTokens != 3000 || reading.Usage.OutputTokens != 80 {
			t.Fatalf("ReadStream = %+v", reading)
		}
	})

	t.Run("expectedTurnId race falls back to turn/start without double-counting usage", func(t *testing.T) {
		for _, completedBeforeErr := range []bool{false, true} {
			name := "turn_completed_after_steer_error"
			if completedBeforeErr {
				name = "turn_completed_before_steer_error"
			}
			t.Run(name, func(t *testing.T) {
				plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
					Workspace: "/w",
					StateDir:  "/s",
					Model:     "gpt-6.3-astra",
				})
				if err != nil {
					t.Fatalf("BuildLaunch: %v", err)
				}
				msgCh := make(chan harness.DriveMessageDelivery, 1)
				turn1Ready := make(chan struct{})
				ackDone := make(chan harness.DriveMessageAck, 1)

				go func() {
					<-turn1Ready
					reply := make(chan harness.DriveMessageAck, 1)
					msgCh <- harness.DriveMessageDelivery{
						Message: harness.DriveMessage{ID: "m-0000000000000002", Text: "Now run phase 2."},
						Reply:   reply,
					}
					ackDone <- <-reply
				}()

				var turnStarts int
				var secondTurnText string
				outPath, _, _, driveErr := runFakeCodexLivePeer(t, context.Background(), plan, "Phase 1", "", msgCh,
					func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
						for {
							f, ok := readPeerFrame(r, rec)
							if !ok {
								return
							}
							switch f.Method {
							case "initialize":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							case "thread/start":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": "tid-race"}}})
							case "mcpServerStatus/list":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
							case "turn/start":
								turnStarts++
								if turnStarts == 1 {
									writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
									writeFrame(map[string]any{
										"method": "thread/tokenUsage/updated",
										"params": map[string]any{
											"threadId": "tid-race",
											"turnId":   "turn-1",
											"tokenUsage": map[string]any{
												"last":  map[string]any{"inputTokens": 5000, "cachedInputTokens": 4000, "outputTokens": 60, "totalTokens": 5060},
												"total": map[string]any{"inputTokens": 5000, "cachedInputTokens": 4000, "outputTokens": 60, "totalTokens": 5060},
											},
										},
									})
									close(turn1Ready)
								} else {
									var tp struct {
										Input []struct {
											Text string `json:"text"`
										} `json:"input"`
									}
									_ = json.Unmarshal(f.Params, &tp)
									if len(tp.Input) > 0 {
										secondTurnText = tp.Input[0].Text
									}
									writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
									// Cumulative thread totals across Turn 1 + Turn 2:
									writeFrame(map[string]any{
										"method": "thread/tokenUsage/updated",
										"params": map[string]any{
											"threadId": "tid-race",
											"turnId":   "turn-2",
											"tokenUsage": map[string]any{
												"last":  map[string]any{"inputTokens": 5500, "cachedInputTokens": 5000, "outputTokens": 40, "totalTokens": 5540},
												"total": map[string]any{"inputTokens": 10500, "cachedInputTokens": 9000, "outputTokens": 100, "totalTokens": 10600},
											},
										},
									})
									writeFrame(map[string]any{
										"method": "turn/completed",
										"params": map[string]any{"threadId": "tid-race", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
									})
								}
							case "turn/steer":
								if completedBeforeErr {
									writeFrame(map[string]any{
										"method": "turn/completed",
										"params": map[string]any{"threadId": "tid-race", "turn": map[string]any{"id": "turn-1", "status": "completed"}},
									})
								}
								writeFrame(map[string]any{
									"id":    f.ID,
									"error": map[string]any{"code": -32600, "message": "expectedTurnId turn-1 is no longer active"},
								})
								if !completedBeforeErr {
									writeFrame(map[string]any{
										"method": "turn/completed",
										"params": map[string]any{"threadId": "tid-race", "turn": map[string]any{"id": "turn-1", "status": "completed"}},
									})
								}
							case "thread/unsubscribe":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
								return
							}
						}
					})
				if driveErr != nil {
					t.Fatalf("DriveLaunch: %v", driveErr)
				}
				ack := <-ackDone
				if !ack.OK || ack.Delivery != "started_turn" {
					t.Fatalf("ack = %+v, want OK=true Delivery=started_turn", ack)
				}
				if turnStarts != 2 || secondTurnText != "Now run phase 2." {
					t.Fatalf("turnStarts=%d secondTurnText=%q, want 2 and 'Now run phase 2.'", turnStarts, secondTurnText)
				}
				if got := countStreamEventType(t, outPath, "turn.completed"); got != 1 {
					t.Fatalf("turn.completed count = %d, want 1 (no intermediate turn.completed)", got)
				}
				reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
				// Exact cumulative thread total: uncached input = 10500 - 9000 = 1500, cached = 9000, output = 100.
				if reading.Usage.InputTokens != 1500 || reading.Usage.CacheReadTokens != 9000 || reading.Usage.OutputTokens != 100 {
					t.Fatalf("ReadStream usage double-counted or wrong: %+v", reading.Usage)
				}
			})
		}
	})

	t.Run("--interrupt cancels Turn 1 cleanly without turn.failed flash and starts Turn 2 with exact usage", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		msgCh := make(chan harness.DriveMessageDelivery, 1)
		toolRunning := make(chan struct{})
		turn2Entered := make(chan struct{})
		releaseTurn2 := make(chan struct{})
		ackDone := make(chan harness.DriveMessageAck, 1)

		var sawTurnInterrupt atomic.Bool
		var sawExperimentalInit atomic.Bool
		var sawCmdTerminate atomic.Bool
		var streamPathHolder atomic.Value
		var activityDuringTurn2 harness.TurnActivity
		var tailDuringTurn2 harness.HeadlessReading

		go func() {
			<-toolRunning
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{
					ID:        "m-0000000000000003",
					Text:      "Abort infinite suite and run unit test only.",
					Interrupt: true,
				},
				Reply: reply,
			}
			ack := <-reply
			<-turn2Entered
			sp := streamPathHolder.Load().(string)
			activityDuringTurn2 = cx.ReadActivity(sp)
			tailDuringTurn2 = cx.ReadTail(sp)
			ackDone <- ack
			close(releaseTurn2)
		}()

		outPath, _, _, driveErr := runFakeCodexLivePeer(t, context.Background(), plan, "Run full suite", "", msgCh,
			func(t *testing.T, streamPath string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				streamPathHolder.Store(streamPath)
				turnStarts := 0
				cmdHangTerminated := false
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						var initReq struct {
							Capabilities struct {
								ExperimentalAPI bool `json:"experimentalApi"`
							} `json:"capabilities"`
						}
						if json.Unmarshal(f.Params, &initReq) == nil && initReq.Capabilities.ExperimentalAPI {
							sawExperimentalInit.Store(true)
						}
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": "tid-int"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						turnStarts++
						if turnStarts == 1 {
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
							// Open tool in Turn 1 (never completed before turn/interrupt!):
							writeFrame(map[string]any{
								"method": "item/started",
								"params": map[string]any{
									"threadId": "tid-int",
									"turnId":   "turn-1",
									"item":     map[string]any{"id": "cmd-hang", "type": "commandExecution", "processId": "proc-hang", "command": "pytest --forever", "status": "inProgress"},
								},
							})
							writeFrame(map[string]any{
								"method": "thread/tokenUsage/updated",
								"params": map[string]any{
									"threadId": "tid-int",
									"turnId":   "turn-1",
									"tokenUsage": map[string]any{
										"last":  map[string]any{"inputTokens": 5000, "cachedInputTokens": 4000, "outputTokens": 40, "totalTokens": 5040},
										"total": map[string]any{"inputTokens": 5000, "cachedInputTokens": 4000, "outputTokens": 40, "totalTokens": 5040},
									},
								},
							})
							close(toolRunning)
						} else {
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
							close(turn2Entered)
							<-releaseTurn2
							writeFrame(map[string]any{
								"method": "thread/tokenUsage/updated",
								"params": map[string]any{
									"threadId": "tid-int",
									"turnId":   "turn-2",
									"tokenUsage": map[string]any{
										"last":  map[string]any{"inputTokens": 4000, "cachedInputTokens": 3500, "outputTokens": 70, "totalTokens": 4070},
										"total": map[string]any{"inputTokens": 9000, "cachedInputTokens": 7500, "outputTokens": 110, "totalTokens": 9110},
									},
								},
							})
							writeFrame(map[string]any{
								"method": "item/completed",
								"params": map[string]any{"threadId": "tid-int", "turnId": "turn-2", "item": map[string]any{"id": "m2", "type": "agentMessage", "text": "Unit test green"}},
							})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-int", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
							})
						}
					case "turn/interrupt":
						sawTurnInterrupt.Store(true)
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						writeFrame(map[string]any{
							"method": "error",
							"params": map[string]any{
								"threadId":  "tid-int",
								"turnId":    "turn-1",
								"willRetry": false,
								"error":     map[string]any{"message": "turn interrupted"},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-int", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
						})
					case "thread/backgroundTerminals/list":
						var data []any
						if !cmdHangTerminated {
							data = []any{
								map[string]any{
									"itemId":    "cmd-hang",
									"processId": "proc-hang",
									"command":   "pytest --forever",
									"osPid":     4242,
								},
							}
						}
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": data}})
					case "thread/backgroundTerminals/terminate":
						var tp struct {
							ThreadID  string `json:"threadId"`
							ProcessID string `json:"processId"`
						}
						_ = json.Unmarshal(f.Params, &tp)
						if tp.ThreadID == "tid-int" && tp.ProcessID == "proc-hang" {
							cmdHangTerminated = true
							sawCmdTerminate.Store(true)
						}
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackDone
		if !ack.OK || ack.Delivery != "interrupted_and_sent" || ack.ID != "m-0000000000000003" {
			t.Fatalf("ack = %+v, want OK=true Delivery=interrupted_and_sent", ack)
		}
		if !sawExperimentalInit.Load() {
			t.Fatal("expected initialize capabilities.experimentalApi=true")
		}
		if !sawTurnInterrupt.Load() || !sawCmdTerminate.Load() {
			t.Fatalf("expected turn/interrupt (%v) and thread/backgroundTerminals/terminate (%v) before Turn 2", sawTurnInterrupt.Load(), sawCmdTerminate.Load())
		}
		// While Turn 2 was live (after Turn 1's open tool was interrupted), turn.started
		// must have cleared openTools -> ActivityModelTurn and cleared End -> HeadlessEndNone.
		if activityDuringTurn2 != harness.ActivityModelTurn {
			t.Fatalf("ReadActivity during Turn 2 = %v, want ActivityModelTurn (open tool cleared)", activityDuringTurn2)
		}
		if tailDuringTurn2.End != harness.HeadlessEndNone {
			t.Fatalf("ReadTail during Turn 2 End = %q (%q), want HeadlessEndNone", tailDuringTurn2.End, tailDuringTurn2.Detail)
		}
		if got := countStreamEventType(t, outPath, "turn.failed"); got != 0 {
			t.Fatalf("turn.failed count = %d, want 0", got)
		}
		if got := countStreamEventType(t, outPath, "error"); got != 0 {
			t.Fatalf("error event count = %d, want 0", got)
		}
		if got := countStreamEventType(t, outPath, "turn.started"); got != 2 {
			t.Fatalf("turn.started count = %d, want 2", got)
		}
		if got := countStreamEventType(t, outPath, "turn.completed"); got != 1 {
			t.Fatalf("turn.completed count = %d, want 1", got)
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndTurn || reading.LastMessage != "Unit test green" {
			t.Fatalf("ReadStream = %+v", reading)
		}
		// Exact thread-cumulative usage: uncached input = 9000 - 7500 = 1500, cached = 7500, output = 110.
		if reading.Usage.InputTokens != 1500 || reading.Usage.CacheReadTokens != 7500 || reading.Usage.OutputTokens != 110 {
			t.Fatalf("ReadStream usage double-counted or wrong: %+v", reading.Usage)
		}
	})

	t.Run("settled marker guard rejects racing live message with Code ended", func(t *testing.T) {
		settled := filepath.Join(t.TempDir(), "unit.status.settled")
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace:   "/w",
			StateDir:    "/s",
			Model:       "gpt-6.3-astra",
			SettledPath: settled,
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turnReady := make(chan struct{})
		ackDone := make(chan harness.DriveMessageAck, 1)
		msgHandled := make(chan struct{})

		go func() {
			defer close(msgHandled)
			<-turnReady
			if err := os.WriteFile(settled, []byte("settled\n"), 0o600); err != nil {
				t.Errorf("write settled: %v", err)
				return
			}
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000004", Text: "Too late"},
				Reply:   reply,
			}
			ackDone <- <-reply
		}()

		var sawSteer atomic.Bool
		var turnStarts atomic.Int32
		_, _, _, driveErr := runFakeCodexLivePeer(t, context.Background(), plan, "Do work", settled, msgCh,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": "tid-settled"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						turnStarts.Add(1)
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
						close(turnReady)
					case "turn/steer":
						sawSteer.Store(true)
					case "turn/interrupt":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						// Hold turn/completed until the racing live message is processed
						// so the early-settle ticker cannot exit driveCodexAppServer first.
						<-msgHandled
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-settled", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})
		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackDone
		if ack.OK || ack.Code != "ended" || ack.ID != "m-0000000000000004" {
			t.Fatalf("ack = %+v, want OK=false Code=ended", ack)
		}
		if sawSteer.Load() || turnStarts.Load() != 1 {
			t.Fatalf("settled worker must not steer or start Turn 2: sawSteer=%v turnStarts=%d", sawSteer.Load(), turnStarts.Load())
		}
	})
}

func TestCodexAppServerLiveInterruptDrainOrderingAndReparentedGrandchild(t *testing.T) {
	restore := harness.SetCodexInterruptDrainTimingForTest(2*time.Second, 5*time.Millisecond)
	defer restore()

	cx := harness.HeadlessFor("codex")
	ctx := appServerProbeCtx(t)

	for _, yielded := range []bool{false, true} {
		name := "active_inProgress_command_and_reparented_grandchild"
		if yielded {
			name = "yielded_exec_command_with_terminalInteraction_and_reparented_grandchild"
		}
		t.Run(name, func(t *testing.T) {
			plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
				Workspace: "/w",
				StateDir:  "/s",
				Model:     "gpt-6.3-astra",
			})
			if err != nil {
				t.Fatal(err)
			}

			const (
				workerPid      = 1000
				cmdLeaderPid   = 2000
				cmdGrandkidPid = 2001
			)

			var mu sync.Mutex
			procs := []harness.SupervisedProc{
				{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 10},
			}
			var timeline []string
			recordStep := func(step string) {
				timeline = append(timeline, step)
			}
			listEmpty := false
			osPollsAfterListEmpty := 0

			observeProcs := func() ([]harness.SupervisedProc, bool) {
				mu.Lock()
				defer mu.Unlock()
				if listEmpty {
					osPollsAfterListEmpty++
					if osPollsAfterListEmpty < 3 {
						recordStep("os:reparented-grandchild-alive")
					} else if len(procs) > 1 {
						procs = procs[:1] // grandchild finally exited!
						recordStep("os:drained")
					}
				}
				return slices.Clone(procs), true
			}

			msgCh := make(chan harness.DriveMessageDelivery, 1)
			cmdReady := make(chan struct{})
			ackDone := make(chan harness.DriveMessageAck, 1)
			go func() {
				<-cmdReady
				reply := make(chan harness.DriveMessageAck, 1)
				msgCh <- harness.DriveMessageDelivery{
					Message: harness.DriveMessage{
						ID:        "m-0000000000000101",
						Text:      "Start Turn 2 only after OS drain.",
						Interrupt: true,
					},
					Reply: reply,
				}
				ackDone <- <-reply
			}()

			outPath, _, _, driveErr := runFakeCodexLivePeerWithProcs(
				t, context.Background(), plan, "Turn 1", "", msgCh, workerPid, observeProcs,
				func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
					turnStarts := 0
					terminated := false
					postTermLists := 0
					for {
						f, ok := readPeerFrame(r, rec)
						if !ok {
							return
						}
						switch f.Method {
						case "initialize":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						case "thread/start":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-order"}}})
						case "mcpServerStatus/list":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
						case "turn/start":
							turnStarts++
							if turnStarts == 1 {
								mu.Lock()
								procs = []harness.SupervisedProc{
									{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 10},
									{Pid: cmdLeaderPid, Ppid: workerPid, Pgrp: cmdLeaderPid, Start: 20},
									{Pid: cmdGrandkidPid, Ppid: cmdLeaderPid, Pgrp: cmdLeaderPid, Start: 21},
								}
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
								if !yielded {
									writeFrame(map[string]any{
										"method": "item/started",
										"params": map[string]any{
											"threadId": "tid-order",
											"turnId":   "turn-1",
											"item": map[string]any{
												"id":        "cmd-1",
												"type":      "commandExecution",
												"processId": "proc-1",
												"command":   "sleep 999",
												"status":    "inProgress",
											},
										},
									})
								} else {
									writeFrame(map[string]any{
										"method": "item/started",
										"params": map[string]any{
											"threadId": "tid-order",
											"turnId":   "turn-1",
											"item": map[string]any{
												"id":      "cmd-1",
												"type":    "commandExecution",
												"command": "sleep 999",
												"status":  "inProgress",
											},
										},
									})
									writeFrame(map[string]any{
										"method": "item/completed",
										"params": map[string]any{
											"threadId": "tid-order",
											"turnId":   "turn-1",
											"item": map[string]any{
												"id":       "cmd-1",
												"type":     "commandExecution",
												"command":  "sleep 999",
												"status":   "completed",
												"exitCode": nil,
											},
										},
									})
									writeFrame(map[string]any{
										"method": "item/commandExecution/terminalInteraction",
										"params": map[string]any{
											"threadId":  "tid-order",
											"turnId":    "turn-1",
											"itemId":    "cmd-1",
											"processId": "proc-1",
											"stdin":     "",
										},
									})
								}
								close(cmdReady)
							} else {
								mu.Lock()
								recordStep("rpc:turn/start:2")
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-order", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
								})
							}
						case "turn/interrupt":
							mu.Lock()
							recordStep("rpc:turn/interrupt")
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-order", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
							})
							mu.Lock()
							recordStep("event:turn/completed:1")
							mu.Unlock()
						case "thread/backgroundTerminals/list":
							mu.Lock()
							var data []any
							if !terminated {
								recordStep("rpc:list:before-terminate")
								data = []any{map[string]any{"itemId": "cmd-1", "processId": "proc-1", "command": "sleep 999", "osPid": cmdLeaderPid}}
							} else {
								postTermLists++
								if postTermLists == 1 {
									recordStep("rpc:list:still-terminating")
									data = []any{map[string]any{"itemId": "cmd-1", "processId": "proc-1", "command": "sleep 999", "osPid": cmdLeaderPid}}
								} else {
									recordStep("rpc:list:empty")
									listEmpty = true
									// Leader exited, leaving reparented grandchild in Pgrp == cmdLeaderPid!
									procs = []harness.SupervisedProc{
										{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 10},
										{Pid: cmdGrandkidPid, Ppid: 1, Pgrp: cmdLeaderPid, Start: 21},
									}
								}
							}
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": data}})
						case "thread/backgroundTerminals/terminate":
							var tp struct {
								ProcessID string `json:"processId"`
							}
							_ = json.Unmarshal(f.Params, &tp)
							mu.Lock()
							terminated = true
							recordStep("rpc:terminate:" + tp.ProcessID)
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
						case "thread/unsubscribe":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							return
						}
					}
				})

			if driveErr != nil {
				t.Fatalf("DriveLaunch: %v", driveErr)
			}
			ack := <-ackDone
			if !ack.OK || ack.Delivery != "interrupted_and_sent" {
				t.Fatalf("ack = %+v, want OK=true Delivery=interrupted_and_sent", ack)
			}
			if got := countStreamEventType(t, outPath, "turn.completed"); got != 1 {
				t.Fatalf("turn.completed count = %d, want 1", got)
			}

			wantOrder := []string{
				"rpc:turn/interrupt",
				"event:turn/completed:1",
				"rpc:list:before-terminate",
				"rpc:terminate:proc-1",
				"rpc:list:still-terminating",
				"rpc:list:empty",
				"os:reparented-grandchild-alive",
				"os:drained",
				"rpc:turn/start:2",
			}
			mu.Lock()
			gotTimeline := slices.Clone(timeline)
			mu.Unlock()
			lastIdx := -1
			for _, step := range wantOrder {
				idx := slices.Index(gotTimeline, step)
				if idx < 0 || idx <= lastIdx {
					t.Fatalf("timeline %v did not follow strict causal order %v (failed at %q)", gotTimeline, wantOrder, step)
				}
				lastIdx = idx
			}
		})
	}
}

func TestCodexAppServerLiveInterruptPreservesMCPAndEarlierBackgroundTerminals(t *testing.T) {
	restore := harness.SetCodexInterruptDrainTimingForTest(2*time.Second, 5*time.Millisecond)
	defer restore()

	cx := harness.HeadlessFor("codex")
	ctx := appServerProbeCtx(t)
	plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
		Workspace: "/w",
		StateDir:  "/s",
		Model:     "gpt-6.3-astra",
	})
	if err != nil {
		t.Fatal(err)
	}

	const (
		workerPid    = 1000
		mcpRootPid   = 1100
		mcpHelperPid = 1101
		t1BgPid      = 2100
		t1BgChildPid = 2101
		t1FgPid      = 2200
		t2FgPid      = 2300
	)

	var mu sync.Mutex
	// MCP server subtree is already running before Turn 1 starts (captured in serviceRoots).
	alive := map[int]harness.SupervisedProc{
		workerPid:    {Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 10},
		mcpRootPid:   {Pid: mcpRootPid, Ppid: workerPid, Pgrp: workerPid, Start: 11},
		mcpHelperPid: {Pid: mcpHelperPid, Ppid: mcpRootPid, Pgrp: workerPid, Start: 12},
	}
	var terminatedIDs []string
	observeProcs := func() ([]harness.SupervisedProc, bool) {
		mu.Lock()
		defer mu.Unlock()
		out := make([]harness.SupervisedProc, 0, len(alive))
		for _, p := range alive {
			out = append(out, p)
		}
		return out, true
	}

	msgCh := make(chan harness.DriveMessageDelivery, 1)
	turn1Ready := make(chan struct{})
	turn2Ready := make(chan struct{})
	turn3Ready := make(chan struct{})
	driverErrCh := make(chan error, 1)

	sendInterrupt := func(id, text string) harness.DriveMessageAck {
		t.Helper()
		reply := make(chan harness.DriveMessageAck, 1)
		msgCh <- harness.DriveMessageDelivery{
			Message: harness.DriveMessage{ID: id, Text: text, Interrupt: true},
			Reply:   reply,
		}
		return <-reply
	}

	go func() {
		_, _, _, derr := runFakeCodexLivePeerWithProcs(
			t, context.Background(), plan, "Turn 1", "", msgCh, workerPid, observeProcs,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				turnNum := 0
				t1BgTerm := false
				t1FgTerm := false
				t2FgTerm := false
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-preserve"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{
							"id": f.ID,
							"result": map[string]any{
								"data": []any{map[string]any{"name": "stdio_srv", "runtimeStatus": "connected", "tools": map[string]any{"ping": map[string]any{}}}},
							},
						})
					case "turn/start":
						turnNum++
						switch turnNum {
						case 1:
							mu.Lock()
							alive[t1BgPid] = harness.SupervisedProc{Pid: t1BgPid, Ppid: workerPid, Pgrp: t1BgPid, Start: 21}
							alive[t1BgChildPid] = harness.SupervisedProc{Pid: t1BgChildPid, Ppid: t1BgPid, Pgrp: t1BgPid, Start: 22}
							alive[t1FgPid] = harness.SupervisedProc{Pid: t1FgPid, Ppid: workerPid, Pgrp: t1FgPid, Start: 23}
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
							// Earlier Turn-1 command yields into background:
							writeFrame(map[string]any{
								"method": "item/started",
								"params": map[string]any{
									"threadId": "tid-preserve",
									"turnId":   "turn-1",
									"item":     map[string]any{"id": "cmd-t1-bg", "type": "commandExecution", "processId": "proc-t1-bg", "command": "dev-server", "status": "inProgress"},
								},
							})
							writeFrame(map[string]any{
								"method": "item/completed",
								"params": map[string]any{
									"threadId": "tid-preserve",
									"turnId":   "turn-1",
									"item":     map[string]any{"id": "cmd-t1-bg", "type": "commandExecution", "processId": "proc-t1-bg", "command": "dev-server", "status": "completed", "exitCode": nil},
								},
							})
							// Second Turn-1 foreground command hangs inProgress:
							writeFrame(map[string]any{
								"method": "item/started",
								"params": map[string]any{
									"threadId": "tid-preserve",
									"turnId":   "turn-1",
									"item":     map[string]any{"id": "cmd-t1-fg", "type": "commandExecution", "processId": "proc-t1-fg", "command": "hang-1", "status": "inProgress"},
								},
							})
							close(turn1Ready)
						case 2:
							// Turn 2 starts its own foreground command while Turn-1 background server stays alive:
							mu.Lock()
							alive[t2FgPid] = harness.SupervisedProc{Pid: t2FgPid, Ppid: workerPid, Pgrp: t2FgPid, Start: 31}
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
							writeFrame(map[string]any{
								"method": "item/started",
								"params": map[string]any{
									"threadId": "tid-preserve",
									"turnId":   "turn-2",
									"item":     map[string]any{"id": "cmd-t2-fg", "type": "commandExecution", "processId": "proc-t2-fg", "command": "hang-2", "status": "inProgress"},
								},
							})
							close(turn2Ready)
						case 3:
							// Turn 3 actively interacts with Turn-1's background terminal via write_stdin:
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-3"}}})
							writeFrame(map[string]any{
								"method": "item/commandExecution/terminalInteraction",
								"params": map[string]any{
									"threadId":  "tid-preserve",
									"turnId":    "turn-3",
									"itemId":    "cmd-t1-bg",
									"processId": "proc-t1-bg",
									"stdin":     "stop\n",
								},
							})
							close(turn3Ready)
						case 4:
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-4"}}})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-preserve", "turn": map[string]any{"id": "turn-4", "status": "completed"}},
							})
						}
					case "turn/interrupt":
						var p struct {
							TurnID string `json:"turnId"`
						}
						_ = json.Unmarshal(f.Params, &p)
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-preserve", "turn": map[string]any{"id": p.TurnID, "status": "interrupted"}},
						})
					case "thread/backgroundTerminals/list":
						var data []any
						if !t1BgTerm {
							data = append(data, map[string]any{"itemId": "cmd-t1-bg", "processId": "proc-t1-bg", "command": "dev-server", "osPid": t1BgPid})
						}
						if turnNum == 1 && !t1FgTerm {
							data = append(data, map[string]any{"itemId": "cmd-t1-fg", "processId": "proc-t1-fg", "command": "hang-1", "osPid": t1FgPid})
						}
						if turnNum == 2 && !t2FgTerm {
							data = append(data, map[string]any{"itemId": "cmd-t2-fg", "processId": "proc-t2-fg", "command": "hang-2", "osPid": t2FgPid})
						}
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": data}})
					case "thread/backgroundTerminals/terminate":
						var tp struct {
							ProcessID string `json:"processId"`
						}
						_ = json.Unmarshal(f.Params, &tp)
						mu.Lock()
						terminatedIDs = append(terminatedIDs, tp.ProcessID)
						switch tp.ProcessID {
						case "proc-t1-fg":
							t1FgTerm = true
							delete(alive, t1FgPid)
						case "proc-t2-fg":
							t2FgTerm = true
							delete(alive, t2FgPid)
						case "proc-t1-bg":
							t1BgTerm = true
							delete(alive, t1BgPid)
							delete(alive, t1BgChildPid)
						}
						mu.Unlock()
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})
		driverErrCh <- derr
	}()

	<-turn1Ready
	ack1 := sendInterrupt("m-0000000000000201", "Interrupt Turn 1 foreground only")
	if !ack1.OK || ack1.Delivery != "interrupted_and_sent" {
		t.Fatalf("Interrupt 1 ack = %+v", ack1)
	}
	mu.Lock()
	if !slices.Equal(terminatedIDs, []string{"proc-t1-fg"}) {
		mu.Unlock()
		t.Fatalf("after Turn 1 interrupt, terminatedIDs = %v, want [proc-t1-fg] (earlier yielded Turn-1 bg preserved)", terminatedIDs)
	}
	if _, bgAlive := alive[t1BgPid]; !bgAlive {
		mu.Unlock()
		t.Fatal("Turn-1 yielded background terminal was killed during Turn-1 foreground interrupt")
	}
	mu.Unlock()

	<-turn2Ready
	ack2 := sendInterrupt("m-0000000000000202", "Interrupt Turn 2 foreground while preserving Turn 1 bg")
	if !ack2.OK || ack2.Delivery != "interrupted_and_sent" {
		t.Fatalf("Interrupt 2 ack = %+v", ack2)
	}
	mu.Lock()
	if !slices.Equal(terminatedIDs, []string{"proc-t1-fg", "proc-t2-fg"}) {
		mu.Unlock()
		t.Fatalf("after Turn 2 interrupt, terminatedIDs = %v, want [proc-t1-fg proc-t2-fg]", terminatedIDs)
	}
	if _, bgAlive := alive[t1BgPid]; !bgAlive {
		mu.Unlock()
		t.Fatal("Turn-1 background terminal was killed during Turn-2 interrupt")
	}
	mu.Unlock()

	<-turn3Ready
	ack3 := sendInterrupt("m-0000000000000203", "Interrupt Turn 3 write_stdin interaction with Turn-1 bg")
	if !ack3.OK || ack3.Delivery != "interrupted_and_sent" {
		t.Fatalf("Interrupt 3 ack = %+v", ack3)
	}
	if derr := <-driverErrCh; derr != nil {
		t.Fatalf("DriveLaunch: %v", derr)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(terminatedIDs, []string{"proc-t1-fg", "proc-t2-fg", "proc-t1-bg"}) {
		t.Fatalf("final terminatedIDs = %v, want [proc-t1-fg proc-t2-fg proc-t1-bg]", terminatedIDs)
	}
	if _, mcpAlive := alive[mcpRootPid]; !mcpAlive {
		t.Fatal("stdio MCP server root must remain untouched")
	}
	if _, mcpHelperAlive := alive[mcpHelperPid]; !mcpHelperAlive {
		t.Fatal("stdio MCP server child must remain untouched")
	}
}

func TestCodexAppServerLiveInterruptUndrainedRefusalAndGentleSteerGuard(t *testing.T) {
	restore := harness.SetCodexInterruptDrainTimingForTest(60*time.Millisecond, 10*time.Millisecond)
	defer restore()

	cx := harness.HeadlessFor("codex")
	ctx := appServerProbeCtx(t)

	t.Run("undrained_os_process_refuses_interrupt_and_gentle_steer_then_recovers_once_exited", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}

		const (
			workerPid = 1000
			stuckPid  = 3000
		)
		var mu sync.Mutex
		stuckAlive := false
		observeProcs := func() ([]harness.SupervisedProc, bool) {
			mu.Lock()
			defer mu.Unlock()
			out := []harness.SupervisedProc{{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 10}}
			if stuckAlive {
				out = append(out, harness.SupervisedProc{Pid: stuckPid, Ppid: workerPid, Pgrp: stuckPid, Start: 30})
			}
			return out, true
		}

		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turn1Ready := make(chan struct{})
		var turnStarts atomic.Int32
		var sawSteerRPC atomic.Bool
		var outPathHolder atomic.Value
		driverDone := make(chan error, 1)
		var finalOutPath string

		go func() {
			op, _, _, derr := runFakeCodexLivePeerWithProcs(
				t, context.Background(), plan, "Turn 1", "", msgCh, workerPid, observeProcs,
				func(t *testing.T, streamPath string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
					outPathHolder.Store(streamPath)
					terminated := false
					for {
						f, ok := readPeerFrame(r, rec)
						if !ok {
							return
						}
						switch f.Method {
						case "initialize":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						case "thread/start":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-undrained"}}})
						case "mcpServerStatus/list":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
						case "turn/start":
							n := turnStarts.Add(1)
							if n == 1 {
								mu.Lock()
								stuckAlive = true
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
								writeFrame(map[string]any{
									"method": "item/started",
									"params": map[string]any{
										"threadId": "tid-undrained",
										"turnId":   "turn-1",
										"item":     map[string]any{"id": "cmd-stuck", "type": "commandExecution", "processId": "proc-stuck", "command": "unkillable", "status": "inProgress"},
									},
								})
								close(turn1Ready)
							} else {
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-undrained", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
								})
							}
						case "turn/steer":
							sawSteerRPC.Store(true)
						case "turn/interrupt":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-undrained", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
							})
						case "thread/backgroundTerminals/list":
							var data []any
							if !terminated {
								data = []any{map[string]any{"itemId": "cmd-stuck", "processId": "proc-stuck", "command": "unkillable", "osPid": stuckPid}}
							}
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": data}})
						case "thread/backgroundTerminals/terminate":
							terminated = true
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
						case "thread/unsubscribe":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							return
						}
					}
				})
			finalOutPath = op
			driverDone <- derr
		}()

		<-turn1Ready
		sp := outPathHolder.Load().(string)

		// 1. --interrupt times out on OS drain -> Code=="undrained", zero Turn-2 turn/start, zero turn.completed!
		reply1 := make(chan harness.DriveMessageAck, 1)
		msgCh <- harness.DriveMessageDelivery{
			Message: harness.DriveMessage{ID: "m-0000000000000301", Text: "Stop stuck cmd", Interrupt: true},
			Reply:   reply1,
		}
		ack1 := <-reply1
		if ack1.OK || ack1.Code != "undrained" {
			t.Fatalf("ack1 = %+v, want OK=false Code=undrained", ack1)
		}
		if turnStarts.Load() != 1 {
			t.Fatalf("turnStarts after undrained interrupt = %d, want 1", turnStarts.Load())
		}
		if got := countStreamEventType(t, sp, "turn.completed"); got != 0 {
			t.Fatalf("turn.completed emitted while undrained = %d, want 0", got)
		}

		// 2. Follow-up gentle steer while OS process is still alive ALSO refuses with Code=="undrained"!
		reply2 := make(chan harness.DriveMessageAck, 1)
		msgCh <- harness.DriveMessageDelivery{
			Message: harness.DriveMessage{ID: "m-0000000000000302", Text: "Gentle steer must not bypass undrained proc", Interrupt: false},
			Reply:   reply2,
		}
		ack2 := <-reply2
		if ack2.OK || ack2.Code != "undrained" {
			t.Fatalf("ack2 (gentle steer while undrained) = %+v, want OK=false Code=undrained", ack2)
		}
		if sawSteerRPC.Load() || turnStarts.Load() != 1 {
			t.Fatalf("gentle steer bypassed undrained guard: sawSteer=%v turnStarts=%d", sawSteerRPC.Load(), turnStarts.Load())
		}
		if got := countStreamEventType(t, sp, "turn.completed"); got != 0 {
			t.Fatalf("turn.completed emitted while still undrained = %d, want 0", got)
		}

		// 3. Once the OS process finally exits, a gentle steer succeeds with started_turn!
		mu.Lock()
		stuckAlive = false
		mu.Unlock()
		reply3 := make(chan harness.DriveMessageAck, 1)
		msgCh <- harness.DriveMessageDelivery{
			Message: harness.DriveMessage{ID: "m-0000000000000303", Text: "Proceed now that proc exited", Interrupt: false},
			Reply:   reply3,
		}
		ack3 := <-reply3
		if !ack3.OK || ack3.Delivery != "started_turn" {
			t.Fatalf("ack3 (after OS drain) = %+v, want OK=true Delivery=started_turn", ack3)
		}
		if derr := <-driverDone; derr != nil {
			t.Fatalf("DriveLaunch: %v", derr)
		}
		if turnStarts.Load() != 2 {
			t.Fatalf("turnStarts = %d, want 2", turnStarts.Load())
		}
		if got := countStreamEventType(t, finalOutPath, "turn.completed"); got != 1 {
			t.Fatalf("final turn.completed count = %d, want 1", got)
		}
	})

	t.Run("terminal_stuck_in_backgroundTerminals_list_returns_undrained_and_never_fakes_turn_completed", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}
		dCtx, cancel := context.WithCancel(context.Background())
		defer cancel()

		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turn1Ready := make(chan struct{})
		ackDone := make(chan harness.DriveMessageAck, 1)
		var turnStarts atomic.Int32

		go func() {
			<-turn1Ready
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000304", Text: "Interrupt", Interrupt: true},
				Reply:   reply,
			}
			ack := <-reply
			ackDone <- ack
			cancel()
		}()

		outPath, _, _, driveErr := runFakeCodexLivePeer(t, dCtx, plan, "Turn 1", "", msgCh,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-list-stuck"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						turnStarts.Add(1)
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
						writeFrame(map[string]any{
							"method": "item/started",
							"params": map[string]any{
								"threadId": "tid-list-stuck",
								"turnId":   "turn-1",
								"item":     map[string]any{"id": "cmd-list-stuck", "type": "commandExecution", "processId": "proc-list-stuck", "command": "hang", "status": "inProgress"},
							},
						})
						close(turn1Ready)
					case "turn/interrupt":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-list-stuck", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
						})
					case "thread/backgroundTerminals/list":
						// Keep returning the terminal even after terminate!
						writeFrame(map[string]any{
							"id": f.ID,
							"result": map[string]any{
								"data": []any{map[string]any{"itemId": "cmd-list-stuck", "processId": "proc-list-stuck", "command": "hang", "osPid": 4444}},
							},
						})
					case "thread/backgroundTerminals/terminate":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
					}
				}
			})

		ack := <-ackDone
		if ack.OK || ack.Code != "undrained" {
			t.Fatalf("ack = %+v, want OK=false Code=undrained", ack)
		}
		if !errors.Is(driveErr, context.Canceled) {
			t.Fatalf("driveErr = %v, want context.Canceled", driveErr)
		}
		if turnStarts.Load() != 1 {
			t.Fatalf("turnStarts = %d, want 1", turnStarts.Load())
		}
		if got := countStreamEventType(t, outPath, "turn.completed"); got != 0 {
			t.Fatalf("turn.completed count = %d, want 0", got)
		}
	})
}

func TestCodexAppServerLiveInterruptUnsupportedFallbackAndRPCErrors(t *testing.T) {
	restore := harness.SetCodexInterruptDrainTimingForTest(200*time.Millisecond, 5*time.Millisecond)
	defer restore()

	cx := harness.HeadlessFor("codex")
	ctx := appServerProbeCtx(t)

	t.Run("server_without_experimental_methods_allows_idle_interrupt_and_refuses_active_command", func(t *testing.T) {
		cases := []struct {
			name             string
			rejectInitExpAPI bool
			rpcErrCode       int
		}{
			{name: "rejects_experimentalApi_on_initialize", rejectInitExpAPI: true, rpcErrCode: -32601},
			{name: "method_not_found_-32601_on_list_and_clean", rejectInitExpAPI: false, rpcErrCode: -32601},
			{name: "invalid_request_-32600_on_list_and_clean", rejectInitExpAPI: false, rpcErrCode: -32600},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
					Workspace: "/w",
					StateDir:  "/s",
					Model:     "gpt-6.3-astra",
				})
				if err != nil {
					t.Fatal(err)
				}
				dCtx, cancel := context.WithCancel(context.Background())
				defer cancel()

				msgCh := make(chan harness.DriveMessageDelivery, 1)
				turn1Ready := make(chan struct{})
				turn2Ready := make(chan struct{})
				var turnStarts atomic.Int32
				var ack1, ack2 harness.DriveMessageAck
				acksDone := make(chan struct{})

				go func() {
					defer close(acksDone)
					<-turn1Ready
					// Turn 1 has NO active command -> --interrupt must still succeed!
					r1 := make(chan harness.DriveMessageAck, 1)
					msgCh <- harness.DriveMessageDelivery{
						Message: harness.DriveMessage{ID: "m-0000000000000401", Text: "Idle interrupt into Turn 2", Interrupt: true},
						Reply:   r1,
					}
					ack1 = <-r1

					<-turn2Ready
					// Turn 2 has an active command -> --interrupt must return Code=="unsupported"!
					r2 := make(chan harness.DriveMessageAck, 1)
					msgCh <- harness.DriveMessageDelivery{
						Message: harness.DriveMessage{ID: "m-0000000000000402", Text: "Active command interrupt", Interrupt: true},
						Reply:   r2,
					}
					ack2 = <-r2
					cancel()
				}()

				outPath, _, _, _ := runFakeCodexLivePeer(t, dCtx, plan, "Turn 1", "", msgCh,
					func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
						initCalls := 0
						for {
							f, ok := readPeerFrame(r, rec)
							if !ok {
								return
							}
							switch f.Method {
							case "initialize":
								initCalls++
								if tc.rejectInitExpAPI && initCalls == 1 {
									writeFrame(map[string]any{
										"id":    f.ID,
										"error": map[string]any{"code": -32602, "message": "unknown field experimentalApi"},
									})
									continue
								}
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							case "thread/start":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-legacy"}}})
							case "mcpServerStatus/list":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
							case "turn/start":
								n := turnStarts.Add(1)
								if n == 1 {
									writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
									close(turn1Ready)
								} else if n == 2 {
									writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
									writeFrame(map[string]any{
										"method": "item/started",
										"params": map[string]any{
											"threadId": "tid-legacy",
											"turnId":   "turn-2",
											"item":     map[string]any{"id": "cmd-active", "type": "commandExecution", "command": "sleep 60", "status": "inProgress"},
										},
									})
									close(turn2Ready)
								}
							case "turn/interrupt":
								var p struct {
									TurnID string `json:"turnId"`
								}
								_ = json.Unmarshal(f.Params, &p)
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-legacy", "turn": map[string]any{"id": p.TurnID, "status": "interrupted"}},
								})
							case "thread/backgroundTerminals/list", "thread/backgroundTerminals/clean":
								writeFrame(map[string]any{
									"id":    f.ID,
									"error": map[string]any{"code": tc.rpcErrCode, "message": "unsupported method"},
								})
							}
						}
					})

				<-acksDone
				if !ack1.OK || ack1.Delivery != "interrupted_and_sent" {
					t.Fatalf("idle --interrupt ack1 = %+v, want OK=true Delivery=interrupted_and_sent", ack1)
				}
				if ack2.OK || ack2.Code != "unsupported" {
					t.Fatalf("active-cmd --interrupt ack2 = %+v, want OK=false Code=unsupported", ack2)
				}
				if turnStarts.Load() != 2 {
					t.Fatalf("turnStarts = %d, want 2 (no Turn-3 turn/start after unsupported command drain)", turnStarts.Load())
				}
				if got := countStreamEventType(t, outPath, "turn.completed"); got != 0 {
					t.Fatalf("turn.completed count = %d, want 0", got)
				}
			})
		}
	})

	t.Run("v0_115_clean_fallback_succeeds_with_os_observation_and_refuses_when_unsafe", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}

		// 1. Safe v0.115 case: no preserved background terminals + ObserveProcs confirms exit after clean.
		t.Run("safe_clean_drains_os_process", func(t *testing.T) {
			const (
				workerPid = 1000
				cmdPid    = 4100
			)
			var mu sync.Mutex
			cmdAlive := true
			cleanPolls := 0
			cleanCalled := false
			observeProcs := func() ([]harness.SupervisedProc, bool) {
				mu.Lock()
				defer mu.Unlock()
				if cleanCalled {
					cleanPolls++
					if cleanPolls >= 2 {
						cmdAlive = false
					}
				}
				out := []harness.SupervisedProc{{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 10}}
				if cmdAlive {
					out = append(out, harness.SupervisedProc{Pid: cmdPid, Ppid: workerPid, Pgrp: cmdPid, Start: 41})
				}
				return out, true
			}

			msgCh := make(chan harness.DriveMessageDelivery, 1)
			turn1Ready := make(chan struct{})
			ackDone := make(chan harness.DriveMessageAck, 1)
			go func() {
				<-turn1Ready
				reply := make(chan harness.DriveMessageAck, 1)
				msgCh <- harness.DriveMessageDelivery{
					Message: harness.DriveMessage{ID: "m-0000000000000411", Text: "After v0.115 clean", Interrupt: true},
					Reply:   reply,
				}
				ackDone <- <-reply
			}()

			_, _, _, driveErr := runFakeCodexLivePeerWithProcs(
				t, context.Background(), plan, "Turn 1", "", msgCh, workerPid, observeProcs,
				func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
					turnStarts := 0
					for {
						f, ok := readPeerFrame(r, rec)
						if !ok {
							return
						}
						switch f.Method {
						case "initialize":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						case "thread/start":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-v115"}}})
						case "mcpServerStatus/list":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
						case "turn/start":
							turnStarts++
							if turnStarts == 1 {
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
								writeFrame(map[string]any{
									"method": "item/started",
									"params": map[string]any{
										"threadId": "tid-v115",
										"turnId":   "turn-1",
										"item":     map[string]any{"id": "cmd-v115", "type": "commandExecution", "command": "sleep 60", "status": "inProgress"},
									},
								})
								close(turn1Ready)
							} else {
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-v115", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
								})
							}
						case "turn/interrupt":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-v115", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
							})
						case "thread/backgroundTerminals/list":
							writeFrame(map[string]any{"id": f.ID, "error": map[string]any{"code": -32601, "message": "Method not found"}})
						case "thread/backgroundTerminals/clean":
							mu.Lock()
							cleanCalled = true
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						case "thread/unsubscribe":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							return
						}
					}
				})
			if driveErr != nil {
				t.Fatalf("DriveLaunch: %v", driveErr)
			}
			ack := <-ackDone
			if !ack.OK || ack.Delivery != "interrupted_and_sent" {
				t.Fatalf("ack = %+v, want OK=true Delivery=interrupted_and_sent", ack)
			}
		})

		// 2. Unsafe v0.115 cases: refuses with Code=="unsupported" and never calls clean when earlier bg exists or ObserveProcs is nil.
		for _, hasBg := range []bool{false, true} {
			subName := "nil_ObserveProcs_refuses_clean"
			if hasBg {
				subName = "earlier_background_terminal_refuses_clean"
			}
			t.Run(subName, func(t *testing.T) {
				dCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				msgCh := make(chan harness.DriveMessageDelivery, 1)
				turn1Ready := make(chan struct{})
				ackDone := make(chan harness.DriveMessageAck, 1)
				var sawClean atomic.Bool
				var turnStarts atomic.Int32

				childPid := 0
				var mu sync.Mutex
				inTurn := false
				var obsFn func() ([]harness.SupervisedProc, bool)
				if hasBg {
					childPid = 1000
					obsFn = func() ([]harness.SupervisedProc, bool) {
						mu.Lock()
						defer mu.Unlock()
						out := []harness.SupervisedProc{{Pid: 1000, Ppid: 1, Pgrp: 1000, Start: 10}}
						if inTurn {
							out = append(out,
								harness.SupervisedProc{Pid: 4200, Ppid: 1000, Pgrp: 4200, Start: 42},
								harness.SupervisedProc{Pid: 4300, Ppid: 1000, Pgrp: 4300, Start: 43},
							)
						}
						return out, true
					}
				}

				go func() {
					<-turn1Ready
					reply := make(chan harness.DriveMessageAck, 1)
					msgCh <- harness.DriveMessageDelivery{
						Message: harness.DriveMessage{ID: "m-0000000000000412", Text: "Unsafe clean", Interrupt: true},
						Reply:   reply,
					}
					ackDone <- <-reply
					cancel()
				}()

				_, _, _, _ = runFakeCodexLivePeerWithProcs(
					t, dCtx, plan, "Turn 1", "", msgCh, childPid, obsFn,
					func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
						for {
							f, ok := readPeerFrame(r, rec)
							if !ok {
								return
							}
							switch f.Method {
							case "initialize":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							case "thread/start":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-v115-unsafe"}}})
							case "mcpServerStatus/list":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
							case "turn/start":
								mu.Lock()
								inTurn = true
								mu.Unlock()
								turnStarts.Add(1)
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
								if hasBg {
									writeFrame(map[string]any{
										"method": "item/started",
										"params": map[string]any{"threadId": "tid-v115-unsafe", "turnId": "turn-1", "item": map[string]any{"id": "cmd-bg", "type": "commandExecution", "command": "bg", "status": "inProgress"}},
									})
									writeFrame(map[string]any{
										"method": "item/completed",
										"params": map[string]any{"threadId": "tid-v115-unsafe", "turnId": "turn-1", "item": map[string]any{"id": "cmd-bg", "type": "commandExecution", "command": "bg", "status": "completed", "exitCode": nil}},
									})
								}
								writeFrame(map[string]any{
									"method": "item/started",
									"params": map[string]any{"threadId": "tid-v115-unsafe", "turnId": "turn-1", "item": map[string]any{"id": "cmd-fg", "type": "commandExecution", "command": "fg", "status": "inProgress"}},
								})
								close(turn1Ready)
							case "turn/interrupt":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-v115-unsafe", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
								})
							case "thread/backgroundTerminals/list":
								writeFrame(map[string]any{"id": f.ID, "error": map[string]any{"code": -32601, "message": "Method not found"}})
							case "thread/backgroundTerminals/clean":
								sawClean.Store(true)
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							}
						}
					})

				ack := <-ackDone
				if ack.OK || ack.Code != "unsupported" {
					t.Fatalf("ack = %+v, want OK=false Code=unsupported", ack)
				}
				if sawClean.Load() {
					t.Fatal("thread/backgroundTerminals/clean must NOT be called when unsafe or unverifiable")
				}
				if turnStarts.Load() != 1 {
					t.Fatalf("turnStarts = %d, want 1", turnStarts.Load())
				}
			})
		}
	})

	t.Run("internal_rpc_error_-32603_on_list_terminate_and_clean_returns_rpc_error", func(t *testing.T) {
		for _, failOn := range []string{"list", "terminate", "clean"} {
			t.Run(failOn, func(t *testing.T) {
				plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
					Workspace: "/w",
					StateDir:  "/s",
					Model:     "gpt-6.3-astra",
				})
				if err != nil {
					t.Fatal(err)
				}
				dCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				msgCh := make(chan harness.DriveMessageDelivery, 1)
				turn1Ready := make(chan struct{})
				ackDone := make(chan harness.DriveMessageAck, 1)
				var turnStarts atomic.Int32

				var mu sync.Mutex
				inTurn := false
				obsFn := func() ([]harness.SupervisedProc, bool) {
					mu.Lock()
					defer mu.Unlock()
					out := []harness.SupervisedProc{{Pid: 1000, Ppid: 1, Pgrp: 1000, Start: 10}}
					if inTurn {
						out = append(out, harness.SupervisedProc{Pid: 4500, Ppid: 1000, Pgrp: 4500, Start: 45})
					}
					return out, true
				}

				go func() {
					<-turn1Ready
					reply := make(chan harness.DriveMessageAck, 1)
					msgCh <- harness.DriveMessageDelivery{
						Message: harness.DriveMessage{ID: "m-0000000000000421", Text: "Trigger rpc_error", Interrupt: true},
						Reply:   reply,
					}
					ackDone <- <-reply
					cancel()
				}()

				_, _, _, _ = runFakeCodexLivePeerWithProcs(
					t, dCtx, plan, "Turn 1", "", msgCh, 1000, obsFn,
					func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
						for {
							f, ok := readPeerFrame(r, rec)
							if !ok {
								return
							}
							switch f.Method {
							case "initialize":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							case "thread/start":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-rpc-err"}}})
							case "mcpServerStatus/list":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
							case "turn/start":
								mu.Lock()
								inTurn = true
								mu.Unlock()
								turnStarts.Add(1)
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
								writeFrame(map[string]any{
									"method": "item/started",
									"params": map[string]any{"threadId": "tid-rpc-err", "turnId": "turn-1", "item": map[string]any{"id": "cmd-err", "type": "commandExecution", "processId": "proc-err", "command": "hang", "status": "inProgress"}},
								})
								close(turn1Ready)
							case "turn/interrupt":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-rpc-err", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
								})
							case "thread/backgroundTerminals/list":
								switch failOn {
								case "list":
									writeFrame(map[string]any{"id": f.ID, "error": map[string]any{"code": -32603, "message": "list internal failure"}})
								case "clean":
									writeFrame(map[string]any{"id": f.ID, "error": map[string]any{"code": -32601, "message": "Method not found"}})
								default:
									writeFrame(map[string]any{
										"id":     f.ID,
										"result": map[string]any{"data": []any{map[string]any{"itemId": "cmd-err", "processId": "proc-err", "command": "hang", "osPid": 4500}}},
									})
								}
							case "thread/backgroundTerminals/terminate":
								writeFrame(map[string]any{"id": f.ID, "error": map[string]any{"code": -32603, "message": "terminate internal failure"}})
							case "thread/backgroundTerminals/clean":
								writeFrame(map[string]any{"id": f.ID, "error": map[string]any{"code": -32603, "message": "clean internal failure"}})
							}
						}
					})

				ack := <-ackDone
				if ack.OK || ack.Code != "rpc_error" {
					t.Fatalf("failOn=%s ack = %+v, want OK=false Code=rpc_error", failOn, ack)
				}
				if turnStarts.Load() != 1 {
					t.Fatalf("failOn=%s turnStarts = %d, want 1", failOn, turnStarts.Load())
				}
			})
		}
	})

	t.Run("turn_failed_after_interrupt_timeout_clears_paused_state_and_exits_promptly", func(t *testing.T) {
		t.Cleanup(harness.SetCodexInterruptDrainTimingForTest(40*time.Millisecond, 10*time.Millisecond))
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}
		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turn1Ready := make(chan struct{})
		timeoutAcked := make(chan struct{})
		ackDone := make(chan harness.DriveMessageAck, 1)

		go func() {
			<-turn1Ready
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000431", Text: "Timeout then fail", Interrupt: true},
				Reply:   reply,
			}
			ack := <-reply
			ackDone <- ack
			close(timeoutAcked)
		}()

		outPath, _, _, driveErr := runFakeCodexLivePeer(
			t, context.Background(), plan, "Turn 1", "", msgCh,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-timeout-fail"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
						close(turn1Ready)
					case "turn/interrupt":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						// Hold turn/completed past the 40ms interrupt timeout, then emit failed turn/completed
						// while keeping stdout open until the driver closes stdin and unsubscribes!
						<-timeoutAcked
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{
								"threadId": "tid-timeout-fail",
								"turn": map[string]any{
									"id":     "turn-1",
									"status": "failed",
									"error":  map[string]any{"message": "upstream connection lost"},
								},
							},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})

		ack := <-ackDone
		if ack.OK || ack.Code != "timeout" || !ack.Undelivered {
			t.Fatalf("ack = %+v, want OK=false Code=timeout Undelivered=true", ack)
		}
		if driveErr == nil {
			t.Fatal("expected non-nil driveErr after late failed turn/completed")
		}
		if got := countStreamEventType(t, outPath, "turn.failed"); got != 1 {
			t.Fatalf("turn.failed count = %d, want 1", got)
		}
	})

	t.Run("reparented_pre_turn_mcp_grandchild_in_worker_pgrp_is_preserved", func(t *testing.T) {
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}
		const (
			workerPid      = 1000
			mcpLauncherPid = 2000
			mcpDaemonPid   = 2001
			cmdPid         = 3000
		)
		var mu sync.Mutex
		launcherAlive := true
		cmdAlive := false
		observeProcs := func() ([]harness.SupervisedProc, bool) {
			mu.Lock()
			defer mu.Unlock()
			out := []harness.SupervisedProc{{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 10}}
			if launcherAlive {
				out = append(out,
					harness.SupervisedProc{Pid: mcpLauncherPid, Ppid: workerPid, Pgrp: workerPid, Start: 20},
					harness.SupervisedProc{Pid: mcpDaemonPid, Ppid: mcpLauncherPid, Pgrp: workerPid, Start: 21},
				)
			} else {
				// Intermediate wrapper exited; MCP daemon reparented to PID 1 while keeping Pgrp == workerPid!
				out = append(out, harness.SupervisedProc{Pid: mcpDaemonPid, Ppid: 1, Pgrp: workerPid, Start: 21})
			}
			if cmdAlive {
				out = append(out, harness.SupervisedProc{Pid: cmdPid, Ppid: workerPid, Pgrp: cmdPid, Start: 30})
			}
			return out, true
		}

		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turn1Ready := make(chan struct{})
		ackDone := make(chan harness.DriveMessageAck, 1)
		go func() {
			<-turn1Ready
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000432", Text: "Continue with reparented MCP", Interrupt: true},
				Reply:   reply,
			}
			ackDone <- <-reply
		}()

		_, _, _, driveErr := runFakeCodexLivePeerWithProcs(
			t, context.Background(), plan, "Turn 1", "", msgCh, workerPid, observeProcs,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				turnStarts := 0
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-mcp-reparent"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						turnStarts++
						if turnStarts == 1 {
							mu.Lock()
							launcherAlive = false
							cmdAlive = true
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
							writeFrame(map[string]any{
								"method": "item/started",
								"params": map[string]any{"threadId": "tid-mcp-reparent", "turnId": "turn-1", "item": map[string]any{"id": "cmd-1", "type": "commandExecution", "processId": "proc-1", "command": "sleep 60", "status": "inProgress"}},
							})
							close(turn1Ready)
						} else {
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-mcp-reparent", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
							})
						}
					case "turn/interrupt":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-mcp-reparent", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
						})
					case "thread/backgroundTerminals/list":
						mu.Lock()
						alive := cmdAlive
						mu.Unlock()
						data := []any{}
						if alive {
							data = append(data, map[string]any{"itemId": "cmd-1", "processId": "proc-1", "command": "sleep 60", "osPid": cmdPid})
						}
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": data}})
					case "thread/backgroundTerminals/terminate":
						mu.Lock()
						cmdAlive = false
						mu.Unlock()
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})
		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackDone
		if !ack.OK || ack.Delivery != "interrupted_and_sent" {
			t.Fatalf("ack = %+v, want OK=true Delivery=interrupted_and_sent", ack)
		}
	})

	t.Run("delayed_turn_start_response_after_interrupt_drain_reports_unknown_without_undelivered_and_completes_turn_2", func(t *testing.T) {
		t.Cleanup(harness.SetCodexLiveTurnTimeoutForTest(40 * time.Millisecond))
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}
		const (
			workerPid = 1000
			cmdPid    = 3100
		)
		var mu sync.Mutex
		cmdAlive := false
		observeProcs := func() ([]harness.SupervisedProc, bool) {
			mu.Lock()
			defer mu.Unlock()
			out := []harness.SupervisedProc{{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 10}}
			if cmdAlive {
				out = append(out, harness.SupervisedProc{Pid: cmdPid, Ppid: workerPid, Pgrp: cmdPid, Start: 31})
			}
			return out, true
		}

		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turn1Ready := make(chan struct{})
		unknownAckSeen := make(chan struct{})
		ackDone := make(chan harness.DriveMessageAck, 1)

		go func() {
			<-turn1Ready
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000441", Text: "Follow-up with delayed turn/start response", Interrupt: true},
				Reply:   reply,
			}
			ack := <-reply
			ackDone <- ack
			close(unknownAckSeen)
		}()

		outPath, _, _, driveErr := runFakeCodexLivePeerWithProcs(
			t, context.Background(), plan, "Initial brief", "", msgCh, workerPid, observeProcs,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				turnStarts := 0
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-delayed-start"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						turnStarts++
						if turnStarts == 1 {
							mu.Lock()
							cmdAlive = true
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
							writeFrame(map[string]any{
								"method": "item/started",
								"params": map[string]any{"threadId": "tid-delayed-start", "turnId": "turn-1", "item": map[string]any{"id": "cmd-1", "type": "commandExecution", "processId": "proc-1", "command": "sleep 60", "status": "inProgress"}},
							})
							close(turn1Ready)
						} else {
							// Hold Turn 2's turn/start response past codexLiveTurnTimeout (40ms) until the
							// driver has emitted its ambiguous/unknown ack, then send the delayed response
							// and finish Turn 2 cleanly (without even needing a separate turn/started notification)!
							<-unknownAckSeen
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
							writeFrame(map[string]any{
								"method": "item/completed",
								"params": map[string]any{"threadId": "tid-delayed-start", "turnId": "turn-2", "item": map[string]any{"id": "m2", "type": "agentMessage", "text": "Delayed Turn 2 finished"}},
							})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-delayed-start", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
							})
						}
					case "turn/interrupt":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-delayed-start", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
						})
					case "thread/backgroundTerminals/list":
						mu.Lock()
						alive := cmdAlive
						mu.Unlock()
						data := []any{}
						if alive {
							data = append(data, map[string]any{"itemId": "cmd-1", "processId": "proc-1", "command": "sleep 60", "osPid": cmdPid})
						}
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": data}})
					case "thread/backgroundTerminals/terminate":
						mu.Lock()
						cmdAlive = false
						mu.Unlock()
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackDone
		if ack.OK || ack.Code != "unknown" || ack.Undelivered {
			t.Fatalf("ack = %+v, want OK=false Code=unknown Undelivered=false", ack)
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndTurn || reading.LastMessage != "Delayed Turn 2 finished" {
			t.Fatalf("ReadStream after delayed turn/start response = %+v", reading)
		}
		if got := countStreamEventType(t, outPath, "turn.started"); got != 2 {
			t.Fatalf("turn.started count = %d, want 2", got)
		}
	})

	t.Run("delayed_turn_steer_response_reports_unknown_without_undelivered_and_preserves_turn_1", func(t *testing.T) {
		t.Cleanup(harness.SetCodexLiveTurnTimeoutForTest(40 * time.Millisecond))
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}
		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turn1Ready := make(chan struct{})
		unknownAckSeen := make(chan struct{})
		ackDone := make(chan harness.DriveMessageAck, 1)

		go func() {
			<-turn1Ready
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000442", Text: "Delayed steer"},
				Reply:   reply,
			}
			ack := <-reply
			ackDone <- ack
			close(unknownAckSeen)
		}()

		outPath, _, _, driveErr := runFakeCodexLivePeer(
			t, context.Background(), plan, "Turn 1", "", msgCh,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-delayed-steer"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
						close(turn1Ready)
					case "turn/steer":
						<-unknownAckSeen
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turnId": "turn-1"}})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{"threadId": "tid-delayed-steer", "turnId": "turn-1", "item": map[string]any{"id": "m1", "type": "agentMessage", "text": "Steered late"}},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-delayed-steer", "turn": map[string]any{"id": "turn-1", "status": "completed"}},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})
		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackDone
		if ack.OK || ack.Code != "unknown" || ack.Undelivered {
			t.Fatalf("ack = %+v, want OK=false Code=unknown Undelivered=false", ack)
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndTurn || reading.LastMessage != "Steered late" {
			t.Fatalf("ReadStream = %+v", reading)
		}
	})

	t.Run("second_message_during_pending_turn_start_waits_for_turn_id_without_overlapping_turn_start", func(t *testing.T) {
		t.Cleanup(harness.SetCodexLiveTurnTimeoutForTest(40 * time.Millisecond))
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}
		msgCh := make(chan harness.DriveMessageDelivery, 2)
		turn1Ready := make(chan struct{})
		secondMsgQueued := make(chan struct{})
		ack1Done := make(chan harness.DriveMessageAck, 1)
		ack2Done := make(chan harness.DriveMessageAck, 1)
		var totalTurnStarts atomic.Int32

		go func() {
			<-turn1Ready
			r1 := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000451", Text: "Turn 2 start", Interrupt: true},
				Reply:   r1,
			}
			ack1 := <-r1
			ack1Done <- ack1
			// Immediately enqueue a second live message BEFORE Turn 2's delayed turn/start response arrives!
			r2 := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000452", Text: "Steer Turn 2 once assigned"},
				Reply:   r2,
			}
			close(secondMsgQueued)
			ack2Done <- <-r2
		}()

		outPath, _, _, driveErr := runFakeCodexLivePeer(
			t, context.Background(), plan, "Turn 1", "", msgCh,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-pending-start"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						n := totalTurnStarts.Add(1)
						if n == 1 {
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
							close(turn1Ready)
						} else {
							<-secondMsgQueued
							time.Sleep(10 * time.Millisecond)
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
						}
					case "turn/interrupt":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-pending-start", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
						})
					case "turn/steer":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turnId": "turn-2"}})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{"threadId": "tid-pending-start", "turnId": "turn-2", "item": map[string]any{"id": "m2", "type": "agentMessage", "text": "Steered Turn 2 cleanly"}},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-pending-start", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack1 := <-ack1Done
		if ack1.OK || ack1.Code != "unknown" || ack1.Undelivered {
			t.Fatalf("ack1 = %+v, want OK=false Code=unknown Undelivered=false", ack1)
		}
		ack2 := <-ack2Done
		if !ack2.OK || ack2.Delivery != "steered" {
			t.Fatalf("ack2 = %+v, want OK=true Delivery=steered", ack2)
		}
		if totalTurnStarts.Load() != 2 {
			t.Fatalf("totalTurnStarts = %d, want 2 (no overlapping third turn/start)", totalTurnStarts.Load())
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndTurn || reading.LastMessage != "Steered Turn 2 cleanly" {
			t.Fatalf("ReadStream = %+v", reading)
		}
	})

	t.Run("second_message_timing_out_on_unresolved_pending_turn_start_is_confirmed_undelivered_and_preserves_first_turn_ambiguity", func(t *testing.T) {
		t.Cleanup(harness.SetCodexLiveTurnTimeoutForTest(40 * time.Millisecond))
		t.Cleanup(harness.SetCodexInterruptDrainTimingForTest(40*time.Millisecond, 10*time.Millisecond))
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}
		msgCh := make(chan harness.DriveMessageDelivery, 2)
		turn1Ready := make(chan struct{})
		secondTimedOut := make(chan struct{})
		ack1Done := make(chan harness.DriveMessageAck, 1)
		ack2Done := make(chan harness.DriveMessageAck, 1)
		var totalTurnStarts atomic.Int32
		var sawSteer atomic.Bool

		go func() {
			<-turn1Ready
			r1 := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000461", Text: "First follow-up", Interrupt: true},
				Reply:   r1,
			}
			ack1Done <- <-r1

			// Enqueue a second message while Turn 2's turn/start remains completely unacknowledged
			// past the second message's entire wait window!
			r2 := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000462", Text: "Second message times out pre-send"},
				Reply:   r2,
			}
			ack2Done <- <-r2
			close(secondTimedOut)
		}()

		outPath, _, _, driveErr := runFakeCodexLivePeer(
			t, context.Background(), plan, "Turn 1", "", msgCh,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-pending-timeout"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						n := totalTurnStarts.Add(1)
						if n == 1 {
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
							close(turn1Ready)
						} else {
							// Hold Turn 2's turn/start response until AFTER BOTH Message 1 AND Message 2 have timed out!
							<-secondTimedOut
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
							writeFrame(map[string]any{
								"method": "item/completed",
								"params": map[string]any{"threadId": "tid-pending-timeout", "turnId": "turn-2", "item": map[string]any{"id": "m2", "type": "agentMessage", "text": "First follow-up finished after second timed out"}},
							})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-pending-timeout", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
							})
						}
					case "turn/interrupt":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-pending-timeout", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
						})
					case "turn/steer":
						sawSteer.Store(true)
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack1 := <-ack1Done
		if ack1.OK || ack1.Code != "unknown" || ack1.Undelivered {
			t.Fatalf("ack1 = %+v, want OK=false Code=unknown Undelivered=false", ack1)
		}
		ack2 := <-ack2Done
		if ack2.OK || ack2.Code != "pending_turn" || !ack2.Undelivered {
			t.Fatalf("ack2 = %+v, want OK=false Code=pending_turn Undelivered=true", ack2)
		}
		if sawSteer.Load() || totalTurnStarts.Load() != 2 {
			t.Fatalf("second message must write zero bytes: sawSteer=%v totalTurnStarts=%d", sawSteer.Load(), totalTurnStarts.Load())
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndTurn || reading.LastMessage != "First follow-up finished after second timed out" {
			t.Fatalf("earlier pendingTurnStartID was not preserved: %+v", reading)
		}
	})

	t.Run("post_write_turn_start_and_turn_steer_eof_report_ended_with_Undelivered_false", func(t *testing.T) {
		for _, interrupt := range []bool{false, true} {
			mode := "steer_eof"
			if interrupt {
				mode = "turn_start_eof"
			}
			t.Run(mode, func(t *testing.T) {
				plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
					Workspace: "/w",
					StateDir:  "/s",
					Model:     "gpt-6.3-astra",
				})
				if err != nil {
					t.Fatal(err)
				}
				msgCh := make(chan harness.DriveMessageDelivery, 1)
				turn1Ready := make(chan struct{})
				ackDone := make(chan harness.DriveMessageAck, 1)

				go func() {
					<-turn1Ready
					reply := make(chan harness.DriveMessageAck, 1)
					msgCh <- harness.DriveMessageDelivery{
						Message: harness.DriveMessage{ID: "m-0000000000000471", Text: "EOF after write", Interrupt: interrupt},
						Reply:   reply,
					}
					ackDone <- <-reply
				}()

				_, _, _, _ = runFakeCodexLivePeer(
					t, context.Background(), plan, "Turn 1", "", msgCh,
					func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
						turnStarts := 0
						for {
							f, ok := readPeerFrame(r, rec)
							if !ok {
								return
							}
							switch f.Method {
							case "initialize":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							case "thread/start":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-post-eof"}}})
							case "mcpServerStatus/list":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
							case "turn/start":
								turnStarts++
								if turnStarts == 1 {
									writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
									close(turn1Ready)
								} else {
									// Close stdout right after receiving Turn 2's turn/start!
									return
								}
							case "turn/interrupt":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-post-eof", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
								})
							case "turn/steer":
								// Close stdout right after receiving turn/steer!
								return
							}
						}
					})

				ack := <-ackDone
				if ack.OK || ack.Code != "ended" || ack.Undelivered {
					t.Fatalf("%s ack = %+v, want OK=false Code=ended Undelivered=false", mode, ack)
				}
			})
		}
	})
}

func TestCodexAppServerLiveInterruptCodeModeHelperProvenanceAndCommandPaths(t *testing.T) {
	cx := harness.HeadlessFor("codex")
	ctx := appServerProbeCtx(t)

	type genKey struct {
		pid   int
		start uint64
	}

	// Create real on-disk stub binaries so strict filepath.EvalSymlinks provenance
	// verification resolves every path without any synthetic fail-open fallback.
	stubRoot := t.TempDir()
	stubPkgBin := filepath.Join(stubRoot, "packages", "standalone", "0.180.0", "bin")
	stubSysBin := filepath.Join(stubRoot, "usr", "bin")
	for _, d := range []string{stubPkgBin, stubSysBin} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	stubCodex := filepath.Join(stubPkgBin, "codex")
	stubHost := filepath.Join(stubPkgBin, "codex-code-mode-host")
	stubSh := filepath.Join(stubSysBin, "sh")
	stubSleep := filepath.Join(stubSysBin, "sleep")
	stubSystemd := filepath.Join(stubSysBin, "systemd")
	for _, f := range []string{stubCodex, stubHost, stubSh, stubSleep, stubSystemd} {
		if err := os.WriteFile(f, []byte("stub"), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("late_turn1_helper_only_interrupt_subsequent_steer_and_bounded_exe_lookups", func(t *testing.T) {
		restore := harness.SetCodexInterruptDrainTimingForTest(2*time.Second, 5*time.Millisecond)
		defer restore()

		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}

		const (
			workerPid  = 1000
			helperPid  = 1100
			unrelatedA = 9000
			unrelatedB = 9001
		)
		var mu sync.Mutex
		// Before Turn 1: only worker and unrelated host/sibling processes exist.
		procs := []harness.SupervisedProc{
			{Pid: unrelatedA, Ppid: 1, Pgrp: unrelatedA, Start: 5},
			{Pid: unrelatedB, Ppid: unrelatedA, Pgrp: unrelatedA, Start: 6},
			{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
		}
		exeTable := map[genKey]string{
			{workerPid, 100}: stubCodex,
			{helperPid, 120}: stubHost,
			{unrelatedA, 5}:  stubSystemd,
			{unrelatedB, 6}:  stubHost, // sibling worker's helper!
		}
		exeCalls := map[genKey]int{}

		observeProcs := func() ([]harness.SupervisedProc, bool) {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(procs), true
		}
		observeProcExe := func(pid int, start uint64) (string, bool) {
			mu.Lock()
			defer mu.Unlock()
			k := genKey{pid: pid, start: start}
			exeCalls[k]++
			exe, ok := exeTable[k]
			return exe, ok
		}

		msgCh := make(chan harness.DriveMessageDelivery, 2)
		turn1Ready := make(chan struct{})
		turn2Ready := make(chan struct{})
		ack1Done := make(chan harness.DriveMessageAck, 1)
		ack2Done := make(chan harness.DriveMessageAck, 1)

		go func() {
			<-turn1Ready
			reply1 := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{
					ID:        "m-0000000000000501",
					Text:      "Interrupt helper-only Turn 1 and start Turn 2",
					Interrupt: true,
				},
				Reply: reply1,
			}
			ack1Done <- <-reply1

			<-turn2Ready
			reply2 := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{
					ID:        "m-0000000000000502",
					Text:      "Gentle steer during Turn 2 with helper still running",
					Interrupt: false,
				},
				Reply: reply2,
			}
			ack2Done <- <-reply2
		}()

		var listCalls atomic.Int32
		outPath, logText, _, driveErr := runFakeCodexLivePeerWithProcsAndExe(
			t, context.Background(), plan, "Turn 1 brief", "", msgCh, workerPid, observeProcs, observeProcExe,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				turnStarts := 0
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-helper-only"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						turnStarts++
						if turnStarts == 1 {
							// Lazily spawn persistent codex-code-mode-host during Turn 1 in its own pgrp.
							mu.Lock()
							procs = append(procs, harness.SupervisedProc{
								Pid:   helperPid,
								Ppid:  workerPid,
								Pgrp:  helperPid,
								Start: 120,
							})
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
							close(turn1Ready)
						} else {
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
							close(turn2Ready)
						}
					case "turn/interrupt":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-helper-only", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
						})
					case "thread/backgroundTerminals/list":
						listCalls.Add(1)
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/steer":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turnId": "turn-2"}})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "tid-helper-only",
								"turnId":   "turn-2",
								"item":     map[string]any{"id": "msg-2", "type": "agentMessage", "text": "Done after helper-only interrupt and steer"},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-helper-only", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack1 := <-ack1Done
		if !ack1.OK || ack1.Delivery != "interrupted_and_sent" {
			t.Fatalf("ack1 = %+v, want OK=true Delivery=interrupted_and_sent", ack1)
		}
		ack2 := <-ack2Done
		if !ack2.OK || ack2.Delivery != "steered" {
			t.Fatalf("ack2 = %+v, want OK=true Delivery=steered", ack2)
		}
		if listCalls.Load() != 0 {
			t.Fatalf("helper-only interrupt must not need backgroundTerminals/list, got %d calls", listCalls.Load())
		}
		if got := countStreamEventType(t, outPath, "turn.completed"); got != 1 {
			t.Fatalf("turn.completed count = %d, want 1", got)
		}

		// Executable lookups must be strictly bounded to the worker and its eligible direct children,
		// memoized by (pid, start) generation rather than scanning the full process table.
		mu.Lock()
		gotCalls := maps.Clone(exeCalls)
		mu.Unlock()
		if gotCalls[genKey{unrelatedA, 5}] != 0 || gotCalls[genKey{unrelatedB, 6}] != 0 {
			t.Fatalf("ObserveProcExe queried unrelated/sibling processes: %+v", gotCalls)
		}
		if gotCalls[genKey{workerPid, 100}] != 1 || gotCalls[genKey{helperPid, 120}] != 1 {
			t.Fatalf("ObserveProcExe call counts = %+v, want 1 lookup each for worker and helper generation", gotCalls)
		}
		if strings.Contains(logText, "grpc+stdio") {
			t.Fatalf("driver log unexpectedly recorded helper argv/env text: %q", logText)
		}
	})

	t.Run("real_commands_coexisting_and_descended_from_helper_drain_before_turn_2", func(t *testing.T) {
		restore := harness.SetCodexInterruptDrainTimingForTest(2*time.Second, 5*time.Millisecond)
		defer restore()

		cases := []struct {
			name          string
			eagerHelper   bool // helper already alive before Turn 1 serviceRoots snapshot
			preExecAtInit bool // helper still shares workerExe at pre-Turn-1 serviceRoots snapshot
			cmdUnderH     bool // command spawned as child of helperPid rather than workerPid
			shareHPgrp    bool // command inherits helperPid's process group
		}{
			{name: "sibling_command_with_late_helper", eagerHelper: false, cmdUnderH: false, shareHPgrp: false},
			{name: "helper_descendant_command_own_pgrp", eagerHelper: false, cmdUnderH: true, shareHPgrp: false},
			{name: "helper_descendant_command_sharing_helper_pgrp", eagerHelper: false, cmdUnderH: true, shareHPgrp: true},
			{name: "pre_turn1_helper_descendant_command_not_hidden_by_serviceRoots", eagerHelper: true, cmdUnderH: true, shareHPgrp: false},
			{name: "pre_execve_helper_at_serviceRoots_snapshot_not_poisoned_into_subtree_exclusion", eagerHelper: true, preExecAtInit: true, cmdUnderH: true, shareHPgrp: false},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
					Workspace: "/w",
					StateDir:  "/s",
					Model:     "gpt-6.3-astra",
				})
				if err != nil {
					t.Fatal(err)
				}

				const (
					workerPid = 1000
					helperPid = 1100
					cmdPid    = 3000
					grandPid  = 3001
				)
				cmdPpid := workerPid
				if tc.cmdUnderH {
					cmdPpid = helperPid
				}
				cmdPgrp := cmdPid
				if tc.shareHPgrp {
					cmdPgrp = helperPid
				}

				var mu sync.Mutex
				procs := []harness.SupervisedProc{
					{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
				}
				if tc.eagerHelper {
					procs = append(procs, harness.SupervisedProc{
						Pid: helperPid, Ppid: workerPid, Pgrp: helperPid, Start: 105,
					})
				}
				helperStart := uint64(120)
				if tc.eagerHelper {
					helperStart = 105
				}
				initialHelperExe := stubHost
				if tc.preExecAtInit {
					initialHelperExe = stubCodex
				}
				exeTable := map[genKey]string{
					{workerPid, 100}:         stubCodex,
					{helperPid, helperStart}: initialHelperExe,
					{cmdPid, 140}:            stubSh,
					{grandPid, 141}:          stubSleep,
				}

				var timeline []string
				listEmpty := false
				pollsAfterEmpty := 0

				observeProcs := func() ([]harness.SupervisedProc, bool) {
					mu.Lock()
					defer mu.Unlock()
					if listEmpty {
						pollsAfterEmpty++
						if pollsAfterEmpty < 3 {
							timeline = append(timeline, "os:lingering-grandchild")
						} else if len(procs) > 2 {
							// Keep worker + persistent helper alive; drop reparented grandchild!
							procs = []harness.SupervisedProc{
								{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
								{Pid: helperPid, Ppid: workerPid, Pgrp: helperPid, Start: helperStart},
							}
							timeline = append(timeline, "os:drained-with-helper-alive")
						}
					}
					return slices.Clone(procs), true
				}
				observeProcExe := func(pid int, start uint64) (string, bool) {
					mu.Lock()
					defer mu.Unlock()
					exe, ok := exeTable[genKey{pid: pid, start: start}]
					return exe, ok
				}

				msgCh := make(chan harness.DriveMessageDelivery, 1)
				turn1Ready := make(chan struct{})
				ackDone := make(chan harness.DriveMessageAck, 1)
				go func() {
					<-turn1Ready
					reply := make(chan harness.DriveMessageAck, 1)
					msgCh <- harness.DriveMessageDelivery{
						Message: harness.DriveMessage{
							ID:        "m-0000000000000511",
							Text:      "Turn 2 after draining command while keeping helper",
							Interrupt: true,
						},
						Reply: reply,
					}
					ackDone <- <-reply
				}()

				_, _, _, driveErr := runFakeCodexLivePeerWithProcsAndExe(
					t, context.Background(), plan, "Turn 1", "", msgCh, workerPid, observeProcs, observeProcExe,
					func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
						turnStarts := 0
						terminated := false
						for {
							f, ok := readPeerFrame(r, rec)
							if !ok {
								return
							}
							switch f.Method {
							case "initialize":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							case "thread/start":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-desc"}}})
							case "mcpServerStatus/list":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
							case "turn/start":
								turnStarts++
								if turnStarts == 1 {
									mu.Lock()
									exeTable[genKey{helperPid, helperStart}] = stubHost
									procs = []harness.SupervisedProc{
										{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
										{Pid: helperPid, Ppid: workerPid, Pgrp: helperPid, Start: helperStart},
										{Pid: cmdPid, Ppid: cmdPpid, Pgrp: cmdPgrp, Start: 140},
										{Pid: grandPid, Ppid: cmdPid, Pgrp: cmdPgrp, Start: 141},
									}
									mu.Unlock()
									writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
									writeFrame(map[string]any{
										"method": "item/started",
										"params": map[string]any{
											"threadId": "tid-desc",
											"turnId":   "turn-1",
											"item": map[string]any{
												"id":        "cmd-desc-1",
												"type":      "commandExecution",
												"processId": "proc-desc-1",
												"command":   "slow-check.sh",
												"status":    "inProgress",
											},
										},
									})
									close(turn1Ready)
								} else {
									mu.Lock()
									timeline = append(timeline, "rpc:turn/start:2")
									mu.Unlock()
									writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
									writeFrame(map[string]any{
										"method": "turn/completed",
										"params": map[string]any{"threadId": "tid-desc", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
									})
								}
							case "turn/interrupt":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-desc", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
								})
							case "thread/backgroundTerminals/list":
								mu.Lock()
								var data []any
								if !terminated {
									data = []any{map[string]any{
										"itemId":    "cmd-desc-1",
										"processId": "proc-desc-1",
										"command":   "slow-check.sh",
										"osPid":     cmdPid,
									}}
								} else {
									listEmpty = true
									// Command leader exited, leaving reparented grandchild alive alongside helper!
									procs = []harness.SupervisedProc{
										{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
										{Pid: helperPid, Ppid: workerPid, Pgrp: helperPid, Start: helperStart},
										{Pid: grandPid, Ppid: 1, Pgrp: cmdPgrp, Start: 141},
									}
								}
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": data}})
							case "thread/backgroundTerminals/terminate":
								mu.Lock()
								terminated = true
								timeline = append(timeline, "rpc:terminate")
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
							case "thread/unsubscribe":
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
								return
							}
						}
					})

				if driveErr != nil {
					t.Fatalf("DriveLaunch: %v", driveErr)
				}
				ack := <-ackDone
				if !ack.OK || ack.Delivery != "interrupted_and_sent" {
					t.Fatalf("ack = %+v, want OK=true Delivery=interrupted_and_sent", ack)
				}

				wantOrder := []string{
					"rpc:terminate",
					"os:lingering-grandchild",
					"os:drained-with-helper-alive",
					"rpc:turn/start:2",
				}
				mu.Lock()
				gotTimeline := slices.Clone(timeline)
				mu.Unlock()
				lastIdx := -1
				for _, step := range wantOrder {
					idx := slices.Index(gotTimeline, step)
					if idx < 0 || idx <= lastIdx {
						t.Fatalf("timeline %v missed strict causal order %v at %q", gotTimeline, wantOrder, step)
					}
					lastIdx = idx
				}
			})
		}
	})

	t.Run("explicit_terminal_target_on_helper_pid_is_never_exempted", func(t *testing.T) {
		restore := harness.SetCodexInterruptDrainTimingForTest(120*time.Millisecond, 10*time.Millisecond)
		defer restore()

		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "gpt-6.3-astra",
		})
		if err != nil {
			t.Fatal(err)
		}

		const (
			workerPid = 1000
			targetPid = 1100
		)
		observeProcs := func() ([]harness.SupervisedProc, bool) {
			return []harness.SupervisedProc{
				{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
				{Pid: targetPid, Ppid: workerPid, Pgrp: targetPid, Start: 120},
			}, true
		}
		observeProcExe := func(pid int, start uint64) (string, bool) {
			switch (genKey{pid, start}) {
			case genKey{workerPid, 100}:
				return stubCodex, true
			case genKey{targetPid, 120}:
				return stubHost, true
			default:
				return "", false
			}
		}

		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turn1Ready := make(chan struct{})
		ackDone := make(chan harness.DriveMessageAck, 1)
		settledPath := filepath.Join(t.TempDir(), "unit.settled")
		go func() {
			<-turn1Ready
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000521", Text: "Must refuse undrained explicit target", Interrupt: true},
				Reply:   reply,
			}
			ackDone <- <-reply
			_ = os.WriteFile(settledPath, []byte("1\n"), 0o600)
		}()

		var turn2Started atomic.Bool
		planSettled, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace:   "/w",
			StateDir:    "/s",
			Model:       "gpt-6.3-astra",
			SettledPath: settledPath,
		})
		if err != nil {
			t.Fatal(err)
		}

		_, _, _, driveErr := runFakeCodexLivePeerWithProcsAndExe(
			t, context.Background(), planSettled, "Turn 1", settledPath, msgCh, workerPid, observeProcs, observeProcExe,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				turnStarts := 0
				terminated := false
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-exp-target"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						turnStarts++
						if turnStarts == 1 {
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
							writeFrame(map[string]any{
								"method": "item/started",
								"params": map[string]any{
									"threadId": "tid-exp-target",
									"turnId":   "turn-1",
									"item": map[string]any{
										"id":        "cmd-target",
										"type":      "commandExecution",
										"processId": "proc-target",
										"command":   "exec /opt/codex/bin/codex-code-mode-host",
										"status":    "inProgress",
									},
								},
							})
							close(turn1Ready)
						} else {
							turn2Started.Store(true)
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
						}
					case "turn/interrupt":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-exp-target", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
						})
					case "thread/backgroundTerminals/list":
						var data []any
						if !terminated {
							data = []any{map[string]any{
								"itemId":    "cmd-target",
								"processId": "proc-target",
								"command":   "exec /opt/codex/bin/codex-code-mode-host",
								"osPid":     targetPid,
							}}
						}
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": data}})
					case "thread/backgroundTerminals/terminate":
						terminated = true
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})
		_ = plan

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackDone
		if ack.OK || ack.Code != "undrained" || !ack.Undelivered {
			t.Fatalf("ack = %+v, want OK=false Code=undrained Undelivered=true when explicit target remains alive", ack)
		}
		if turn2Started.Load() {
			t.Fatal("Turn 2 must not start while explicit terminal target PID remains running")
		}
	})

	t.Run("earlier_background_commands_preserved_across_helper_and_v0_115_clean_fallback", func(t *testing.T) {
		t.Run("preserves_earlier_bg_under_worker_and_helper_while_draining_active_fg", func(t *testing.T) {
			restore := harness.SetCodexInterruptDrainTimingForTest(2*time.Second, 5*time.Millisecond)
			defer restore()

			plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
				Workspace: "/w",
				StateDir:  "/s",
				Model:     "gpt-6.3-astra",
			})
			if err != nil {
				t.Fatal(err)
			}

			const (
				workerPid   = 1000
				helperPid   = 1100
				bgWorkerPid = 2100
				bgHelperPid = 2200
				fg1Pid      = 3100
				fg2Pid      = 3200
			)
			var mu sync.Mutex
			procs := []harness.SupervisedProc{
				{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
			}
			exeTable := map[genKey]string{
				{workerPid, 100}:   stubCodex,
				{helperPid, 110}:   stubHost,
				{bgWorkerPid, 115}: stubSh,
				{bgHelperPid, 116}: stubSh,
				{fg1Pid, 120}:      stubSh,
				{fg2Pid, 220}:      stubSh,
			}

			observeProcs := func() ([]harness.SupervisedProc, bool) {
				mu.Lock()
				defer mu.Unlock()
				return slices.Clone(procs), true
			}
			observeProcExe := func(pid int, start uint64) (string, bool) {
				mu.Lock()
				defer mu.Unlock()
				exe, ok := exeTable[genKey{pid, start}]
				return exe, ok
			}

			msgCh := make(chan harness.DriveMessageDelivery, 2)
			turn1Ready := make(chan struct{})
			turn2Ready := make(chan struct{})
			ack1Done := make(chan harness.DriveMessageAck, 1)
			ack2Done := make(chan harness.DriveMessageAck, 1)

			go func() {
				<-turn1Ready
				r1 := make(chan harness.DriveMessageAck, 1)
				msgCh <- harness.DriveMessageDelivery{
					Message: harness.DriveMessage{ID: "m-0000000000000531", Text: "Interrupt Turn 1 fg", Interrupt: true},
					Reply:   r1,
				}
				ack1Done <- <-r1

				<-turn2Ready
				r2 := make(chan harness.DriveMessageAck, 1)
				msgCh <- harness.DriveMessageDelivery{
					Message: harness.DriveMessage{ID: "m-0000000000000532", Text: "Interrupt Turn 2 fg", Interrupt: true},
					Reply:   r2,
				}
				ack2Done <- <-r2
			}()

			var terminatedIDs []string
			_, _, _, driveErr := runFakeCodexLivePeerWithProcsAndExe(
				t, context.Background(), plan, "Turn 1", "", msgCh, workerPid, observeProcs, observeProcExe,
				func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
					turnStarts := 0
					fg1Alive, fg2Alive := false, false
					for {
						f, ok := readPeerFrame(r, rec)
						if !ok {
							return
						}
						switch f.Method {
						case "initialize":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						case "thread/start":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-bg-helper"}}})
						case "mcpServerStatus/list":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
						case "turn/start":
							turnStarts++
							switch turnStarts {
							case 1:
								fg1Alive = true
								mu.Lock()
								procs = []harness.SupervisedProc{
									{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
									{Pid: helperPid, Ppid: workerPid, Pgrp: helperPid, Start: 110},
									{Pid: bgWorkerPid, Ppid: workerPid, Pgrp: bgWorkerPid, Start: 115},
									{Pid: bgHelperPid, Ppid: helperPid, Pgrp: bgHelperPid, Start: 116},
									{Pid: fg1Pid, Ppid: helperPid, Pgrp: fg1Pid, Start: 120},
								}
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
								for _, bg := range []struct{ id, pid string }{{"cmd-bg-w", "proc-bg-w"}, {"cmd-bg-h", "proc-bg-h"}} {
									writeFrame(map[string]any{
										"method": "item/started",
										"params": map[string]any{
											"threadId": "tid-bg-helper", "turnId": "turn-1",
											"item": map[string]any{"id": bg.id, "type": "commandExecution", "processId": bg.pid, "command": "bg-daemon", "status": "inProgress"},
										},
									})
									writeFrame(map[string]any{
										"method": "item/completed",
										"params": map[string]any{
											"threadId": "tid-bg-helper", "turnId": "turn-1",
											"item": map[string]any{"id": bg.id, "type": "commandExecution", "processId": bg.pid, "command": "bg-daemon", "status": "completed", "exitCode": nil},
										},
									})
								}
								writeFrame(map[string]any{
									"method": "item/started",
									"params": map[string]any{
										"threadId": "tid-bg-helper", "turnId": "turn-1",
										"item": map[string]any{"id": "cmd-fg-1", "type": "commandExecution", "processId": "proc-fg-1", "command": "fg-1", "status": "inProgress"},
									},
								})
								close(turn1Ready)
							case 2:
								fg2Alive = true
								mu.Lock()
								procs = append(procs, harness.SupervisedProc{
									Pid: fg2Pid, Ppid: helperPid, Pgrp: fg2Pid, Start: 220,
								})
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
								writeFrame(map[string]any{
									"method": "item/started",
									"params": map[string]any{
										"threadId": "tid-bg-helper", "turnId": "turn-2",
										"item": map[string]any{"id": "cmd-fg-2", "type": "commandExecution", "processId": "proc-fg-2", "command": "fg-2", "status": "inProgress"},
									},
								})
								close(turn2Ready)
							default:
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-3"}}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-bg-helper", "turn": map[string]any{"id": "turn-3", "status": "completed"}},
								})
							}
						case "turn/interrupt":
							var ip struct {
								TurnID string `json:"turnId"`
							}
							_ = json.Unmarshal(f.Params, &ip)
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-bg-helper", "turn": map[string]any{"id": ip.TurnID, "status": "interrupted"}},
							})
						case "thread/backgroundTerminals/list":
							data := []any{
								map[string]any{"itemId": "cmd-bg-w", "processId": "proc-bg-w", "command": "bg-daemon", "osPid": bgWorkerPid},
								map[string]any{"itemId": "cmd-bg-h", "processId": "proc-bg-h", "command": "bg-daemon", "osPid": bgHelperPid},
							}
							if fg1Alive {
								data = append(data, map[string]any{"itemId": "cmd-fg-1", "processId": "proc-fg-1", "command": "fg-1", "osPid": fg1Pid})
							}
							if fg2Alive {
								data = append(data, map[string]any{"itemId": "cmd-fg-2", "processId": "proc-fg-2", "command": "fg-2", "osPid": fg2Pid})
							}
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": data}})
						case "thread/backgroundTerminals/terminate":
							var tp struct {
								ProcessID string `json:"processId"`
							}
							_ = json.Unmarshal(f.Params, &tp)
							mu.Lock()
							terminatedIDs = append(terminatedIDs, tp.ProcessID)
							switch tp.ProcessID {
							case "proc-fg-1":
								fg1Alive = false
								procs = slices.DeleteFunc(procs, func(p harness.SupervisedProc) bool { return p.Pid == fg1Pid })
							case "proc-fg-2":
								fg2Alive = false
								procs = slices.DeleteFunc(procs, func(p harness.SupervisedProc) bool { return p.Pid == fg2Pid })
							}
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
						case "thread/unsubscribe":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							return
						}
					}
				})

			if driveErr != nil {
				t.Fatalf("DriveLaunch: %v", driveErr)
			}
			if ack1 := <-ack1Done; !ack1.OK || ack1.Delivery != "interrupted_and_sent" {
				t.Fatalf("ack1 = %+v, want interrupted_and_sent", ack1)
			}
			if ack2 := <-ack2Done; !ack2.OK || ack2.Delivery != "interrupted_and_sent" {
				t.Fatalf("ack2 = %+v, want interrupted_and_sent", ack2)
			}
			if !slices.Equal(terminatedIDs, []string{"proc-fg-1", "proc-fg-2"}) {
				t.Fatalf("terminated processIds = %v, want only [proc-fg-1 proc-fg-2]", terminatedIDs)
			}
		})

		t.Run("v0_115_clean_fallback_stays_allowed_in_turn_2_when_only_helper_carried_over", func(t *testing.T) {
			restore := harness.SetCodexInterruptDrainTimingForTest(2*time.Second, 5*time.Millisecond)
			defer restore()

			plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
				Workspace: "/w",
				StateDir:  "/s",
				Model:     "gpt-6.3-astra",
			})
			if err != nil {
				t.Fatal(err)
			}

			const (
				workerPid = 1000
				helperPid = 1100
				cmd2Pid   = 4200
			)
			var mu sync.Mutex
			procs := []harness.SupervisedProc{
				{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
			}
			observeProcs := func() ([]harness.SupervisedProc, bool) {
				mu.Lock()
				defer mu.Unlock()
				return slices.Clone(procs), true
			}
			observeProcExe := func(pid int, start uint64) (string, bool) {
				switch (genKey{pid, start}) {
				case genKey{workerPid, 100}:
					return stubCodex, true
				case genKey{helperPid, 110}:
					return stubHost, true
				case genKey{cmd2Pid, 210}:
					return stubSh, true
				default:
					return "", false
				}
			}

			msgCh := make(chan harness.DriveMessageDelivery, 2)
			turn1Ready := make(chan struct{})
			turn2Ready := make(chan struct{})
			ack1Done := make(chan harness.DriveMessageAck, 1)
			ack2Done := make(chan harness.DriveMessageAck, 1)
			go func() {
				<-turn1Ready
				r1 := make(chan harness.DriveMessageAck, 1)
				msgCh <- harness.DriveMessageDelivery{
					Message: harness.DriveMessage{ID: "m-0000000000000538", Text: "Helper-only Turn 1 interrupt", Interrupt: true},
					Reply:   r1,
				}
				ack1Done <- <-r1

				<-turn2Ready
				r2 := make(chan harness.DriveMessageAck, 1)
				msgCh <- harness.DriveMessageDelivery{
					Message: harness.DriveMessage{ID: "m-0000000000000539", Text: "Clean Turn 2 command", Interrupt: true},
					Reply:   r2,
				}
				ack2Done <- <-r2
			}()

			var cleanCalled atomic.Bool
			_, _, _, driveErr := runFakeCodexLivePeerWithProcsAndExe(
				t, context.Background(), plan, "Turn 1", "", msgCh, workerPid, observeProcs, observeProcExe,
				func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
					turnStarts := 0
					for {
						f, ok := readPeerFrame(r, rec)
						if !ok {
							return
						}
						switch f.Method {
						case "initialize":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						case "thread/start":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-clean-t2"}}})
						case "mcpServerStatus/list":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
						case "turn/start":
							turnStarts++
							switch turnStarts {
							case 1:
								mu.Lock()
								procs = append(procs, harness.SupervisedProc{
									Pid: helperPid, Ppid: workerPid, Pgrp: helperPid, Start: 110,
								})
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
								close(turn1Ready)
							case 2:
								mu.Lock()
								procs = append(procs, harness.SupervisedProc{
									Pid: cmd2Pid, Ppid: workerPid, Pgrp: cmd2Pid, Start: 210,
								})
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
								writeFrame(map[string]any{
									"method": "item/started",
									"params": map[string]any{
										"threadId": "tid-clean-t2", "turnId": "turn-2",
										"item": map[string]any{"id": "cmd-c2", "type": "commandExecution", "processId": "proc-c2", "command": "sleep 60", "status": "inProgress"},
									},
								})
								close(turn2Ready)
							default:
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-3"}}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-clean-t2", "turn": map[string]any{"id": "turn-3", "status": "completed"}},
								})
							}
						case "turn/interrupt":
							var ip struct {
								TurnID string `json:"turnId"`
							}
							_ = json.Unmarshal(f.Params, &ip)
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-clean-t2", "turn": map[string]any{"id": ip.TurnID, "status": "interrupted"}},
							})
						case "thread/backgroundTerminals/list":
							writeFrame(map[string]any{"id": f.ID, "error": map[string]any{"code": -32601, "message": "Method not found"}})
						case "thread/backgroundTerminals/clean":
							cleanCalled.Store(true)
							mu.Lock()
							procs = slices.DeleteFunc(procs, func(p harness.SupervisedProc) bool { return p.Pid == cmd2Pid })
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						case "thread/unsubscribe":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							return
						}
					}
				})

			if driveErr != nil {
				t.Fatalf("DriveLaunch: %v", driveErr)
			}
			if ack1 := <-ack1Done; !ack1.OK || ack1.Delivery != "interrupted_and_sent" {
				t.Fatalf("ack1 = %+v, want interrupted_and_sent", ack1)
			}
			if ack2 := <-ack2Done; !ack2.OK || ack2.Delivery != "interrupted_and_sent" {
				t.Fatalf("ack2 = %+v, want interrupted_and_sent via 0.115 clean fallback", ack2)
			}
			if !cleanCalled.Load() {
				t.Fatal("expected thread/backgroundTerminals/clean to run when only persistent helper existed before Turn 2")
			}
		})
	})

	t.Run("provenance_and_generation_guards_fail_closed_against_impostors_symlinks_and_pid_reuse", func(t *testing.T) {
		// Create real on-disk symlink fixtures to exercise EvalSymlinks provenance.
		root := t.TempDir()
		pkgBin := filepath.Join(root, "pkg", "0.180.0", "bin")
		localBin := filepath.Join(root, "local", "bin")
		evilDir := filepath.Join(root, "tmp-evil")
		for _, d := range []string{pkgBin, localBin, evilDir} {
			if err := os.MkdirAll(d, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		realCodex := filepath.Join(pkgBin, "codex")
		realHost := filepath.Join(pkgBin, "codex-code-mode-host")
		realSleepInPkgDir := filepath.Join(pkgBin, "sleep")
		for _, f := range []string{realCodex, realHost, realSleepInPkgDir} {
			if err := os.WriteFile(f, []byte("binary"), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		symlinkCodex := filepath.Join(localBin, "codex")
		if err := os.Symlink(realCodex, symlinkCodex); err != nil {
			t.Fatal(err)
		}
		// Adversarial symlink named codex-code-mode-host in /tmp pointing to a non-helper binary in pkgBin!
		evilSymlinkToSleep := filepath.Join(evilDir, "codex-code-mode-host")
		if err := os.Symlink(realSleepInPkgDir, evilSymlinkToSleep); err != nil {
			t.Fatal(err)
		}
		evilStandaloneHost := filepath.Join(evilDir, "other-dir", "codex-code-mode-host")
		if err := os.MkdirAll(filepath.Dir(evilStandaloneHost), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(evilStandaloneHost, []byte("impostor"), 0o755); err != nil {
			t.Fatal(err)
		}

		runSingleCheck := func(
			t *testing.T,
			workerProc, candProc harness.SupervisedProc,
			workerExe string,
			workerExeOK bool,
			candExeFn func(poll int) (string, bool),
			wantOK bool,
		) {
			t.Helper()
			timeout := 90 * time.Millisecond
			if wantOK {
				timeout = 2 * time.Second
			}
			restore := harness.SetCodexInterruptDrainTimingForTest(timeout, 8*time.Millisecond)
			defer restore()

			settledPath := filepath.Join(t.TempDir(), "guard.settled")
			plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
				Workspace:   "/w",
				StateDir:    "/s",
				Model:       "gpt-6.3-astra",
				SettledPath: settledPath,
			})
			if err != nil {
				t.Fatal(err)
			}

			var pollCount atomic.Int32
			var inTurn1 atomic.Bool
			observeProcs := func() ([]harness.SupervisedProc, bool) {
				if !inTurn1.Load() {
					return []harness.SupervisedProc{workerProc}, true
				}
				return []harness.SupervisedProc{workerProc, candProc}, true
			}
			observeProcExe := func(pid int, start uint64) (string, bool) {
				if pid == workerProc.Pid && start == workerProc.Start {
					return workerExe, workerExeOK
				}
				if pid == candProc.Pid && start == candProc.Start {
					n := int(pollCount.Add(1))
					return candExeFn(n)
				}
				return "", false
			}

			msgCh := make(chan harness.DriveMessageDelivery, 1)
			turn1Ready := make(chan struct{})
			ackDone := make(chan harness.DriveMessageAck, 1)
			go func() {
				<-turn1Ready
				r := make(chan harness.DriveMessageAck, 1)
				msgCh <- harness.DriveMessageDelivery{
					Message: harness.DriveMessage{ID: "m-0000000000000551", Text: "Check guard", Interrupt: true},
					Reply:   r,
				}
				ack := <-r
				ackDone <- ack
				if !wantOK {
					_ = os.WriteFile(settledPath, []byte("1\n"), 0o600)
				}
			}()

			_, _, _, driveErr := runFakeCodexLivePeerWithProcsAndExe(
				t, context.Background(), plan, "Turn 1", settledPath, msgCh, workerProc.Pid, observeProcs, observeProcExe,
				func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
					turnStarts := 0
					for {
						f, ok := readPeerFrame(r, rec)
						if !ok {
							return
						}
						switch f.Method {
						case "initialize":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						case "thread/start":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-guard"}}})
						case "mcpServerStatus/list":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
						case "turn/start":
							turnStarts++
							if turnStarts == 1 {
								inTurn1.Store(true)
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
								close(turn1Ready)
							} else {
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
								writeFrame(map[string]any{
									"method": "turn/completed",
									"params": map[string]any{"threadId": "tid-guard", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
								})
							}
						case "turn/interrupt":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-guard", "turn": map[string]any{"id": "turn-1", "status": "interrupted"}},
							})
						case "thread/backgroundTerminals/list":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
						case "thread/unsubscribe":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							return
						}
					}
				})
			if driveErr != nil {
				t.Fatalf("DriveLaunch: %v", driveErr)
			}
			ack := <-ackDone
			if wantOK {
				if !ack.OK || ack.Delivery != "interrupted_and_sent" {
					t.Fatalf("ack = %+v, want OK=true interrupted_and_sent", ack)
				}
			} else {
				if ack.OK || ack.Code != "undrained" || !ack.Undelivered {
					t.Fatalf("ack = %+v, want fail-closed Code=undrained Undelivered=true", ack)
				}
			}
		}

		wValid := harness.SupervisedProc{Pid: 1000, Ppid: 1, Pgrp: 1000, Start: 100}
		cValid := harness.SupervisedProc{Pid: 1100, Ppid: 1000, Pgrp: 1100, Start: 120}

		t.Run("symlinked_worker_with_resolved_sibling_helper_is_accepted", func(t *testing.T) {
			runSingleCheck(t, wValid, cValid, symlinkCodex, true, func(int) (string, bool) { return realHost, true }, true)
		})
		t.Run("pre_execve_worker_image_not_negatively_cached_before_execve_into_helper", func(t *testing.T) {
			runSingleCheck(t, wValid, cValid, realCodex, true, func(poll int) (string, bool) {
				if poll == 1 {
					return realCodex, true // still pre-execve right after fork
				}
				return realHost, true
			}, true)
		})
		t.Run("cross_dir_symlink_to_non_helper_in_pkg_dir_is_rejected", func(t *testing.T) {
			runSingleCheck(t, wValid, cValid, realCodex, true, func(int) (string, bool) { return evilSymlinkToSleep, true }, false)
		})
		t.Run("impostor_in_worker_symlink_parent_dir_is_rejected", func(t *testing.T) {
			impostorInLocalBin := filepath.Join(localBin, "codex-code-mode-host")
			if err := os.WriteFile(impostorInLocalBin, []byte("impostor"), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Remove(impostorInLocalBin) })
			runSingleCheck(t, wValid, cValid, symlinkCodex, true, func(int) (string, bool) { return impostorInLocalBin, true }, false)
		})
		t.Run("unlinked_symlink_fails_closed", func(t *testing.T) {
			unlinkedHost := filepath.Join(localBin, "codex-code-mode-host")
			if err := os.Symlink(realHost, unlinkedHost); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(unlinkedHost); err != nil {
				t.Fatal(err)
			}
			runSingleCheck(t, wValid, cValid, symlinkCodex, true, func(int) (string, bool) { return unlinkedHost, true }, false)
		})
		t.Run("same_basename_in_wrong_directory_is_rejected", func(t *testing.T) {
			runSingleCheck(t, wValid, cValid, realCodex, true, func(int) (string, bool) { return evilStandaloneHost, true }, false)
		})
		t.Run("mutable_comm_impostor_running_sleep_is_rejected", func(t *testing.T) {
			runSingleCheck(t, wValid, cValid, realCodex, true, func(int) (string, bool) { return realSleepInPkgDir, true }, false)
		})
		t.Run("grandchild_not_direct_child_of_worker_is_rejected", func(t *testing.T) {
			// Wait: if Ppid is an intermediate shell (1050) under worker (1000), test via PID reuse / non-direct parent:
			nonDirect := harness.SupervisedProc{Pid: 1100, Ppid: 1, Pgrp: 1000, Start: 120}
			runSingleCheck(t, wValid, nonDirect, realCodex, true, func(int) (string, bool) { return realHost, true }, false)
		})
		t.Run("missing_worker_or_child_generation_fails_closed", func(t *testing.T) {
			wZero := harness.SupervisedProc{Pid: 1000, Ppid: 1, Pgrp: 1000, Start: 0}
			runSingleCheck(t, wZero, cValid, realCodex, true, func(int) (string, bool) { return realHost, true }, false)

			cZero := harness.SupervisedProc{Pid: 1100, Ppid: 1000, Pgrp: 1100, Start: 0}
			runSingleCheck(t, wValid, cZero, realCodex, true, func(int) (string, bool) { return realHost, true }, false)

			cOlder := harness.SupervisedProc{Pid: 1100, Ppid: 1000, Pgrp: 1100, Start: 99}
			runSingleCheck(t, wValid, cOlder, realCodex, true, func(int) (string, bool) { return realHost, true }, false)
		})
		t.Run("unreadable_exe_under_sandbox_fails_closed", func(t *testing.T) {
			runSingleCheck(t, wValid, cValid, realCodex, true, func(int) (string, bool) { return "", false }, false)
		})

		t.Run("pid_reuse_with_new_start_generation_never_inherits_helper_exemption", func(t *testing.T) {
			restore := harness.SetCodexInterruptDrainTimingForTest(100*time.Millisecond, 8*time.Millisecond)
			defer restore()

			settledPath := filepath.Join(t.TempDir(), "reuse.settled")
			plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
				Workspace:   "/w",
				StateDir:    "/s",
				Model:       "gpt-6.3-astra",
				SettledPath: settledPath,
			})
			if err != nil {
				t.Fatal(err)
			}

			const (
				workerPid = 1000
				reusedPid = 1100
			)
			var mu sync.Mutex
			procs := []harness.SupervisedProc{
				{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
			}
			observeProcs := func() ([]harness.SupervisedProc, bool) {
				mu.Lock()
				defer mu.Unlock()
				return slices.Clone(procs), true
			}
			observeProcExe := func(pid int, start uint64) (string, bool) {
				switch (genKey{pid, start}) {
				case genKey{workerPid, 100}:
					return realCodex, true
				case genKey{reusedPid, 120}:
					return realHost, true // Turn 1: genuine helper at (1100, 120)
				case genKey{reusedPid, 250}:
					return stubSleep, true // Turn 2: PID 1100 reused at new Start 250!
				default:
					return "", false
				}
			}

			msgCh := make(chan harness.DriveMessageDelivery, 2)
			turn1Ready := make(chan struct{})
			turn2Ready := make(chan struct{})
			ack1Done := make(chan harness.DriveMessageAck, 1)
			ack2Done := make(chan harness.DriveMessageAck, 1)

			go func() {
				<-turn1Ready
				r1 := make(chan harness.DriveMessageAck, 1)
				msgCh <- harness.DriveMessageDelivery{
					Message: harness.DriveMessage{ID: "m-0000000000000561", Text: "Turn 1 helper interrupt", Interrupt: true},
					Reply:   r1,
				}
				ack1Done <- <-r1

				<-turn2Ready
				r2 := make(chan harness.DriveMessageAck, 1)
				msgCh <- harness.DriveMessageDelivery{
					Message: harness.DriveMessage{ID: "m-0000000000000562", Text: "Turn 2 reused PID must block", Interrupt: true},
					Reply:   r2,
				}
				ack2Done <- <-r2
				_ = os.WriteFile(settledPath, []byte("1\n"), 0o600)
			}()

			_, _, _, driveErr := runFakeCodexLivePeerWithProcsAndExe(
				t, context.Background(), plan, "Turn 1", settledPath, msgCh, workerPid, observeProcs, observeProcExe,
				func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
					turnStarts := 0
					for {
						f, ok := readPeerFrame(r, rec)
						if !ok {
							return
						}
						switch f.Method {
						case "initialize":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						case "thread/start":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-reuse"}}})
						case "mcpServerStatus/list":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
						case "turn/start":
							turnStarts++
							if turnStarts == 1 {
								mu.Lock()
								procs = []harness.SupervisedProc{
									{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
									{Pid: reusedPid, Ppid: workerPid, Pgrp: reusedPid, Start: 120},
								}
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
								close(turn1Ready)
							} else {
								// Helper exited and PID 1100 was recycled for a real command at Start=250!
								mu.Lock()
								procs = []harness.SupervisedProc{
									{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
									{Pid: reusedPid, Ppid: workerPid, Pgrp: reusedPid, Start: 250},
								}
								mu.Unlock()
								writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-2"}}})
								close(turn2Ready)
							}
						case "turn/interrupt":
							var ip struct {
								TurnID string `json:"turnId"`
							}
							_ = json.Unmarshal(f.Params, &ip)
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							writeFrame(map[string]any{
								"method": "turn/completed",
								"params": map[string]any{"threadId": "tid-reuse", "turn": map[string]any{"id": ip.TurnID, "status": "interrupted"}},
							})
						case "thread/backgroundTerminals/list":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
						case "thread/unsubscribe":
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
							return
						}
					}
				})

			if driveErr != nil {
				t.Fatalf("DriveLaunch: %v", driveErr)
			}
			if ack1 := <-ack1Done; !ack1.OK || ack1.Delivery != "interrupted_and_sent" {
				t.Fatalf("Turn 1 helper ack = %+v, want OK=true", ack1)
			}
			if ack2 := <-ack2Done; ack2.OK || ack2.Code != "undrained" || !ack2.Undelivered {
				t.Fatalf("Turn 2 reused PID ack = %+v, want OK=false Code=undrained Undelivered=true", ack2)
			}
		})
	})

	t.Run("ephemeral_fork_single_shot_preserves_live_context_across_interrupt_and_steer", func(t *testing.T) {
		restore := harness.SetCodexInterruptDrainTimingForTest(2*time.Second, 5*time.Millisecond)
		defer restore()

		const parentThreadID = "019a0000-0000-7000-8000-000000000001"
		const forkedThreadID = "019a0000-0000-7000-8000-000000000099"
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			Mode:          harness.LaunchFork,
			ParentSession: parentThreadID,
			Ephemeral:     true,
			Workspace:     "/w",
			StateDir:      "/s",
			Model:         "gpt-6.2-sol",
			Effort:        "low",
		})
		if err != nil {
			t.Fatal(err)
		}

		const (
			workerPid = 1000
			helperPid = 1100
			cmdPid    = 2000
		)
		var mu sync.Mutex
		procs := []harness.SupervisedProc{
			{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
		}
		observeProcs := func() ([]harness.SupervisedProc, bool) {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(procs), true
		}
		observeProcExe := func(pid int, start uint64) (string, bool) {
			switch (genKey{pid, start}) {
			case genKey{workerPid, 100}:
				return stubCodex, true
			case genKey{helperPid, 115}:
				return stubHost, true
			case genKey{cmdPid, 130}:
				return stubSh, true
			default:
				return "", false
			}
		}

		msgCh := make(chan harness.DriveMessageDelivery, 2)
		turn1Ready := make(chan struct{})
		turn2Ready := make(chan struct{})
		ack1Done := make(chan harness.DriveMessageAck, 1)
		ack2Done := make(chan harness.DriveMessageAck, 1)

		go func() {
			<-turn1Ready
			r1 := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000571", Text: "Stop slow check and summarize forked findings", Interrupt: true},
				Reply:   r1,
			}
			ack1Done <- <-r1

			<-turn2Ready
			r2 := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000572", Text: "Include lens tag in report", Interrupt: false},
				Reply:   r2,
			}
			ack2Done <- <-r2
		}()

		var sawEphemeralFork atomic.Bool
		var turnThreadIDs []string
		outPath, _, _, driveErr := runFakeCodexLivePeerWithProcsAndExe(
			t, context.Background(), plan, "Forked Turn 1", "", msgCh, workerPid, observeProcs, observeProcExe,
			func(t *testing.T, _ string, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				turnStarts := 0
				terminated := false
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/fork":
						var fp struct {
							ThreadID  string `json:"threadId"`
							Ephemeral bool   `json:"ephemeral"`
						}
						_ = json.Unmarshal(f.Params, &fp)
						if fp.ThreadID == parentThreadID && fp.Ephemeral {
							sawEphemeralFork.Store(true)
						}
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": forkedThreadID}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						var tp struct {
							ThreadID string `json:"threadId"`
						}
						_ = json.Unmarshal(f.Params, &tp)
						mu.Lock()
						turnThreadIDs = append(turnThreadIDs, tp.ThreadID)
						mu.Unlock()
						turnStarts++
						if turnStarts == 1 {
							mu.Lock()
							procs = []harness.SupervisedProc{
								{Pid: workerPid, Ppid: 1, Pgrp: workerPid, Start: 100},
								{Pid: helperPid, Ppid: workerPid, Pgrp: helperPid, Start: 115},
								{Pid: cmdPid, Ppid: helperPid, Pgrp: cmdPid, Start: 130},
							}
							mu.Unlock()
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-fork-1"}}})
							writeFrame(map[string]any{
								"method": "item/started",
								"params": map[string]any{
									"threadId": forkedThreadID, "turnId": "turn-fork-1",
									"item": map[string]any{"id": "cmd-fork-1", "type": "commandExecution", "processId": "proc-fork-1", "command": "slow-check.sh", "status": "inProgress"},
								},
							})
							close(turn1Ready)
						} else {
							writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-fork-2"}}})
							close(turn2Ready)
						}
					case "turn/interrupt":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": forkedThreadID, "turn": map[string]any{"id": "turn-fork-1", "status": "interrupted"}},
						})
					case "thread/backgroundTerminals/list":
						var data []any
						if !terminated {
							data = []any{map[string]any{"itemId": "cmd-fork-1", "processId": "proc-fork-1", "command": "slow-check.sh", "osPid": cmdPid}}
						}
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": data}})
					case "thread/backgroundTerminals/terminate":
						terminated = true
						mu.Lock()
						procs = slices.DeleteFunc(procs, func(p harness.SupervisedProc) bool { return p.Pid == cmdPid })
						mu.Unlock()
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"terminated": true}})
					case "turn/steer":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turnId": "turn-fork-2"}})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": forkedThreadID, "turnId": "turn-fork-2",
								"item": map[string]any{"id": "m-fork-2", "type": "agentMessage", "text": "Forked ephemeral lens report complete"},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": forkedThreadID, "turn": map[string]any{"id": "turn-fork-2", "status": "completed"}},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		if !sawEphemeralFork.Load() {
			t.Fatal("expected thread/fork with ephemeral=true")
		}
		if ack1 := <-ack1Done; !ack1.OK || ack1.Delivery != "interrupted_and_sent" {
			t.Fatalf("forked single-shot interrupt ack = %+v, want OK=true Delivery=interrupted_and_sent", ack1)
		}
		if ack2 := <-ack2Done; !ack2.OK || ack2.Delivery != "steered" {
			t.Fatalf("forked single-shot subsequent steer ack = %+v, want OK=true Delivery=steered", ack2)
		}
		if !slices.Equal(turnThreadIDs, []string{forkedThreadID, forkedThreadID}) {
			t.Fatalf("turn/start threadIds = %v, want preserved forked thread [%s %s]", turnThreadIDs, forkedThreadID, forkedThreadID)
		}
		reading := cx.ReadStream(harness.StreamReadContext{Ephemeral: true}, outPath)
		if reading.Session != forkedThreadID || reading.End != harness.HeadlessEndTurn || reading.LastMessage != "Forked ephemeral lens report complete" {
			t.Fatalf("ReadStream = %+v, want Session=%s End=turn", reading, forkedThreadID)
		}
	})
}
