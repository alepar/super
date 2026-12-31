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
		Kind:        plan.Driver.Kind,
		Config:      plan.Driver.Config,
		Brief:       strings.NewReader(brief),
		ChildStdin:  inW,
		ChildStdout: outR,
		StreamOut:   outFile,
		Log:         &logBuf,
		SettledPath: settledPath,
		Messages:    messages,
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
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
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
									"item":     map[string]any{"id": "cmd-hang", "type": "commandExecution", "command": "pytest --forever", "status": "inProgress"},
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
		if !sawTurnInterrupt.Load() {
			t.Fatal("expected turn/interrupt before Turn 2 turn/start")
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
