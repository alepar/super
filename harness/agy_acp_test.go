package harness_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alepar/super/harness"
)

type agyRPCFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func readAgyRPCFrame(r *bufio.Reader, recorded *[]agyRPCFrame) (agyRPCFrame, bool) {
	for {
		line, err := r.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			if err != nil {
				return agyRPCFrame{}, false
			}
			continue
		}
		var f agyRPCFrame
		if json.Unmarshal(trimmed, &f) != nil {
			if err != nil {
				return agyRPCFrame{}, false
			}
			continue
		}
		if recorded != nil {
			*recorded = append(*recorded, f)
		}
		return f, true
	}
}

func agyACPProbeCtx(t *testing.T, extraEnv ...string) harness.LaunchContext {
	t.Helper()
	return harness.LaunchContext{
		Dir: t.TempDir(),
		Env: slices.Clone(extraEnv),
		RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
			if slices.Contains(argv, "acp") && slices.Contains(argv, "--help") {
				return []byte("Usage: agy acp [options]\n  --stdio  Use stdio JSON-RPC transport\n"), 0
			}
			return nil, 1
		},
	}
}

func runFakeAgyACPPeer(
	t *testing.T,
	ctx context.Context,
	plan harness.LaunchPlan,
	brief string,
	settledPath string,
	messages <-chan harness.DriveMessageDelivery,
	onInit func(outPath string, hi harness.HeadlessInit) error,
	peerFn func(t *testing.T, outPath string, r *bufio.Reader, writeStdout func(v any), recorded *[]agyRPCFrame),
) (outPath string, recorded []agyRPCFrame, driveErr error) {
	t.Helper()
	if plan.Driver == nil || !plan.Driver.LiveMessage {
		t.Fatalf("expected LaunchPlan.Driver with LiveMessage=true, got %+v", plan.Driver)
	}
	ag := harness.HeadlessFor("agy")

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	outPath = filepath.Join(t.TempDir(), "agy.stdout")
	outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer outFile.Close()

	var logBuf bytes.Buffer
	var writeMu, recMu sync.Mutex
	writeStdout := func(v any) {
		var b []byte
		switch raw := v.(type) {
		case string:
			b = []byte(raw)
		case []byte:
			b = slices.Clone(raw)
		default:
			var err error
			b, err = json.Marshal(v)
			if err != nil {
				t.Errorf("marshal fake agy stdout event: %v", err)
				return
			}
		}
		if len(b) == 0 || b[len(b)-1] != '\n' {
			b = append(b, '\n')
		}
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
		var localRec []agyRPCFrame
		peerFn(t, outPath, br, writeStdout, &localRec)
		recMu.Lock()
		recorded = localRec
		recMu.Unlock()
	}()

	var initCb func(harness.HeadlessInit) error
	if onInit != nil {
		initCb = func(hi harness.HeadlessInit) error { return onInit(outPath, hi) }
	}
	driveErr = ag.DriveLaunch(ctx, harness.HeadlessDriveIO{
		Kind:        plan.Driver.Kind,
		Config:      plan.Driver.Config,
		Brief:       strings.NewReader(brief),
		ChildStdin:  inW,
		ChildStdout: outR,
		StreamOut:   outFile,
		Log:         &logBuf,
		SettledPath: settledPath,
		Messages:    messages,
		OnInit:      initCb,
	})
	_ = inW.Close()
	_ = outR.Close()
	<-peerDone
	recMu.Lock()
	defer recMu.Unlock()
	return outPath, slices.Clone(recorded), driveErr
}

// agyCompleteHandshake handles initialize -> session/new (or resume/load) ->
// session/set_mode -> optional session/set_config_option frames and returns the
// first session/prompt frame alongside the recorded config options.
func agyCompleteHandshake(
	t *testing.T,
	r *bufio.Reader,
	writeStdout func(v any),
	recorded *[]agyRPCFrame,
	sessionID string,
	capabilities map[string]any,
	onBeforeSessionReply func(),
) (firstPrompt agyRPCFrame, sessionMethod string, modeID string, configOpts map[string]string) {
	t.Helper()
	configOpts = map[string]string{}
	if capabilities == nil {
		capabilities = map[string]any{
			"sessionCapabilities": map[string]any{
				"resume": map[string]any{},
				"load":   map[string]any{},
			},
		}
	}

	// 1. initialize
	f, ok := readAgyRPCFrame(r, recorded)
	if !ok || f.Method != "initialize" {
		t.Fatalf("expected initialize, got ok=%v frame=%+v", ok, f)
	}
	writeStdout(map[string]any{
		"jsonrpc": "2.0",
		"id":      f.ID,
		"result": map[string]any{
			"protocolVersion":   1,
			"agentCapabilities": capabilities,
		},
	})

	// 2. session/new | session/resume | session/load
	f, ok = readAgyRPCFrame(r, recorded)
	if !ok || (f.Method != "session/new" && f.Method != "session/resume" && f.Method != "session/load") {
		t.Fatalf("expected session/new|resume|load, got ok=%v frame=%+v", ok, f)
	}
	sessionMethod = f.Method
	if onBeforeSessionReply != nil {
		onBeforeSessionReply()
	}
	writeStdout(map[string]any{
		"jsonrpc": "2.0",
		"id":      f.ID,
		"result": map[string]any{
			"sessionId": sessionID,
			"models": map[string]any{
				"currentModelId": "gemini-4-neon",
			},
		},
	})

	// 3. session/set_mode, optional session/set_config_option(s), until session/prompt
	for {
		f, ok = readAgyRPCFrame(r, recorded)
		if !ok {
			t.Fatal("stdin closed before initial session/prompt")
		}
		switch f.Method {
		case "session/set_mode":
			var p struct {
				ModeID string `json:"modeId"`
			}
			_ = json.Unmarshal(f.Params, &p)
			modeID = p.ModeID
			writeStdout(map[string]any{"jsonrpc": "2.0", "id": f.ID, "result": map[string]any{}})
		case "session/set_config_option":
			var p struct {
				ConfigID string `json:"configId"`
				Value    string `json:"value"`
			}
			_ = json.Unmarshal(f.Params, &p)
			configOpts[p.ConfigID] = p.Value
			writeStdout(map[string]any{"jsonrpc": "2.0", "id": f.ID, "result": map[string]any{}})
		case "session/prompt":
			return f, sessionMethod, modeID, configOpts
		default:
			t.Fatalf("unexpected handshake method %q", f.Method)
		}
	}
}

func countResultEvents(t *testing.T, outPath string) int {
	t.Helper()
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var e struct {
			Event string `json:"event"`
		}
		if json.Unmarshal([]byte(line), &e) == nil && e.Event == "result" {
			count++
		}
	}
	return count
}

func TestAgyACPTransportSelectionProbeCacheAndFallback(t *testing.T) {
	harness.ResetAgyACPProbeCache()
	t.Cleanup(harness.ResetAgyACPProbeCache)

	ag := harness.HeadlessFor("agy")
	if !ag.Spec().Capabilities.LiveMessage.Supported() {
		t.Fatalf("agy LiveMessage capability = %+v, want Supported", ag.Spec().Capabilities.LiveMessage)
	}

	// 1. Offline LaunchContext{}, NoDriver=true, and explicit print fallback preserve print-mode argv.
	baseReq := harness.HeadlessSpawn{
		Workspace: "/repo",
		StateDir:  "/state",
		WF:        "/bin/wf",
		Model:     "gemini-4-carbon-high",
		Writable:  true,
	}
	offlinePlan, err := ag.BuildLaunch(harness.LaunchContext{}, baseReq)
	if err != nil {
		t.Fatalf("offline BuildLaunch: %v", err)
	}
	if offlinePlan.Driver != nil || !slices.Contains(offlinePlan.Argv, "--no-server") || !slices.Contains(offlinePlan.Argv, "stream-json") {
		t.Fatalf("offline BuildLaunch must preserve print-mode argv: %+v", offlinePlan)
	}

	noDrvCtx := agyACPProbeCtx(t)
	noDrvCtx.NoDriver = true
	noDrvPlan, err := ag.BuildLaunch(noDrvCtx, baseReq)
	if err != nil || noDrvPlan.Driver != nil {
		t.Fatalf("NoDriver=true BuildLaunch = %+v, %v; want Driver=nil", noDrvPlan, err)
	}

	explicitNoDrvCtx := agyACPProbeCtx(t, harness.AgyTransportVar+"=acp")
	explicitNoDrvCtx.NoDriver = true
	if _, err := ag.BuildLaunch(explicitNoDrvCtx, baseReq); err == nil ||
		!strings.Contains(err.Error(), "custom HeadlessProcess") ||
		!strings.Contains(err.Error(), "print") {
		t.Fatalf("explicit acp with NoDriver=true err = %v; want actionable print fallback guidance", err)
	}

	offlineExplicitPlan, err := ag.BuildLaunch(harness.LaunchContext{
		Env: []string{harness.AgyTransportVar + "=acp"},
	}, baseReq)
	if err != nil || offlineExplicitPlan.Driver == nil || offlineExplicitPlan.Driver.Kind != "agy-acp-v1" || !offlineExplicitPlan.Driver.LiveMessage {
		t.Fatalf("offline explicit acp (NoDriver=false) = %+v, err=%v; want LiveMessage driver", offlineExplicitPlan, err)
	}

	printPlan, err := ag.BuildLaunch(agyACPProbeCtx(t, harness.AgyTransportVar+"=print"), baseReq)
	if err != nil || printPlan.Driver != nil || !slices.Contains(printPlan.Argv, "--no-server") {
		t.Fatalf("SUPER_WF_AGY_TRANSPORT=print BuildLaunch = %+v, %v; want print-mode", printPlan, err)
	}

	// 2. Invalid SUPER_WF_AGY_TRANSPORT value returns a clear error.
	if _, err := ag.BuildLaunch(agyACPProbeCtx(t, harness.AgyTransportVar+"=bogus"), baseReq); err == nil || !strings.Contains(err.Error(), harness.AgyTransportVar) {
		t.Fatalf("invalid %s error = %v", harness.AgyTransportVar, err)
	}

	// 3. Probe cache hit and mtime invalidation on fake binary path.
	fakeBin := filepath.Join(t.TempDir(), "agy")
	if err := os.WriteFile(fakeBin, []byte("v1"), 0o755); err != nil {
		t.Fatal(err)
	}
	var probes atomic.Int32
	var supportACP atomic.Bool
	supportACP.Store(false)
	probeCtx := harness.LaunchContext{
		Bin: fakeBin,
		Dir: t.TempDir(),
		RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
			probes.Add(1)
			if supportACP.Load() && slices.Contains(argv, "acp") && slices.Contains(argv, "--help") {
				return []byte("Usage: agy acp --stdio\n"), 0
			}
			return []byte("unknown command acp\n"), 1
		},
	}

	p1, err := ag.BuildLaunch(probeCtx, baseReq)
	if err != nil || p1.Driver != nil || probes.Load() != 1 {
		t.Fatalf("first probe (unsupported): plan=%+v err=%v probes=%d", p1, err, probes.Load())
	}
	p2, err := ag.BuildLaunch(probeCtx, baseReq)
	if err != nil || p2.Driver != nil || probes.Load() != 1 {
		t.Fatalf("cached probe must not re-run RunCheck: probes=%d", probes.Load())
	}

	// Explicit acp fails when binary lacks acp --stdio.
	explicitUnavailable := probeCtx
	explicitUnavailable.Env = []string{harness.AgyTransportVar + "=acp"}
	if _, err := ag.BuildLaunch(explicitUnavailable, baseReq); err == nil || !strings.Contains(err.Error(), "acp --stdio") {
		t.Fatalf("explicit acp on unsupported CLI = %v, want error", err)
	}

	// Bump mtime + size on fakeBin -> invalidates probe cache and switches to ACP driver!
	supportACP.Store(true)
	if err := os.WriteFile(fakeBin, []byte("v2-with-acp"), 0o755); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(fakeBin, future, future); err != nil {
		t.Fatal(err)
	}
	p3, err := ag.BuildLaunch(probeCtx, baseReq)
	if err != nil {
		t.Fatalf("upgraded BuildLaunch: %v", err)
	}
	if probes.Load() != 2 || p3.Driver == nil || p3.Driver.Harness != "agy" || p3.Driver.Kind != "agy-acp-v1" || !p3.Driver.LiveMessage {
		t.Fatalf("expected invalidated cache to select agy-acp-v1 driver: probes=%d driver=%+v", probes.Load(), p3.Driver)
	}
	if slices.Contains(p3.Argv, "--agent") {
		t.Fatalf("agy acp argv must never pass --agent: %v", p3.Argv)
	}
	wantACPArgv := []string{"agy", "acp", "--stdio", "--dangerously-skip-permissions", "--add-dir", "/state"}
	if !slices.Equal(p3.Argv, wantACPArgv) {
		t.Fatalf("agy acp argv = %v, want %v", p3.Argv, wantACPArgv)
	}

	// 4. SkillsNone: falls back to print mode (--disable-slash-commands) under auto, errors under explicit acp.
	noSkillsReq := baseReq
	noSkillsReq.Tools.Skills = harness.SkillPolicy{Mode: harness.SkillsNone}
	autoNoSkills, err := ag.BuildLaunch(probeCtx, noSkillsReq)
	if err != nil {
		t.Fatalf("auto + SkillsNone BuildLaunch: %v", err)
	}
	if autoNoSkills.Driver != nil || !slices.Contains(autoNoSkills.Argv, "--disable-slash-commands") {
		t.Fatalf("auto + SkillsNone must fall back to print mode: %+v", autoNoSkills)
	}
	explicitACP := probeCtx
	explicitACP.Env = []string{harness.AgyTransportVar + "=acp"}
	if _, err := ag.BuildLaunch(explicitACP, noSkillsReq); err == nil || !strings.Contains(err.Error(), "--disable-slash-commands") {
		t.Fatalf("explicit acp + SkillsNone = %v, want --disable-slash-commands error", err)
	}
}

func TestAgyACPLifecycleFreshAndResumeStreamNormalization(t *testing.T) {
	harness.ResetAgyACPProbeCache()
	t.Cleanup(harness.ResetAgyACPProbeCache)

	ag := harness.HeadlessFor("agy")

	t.Run("fresh launch splits model effort and normalizes init step_update result", func(t *testing.T) {
		plan, err := ag.BuildLaunch(agyACPProbeCtx(t), harness.HeadlessSpawn{
			Workspace: "/repo",
			StateDir:  "/state",
			WF:        "/bin/wf",
			Model:     "gemini-4-carbon-high",
			Writable:  true,
		})
		if err != nil {
			t.Fatal(err)
		}

		var initObserved bool
		var midToolActivity, midTurnActivity harness.TurnActivity

		outPath, _, driveErr := runFakeAgyACPPeer(
			t,
			context.Background(),
			plan,
			"Implement feature X",
			"",
			nil,
			func(outPath string, _ harness.HeadlessInit) error {
				initObserved = true
				if act := ag.ReadActivity(outPath); act != harness.ActivityUnknown {
					t.Errorf("ReadActivity right after init = %v, want ActivityUnknown", act)
				}
				return nil
			},
			func(t *testing.T, outPath string, r *bufio.Reader, writeStdout func(v any), recorded *[]agyRPCFrame) {
				prompt1, sessMethod, modeID, cfgOpts := agyCompleteHandshake(t, r, writeStdout, recorded, "sess-acp-1", nil, nil)
				if sessMethod != "session/new" || modeID != "auto" {
					t.Errorf("handshake method=%q mode=%q, want session/new + auto", sessMethod, modeID)
				}
				if cfgOpts["model"] != "gemini-4-carbon" || cfgOpts["thought_level"] != "high" {
					t.Errorf("SplitAgyModelEffort config options = %+v, want model=gemini-4-carbon thought_level=high", cfgOpts)
				}
				var pp struct {
					SessionID string `json:"sessionId"`
					Prompt    []struct {
						Type string `json:"type"`
						Text string `json:"text"`
					} `json:"prompt"`
				}
				_ = json.Unmarshal(prompt1.Params, &pp)
				if pp.SessionID != "sess-acp-1" || len(pp.Prompt) != 1 || pp.Prompt[0].Text != "Implement feature X" {
					t.Errorf("initial session/prompt params = %+v", pp)
				}

				// Thought chunk + open tool_call -> ActivityTool.
				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "sess-acp-1",
						"update": map[string]any{
							"sessionUpdate": "agent_thought_chunk",
							"content":       map[string]any{"type": "text", "text": "Checking tests..."},
						},
					},
				})
				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "sess-acp-1",
						"update": map[string]any{
							"sessionUpdate": "tool_call",
							"toolCallId":    "tc-1",
							"name":          "run_command",
							"status":        "in_progress",
							"args":          map[string]any{"CommandLine": "go test ./..."},
						},
					},
				})
				for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
					if ag.ReadActivity(outPath) == harness.ActivityTool {
						break
					}
				}
				midToolActivity = ag.ReadActivity(outPath)

				// Tool completes + usage_update + two message chunks with same messageId -> ActivityModelTurn.
				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "sess-acp-1",
						"update": map[string]any{
							"sessionUpdate": "tool_call_update",
							"toolCallId":    "tc-1",
							"status":        "completed",
						},
					},
				})
				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "sess-acp-1",
						"update": map[string]any{
							"sessionUpdate": "usage_update",
							"_meta": map[string]any{
								"antigravity": map[string]any{
									"turnUsage": map[string]any{
										"inputTokens":      120,
										"outputTokens":     30,
										"cachedReadTokens": 500,
										"thoughtTokens":    12,
										"totalTokens":      662,
									},
								},
							},
						},
					},
				})
				for _, chunk := range []string{"All tests ", "are green."} {
					writeStdout(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "sess-acp-1",
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"messageId":     "msg-1",
								"content":       map[string]any{"type": "text", "text": chunk},
							},
						},
					})
				}
				for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
					if ag.ReadActivity(outPath) == harness.ActivityModelTurn && ag.ReadTail(outPath).LastMessage == "All tests are green." {
						break
					}
				}
				midTurnActivity = ag.ReadActivity(outPath)

				// Complete session/prompt with cumulative turn usage matching usage_update.
				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"id":      prompt1.ID,
					"result": map[string]any{
						"stopReason": "end_turn",
						"usage": map[string]any{
							"inputTokens":      120,
							"outputTokens":     30,
							"cachedReadTokens": 500,
							"thoughtTokens":    12,
							"totalTokens":      662,
						},
					},
				})
			},
		)
		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		if !initObserved {
			t.Fatal("OnInit callback was not invoked")
		}
		if midToolActivity != harness.ActivityTool {
			t.Fatalf("mid-tool ReadActivity = %v, want ActivityTool", midToolActivity)
		}
		if midTurnActivity != harness.ActivityModelTurn {
			t.Fatalf("mid-turn ReadActivity = %v, want ActivityModelTurn", midTurnActivity)
		}
		if endAct := ag.ReadActivity(outPath); endAct != harness.ActivityEnded {
			t.Fatalf("final ReadActivity = %v, want ActivityEnded", endAct)
		}
		if nRes := countResultEvents(t, outPath); nRes != 1 {
			t.Fatalf("result event count = %d, want 1", nRes)
		}

		got := ag.ReadStream(harness.StreamReadContext{}, outPath)
		if got.Session != "sess-acp-1" || got.End != harness.HeadlessEndTurn || got.Detail != "end_turn" {
			t.Fatalf("ReadStream end/session = %+v", got)
		}
		if got.LastTool != `run_command {"CommandLine":"go test ./..."}` || got.LastMessage != "All tests are green." {
			t.Fatalf("ReadStream tool/message = (%q, %q)", got.LastTool, got.LastMessage)
		}
		if got.Usage.Model != "gemini-4-carbon-high" || got.Usage.InputTokens != 120 || got.Usage.OutputTokens != 30 ||
			got.Usage.CacheReadTokens != 500 || got.Usage.ReasoningTokens != 12 || got.Usage.TotalTokens != 150 || got.Tokens != 150 {
			t.Fatalf("ReadStream usage = %+v (tokens=%d)", got.Usage, got.Tokens)
		}
		tail := ag.ReadTail(outPath)
		if tail.End != harness.HeadlessEndTurn || tail.LastTool != got.LastTool || tail.LastMessage != got.LastMessage {
			t.Fatalf("ReadTail = %+v", tail)
		}
	})

	t.Run("resume prefers session/resume and falls back to session/load while ignoring replayed history", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			caps       map[string]any
			wantMethod string
		}{
			{
				name: "session/resume supported",
				caps: map[string]any{
					"sessionCapabilities": map[string]any{"resume": map[string]any{}, "load": map[string]any{}},
				},
				wantMethod: "session/resume",
			},
			{
				name: "session/load fallback when resume absent",
				caps: map[string]any{
					"sessionCapabilities": map[string]any{"load": map[string]any{}},
				},
				wantMethod: "session/load",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				plan, err := ag.BuildLaunch(agyACPProbeCtx(t), harness.HeadlessSpawn{
					Workspace:     "/repo",
					StateDir:      "/state",
					Mode:          harness.LaunchResume,
					ParentSession: "prior-conv-99",
					Model:         "inherit",
					Effort:        "medium",
					Writable:      true,
				})
				if err != nil {
					t.Fatal(err)
				}
				outPath, _, driveErr := runFakeAgyACPPeer(
					t,
					context.Background(),
					plan,
					"Continue resumed work",
					"",
					nil,
					nil,
					func(t *testing.T, _ string, r *bufio.Reader, writeStdout func(v any), recorded *[]agyRPCFrame) {
						prompt1, sessMethod, _, cfgOpts := agyCompleteHandshake(
							t, r, writeStdout, recorded, "prior-conv-99", tc.caps,
							func() {
								// Simulate historical replay during session/load; must NOT enter this invocation's usage!
								writeStdout(map[string]any{
									"jsonrpc": "2.0",
									"method":  "session/update",
									"params": map[string]any{
										"sessionId": "prior-conv-99",
										"update": map[string]any{
											"sessionUpdate": "usage_update",
											"_meta": map[string]any{
												"antigravity": map[string]any{
													"turnUsage": map[string]any{"inputTokens": 99999, "outputTokens": 8888},
												},
											},
										},
									},
								})
							},
						)
						if sessMethod != tc.wantMethod {
							t.Errorf("resume method = %q, want %q", sessMethod, tc.wantMethod)
						}
						if _, hasModel := cfgOpts["model"]; hasModel || cfgOpts["thought_level"] != "medium" {
							t.Errorf("inherit + medium configOpts = %+v", cfgOpts)
						}
						writeStdout(map[string]any{
							"jsonrpc": "2.0",
							"id":      prompt1.ID,
							"result": map[string]any{
								"stopReason": "end_turn",
								"usage":      map[string]any{"inputTokens": 50, "outputTokens": 10, "cachedReadTokens": 200},
							},
						})
					},
				)
				if driveErr != nil {
					t.Fatalf("resume DriveLaunch: %v", driveErr)
				}
				got := ag.ReadStream(harness.StreamReadContext{}, outPath)
				if got.Session != "prior-conv-99" || got.Usage.InputTokens != 50 || got.Usage.OutputTokens != 10 || got.Usage.CacheReadTokens != 200 {
					t.Fatalf("resumed ReadStream = %+v, want only new turn usage 50/10/200", got)
				}
			})
		}
	})

	t.Run("subsequent step_update clears stale End and Detail in ReadTail", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "multi.stdout")
		raw := strings.Join([]string{
			`{"event":"init","conversation_id":"c1","init":{"conversation_id":"c1"}}`,
			`{"event":"result","result":{"status":"ERROR","error":"old transient error"}}`,
			`{"event":"step_update","step_update":{"step_index":2,"state":"ACTIVE","step_type":"agent_response","text_delta":"Resumed clean turn"}}`,
		}, "\n") + "\n"
		if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		tail := ag.ReadTail(p)
		if tail.End != harness.HeadlessEndNone || tail.Detail != "" || tail.LastMessage != "Resumed clean turn" {
			t.Fatalf("ReadTail after step_update = %+v, want End=None Detail=\"\"", tail)
		}
	})
}

func TestAgyACPGentleConcurrentSteerSuppressesIntermediateResultAndSumsUsage(t *testing.T) {
	harness.ResetAgyACPProbeCache()
	t.Cleanup(harness.ResetAgyACPProbeCache)

	ag := harness.HeadlessFor("agy")
	plan, err := ag.BuildLaunch(agyACPProbeCtx(t), harness.HeadlessSpawn{
		Workspace: "/repo",
		StateDir:  "/state",
		Model:     "gemini-4-neon",
		Effort:    "high",
		Writable:  true,
	})
	if err != nil {
		t.Fatal(err)
	}

	msgCh := make(chan harness.DriveMessageDelivery, 2)
	prompt1Open := make(chan struct{})
	ackCh := make(chan harness.DriveMessageAck, 1)
	go func() {
		<-prompt1Open
		reply := make(chan harness.DriveMessageAck, 1)
		msgCh <- harness.DriveMessageDelivery{
			Message: harness.DriveMessage{
				ID:        "m-0123456789abcdef",
				Text:      "Focus on handler_test.go while build finishes",
				Interrupt: false,
			},
			Reply: reply,
		}
		ackCh <- <-reply
	}()

	var activityWhileSteeredBgOpen harness.TurnActivity

	outPath, _, driveErr := runFakeAgyACPPeer(
		t,
		context.Background(),
		plan,
		"Start long background build",
		"",
		msgCh,
		nil,
		func(t *testing.T, outPath string, r *bufio.Reader, writeStdout func(v any), recorded *[]agyRPCFrame) {
			prompt1, _, _, cfgOpts := agyCompleteHandshake(t, r, writeStdout, recorded, "sess-steer-1", nil, nil)
			if cfgOpts["model"] != "gemini-4-neon" || cfgOpts["thought_level"] != "high" {
				t.Errorf("unsuffixed neon + high configOpts = %+v", cfgOpts)
			}

			// Prompt 1 starts bg:1 tool and emits Turn 1 usage_update + message chunk.
			writeStdout(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "sess-steer-1",
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"messageId":     "msg-turn1",
						"content":       map[string]any{"type": "text", "text": "Starting background build..."},
					},
				},
			})
			writeStdout(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "sess-steer-1",
					"update": map[string]any{
						"sessionUpdate": "tool_call",
						"toolCallId":    "bg:1",
						"name":          "run_command",
						"status":        "in_progress",
						"args":          map[string]any{"CommandLine": "make build"},
					},
				},
			})
			writeStdout(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "sess-steer-1",
					"update": map[string]any{
						"sessionUpdate": "usage_update",
						"_meta": map[string]any{
							"antigravity": map[string]any{
								"turnUsage": map[string]any{
									"inputTokens":      100,
									"outputTokens":     20,
									"cachedReadTokens": 400,
									"thoughtTokens":    5,
									"totalTokens":      525,
								},
							},
						},
					},
				},
			})
			for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
				if ag.ReadActivity(outPath) == harness.ActivityTool {
					break
				}
			}
			close(prompt1Open)

			// Receive concurrent session/prompt (steer) while prompt1 is still open!
			prompt2, ok := readAgyRPCFrame(r, recorded)
			if !ok || prompt2.Method != "session/prompt" {
				t.Fatalf("expected concurrent session/prompt steer, got ok=%v frame=%+v", ok, prompt2)
			}
			var p2 struct {
				Prompt []struct {
					Text string `json:"text"`
				} `json:"prompt"`
			}
			_ = json.Unmarshal(prompt2.Params, &p2)
			if len(p2.Prompt) != 1 || p2.Prompt[0].Text != "Focus on handler_test.go while build finishes" {
				t.Errorf("steered session/prompt params = %+v", p2)
			}

			// Empirically verified agy 1.6.7 behavior: server closes prompt1
			// with stopReason:"end_turn" (~10ms), keeps bg:1 running, and runs prompt2.
			writeStdout(map[string]any{
				"jsonrpc": "2.0",
				"id":      prompt1.ID,
				"result": map[string]any{
					"stopReason": "end_turn",
					"usage": map[string]any{
						"inputTokens":      100,
						"outputTokens":     20,
						"cachedReadTokens": 400,
						"thoughtTokens":    5,
						"totalTokens":      525,
					},
				},
			})
			time.Sleep(25 * time.Millisecond)
			activityWhileSteeredBgOpen = ag.ReadActivity(outPath)
			if nRes := countResultEvents(t, outPath); nRes != 0 {
				t.Errorf("superseded prompt1 completion emitted %d result events, want 0", nRes)
			}

			// Now bg:1 finishes and prompt2 responds and finishes.
			writeStdout(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "sess-steer-1",
					"update": map[string]any{
						"sessionUpdate": "tool_call_update",
						"toolCallId":    "bg:1",
						"status":        "completed",
					},
				},
			})
			writeStdout(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "sess-steer-1",
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"messageId":     "msg-turn2",
						"content":       map[string]any{"type": "text", "text": "Steered to handler_test.go and finished."},
					},
				},
			})
			writeStdout(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "sess-steer-1",
					"update": map[string]any{
						"sessionUpdate": "usage_update",
						"_meta": map[string]any{
							"antigravity": map[string]any{
								"turnUsage": map[string]any{
									"inputTokens":      150,
									"outputTokens":     30,
									"cachedReadTokens": 500,
									"thoughtTokens":    10,
									"totalTokens":      690,
								},
							},
						},
					},
				},
			})
			writeStdout(map[string]any{
				"jsonrpc": "2.0",
				"id":      prompt2.ID,
				"result": map[string]any{
					"stopReason": "end_turn",
					"usage": map[string]any{
						"inputTokens":      150,
						"outputTokens":     30,
						"cachedReadTokens": 500,
						"thoughtTokens":    10,
						"totalTokens":      690,
					},
				},
			})
		},
	)
	if driveErr != nil {
		t.Fatalf("DriveLaunch: %v", driveErr)
	}
	ack := <-ackCh
	if !ack.OK || ack.Delivery != "steered" || ack.ID != "m-0123456789abcdef" {
		t.Fatalf("steer ack = %+v, want OK=true Delivery=steered", ack)
	}
	if activityWhileSteeredBgOpen != harness.ActivityTool {
		t.Fatalf("activity while bg:1 still open after prompt1 superseded = %v, want ActivityTool", activityWhileSteeredBgOpen)
	}
	if nRes := countResultEvents(t, outPath); nRes != 1 {
		t.Fatalf("final result event count = %d, want sole 1", nRes)
	}

	got := ag.ReadStream(harness.StreamReadContext{}, outPath)
	if got.End != harness.HeadlessEndTurn || got.LastMessage != "Steered to handler_test.go and finished." {
		t.Fatalf("steered ReadStream = %+v", got)
	}
	if got.Usage.InputTokens != 250 || got.Usage.OutputTokens != 50 || got.Usage.CacheReadTokens != 900 ||
		got.Usage.ReasoningTokens != 15 || got.Usage.TotalTokens != 300 || got.Usage.UnpricedTurns != 2 {
		t.Fatalf("steered multi-turn usage = %+v, want 250/50/900/15/300 across 2 turns", got.Usage)
	}
}

func TestAgyACPInterruptCancelsOpenToolsAndSettledGuard(t *testing.T) {
	harness.ResetAgyACPProbeCache()
	t.Cleanup(harness.ResetAgyACPProbeCache)

	ag := harness.HeadlessFor("agy")

	t.Run("interrupt cancels open tools, avoids ActivityTool stickiness, and sums partial cancelled usage", func(t *testing.T) {
		plan, err := ag.BuildLaunch(agyACPProbeCtx(t), harness.HeadlessSpawn{
			Workspace: "/repo",
			StateDir:  "/state",
			Model:     "gemini-4-carbon-high",
			Writable:  true,
		})
		if err != nil {
			t.Fatal(err)
		}

		msgCh := make(chan harness.DriveMessageDelivery, 2)
		toolWedged := make(chan struct{})
		ackCh := make(chan harness.DriveMessageAck, 1)
		go func() {
			<-toolWedged
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{
					ID:        "m-deadbeefcafebabe",
					Text:      "Abort wedged command and write summary directly",
					Interrupt: true,
				},
				Reply: reply,
			}
			ackCh <- <-reply
		}()

		var activityAfterCancelBeforeTurn2End harness.TurnActivity

		outPath, _, driveErr := runFakeAgyACPPeer(
			t,
			context.Background(),
			plan,
			"Run potentially wedged command",
			"",
			msgCh,
			nil,
			func(t *testing.T, outPath string, r *bufio.Reader, writeStdout func(v any), recorded *[]agyRPCFrame) {
				prompt1, _, _, _ := agyCompleteHandshake(t, r, writeStdout, recorded, "sess-int-1", nil, nil)

				// Start wedged tool call without emitting usage_update yet.
				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "sess-int-1",
						"update": map[string]any{
							"sessionUpdate": "tool_call",
							"toolCallId":    "tc-wedged",
							"name":          "run_command",
							"status":        "in_progress",
							"args":          map[string]any{"CommandLine": "sleep 3600"},
						},
					},
				})
				for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
					if ag.ReadActivity(outPath) == harness.ActivityTool {
						break
					}
				}
				close(toolWedged)

				// Expect session/cancel notification (no id).
				cancelFrame, ok := readAgyRPCFrame(r, recorded)
				if !ok || cancelFrame.Method != "session/cancel" || len(bytes.TrimSpace(cancelFrame.ID)) != 0 {
					t.Fatalf("expected session/cancel notification, got ok=%v frame=%+v", ok, cancelFrame)
				}

				// Server completes prompt1 with stopReason:"cancelled" and partial usage!
				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"id":      prompt1.ID,
					"result": map[string]any{
						"stopReason": "cancelled",
						"usage": map[string]any{
							"inputTokens":      80,
							"outputTokens":     15,
							"cachedReadTokens": 300,
							"thoughtTokens":    4,
							"totalTokens":      399,
						},
					},
				})

				// Expect follow-up session/prompt immediately after cancel completes.
				prompt2, ok := readAgyRPCFrame(r, recorded)
				if !ok || prompt2.Method != "session/prompt" {
					t.Fatalf("expected follow-up session/prompt after cancel, got ok=%v frame=%+v", ok, prompt2)
				}

				// Verify openTools were marked CANCELLED so ReadActivity is ActivityModelTurn (not stuck in ActivityTool!).
				for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
					if ag.ReadActivity(outPath) == harness.ActivityModelTurn {
						break
					}
				}
				activityAfterCancelBeforeTurn2End = ag.ReadActivity(outPath)

				// Complete prompt2 with usage_update + final response.
				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "sess-int-1",
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"messageId":     "msg-after-int",
							"content":       map[string]any{"type": "text", "text": "Summary written after interrupt."},
						},
					},
				})
				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "sess-int-1",
						"update": map[string]any{
							"sessionUpdate": "usage_update",
							"_meta": map[string]any{
								"antigravity": map[string]any{
									"turnUsage": map[string]any{
										"inputTokens":      120,
										"outputTokens":     25,
										"cachedReadTokens": 450,
										"thoughtTokens":    6,
										"totalTokens":      601,
									},
								},
							},
						},
					},
				})
				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"id":      prompt2.ID,
					"result": map[string]any{
						"stopReason": "end_turn",
						"usage": map[string]any{
							"inputTokens":      120,
							"outputTokens":     25,
							"cachedReadTokens": 450,
							"thoughtTokens":    6,
							"totalTokens":      601,
						},
					},
				})
			},
		)
		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackCh
		if !ack.OK || ack.Delivery != "interrupted_and_sent" {
			t.Fatalf("interrupt ack = %+v, want OK=true Delivery=interrupted_and_sent", ack)
		}
		if activityAfterCancelBeforeTurn2End != harness.ActivityModelTurn {
			t.Fatalf("ReadActivity after session/cancel before Turn 2 end = %v, want ActivityModelTurn (not stuck in ActivityTool)", activityAfterCancelBeforeTurn2End)
		}
		if nRes := countResultEvents(t, outPath); nRes != 1 {
			t.Fatalf("result event count = %d, want sole 1", nRes)
		}
		got := ag.ReadStream(harness.StreamReadContext{}, outPath)
		if got.End != harness.HeadlessEndTurn || got.LastMessage != "Summary written after interrupt." {
			t.Fatalf("interrupted ReadStream = %+v", got)
		}
		if got.Usage.InputTokens != 200 || got.Usage.OutputTokens != 40 || got.Usage.CacheReadTokens != 750 ||
			got.Usage.ReasoningTokens != 10 || got.Usage.TotalTokens != 240 || got.Usage.UnpricedTurns != 2 {
			t.Fatalf("interrupted multi-turn usage = %+v, want 200/40/750/10/240", got.Usage)
		}
	})

	t.Run("settled marker rejects live message with code ended and ctx cancel sends session/cancel", func(t *testing.T) {
		plan, err := ag.BuildLaunch(agyACPProbeCtx(t), harness.HeadlessSpawn{
			Workspace: "/repo",
			StateDir:  "/state",
			Writable:  true,
		})
		if err != nil {
			t.Fatal(err)
		}
		settledPath := filepath.Join(t.TempDir(), "unit.status.settled")
		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turnStarted := make(chan struct{})
		cancelCtx, cancel := context.WithCancel(context.Background())
		defer cancel()

		ackCh := make(chan harness.DriveMessageAck, 1)
		go func() {
			<-turnStarted
			_ = os.WriteFile(settledPath, []byte("1"), 0o600)
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000009", Text: "too late"},
				Reply:   reply,
			}
			ack := <-reply
			ackCh <- ack
			cancel()
		}()

		var sawCancel atomic.Bool
		_, _, driveErr := runFakeAgyACPPeer(
			t,
			cancelCtx,
			plan,
			"Work",
			settledPath,
			msgCh,
			nil,
			func(t *testing.T, _ string, r *bufio.Reader, writeStdout func(v any), recorded *[]agyRPCFrame) {
				_, _, _, _ = agyCompleteHandshake(t, r, writeStdout, recorded, "sess-settled", nil, nil)
				close(turnStarted)
				if f, ok := readAgyRPCFrame(r, recorded); ok && f.Method == "session/cancel" {
					sawCancel.Store(true)
				}
			},
		)
		if !errors.Is(driveErr, context.Canceled) {
			t.Fatalf("driveErr = %v, want context.Canceled", driveErr)
		}
		ack := <-ackCh
		if ack.OK || ack.Code != "ended" {
			t.Fatalf("settled live message ack = %+v, want OK=false Code=ended", ack)
		}
		if !sawCancel.Load() {
			t.Fatal("expected ctx cancellation to send session/cancel before closing stdin")
		}
	})
}

func TestAgyACPPermissionPolicyEvaluatorMatrixAndDeniedActions(t *testing.T) {
	harness.ResetAgyACPProbeCache()
	t.Cleanup(harness.ResetAgyACPProbeCache)

	ag := harness.HeadlessFor("agy")

	type permCase struct {
		rawID      string // exact JSON literal for id (number or string)
		toolName   string
		args       map[string]any
		allowID    string
		denyID     string
		wantOption string
	}

	runPermMatrix := func(t *testing.T, spawn harness.HeadlessSpawn, cases []permCase) (harness.HeadlessReading, []string) {
		t.Helper()
		plan, err := ag.BuildLaunch(agyACPProbeCtx(t), spawn)
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		if slices.Contains(plan.Argv, "--dangerously-skip-permissions") {
			t.Fatalf("policy-gated launch must omit --dangerously-skip-permissions: %v", plan.Argv)
		}

		var gotOptions []string
		var gotRawIDs []string
		outPath, _, driveErr := runFakeAgyACPPeer(
			t,
			context.Background(),
			plan,
			"Run policy matrix",
			"",
			nil,
			nil,
			func(t *testing.T, _ string, r *bufio.Reader, writeStdout func(v any), recorded *[]agyRPCFrame) {
				prompt1, _, modeID, _ := agyCompleteHandshake(t, r, writeStdout, recorded, "sess-perm", nil, nil)
				if modeID != "default" {
					t.Errorf("policy-gated launch set ACPMode=%q, want default", modeID)
				}

				for _, tc := range cases {
					allowID := tc.allowID
					if allowID == "" {
						allowID = "allow"
					}
					denyID := tc.denyID
					if denyID == "" {
						denyID = "deny"
					}
					argsBytes, _ := json.Marshal(tc.args)
					reqLine := `{"jsonrpc":"2.0","id":` + tc.rawID + `,"method":"session/request_permission","params":{"sessionId":"sess-perm","toolCall":{"sessionUpdate":"tool_call","toolCallId":"call-1","name":` + strconv.Quote(tc.toolName) + `,"args":` + string(argsBytes) + `,"status":"pending"},"options":[{"optionId":` + strconv.Quote(allowID) + `,"name":"Allow","kind":"allow_once"},{"optionId":` + strconv.Quote(denyID) + `,"name":"Deny","kind":"reject_once"}]}}`
					writeStdout(reqLine)

					resp, ok := readAgyRPCFrame(r, recorded)
					if !ok {
						t.Fatalf("missing permission response for %s", tc.rawID)
					}
					gotRawIDs = append(gotRawIDs, string(bytes.TrimSpace(resp.ID)))
					var res struct {
						Outcome struct {
							Outcome  string `json:"outcome"`
							OptionID string `json:"optionId"`
						} `json:"outcome"`
					}
					if err := json.Unmarshal(resp.Result, &res); err != nil {
						t.Fatalf("unmarshal permission result %s: %v", resp.Result, err)
					}
					if res.Outcome.Outcome != "selected" {
						t.Errorf("permission outcome = %q, want selected", res.Outcome.Outcome)
					}
					gotOptions = append(gotOptions, res.Outcome.OptionID)
				}

				writeStdout(map[string]any{
					"jsonrpc": "2.0",
					"id":      prompt1.ID,
					"result": map[string]any{
						"stopReason": "end_turn",
						"usage":      map[string]any{"inputTokens": 40, "outputTokens": 10},
					},
				})
			},
		)
		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		for i, tc := range cases {
			if gotRawIDs[i] != tc.rawID {
				t.Errorf("case %d (%s): response ID = %s, want exact %s", i, tc.toolName, gotRawIDs[i], tc.rawID)
			}
			if gotOptions[i] != tc.wantOption {
				t.Errorf("case %d (%s %v): selected option = %q, want %q", i, tc.toolName, tc.args, gotOptions[i], tc.wantOption)
			}
		}
		return ag.ReadStream(harness.StreamReadContext{}, outPath), gotOptions
	}

	t.Run("ConfinedReadOnly disjoint roots enforces WF allow, shell chaining denial, read helpers, Deny > Allow, and denied_actions", func(t *testing.T) {
		reading, _ := runPermMatrix(t, harness.HeadlessSpawn{
			Workspace: "/repo",
			StateDir:  "/state",
			WF:        "/bin/wf",
			Sandbox:   harness.SandboxReadOnly,
			Tools: harness.ToolPolicy{
				// Even if AllowTools attempts to open /repo/** writes or git status --ignored,
				// ConfinedReadOnly workspace denies + explicit DisallowedTools win (Deny > Allow > Default).
				AllowedTools:    []string{"command(git status)", "write_file(/repo/**)"},
				DisallowedTools: []string{"command(git status --ignored)", "schedule"},
			},
		}, []permCase{
			{rawID: `101`, toolName: "run_command", args: map[string]any{"CommandLine": "'/bin/wf' done 'r1' 'u#1' --state-dir '/state'"}, allowID: "opt-allow", denyID: "opt-deny", wantOption: "opt-allow"},
			{rawID: `"perm-str-2"`, toolName: "run_command", args: map[string]any{"CommandLine": "/bin/wf done r1 u#1 && rm -rf /repo"}, allowID: "opt-allow", denyID: "opt-deny", wantOption: "opt-deny"},
			{rawID: `103`, toolName: "run_command", args: map[string]any{"CommandLine": "/bin/wf done; id"}, wantOption: "deny"},
			{rawID: `104`, toolName: "run_command", args: map[string]any{"CommandLine": "/bin/wf done $(whoami)"}, wantOption: "deny"},
			{rawID: `105`, toolName: "run_command", args: map[string]any{"CommandLine": "git status --short"}, wantOption: "allow"},
			{rawID: `106`, toolName: "run_command", args: map[string]any{"CommandLine": "git status --ignored"}, wantOption: "deny"},
			{rawID: `107`, toolName: "read_file", args: map[string]any{"Path": "/repo/src/main.go"}, wantOption: "allow"},
			{rawID: `108`, toolName: "write_file", args: map[string]any{"Path": "/state/runs/r1/out/res.json"}, wantOption: "allow"},
			{rawID: `109`, toolName: "edit_file", args: map[string]any{"Path": "/state/runs/r1/out/res.json"}, wantOption: "allow"},
			{rawID: `110`, toolName: "write_file", args: map[string]any{"Path": "/repo/src/main.go"}, wantOption: "deny"},
			{rawID: `111`, toolName: "list_dir", args: map[string]any{"DirectoryPath": "/repo/src"}, wantOption: "allow"},
			{rawID: `112`, toolName: "grep_search", args: map[string]any{"SearchPath": "/state"}, wantOption: "allow"},
			{rawID: `113`, toolName: "list_dir", args: map[string]any{"DirectoryPath": "/etc"}, wantOption: "deny"},
			{rawID: `114`, toolName: "manage_task", args: map[string]any{"Action": "list"}, wantOption: "allow"},
			{rawID: `115`, toolName: "schedule", args: map[string]any{"Prompt": "ping"}, wantOption: "deny"},
			{rawID: `116`, toolName: "WebFetch", args: map[string]any{"url": "https://example.com"}, wantOption: "deny"},
		})

		if reading.End != harness.HeadlessEndError || !strings.HasPrefix(reading.Detail, "denied: run_command(/bin/wf done r1 u#1 && rm -rf /repo)") {
			t.Fatalf("denied_actions not surfaced on ReadStream: End=%v Detail=%q", reading.End, reading.Detail)
		}
	})

	t.Run("ConfinedReadOnly nested StateDir inside Workspace allows StateDir writes while failing closed on Workspace writes", func(t *testing.T) {
		reading, _ := runPermMatrix(t, harness.HeadlessSpawn{
			Workspace: "/repo",
			StateDir:  "/repo/.wf",
			WF:        "/bin/wf",
			Sandbox:   harness.SandboxWorkspaceWrite,
			Writable:  false,
		}, []permCase{
			{rawID: `1`, toolName: "write_file", args: map[string]any{"Path": "/repo/.wf/runs/r1/out.json"}, wantOption: "allow"},
			{rawID: `2`, toolName: "read_file", args: map[string]any{"Path": "/repo/pkg/a.go"}, wantOption: "allow"},
			{rawID: `3`, toolName: "write_file", args: map[string]any{"Path": "/repo/pkg/a.go"}, wantOption: "deny"},
		})
		if reading.End != harness.HeadlessEndError || reading.Detail != "denied: write_file(/repo/pkg/a.go)" {
			t.Fatalf("nested StateDir ReadStream = %+v", reading)
		}
	})

	t.Run("Writable SandboxWorkspaceWrite checks DenyRules and rejects writes outside Workspace StateDir TmpDir", func(t *testing.T) {
		reading, _ := runPermMatrix(t, harness.HeadlessSpawn{
			Workspace: "/repo",
			StateDir:  "/state",
			TmpDir:    "/short-tmp",
			Writable:  true,
			Sandbox:   harness.SandboxWorkspaceWrite,
			Tools: harness.ToolPolicy{
				DisallowedTools: []string{"command(rm)", "mcp(ext/*)"},
			},
		}, []permCase{
			{rawID: `1`, toolName: "write_file", args: map[string]any{"Path": "/repo/pkg/a.go"}, wantOption: "allow"},
			{rawID: `2`, toolName: "edit_file", args: map[string]any{"Path": "/state/out.json"}, wantOption: "allow"},
			{rawID: `3`, toolName: "write_file", args: map[string]any{"Path": "/short-tmp/scratch.txt"}, wantOption: "allow"},
			{rawID: `4`, toolName: "run_command", args: map[string]any{"CommandLine": "go test ./..."}, wantOption: "allow"},
			{rawID: `5`, toolName: "run_command", args: map[string]any{"CommandLine": "echo ok && rm -rf /repo/pkg"}, wantOption: "deny"},
			{rawID: `6`, toolName: "mcp_ext_drop", args: map[string]any{}, wantOption: "deny"},
			{rawID: `7`, toolName: "write_file", args: map[string]any{"Path": "/etc/hosts"}, wantOption: "deny"},
		})
		if reading.End != harness.HeadlessEndError || !strings.Contains(reading.Detail, "(+2 more)") {
			t.Fatalf("writable SandboxWorkspaceWrite ReadStream = %+v", reading)
		}
	})
}
