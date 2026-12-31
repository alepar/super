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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alepar/super/harness"
)

type claudeStdinFrame struct {
	Type      string `json:"type"`
	RequestID string `json:"request_id"`
	Message   struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"message"`
	Request struct {
		Subtype string `json:"subtype"`
	} `json:"request"`
}

func readClaudeStdinFrame(r *bufio.Reader, recorded *[]claudeStdinFrame) (claudeStdinFrame, bool) {
	line, err := r.ReadBytes('\n')
	if len(bytes.TrimSpace(line)) == 0 && err != nil {
		return claudeStdinFrame{}, false
	}
	var f claudeStdinFrame
	if json.Unmarshal(bytes.TrimSpace(line), &f) != nil {
		return claudeStdinFrame{}, false
	}
	if recorded != nil {
		*recorded = append(*recorded, f)
	}
	return f, true
}

func claudeStreamProbeCtx(t *testing.T, extraEnv ...string) harness.LaunchContext {
	t.Helper()
	return harness.LaunchContext{
		Dir: t.TempDir(),
		Env: slices.Clone(extraEnv),
		RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
			if slices.Contains(argv, "--help") {
				return []byte("Usage: claude [options]\n  --input-format <format>\n  --output-format <format>\n  --replay-user-messages\n"), 0
			}
			return nil, 1
		},
	}
}

func runFakeClaudeStreamPeer(
	t *testing.T,
	ctx context.Context,
	plan harness.LaunchPlan,
	brief string,
	settledPath string,
	messages <-chan harness.DriveMessageDelivery,
	onInit func(outPath string, hi harness.HeadlessInit) error,
	peerFn func(t *testing.T, outPath string, r *bufio.Reader, writeStdout func(v any), recorded *[]claudeStdinFrame),
) (outPath string, recorded []claudeStdinFrame, driveErr error) {
	t.Helper()
	if plan.Driver == nil || !plan.Driver.LiveMessage {
		t.Fatalf("expected LaunchPlan.Driver with LiveMessage=true, got %+v", plan.Driver)
	}
	cl := harness.HeadlessFor("claude")

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	outPath = filepath.Join(t.TempDir(), "claude.stdout")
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
				t.Errorf("marshal fake claude stdout event: %v", err)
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
		var localRec []claudeStdinFrame
		peerFn(t, outPath, br, writeStdout, &localRec)
		recMu.Lock()
		recorded = localRec
		recMu.Unlock()
	}()

	var initCb func(harness.HeadlessInit) error
	if onInit != nil {
		initCb = func(hi harness.HeadlessInit) error { return onInit(outPath, hi) }
	}
	driveErr = cl.DriveLaunch(ctx, harness.HeadlessDriveIO{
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

func TestClaudeTransportSelectionProbeCacheAndLegacyArgvParity(t *testing.T) {
	harness.ResetClaudeStreamInputProbeCache()
	t.Cleanup(harness.ResetClaudeStreamInputProbeCache)

	cl := harness.HeadlessFor("claude")
	if !cl.Spec().Capabilities.LiveMessage.Supported() {
		t.Fatalf("claude LiveMessage capability = %+v, want Supported", cl.Spec().Capabilities.LiveMessage)
	}

	spawn := harness.HeadlessSpawn{
		Model:       "claude-sonnet-4-6",
		Effort:      "high",
		Session:     "u-legacy-check",
		Workspace:   "/w",
		StateDir:    "/s",
		WF:          "/bin/wf",
		Writable:    true,
		Sandbox:     harness.SandboxWorkspaceWrite,
		SettledPath: "/s/u.status.settled",
		Tools: harness.ToolPolicy{
			MCP:             harness.MCPPolicy{Mode: harness.MCPOnly, Config: "/etc/mcp.json"},
			BuiltinTools:    []string{"Read", "Bash"},
			Skills:          harness.SkillPolicy{Mode: harness.SkillsNone},
			AllowedTools:    []string{"WebSearch"},
			DisallowedTools: []string{"WebFetch"},
		},
	}

	// 1. Offline LaunchContext{} (no RunCheck) preserves exact legacy argv with Driver == nil.
	legacyPlan, err := cl.BuildLaunch(harness.LaunchContext{}, spawn)
	if err != nil {
		t.Fatalf("offline BuildLaunch: %v", err)
	}
	if legacyPlan.Driver != nil {
		t.Fatalf("offline LaunchContext{} unexpectedly set Driver: %+v", legacyPlan.Driver)
	}
	if slices.Contains(legacyPlan.Argv, "--input-format") || slices.Contains(legacyPlan.Argv, "--replay-user-messages") {
		t.Fatalf("offline LaunchContext{} unexpectedly added stream-json input flags: %v", legacyPlan.Argv)
	}

	// 2. SUPER_WF_CLAUDE_TRANSPORT=pipe skips probing completely and matches legacy argv 1:1.
	var pipeProbes atomic.Int32
	pipeCtx := harness.LaunchContext{
		Dir: t.TempDir(),
		Env: []string{harness.ClaudeTransportVar + "=pipe"},
		RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
			pipeProbes.Add(1)
			return []byte("--input-format --replay-user-messages"), 0
		},
	}
	pipePlan, err := cl.BuildLaunch(pipeCtx, spawn)
	if err != nil {
		t.Fatalf("pipe BuildLaunch: %v", err)
	}
	if pipeProbes.Load() != 0 || pipePlan.Driver != nil || !slices.Equal(pipePlan.Argv, legacyPlan.Argv) || !slices.Equal(pipePlan.Env, legacyPlan.Env) {
		t.Fatalf("pipe LaunchPlan diverged from legacy plan:\n got argv=%v env=%v driver=%+v probes=%d\nwant argv=%v env=%v",
			pipePlan.Argv, pipePlan.Env, pipePlan.Driver, pipeProbes.Load(), legacyPlan.Argv, legacyPlan.Env)
	}

	// 3. NoDriver=true under auto skips probing and preserves exact legacy argv,
	// while explicit SUPER_WF_CLAUDE_TRANSPORT=stream-json with NoDriver=true fails
	// promptly with actionable fallback guidance; offline plan construction
	// (NoDriver=false, RunCheck=nil) with explicit stream-json still succeeds.
	noDrvCtx := claudeStreamProbeCtx(t)
	noDrvCtx.NoDriver = true
	noDrvPlan, err := cl.BuildLaunch(noDrvCtx, spawn)
	if err != nil || noDrvPlan.Driver != nil || !slices.Equal(noDrvPlan.Argv, legacyPlan.Argv) {
		t.Fatalf("NoDriver=true LaunchPlan = %+v, err=%v; want Driver=nil matching legacy argv", noDrvPlan, err)
	}
	explicitNoDrvCtx := claudeStreamProbeCtx(t, harness.ClaudeTransportVar+"=stream-json")
	explicitNoDrvCtx.NoDriver = true
	if _, err := cl.BuildLaunch(explicitNoDrvCtx, spawn); err == nil ||
		!strings.Contains(err.Error(), "custom HeadlessProcess") ||
		!strings.Contains(err.Error(), "pipe") {
		t.Fatalf("explicit stream-json with NoDriver=true err = %v; want actionable pipe fallback guidance", err)
	}
	offlineExplicitPlan, err := cl.BuildLaunch(harness.LaunchContext{
		Env: []string{harness.ClaudeTransportVar + "=stream-json"},
	}, spawn)
	if err != nil || offlineExplicitPlan.Driver == nil || offlineExplicitPlan.Driver.Kind != "claude-stream-json-v1" || !offlineExplicitPlan.Driver.LiveMessage {
		t.Fatalf("offline explicit stream-json (NoDriver=false) = %+v, err=%v; want LiveMessage driver", offlineExplicitPlan, err)
	}

	// 4. Probe cache hit, mtime invalidation, and exact flag insertion right before --output-format.
	binPath := filepath.Join(t.TempDir(), "claude")
	if err := os.WriteFile(binPath, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	var autoProbes atomic.Int32
	helpOut := "Usage: claude\n  --input-format <fmt>\n  --replay-user-messages\n"
	helpExit := 0
	autoCtx := harness.LaunchContext{
		Bin: binPath,
		Dir: t.TempDir(),
		RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
			if slices.Contains(argv, "--help") {
				autoProbes.Add(1)
				return []byte(helpOut), helpExit
			}
			return nil, 1
		},
	}
	spawnWithBin := spawn
	spawnWithBin.Bin = binPath

	streamPlan1, err := cl.BuildLaunch(autoCtx, spawnWithBin)
	if err != nil {
		t.Fatalf("auto BuildLaunch 1: %v", err)
	}
	if streamPlan1.Driver == nil || streamPlan1.Driver.Harness != "claude" || streamPlan1.Driver.Kind != "claude-stream-json-v1" || !streamPlan1.Driver.LiveMessage {
		t.Fatalf("expected claude-stream-json-v1 LiveMessage driver, got %+v", streamPlan1.Driver)
	}
	if autoProbes.Load() != 1 {
		t.Fatalf("autoProbes = %d, want 1", autoProbes.Load())
	}

	// Removing "--input-format stream-json --replay-user-messages" from streamPlan1.Argv
	// must reproduce legacyPlan.Argv (with argv[0]=binPath) identically in flag order!
	wantStreamArgv := slices.Clone(legacyPlan.Argv)
	wantStreamArgv[0] = binPath
	outIdx := slices.Index(wantStreamArgv, "--output-format")
	if outIdx < 0 {
		t.Fatalf("missing --output-format in legacy argv: %v", wantStreamArgv)
	}
	wantStreamArgv = slices.Insert(wantStreamArgv, outIdx, "--input-format", "stream-json", "--replay-user-messages")
	if !slices.Equal(streamPlan1.Argv, wantStreamArgv) {
		t.Fatalf("stream-json argv mismatch:\n got %v\nwant %v", streamPlan1.Argv, wantStreamArgv)
	}
	if !slices.Equal(streamPlan1.Env, legacyPlan.Env) {
		t.Fatalf("stream-json env = %v, want %v", streamPlan1.Env, legacyPlan.Env)
	}

	// Second call hits cache without re-running claude --help.
	streamPlan2, err := cl.BuildLaunch(autoCtx, spawnWithBin)
	if err != nil || streamPlan2.Driver == nil || autoProbes.Load() != 1 {
		t.Fatalf("cached BuildLaunch 2: driver=%+v err=%v probes=%d", streamPlan2.Driver, err, autoProbes.Load())
	}

	// Bumping mtime invalidates cache; missing --replay-user-messages falls back to pipe in auto mode
	// and errors under explicit SUPER_WF_CLAUDE_TRANSPORT=stream-json.
	helpOut = "Usage: claude\n  --input-format <fmt>\n" // missing --replay-user-messages
	future := time.Now().Add(3 * time.Second)
	if err := os.Chtimes(binPath, future, future); err != nil {
		t.Fatal(err)
	}
	fallbackPlan, err := cl.BuildLaunch(autoCtx, spawnWithBin)
	if err != nil {
		t.Fatalf("BuildLaunch after mtime bump: %v", err)
	}
	if autoProbes.Load() != 2 || fallbackPlan.Driver != nil {
		t.Fatalf("expected fallback Driver=nil after mtime bump, got driver=%+v probes=%d", fallbackPlan.Driver, autoProbes.Load())
	}

	explicitStreamCtx := autoCtx
	explicitStreamCtx.Env = []string{harness.ClaudeTransportVar + "=stream-json"}
	if _, err := cl.BuildLaunch(explicitStreamCtx, spawnWithBin); err == nil {
		t.Fatal("expected explicit SUPER_WF_CLAUDE_TRANSPORT=stream-json to error when --replay-user-messages is unsupported")
	}

	// 5. LaunchBridgeSeed stays 1-turn untouched even under explicit SUPER_WF_CLAUDE_TRANSPORT=stream-json.
	seedReq := harness.HeadlessSpawn{
		Bin:           binPath,
		Mode:          harness.LaunchBridgeSeed,
		ParentSession: "parent-sess",
		Session:       "seed-sess",
		Workspace:     "/w",
		StateDir:      "/s",
	}
	seedLegacy, err := cl.BuildLaunch(harness.LaunchContext{}, seedReq)
	if err != nil {
		t.Fatal(err)
	}
	seedExplicit, err := cl.BuildLaunch(harness.LaunchContext{
		Env: []string{harness.ClaudeTransportVar + "=stream-json"},
	}, seedReq)
	if err != nil {
		t.Fatalf("LaunchBridgeSeed under stream-json: %v", err)
	}
	if seedExplicit.Driver != nil || !slices.Equal(seedExplicit.Argv, seedLegacy.Argv) {
		t.Fatalf("LaunchBridgeSeed changed under stream-json:\n got %+v\nwant %+v", seedExplicit, seedLegacy)
	}

	// 6. Invalid SUPER_WF_CLAUDE_TRANSPORT fails with a clear error.
	if _, err := cl.BuildLaunch(harness.LaunchContext{
		Env: []string{harness.ClaudeTransportVar + "=bogus"},
	}, spawn); err == nil {
		t.Fatal("expected invalid SUPER_WF_CLAUDE_TRANSPORT to return an error")
	}
}

func TestClaudeStreamDriverSingleTurnAndEarlySettle(t *testing.T) {
	harness.ResetClaudeStreamInputProbeCache()
	t.Cleanup(harness.ResetClaudeStreamInputProbeCache)

	cl := harness.HeadlessFor("claude")
	ctx := claudeStreamProbeCtx(t)

	t.Run("single-turn normal completion with tool_result user array", func(t *testing.T) {
		plan, err := cl.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Model:     "claude-sonnet-4-6",
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}

		var stdinEOFObserved atomic.Bool
		outPath, rec, driveErr := runFakeClaudeStreamPeer(t, context.Background(), plan, "Solve task 1", "", nil, nil,
			func(t *testing.T, _ string, r *bufio.Reader, writeStdout func(v any), rec *[]claudeStdinFrame) {
				f, ok := readClaudeStdinFrame(r, rec)
				if !ok || f.Type != "user" || f.Message.Role != "user" || f.Message.Content != "Solve task 1" {
					t.Errorf("unexpected initial stdin frame: ok=%v frame=%+v", ok, f)
					return
				}
				writeStdout(`{"type":"system","subtype":"init","session_id":"cl-sess-1","model":"claude-sonnet-4-6","mcp_servers":[],"tools":["Read","Bash"]}`)
				writeStdout(`{"type":"user","message":{"role":"user","content":"Solve task 1"},"session_id":"cl-sess-1","parent_tool_use_id":null,"isReplay":true}`)
				writeStdout(`{"type":"stream_event","event":{"type":"message_start"}}`)
				writeStdout(`{"type":"assistant","message":{"id":"m1","model":"claude-sonnet-4-6","usage":{"input_tokens":100,"cache_creation_input_tokens":500,"cache_read_input_tokens":2000,"output_tokens":30},"content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{"command":"wf status"}}]}}`)
				// Tool result user event (array content) must NOT confuse unreplayedMsgs tracking.
				writeStdout(`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok"}]}}`)
				writeStdout(`{"type":"assistant","message":{"id":"m2","model":"claude-sonnet-4-6","usage":{"input_tokens":20,"cache_creation_input_tokens":0,"cache_read_input_tokens":2600,"output_tokens":40},"content":[{"type":"text","text":"Task 1 complete."}]}}`)
				writeStdout(`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","session_id":"cl-sess-1","num_turns":2,"total_cost_usd":0.03,"usage":{"input_tokens":120,"cache_creation_input_tokens":500,"cache_read_input_tokens":4600,"output_tokens":70}}`)

				// Driver must close ChildStdin promptly once final result is written.
				if _, ok := readClaudeStdinFrame(r, rec); !ok {
					stdinEOFObserved.Store(true)
				}
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		if !stdinEOFObserved.Load() || len(rec) != 1 {
			t.Fatalf("expected ChildStdin closed after 1 user frame, got eof=%v frames=%+v", stdinEOFObserved.Load(), rec)
		}
		rawOut, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(rawOut, []byte("wf_superseded")) {
			t.Fatalf("single-turn final result must not contain wf_superseded:\n%s", rawOut)
		}
		reading := cl.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndTurn || reading.Session != "cl-sess-1" || reading.LastMessage != "Task 1 complete." {
			t.Fatalf("ReadStream = %+v", reading)
		}
		if reading.Usage.InputTokens != 120 || reading.Usage.CacheWriteTokens != 500 || reading.Usage.CacheReadTokens != 4600 || reading.Usage.OutputTokens != 70 || reading.Usage.TotalTokens != 690 {
			t.Fatalf("ReadStream.Usage = %+v", reading.Usage)
		}
		if gotAct := cl.ReadActivity(outPath); gotAct != harness.ActivityEnded {
			t.Fatalf("ReadActivity = %v, want ActivityEnded", gotAct)
		}
	})

	t.Run("EarlySettle hook exit rejects racing live message and finishes without wf_superseded", func(t *testing.T) {
		settled := filepath.Join(t.TempDir(), "u.status.settled")
		plan, err := cl.BuildLaunch(ctx, harness.HeadlessSpawn{
			Workspace:   "/w",
			StateDir:    "/s",
			SettledPath: settled,
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}

		msgCh := make(chan harness.DriveMessageDelivery, 2)
		hookSettled := make(chan struct{})
		ackChecked := make(chan struct{})
		ackCh := make(chan harness.DriveMessageAck, 1)

		go func() {
			<-hookSettled
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000010", Text: "Late steer after wf done"},
				Reply:   reply,
			}
			ackCh <- <-reply
			close(ackChecked)
		}()

		outPath, rec, driveErr := runFakeClaudeStreamPeer(t, context.Background(), plan, "Run and settle", settled, msgCh, nil,
			func(t *testing.T, _ string, r *bufio.Reader, writeStdout func(v any), rec *[]claudeStdinFrame) {
				if _, ok := readClaudeStdinFrame(r, rec); !ok {
					t.Error("missing initial user frame")
					return
				}
				writeStdout(`{"type":"system","subtype":"init","session_id":"cl-settle-1","model":"claude-sonnet-4-6"}`)
				writeStdout(`{"type":"user","message":{"role":"user","content":"Run and settle"},"isReplay":true}`)
				writeStdout(`{"type":"assistant","message":{"id":"m1","model":"claude-sonnet-4-6","usage":{"input_tokens":80,"output_tokens":20},"content":[{"type":"tool_use","id":"toolu_done","name":"Bash","input":{"command":"wf done"}}]}}`)
				// Simulate wf done writing .settled and Claude's PostToolUse Bash hook stopping with {"continue":false}.
				if err := os.WriteFile(settled, []byte("settled\n"), 0o600); err != nil {
					t.Errorf("write settled: %v", err)
					return
				}
				close(hookSettled)
				<-ackChecked
				writeStdout(`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","session_id":"cl-settle-1","num_turns":1,"total_cost_usd":0.01,"usage":{"input_tokens":80,"output_tokens":20}}`)
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackCh
		if ack.OK || ack.Code != "ended" || ack.ID != "m-0000000000000010" {
			t.Fatalf("settled live message ack = %+v, want OK=false Code=ended", ack)
		}
		if len(rec) != 1 {
			t.Fatalf("settled unit must not write late user message to stdin: frames=%+v", rec)
		}
		rawOut, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(rawOut, []byte("wf_superseded")) {
			t.Fatalf("settled result must not be tagged wf_superseded:\n%s", rawOut)
		}
		if got := cl.ReadStream(harness.StreamReadContext{}, outPath); got.End != harness.HeadlessEndTurn || got.Usage.TotalTokens != 100 {
			t.Fatalf("ReadStream = %+v", got)
		}
	})
}

func TestClaudeStreamDriverGentleMessageMergedAndQueuedMultiTurn(t *testing.T) {
	harness.ResetClaudeStreamInputProbeCache()
	t.Cleanup(harness.ResetClaudeStreamInputProbeCache)

	cl := harness.HeadlessFor("claude")
	ctx := claudeStreamProbeCtx(t)

	t.Run("gentle user message merged into Turn 1 before Turn 1 result", func(t *testing.T) {
		plan, err := cl.BuildLaunch(ctx, harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
		if err != nil {
			t.Fatal(err)
		}

		msgCh := make(chan harness.DriveMessageDelivery, 1)
		midTurn := make(chan struct{})
		ackCh := make(chan harness.DriveMessageAck, 1)

		go func() {
			<-midTurn
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000021", Text: "Also check edge case Y."},
				Reply:   reply,
			}
			ackCh <- <-reply
		}()

		outPath, rec, driveErr := runFakeClaudeStreamPeer(t, context.Background(), plan, "Check X.", "", msgCh, nil,
			func(t *testing.T, _ string, r *bufio.Reader, writeStdout func(v any), rec *[]claudeStdinFrame) {
				f1, ok := readClaudeStdinFrame(r, rec)
				if !ok || f1.Message.Content != "Check X." {
					t.Errorf("frame 1 = %+v", f1)
					return
				}
				writeStdout(`{"type":"system","subtype":"init","session_id":"cl-merge-1","model":"claude-sonnet-4-6"}`)
				writeStdout(`{"type":"user","message":{"role":"user","content":"Check X."},"isReplay":true}`)
				writeStdout(`{"type":"assistant","message":{"id":"m1","model":"claude-sonnet-4-6","usage":{"input_tokens":100,"output_tokens":25},"content":[{"type":"tool_use","id":"t1","name":"Read","input":{"file_path":"x.go"}}]}}`)
				close(midTurn)

				f2, ok := readClaudeStdinFrame(r, rec)
				if !ok || f2.Type != "user" || f2.Message.Content != "Also check edge case Y." {
					t.Errorf("frame 2 = %+v, ok=%v", f2, ok)
					return
				}
				writeStdout(`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"pkg x"}]}}`)
				// Claude merges the queued user message into Turn 1 and replays it BEFORE Turn 1's result.
				writeStdout(`{"type":"user","message":{"role":"user","content":"Also check edge case Y."},"isReplay":true}`)
				writeStdout(`{"type":"assistant","message":{"id":"m2","model":"claude-sonnet-4-6","usage":{"input_tokens":60,"cache_read_input_tokens":125,"output_tokens":35},"content":[{"type":"text","text":"Checked both X and Y in one turn."}]}}`)
				writeStdout(`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","session_id":"cl-merge-1","num_turns":2,"total_cost_usd":0.02,"usage":{"input_tokens":160,"cache_read_input_tokens":125,"output_tokens":60}}`)
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackCh
		if !ack.OK || ack.Delivery != "queued" || ack.ID != "m-0000000000000021" {
			t.Fatalf("ack = %+v, want OK=true Delivery=queued", ack)
		}
		if len(rec) != 2 {
			t.Fatalf("recorded stdin frames = %d, want 2", len(rec))
		}
		rawOut, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(rawOut, []byte("wf_superseded")) {
			t.Fatalf("Turn 1 merged result must be final without wf_superseded:\n%s", rawOut)
		}
		reading := cl.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndTurn || reading.LastMessage != "Checked both X and Y in one turn." || reading.Usage.TotalTokens != 220 {
			t.Fatalf("ReadStream = %+v", reading)
		}
	})

	t.Run("gentle user message queued into Turn 2 tags Turn 1 result wf_superseded", func(t *testing.T) {
		plan, err := cl.BuildLaunch(ctx, harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
		if err != nil {
			t.Fatal(err)
		}

		msgCh := make(chan harness.DriveMessageDelivery, 1)
		turn1Streaming := make(chan struct{})
		ackCh := make(chan harness.DriveMessageAck, 1)

		go func() {
			<-turn1Streaming
			reply := make(chan harness.DriveMessageAck, 1)
			msgCh <- harness.DriveMessageDelivery{
				Message: harness.DriveMessage{ID: "m-0000000000000022", Text: "Now verify Z in Turn 2."},
				Reply:   reply,
			}
			ackCh <- <-reply
		}()

		outPath, rec, driveErr := runFakeClaudeStreamPeer(t, context.Background(), plan, "Verify X in Turn 1.", "", msgCh, nil,
			func(t *testing.T, _ string, r *bufio.Reader, writeStdout func(v any), rec *[]claudeStdinFrame) {
				if _, ok := readClaudeStdinFrame(r, rec); !ok {
					t.Error("missing Turn 1 user frame")
					return
				}
				writeStdout(`{"type":"system","subtype":"init","session_id":"cl-q2-1","model":"claude-sonnet-4-6"}`)
				writeStdout(`{"type":"user","message":{"role":"user","content":"Verify X in Turn 1."},"isReplay":true}`)
				writeStdout(`{"type":"assistant","message":{"id":"m1","model":"claude-sonnet-4-6","usage":{"input_tokens":150,"cache_creation_input_tokens":1200,"cache_read_input_tokens":0,"output_tokens":45},"content":[{"type":"text","text":"Turn 1 done."}]}}`)
				close(turn1Streaming)

				f2, ok := readClaudeStdinFrame(r, rec)
				if !ok || f2.Type != "user" || f2.Message.Content != "Now verify Z in Turn 2." {
					t.Errorf("Turn 2 user frame = %+v, ok=%v", f2, ok)
					return
				}
				// Turn 1 finishes BEFORE the second user message is replayed -> Turn 2 follows!
				writeStdout(`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","session_id":"cl-q2-1","num_turns":1,"total_cost_usd":0.04,"usage":{"input_tokens":150,"cache_creation_input_tokens":1200,"cache_read_input_tokens":0,"output_tokens":45},"model_usage_since_last_result":{"claude-sonnet-4-6":{"costUSD":0.04}}}`)

				// Turn 2 replays queued user message and emits Turn 2 final result.
				writeStdout(`{"type":"user","message":{"role":"user","content":"Now verify Z in Turn 2."},"isReplay":true}`)
				writeStdout(`{"type":"assistant","message":{"id":"m2","model":"claude-sonnet-4-6","usage":{"input_tokens":50,"cache_creation_input_tokens":100,"cache_read_input_tokens":1200,"output_tokens":35},"content":[{"type":"text","text":"Turn 2 verified Z."}]}}`)
				writeStdout(`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","session_id":"cl-q2-1","num_turns":1,"total_cost_usd":0.07,"usage":{"input_tokens":50,"cache_creation_input_tokens":100,"cache_read_input_tokens":1200,"output_tokens":35},"model_usage_since_last_result":{"claude-sonnet-4-6":{"costUSD":0.03}}}`)
			})

		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}
		ack := <-ackCh
		if !ack.OK || ack.Delivery != "queued" {
			t.Fatalf("ack = %+v, want OK=true Delivery=queued", ack)
		}
		if len(rec) != 2 {
			t.Fatalf("recorded stdin frames = %d, want 2", len(rec))
		}

		// Inspect emitted result lines: first has wf_superseded=true, second has no wf_superseded.
		rawOut, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		var resFlags []bool
		for _, line := range bytes.Split(bytes.TrimSpace(rawOut), []byte("\n")) {
			var ev struct {
				Type         string `json:"type"`
				WFSuperseded bool   `json:"wf_superseded"`
			}
			if json.Unmarshal(line, &ev) == nil && ev.Type == "result" {
				resFlags = append(resFlags, ev.WFSuperseded)
			}
		}
		if !slices.Equal(resFlags, []bool{true, false}) {
			t.Fatalf("result wf_superseded flags = %v, want [true false]", resFlags)
		}

		reading := cl.ReadStream(harness.StreamReadContext{}, outPath)
		if reading.End != harness.HeadlessEndTurn || reading.LastMessage != "Turn 2 verified Z." {
			t.Fatalf("ReadStream = %+v", reading)
		}
		// Usage sums Turn 1 + Turn 2 accurately:
		// Input: 150 + 50 = 200; CacheWrite: 1200 + 100 = 1300; CacheRead: 0 + 1200 = 1200; Output: 45 + 35 = 80; Total: 200 + 1300 + 80 = 1580.
		if reading.Usage.InputTokens != 200 ||
			reading.Usage.CacheWriteTokens != 1300 ||
			reading.Usage.CacheReadTokens != 1200 ||
			reading.Usage.OutputTokens != 80 ||
			reading.Usage.TotalTokens != 1580 {
			t.Fatalf("multi-turn Usage sum mismatch: %+v", reading.Usage)
		}
		if diff := reading.Usage.CostUSD - 0.07; diff < -1e-9 || diff > 1e-9 {
			t.Fatalf("CostUSD = %v, want 0.07", reading.Usage.CostUSD)
		}
	})
}

func TestClaudeStreamDriverInterruptSupersededTransitionActivityTailAndUsage(t *testing.T) {
	harness.ResetClaudeStreamInputProbeCache()
	t.Cleanup(harness.ResetClaudeStreamInputProbeCache)

	cl := harness.HeadlessFor("claude")
	ctx := claudeStreamProbeCtx(t)

	plan, err := cl.BuildLaunch(ctx, harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
	if err != nil {
		t.Fatal(err)
	}

	msgCh := make(chan harness.DriveMessageDelivery, 1)
	toolHung := make(chan struct{})
	supersededWritten := make(chan struct{})
	releaseTurn2 := make(chan struct{})
	turn2Midway := make(chan struct{})
	releaseTurn2End := make(chan struct{})
	ackCh := make(chan harness.DriveMessageAck, 1)

	go func() {
		<-toolHung
		reply := make(chan harness.DriveMessageAck, 1)
		msgCh <- harness.DriveMessageDelivery{
			Message: harness.DriveMessage{
				ID:        "m-0000000000000031",
				Text:      "Abort hung suite and submit unit summary.",
				Interrupt: true,
			},
			Reply: reply,
		}
		ackCh <- <-reply
		<-supersededWritten
		close(releaseTurn2)
		<-turn2Midway
		close(releaseTurn2End)
	}()

	var (
		actDuringHungTool      harness.TurnActivity
		actAfterSupersededRes  harness.TurnActivity
		tailAfterSupersededRes harness.HeadlessReading
		tailDuringTurn2        harness.HeadlessReading
	)

	outPath, rec, driveErr := runFakeClaudeStreamPeer(t, context.Background(), plan, "Run full integration suite.", "", msgCh, nil,
		func(t *testing.T, streamPath string, r *bufio.Reader, writeStdout func(v any), rec *[]claudeStdinFrame) {
			f1, ok := readClaudeStdinFrame(r, rec)
			if !ok || f1.Type != "user" || f1.Message.Content != "Run full integration suite." {
				t.Errorf("frame 1 = %+v, ok=%v", f1, ok)
				return
			}
			writeStdout(`{"type":"system","subtype":"init","session_id":"cl-int-1","model":"claude-sonnet-4-6"}`)
			writeStdout(`{"type":"user","message":{"role":"user","content":"Run full integration suite."},"isReplay":true}`)
			writeStdout(`{"type":"assistant","message":{"id":"m1","model":"claude-sonnet-4-6","usage":{"input_tokens":200,"cache_creation_input_tokens":1500,"cache_read_input_tokens":0,"output_tokens":60},"content":[{"type":"text","text":"Starting full suite."},{"type":"tool_use","id":"toolu_hang","name":"Bash","input":{"command":"pytest --slow"}}]}}`)
			writeStdout(`{"type":"system","subtype":"task_started","task_id":"bg_1"}`)

			// Wait until the open tool & task are visible in streamPath.
			for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
				if cl.ReadActivity(streamPath) == harness.ActivityTool {
					break
				}
			}
			actDuringHungTool = cl.ReadActivity(streamPath)
			close(toolHung)

			// Expect user frame followed immediately by control_request: interrupt.
			fUser2, ok := readClaudeStdinFrame(r, rec)
			if !ok || fUser2.Type != "user" || fUser2.Message.Content != "Abort hung suite and submit unit summary." {
				t.Errorf("expected queued user frame before interrupt, got ok=%v frame=%+v", ok, fUser2)
				return
			}
			fCtrl, ok := readClaudeStdinFrame(r, rec)
			if !ok || fCtrl.Type != "control_request" || fCtrl.Request.Subtype != "interrupt" || fCtrl.RequestID == "" {
				t.Errorf("expected control_request interrupt frame, got ok=%v frame=%+v", ok, fCtrl)
				return
			}

			// Emit control_response (must NOT be forwarded to streamPath) + interrupted Turn 1 error result.
			writeStdout(map[string]any{
				"type": "control_response",
				"response": map[string]any{
					"subtype":    "success",
					"request_id": fCtrl.RequestID,
				},
			})
			writeStdout(`{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"interrupted","session_id":"cl-int-1","num_turns":1,"total_cost_usd":0.05,"usage":{"input_tokens":200,"cache_creation_input_tokens":1500,"cache_read_input_tokens":0,"output_tokens":60}}`)

			// Wait until driver writes the wf_superseded Turn 1 result to streamPath, BEFORE emitting Turn 2!
			for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
				if b, err := os.ReadFile(streamPath); err == nil && bytes.Contains(b, []byte(`"wf_superseded":true`)) {
					break
				}
			}
			actAfterSupersededRes = cl.ReadActivity(streamPath)
			tailAfterSupersededRes = cl.ReadTail(streamPath)
			close(supersededWritten)
			<-releaseTurn2

			// Now emit Turn 2 events and verify mid-Turn-2 ReadTail before Turn 2 finishes.
			writeStdout(`{"type":"user","message":{"role":"user","content":"Abort hung suite and submit unit summary."},"isReplay":true}`)
			writeStdout(`{"type":"stream_event","event":{"type":"message_start"}}`)
			writeStdout(`{"type":"assistant","message":{"id":"m2","model":"claude-sonnet-4-6","usage":{"input_tokens":90,"cache_creation_input_tokens":200,"cache_read_input_tokens":1500,"output_tokens":55},"content":[{"type":"text","text":"Unit summary submitted cleanly."}]}}`)
			for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
				if cl.ReadTail(streamPath).LastMessage == "Unit summary submitted cleanly." {
					break
				}
			}
			tailDuringTurn2 = cl.ReadTail(streamPath)
			close(turn2Midway)
			<-releaseTurn2End

			writeStdout(`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","session_id":"cl-int-1","num_turns":1,"total_cost_usd":0.09,"usage":{"input_tokens":90,"cache_creation_input_tokens":200,"cache_read_input_tokens":1500,"output_tokens":55}}`)
		})

	if driveErr != nil {
		t.Fatalf("DriveLaunch: %v", driveErr)
	}
	ack := <-ackCh
	if !ack.OK || ack.Delivery != "interrupted_and_sent" || ack.ID != "m-0000000000000031" {
		t.Fatalf("ack = %+v, want OK=true Delivery=interrupted_and_sent", ack)
	}
	if len(rec) != 3 || rec[0].Type != "user" || rec[1].Type != "user" || rec[2].Type != "control_request" {
		t.Fatalf("unexpected recorded stdin sequence: %+v", rec)
	}

	// Verify open tool before interrupt, then ActivityModelTurn (NEVER ActivityEnded or stale ActivityTool) right after superseded Turn 1 result!
	if actDuringHungTool != harness.ActivityTool {
		t.Fatalf("ReadActivity during hung tool = %v, want ActivityTool", actDuringHungTool)
	}
	if actAfterSupersededRes != harness.ActivityModelTurn {
		t.Fatalf("ReadActivity immediately after superseded Turn 1 result = %v, want ActivityModelTurn (never ActivityEnded)", actAfterSupersededRes)
	}
	if tailAfterSupersededRes.End != harness.HeadlessEndNone || tailAfterSupersededRes.Detail != "" {
		t.Fatalf("ReadTail immediately after superseded Turn 1 result = (End=%q, Detail=%q), want HeadlessEndNone",
			tailAfterSupersededRes.End, tailAfterSupersededRes.Detail)
	}
	if tailDuringTurn2.End != harness.HeadlessEndNone || tailDuringTurn2.LastMessage != "Unit summary submitted cleanly." {
		t.Fatalf("ReadTail during Turn 2 = %+v, want End=none and Turn 2 LastMessage", tailDuringTurn2)
	}

	// Verify control_response was never leaked to StreamOut.
	rawOut, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(rawOut, []byte("control_response")) {
		t.Fatalf("control_response leaked into StreamOut:\n%s", rawOut)
	}

	// Verify final ReadActivity, ReadTail, and ReadStream summing Turn 1 + Turn 2 usage accurately.
	if gotAct := cl.ReadActivity(outPath); gotAct != harness.ActivityEnded {
		t.Fatalf("final ReadActivity = %v, want ActivityEnded", gotAct)
	}
	finalTail := cl.ReadTail(outPath)
	if finalTail.End != harness.HeadlessEndTurn || finalTail.Detail != "success completed" || finalTail.LastMessage != "Unit summary submitted cleanly." {
		t.Fatalf("final ReadTail = %+v", finalTail)
	}
	reading := cl.ReadStream(harness.StreamReadContext{}, outPath)
	if reading.End != harness.HeadlessEndTurn || reading.Session != "cl-int-1" || reading.LastMessage != "Unit summary submitted cleanly." {
		t.Fatalf("final ReadStream = %+v", reading)
	}
	// Turn 1: in=200, cw=1500, cr=0, out=60; Turn 2: in=90, cw=200, cr=1500, out=55
	// Sum: in=290, cw=1700, cr=1500, out=115, total=290+1700+115=2105; cumulative cost=0.09.
	if reading.Usage.InputTokens != 290 ||
		reading.Usage.CacheWriteTokens != 1700 ||
		reading.Usage.CacheReadTokens != 1500 ||
		reading.Usage.OutputTokens != 115 ||
		reading.Usage.TotalTokens != 2105 {
		t.Fatalf("ReadStream Turn 1 + Turn 2 usage sum = %+v, want in=290 cw=1700 cr=1500 out=115 total=2105", reading.Usage)
	}
	if reading.Usage.FirstTurnInputTokens != 200 || reading.Usage.FirstTurnCacheWriteTokens != 1500 || reading.Usage.LastTurnContextTokens != 1790 {
		t.Fatalf("ReadStream per-turn cache telemetry = %+v, want first=(200,0,1500) lastCtx=1790", reading.Usage)
	}
	if !reading.CumulativeCost || reading.Usage.CostUSD < 0.0899 || reading.Usage.CostUSD > 0.0901 {
		t.Fatalf("ReadStream cumulative cost = (CumulativeCost=%v, CostUSD=%v), want (true, 0.09)",
			reading.CumulativeCost, reading.Usage.CostUSD)
	}
}

func TestClaudeStreamDriverInterruptResolvesOnInterruptedResultWithoutControlResponse(t *testing.T) {
	harness.ResetClaudeStreamInputProbeCache()
	t.Cleanup(harness.ResetClaudeStreamInputProbeCache)

	cl := harness.HeadlessFor("claude")
	plan, err := cl.BuildLaunch(claudeStreamProbeCtx(t), harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
	if err != nil {
		t.Fatal(err)
	}

	msgCh := make(chan harness.DriveMessageDelivery, 1)
	turn1Ready := make(chan struct{})
	ackCh := make(chan harness.DriveMessageAck, 1)

	go func() {
		<-turn1Ready
		reply := make(chan harness.DriveMessageAck, 1)
		msgCh <- harness.DriveMessageDelivery{
			Message: harness.DriveMessage{ID: "m-0000000000000032", Text: "Proceed to Turn 2.", Interrupt: true},
			Reply:   reply,
		}
		ackCh <- <-reply
	}()

	outPath, _, driveErr := runFakeClaudeStreamPeer(t, context.Background(), plan, "Turn 1", "", msgCh, nil,
		func(t *testing.T, _ string, r *bufio.Reader, writeStdout func(v any), rec *[]claudeStdinFrame) {
			if _, ok := readClaudeStdinFrame(r, rec); !ok {
				return
			}
			writeStdout(`{"type":"system","subtype":"init","session_id":"cl-int-noack"}`)
			writeStdout(`{"type":"user","message":{"role":"user","content":"Turn 1"},"isReplay":true}`)
			close(turn1Ready)

			_, _ = readClaudeStdinFrame(r, rec) // Turn 2 user frame
			_, _ = readClaudeStdinFrame(r, rec) // control_request: interrupt

			// Peer emits interrupted Turn 1 result directly without a control_response frame.
			writeStdout(`{"type":"result","subtype":"error_during_execution","is_error":true,"usage":{"input_tokens":50,"output_tokens":10}}`)
			writeStdout(`{"type":"user","message":{"role":"user","content":"Proceed to Turn 2."},"isReplay":true}`)
			writeStdout(`{"type":"assistant","message":{"id":"m2","usage":{"input_tokens":40,"output_tokens":20},"content":[{"type":"text","text":"Turn 2 complete."}]}}`)
			writeStdout(`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","usage":{"input_tokens":40,"output_tokens":20}}`)
		})

	if driveErr != nil {
		t.Fatalf("DriveLaunch: %v", driveErr)
	}
	ack := <-ackCh
	if !ack.OK || ack.Delivery != "interrupted_and_sent" {
		t.Fatalf("ack = %+v, want OK=true Delivery=interrupted_and_sent", ack)
	}
	if reading := cl.ReadStream(harness.StreamReadContext{}, outPath); reading.End != harness.HeadlessEndTurn || reading.Usage.TotalTokens != 120 {
		t.Fatalf("ReadStream = %+v", reading)
	}
}

func TestClaudeStreamDriverOnInitMCPFailureAndContextCancel(t *testing.T) {
	harness.ResetClaudeStreamInputProbeCache()
	t.Cleanup(harness.ResetClaudeStreamInputProbeCache)

	cl := harness.HeadlessFor("claude")
	ctx := claudeStreamProbeCtx(t)

	t.Run("OnInit MCP failure forwards init sends interrupt closes stdin and returns error", func(t *testing.T) {
		plan, err := cl.BuildLaunch(ctx, harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
		if err != nil {
			t.Fatal(err)
		}
		initSentinel := errors.New("mcp server broken_srv failed initialization")
		var observedInit harness.HeadlessInit
		var sawInterrupt, sawEOF atomic.Bool

		outPath, _, driveErr := runFakeClaudeStreamPeer(t, context.Background(), plan, "Work", "", nil,
			func(_ string, hi harness.HeadlessInit) error {
				observedInit = hi
				if len(hi.FailedMCP()) == 0 {
					t.Errorf("expected FailedMCP on broken_srv, got %+v", hi)
				}
				return initSentinel
			},
			func(t *testing.T, _ string, r *bufio.Reader, writeStdout func(v any), rec *[]claudeStdinFrame) {
				if _, ok := readClaudeStdinFrame(r, rec); !ok {
					return
				}
				writeStdout(`{"type":"system","subtype":"init","session_id":"cl-bad-mcp","mcp_servers":[{"name":"broken_srv","status":"failed"},{"name":"good_srv","status":"connected"}],"tools":["Read","mcp__good_srv__ping"]}`)
				for {
					f, ok := readClaudeStdinFrame(r, rec)
					if !ok {
						sawEOF.Store(true)
						return
					}
					if f.Type == "control_request" && f.Request.Subtype == "interrupt" {
						sawInterrupt.Store(true)
					}
				}
			})

		if !errors.Is(driveErr, initSentinel) {
			t.Fatalf("driveErr = %v, want %v", driveErr, initSentinel)
		}
		if !observedInit.Observed || !observedInit.ToolsObserved || observedInit.MCPToolCounts["good_srv"] != 1 {
			t.Fatalf("observedInit = %+v", observedInit)
		}
		if !sawInterrupt.Load() || !sawEOF.Load() {
			t.Fatalf("expected control_request interrupt and stdin EOF on OnInit abort: interrupt=%v eof=%v",
				sawInterrupt.Load(), sawEOF.Load())
		}
		// StreamOut must contain the byte-0 system/init line for supervisor ReadInit / diagnostics.
		diskInit := cl.ReadInit(outPath)
		if !diskInit.Observed || len(diskInit.FailedMCP()) != 1 || diskInit.FailedMCP()[0].Name != "broken_srv" {
			t.Fatalf("ReadInit(outPath) = %+v, want broken_srv failure recorded", diskInit)
		}
	})

	t.Run("context cancellation sends best-effort interrupt and closes stdin", func(t *testing.T) {
		plan, err := cl.BuildLaunch(ctx, harness.HeadlessSpawn{Workspace: "/w", StateDir: "/s"})
		if err != nil {
			t.Fatal(err)
		}
		dctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var sawInterrupt atomic.Bool

		_, _, driveErr := runFakeClaudeStreamPeer(t, dctx, plan, "Long task", "", nil, nil,
			func(t *testing.T, _ string, r *bufio.Reader, writeStdout func(v any), rec *[]claudeStdinFrame) {
				if _, ok := readClaudeStdinFrame(r, rec); !ok {
					return
				}
				writeStdout(`{"type":"system","subtype":"init","session_id":"cl-cancel"}`)
				cancel()
				for {
					f, ok := readClaudeStdinFrame(r, rec)
					if !ok {
						return
					}
					if f.Type == "control_request" && f.Request.Subtype == "interrupt" {
						sawInterrupt.Store(true)
					}
				}
			})

		if !errors.Is(driveErr, context.Canceled) {
			t.Fatalf("driveErr = %v, want context.Canceled", driveErr)
		}
		if !sawInterrupt.Load() {
			t.Fatal("expected control_request interrupt before stdin close on ctx cancel")
		}
	})
}

func TestClaudeMultiTurnTailClearsStaleTerminalStateOnSubsequentEvents(t *testing.T) {
	cl := harness.HeadlessFor("claude")
	priorRateLimitResult := strings.Join([]string{
		`{"type":"system","subtype":"init","session_id":"cl-stale"}`,
		`{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","resetsAt":1796731200}}`,
		`{"type":"result","subtype":"success","is_error":true,"terminal_reason":"api_error"}`,
	}, "\n")

	for _, tc := range []struct {
		name     string
		followUp string
		wantResp bool
	}{
		{"stream_event clears End Detail ResetsAt", `{"type":"stream_event","event":{"type":"message_start"}}`, true},
		{"assistant clears End Detail ResetsAt", `{"type":"assistant","message":{"content":[{"type":"text","text":"Turn 2 alive"}]}}`, true},
		{"user clears End Detail ResetsAt", `{"type":"user","message":{"role":"user","content":"Retry now"}}`, true},
		{"system task_started clears End Detail ResetsAt", `{"type":"system","subtype":"task_started","task_id":"t2"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "stream.jsonl")
			if err := os.WriteFile(p, []byte(priorRateLimitResult+"\n"+tc.followUp+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			for label, got := range map[string]harness.HeadlessReading{
				"ReadTail":   cl.ReadTail(p),
				"ReadStream": cl.ReadStream(harness.StreamReadContext{}, p),
			} {
				if got.End != harness.HeadlessEndNone || got.Detail != "" || !got.ResetsAt.IsZero() {
					t.Fatalf("%s retained stale terminal state: End=%q Detail=%q ResetsAt=%v",
						label, got.End, got.Detail, got.ResetsAt)
				}
				if got.ResponseStarted != tc.wantResp {
					t.Fatalf("%s ResponseStarted = %v, want %v", label, got.ResponseStarted, tc.wantResp)
				}
			}
		})
	}
}
