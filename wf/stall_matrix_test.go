package wf_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	hn "github.com/alepar/super/harness"
	"github.com/alepar/super/wf"
)

// mutableProc is a HeadlessProcess test double whose state can transition
// between Running, Unknown, and Exited while recording the launch's stdout path.
type mutableProc struct {
	mu     sync.Mutex
	state  wf.HeadlessState
	stdout string
	kills  int
}

func (p *mutableProc) Start(_, _ []string, _, _, stdout, _, _ string) (int, uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = wf.HeadlessRunning
	p.stdout = stdout
	return 7777, 1, nil
}

func (p *mutableProc) State(wf.HeadlessStartedData) wf.HeadlessState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

func (p *mutableProc) Stop(wf.HeadlessStartedData) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.kills++
	return nil
}

func (p *mutableProc) Sandboxed() string                      { return "" }
func (p *mutableProc) CanMessage(wf.HeadlessStartedData) bool { return false }
func (p *mutableProc) SendMessage(context.Context, wf.HeadlessStartedData, hn.DriveMessage) (hn.DriveMessageAck, error) {
	return hn.DriveMessageAck{OK: false, Code: "unsupported"}, nil
}

func (p *mutableProc) setState(st wf.HeadlessState) {
	p.mu.Lock()
	p.state = st
	p.mu.Unlock()
}

func (p *mutableProc) outPath() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stdout
}

func writeAt(t *testing.T, path string, at time.Time, lines ...string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	body := strings.Join(lines, "\n") + "\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

func spawnHeadlessUnit(t *testing.T, target string, optsMut func(*wf.EngineOptions), spawnOpts wf.SpawnOptions) (*wf.Engine, wf.RunID, wf.Instruction, *mutableProc, *time.Time) {
	t.Helper()
	d := clFamilyDef("stall-"+target, wf.FamilyNamed(target), wf.TierStandard)
	now := time.Date(2026, 12, 26, 18, 49, 28, 0, time.UTC)
	proc := &mutableProc{}
	coordHarness := "codex"
	if target == "codex" {
		coordHarness = "claude"
	}
	opts := wf.EngineOptions{
		Defs:            []*wf.Def{d},
		RunID:           "r1",
		StateRoot:       t.TempDir(),
		Workspace:       t.TempDir(),
		HeadlessProcess: proc,
		Harness:         coordHarness,
		Clock:           func() time.Time { return now },
		HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
			return wf.HarnessCheckedData{Available: true}
		},
	}
	if optsMut != nil {
		optsMut(&opts)
	}
	j := wf.MemJournal()
	e := wf.NewEngine(j, wf.NewAdapters(), opts).(*wf.Engine)
	id, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := wf.Coordinator{Harness: coordHarness, Session: "coord-1"}
	ins, err := e.HandOutAs(id, 1, co)
	if err != nil || len(ins) != 1 {
		t.Fatalf("HandOutAs = %+v, %v", ins, err)
	}
	if _, err := e.SpawnWith(id, ins[0].Claim, co, nil, spawnOpts); err != nil {
		t.Fatalf("SpawnWith: %v", err)
	}
	return e, id, ins[0], proc, &now
}

// Incident regression (superauto-b7c932622674 ContractTask/TaskWorker#1):
// a single-shot headless agy child running for 40m with updating stdout and a
// 25m tool execution must never be flagged stalled or quiet; only a quiet model
// turn past StallDefault flags UnitStalled.
func TestHeadlessAgySingleShotLongRunNeverFalseStalls(t *testing.T) {
	e, id, ins, proc, now := spawnHeadlessUnit(t, "agy", nil, wf.SpawnOptions{SingleShot: true})
	out := proc.outPath()
	start := *now

	// Active stream events across 15m -> stays running, no stall.
	writeAt(t, out, start.Add(5*time.Minute),
		`{"event":"init","conversation_id":"0b027fca-098b-4cb7-a4fa-0870803c68b9"}`,
		`{"event":"step_update","step_update":{"step_index":3,"state":"DONE","step_type":"agent_response"}}`,
	)
	*now = start.Add(15 * time.Minute)
	if _, err := e.HandOutAs(id, 0, wf.Coordinator{Harness: "codex", Session: "coord-1"}); err != nil {
		t.Fatal(err)
	}

	// Start a 25m test run (step_type: "tool", state: "ACTIVE") at t=15m:
	// at t=31m (16m inside tool, past 30m FetchedLease) it stays running;
	// at t=40m (25m inside tool, past 20m ToolQuietAfter) it surfaces as quiet
	// (never stalled, zero EventStall) until the tool finishes.
	writeAt(t, out, start.Add(15*time.Minute),
		`{"event":"init","conversation_id":"0b027fca-098b-4cb7-a4fa-0870803c68b9"}`,
		`{"event":"step_update","step_update":{"step_index":191,"state":"ACTIVE","step_type":"tool","tool_name":"run_command"}}`,
	)
	*now = start.Add(31 * time.Minute)
	if _, err := e.HandOutAs(id, 0, wf.Coordinator{Harness: "codex", Session: "coord-1"}); err != nil {
		t.Fatal(err)
	}
	if st, err := e.Status(id); err != nil {
		t.Fatal(err)
	} else if len(st.Units) != 1 || st.Units[0].State != "running" {
		t.Fatalf("at 31m (16m inside active tool): state = %+v, want running", st.Units)
	}
	*now = start.Add(40 * time.Minute)
	if _, err := e.HandOutAs(id, 0, wf.Coordinator{Harness: "codex", Session: "coord-1"}); err != nil {
		t.Fatal(err)
	}
	if st, err := e.Status(id); err != nil {
		t.Fatal(err)
	} else if len(st.Units) != 1 || st.Units[0].State != "quiet" {
		t.Fatalf("at 40m (25m inside silent tool): state = %+v, want quiet", st.Units)
	}
	if preEv, err := e.Wait(id, 0, time.Millisecond); err != nil {
		t.Fatal(err)
	} else if evs := eventsOf(preEv, wf.EventStall); len(evs) != 0 {
		t.Fatalf("tool-quiet unit must not emit EventStall: %+v", evs)
	}

	// Tool finishes at t=40m -> model turn starts; 19m quiet -> still running; 21m quiet -> stalled!
	writeAt(t, out, start.Add(40*time.Minute),
		`{"event":"init","conversation_id":"0b027fca-098b-4cb7-a4fa-0870803c68b9"}`,
		`{"event":"step_update","step_update":{"step_index":191,"state":"ACTIVE","step_type":"tool","tool_name":"run_command"}}`,
		`{"event":"step_update","step_update":{"step_index":191,"state":"DONE","step_type":"tool","tool_name":"run_command"}}`,
	)
	*now = start.Add(59 * time.Minute)
	if _, err := e.HandOutAs(id, 0, wf.Coordinator{Harness: "codex", Session: "coord-1"}); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "running" {
		t.Fatalf("19m after tool done: state = %q, want running", st.Units[0].State)
	}

	*now = start.Add(61 * time.Minute)
	if _, err := e.HandOutAs(id, 0, wf.Coordinator{Harness: "codex", Session: "coord-1"}); err != nil {
		t.Fatal(err)
	}
	st, err := e.Status(id)
	if err != nil {
		t.Fatal(err)
	}
	if st.Units[0].State != "stalled" {
		t.Fatalf("21m into silent model turn: state = %q, want stalled", st.Units[0].State)
	}
	res, err := e.Wait(id, 0, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if evs := eventsOf(res, wf.EventStall); len(evs) != 1 || evs[0].Name != ins.Name {
		t.Fatalf("EventStall = %+v, want 1 event for %s", evs, ins.Name)
	}
}

// Codex ephemeral forks write no rollout file to disk, yet have a live public
// stdout stream (hs.Out). Long command_execution items must never stall; only a
// quiet model turn past StallDefault flags UnitStalled, and a subsequent stream
// write clears it.
func TestHeadlessCodexEphemeralForkStallAndToolSuppression(t *testing.T) {
	e, id, _, proc, now := spawnHeadlessUnit(t, "codex", nil, wf.SpawnOptions{SingleShot: true})
	out := proc.outPath()
	start := *now

	// Simulate an ephemeral codex app-server / exec stream (no rollout file anywhere on disk).
	co := wf.Coordinator{Harness: "claude", Session: "coord-1"}
	writeAt(t, out, start.Add(time.Minute),
		`{"type":"thread.started","thread_id":"th-ephemeral-leaf"}`,
		`{"type":"turn.started"}`,
		`{"type":"item.started","item":{"id":"cmd-1","type":"command_execution","command":"go test -count=1 ./..."}}`,
	)
	*now = start.Add(20 * time.Minute) // 19m inside command_execution (< 20m ToolQuietAfter)
	if _, err := e.HandOutAs(id, 0, co); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "running" {
		t.Fatalf("at 20m (19m inside command_execution): state = %q, want running", st.Units[0].State)
	}
	*now = start.Add(35 * time.Minute) // 34m inside silent command_execution -> quiet (not stalled)
	if _, err := e.HandOutAs(id, 0, co); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "quiet" {
		t.Fatalf("at 35m inside silent command_execution: state = %q, want quiet", st.Units[0].State)
	}

	// Command completes at t=35m -> model turn starts -> stalls at t=56m.
	writeAt(t, out, start.Add(35*time.Minute),
		`{"type":"thread.started","thread_id":"th-ephemeral-leaf"}`,
		`{"type":"turn.started"}`,
		`{"type":"item.started","item":{"id":"cmd-1","type":"command_execution","command":"go test -count=1 ./..."}}`,
		`{"type":"item.completed","item":{"id":"cmd-1","type":"command_execution","command":"go test -count=1 ./..."}}`,
	)
	*now = start.Add(56 * time.Minute)
	if _, err := e.HandOutAs(id, 0, co); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "stalled" {
		t.Fatalf("21m after command completed: state = %q, want stalled", st.Units[0].State)
	}

	// Model emits a new event at t=57m -> clears stall back to running.
	writeAt(t, out, start.Add(57*time.Minute),
		`{"type":"thread.started","thread_id":"th-ephemeral-leaf"}`,
		`{"type":"turn.started"}`,
		`{"type":"item.completed","item":{"id":"cmd-1","type":"command_execution"}}`,
		`{"type":"item.completed","item":{"id":"msg-1","type":"agent_message","text":"still working"}}`,
	)
	*now = start.Add(57*time.Minute + time.Second)
	if _, err := e.HandOutAs(id, 0, co); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "running" {
		t.Fatalf("after stream write cleared stall: state = %q, want running", st.Units[0].State)
	}
}

func TestHeadlessClaudeToolVsModelTurnStall(t *testing.T) {
	e, id, _, proc, now := spawnHeadlessUnit(t, "claude", nil, wf.SpawnOptions{SingleShot: true})
	out := proc.outPath()
	start := *now

	// Bash tool_use stays running inside 20m ToolQuietAfter, then surfaces as quiet (never stalled).
	writeAt(t, out, start.Add(time.Minute),
		`{"type":"system","subtype":"init","session_id":"cl-1"}`,
		`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"tu1","name":"Bash","input":{"command":"cargo test"}}]}}`,
	)
	*now = start.Add(20 * time.Minute)
	if _, err := e.HandOutAs(id, 0, wf.Coordinator{Harness: "codex", Session: "coord-1"}); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "running" {
		t.Fatalf("at 20m (19m inside Bash tool_use): state = %q, want running", st.Units[0].State)
	}
	*now = start.Add(35 * time.Minute)
	if _, err := e.HandOutAs(id, 0, wf.Coordinator{Harness: "codex", Session: "coord-1"}); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "quiet" {
		t.Fatalf("at 35m inside silent Bash tool_use: state = %q, want quiet", st.Units[0].State)
	}

	// Tool finishes -> model turn hangs 21m -> stalled.
	writeAt(t, out, start.Add(35*time.Minute),
		`{"type":"system","subtype":"init","session_id":"cl-1"}`,
		`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"tu1","name":"Bash"}]}}`,
		`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu1","content":"pass"}]}}`,
	)
	*now = start.Add(56 * time.Minute)
	if _, err := e.HandOutAs(id, 0, wf.Coordinator{Harness: "codex", Session: "coord-1"}); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "stalled" {
		t.Fatalf("21m after tool_result: state = %q, want stalled", st.Units[0].State)
	}
}

// When a headless child's supervisor heartbeat goes stale (HeadlessUnknown),
// tool activity does NOT suppress the lease check forever; instead it falls
// back to a "quiet" check-in (not "stalled", no EventStall).
func TestHeadlessUnknownSupervisorFallsBackToQuiet(t *testing.T) {
	e, id, ins, proc, now := spawnHeadlessUnit(t, "agy", nil, wf.SpawnOptions{SingleShot: true})
	out := proc.outPath()
	start := *now

	writeAt(t, out, start.Add(time.Minute),
		`{"event":"init","conversation_id":"c1"}`,
		`{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","step_type":"tool","tool_name":"run_command"}}`,
	)
	proc.setState(wf.HeadlessUnknown)
	*now = start.Add(32 * time.Minute)
	co := wf.Coordinator{Harness: "codex", Session: "coord-1"}
	res, err := e.NextWait(id, 0, co, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Stalled) != 0 || len(res.Quiet) != 1 || res.Quiet[0].Name != ins.Name || res.Status() != wf.NextStatusQuiet || res.Status().Turn() != wf.TurnContinue {
		t.Fatalf("NextWait Stalled=%+v Quiet=%+v Status=%q, want one Quiet check for %s", res.Stalled, res.Quiet, res.Status(), ins.Name)
	}
	rendered := wf.RenderNext(res, "codex", func(verb string, args ...string) string {
		return strings.Join(append([]string{"workflow", verb}, args...), " ")
	})
	if !strings.Contains(rendered, "quiet "+ins.Name+":") || strings.Contains(rendered, "stalled "+ins.Name) {
		t.Fatalf("RenderNext should label unobservable check as quiet, not stalled:\n%s", rendered)
	}
	st, err := e.Status(id)
	if err != nil {
		t.Fatal(err)
	}
	if st.Units[0].State != "quiet" {
		t.Fatalf("Status state = %q, want quiet", st.Units[0].State)
	}
	if strings.Contains(st.NothingReadyReason, "stalled") {
		t.Fatalf("NothingReadyReason must not say stalled: %q", st.NothingReadyReason)
	}
	evRes, err := e.Wait(id, 0, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if evs := eventsOf(evRes, wf.EventStall); len(evs) != 0 {
		t.Fatalf("quiet check must not emit EventStall: %+v", evs)
	}
}

// Native subagents across all 5 transcript-backed harnesses suppress false
// stalls (and Map.Lease expiry) during tool execution / background tasks, and
// flag UnitStalled once a model turn goes quiet past StallDefault.
func TestNativeSubagentToolSuppressionAndModelTurnStall(t *testing.T) {
	cases := []struct {
		harness    string
		toolLines  []string
		modelLines []string
	}{
		{
			harness: "claude",
			toolLines: []string{
				`{"type":"user","message":{"role":"user","content":"work"}}`,
				`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"go test ./..."}}]}}`,
			},
			modelLines: []string{
				`{"type":"user","message":{"role":"user","content":"work"}}`,
				`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"t1","name":"Bash"}]}}`,
				`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}}`,
			},
		},
		{
			harness: "codex",
			toolLines: []string{
				`{"type":"event_msg","payload":{"type":"task_started"}}`,
				`{"type":"response_item","payload":{"type":"custom_tool_call","call_id":"c1","name":"exec","input":"go test ./..."}}`,
			},
			modelLines: []string{
				`{"type":"event_msg","payload":{"type":"task_started"}}`,
				`{"type":"response_item","payload":{"type":"custom_tool_call","call_id":"c1","name":"exec","input":"go test ./..."}}`,
				`{"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"c1","output":"ok"}}`,
			},
		},
		{
			harness: "agy",
			toolLines: []string{
				`{"step_index":0,"source":"USER","type":"USER_INPUT","status":"DONE","content":"work"}`,
				`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"go test"}}]}`,
				`{"step_index":2,"source":"MODEL","type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: conv-1/task-2"}`,
				`{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"Waiting for tests."}`,
			},
			modelLines: []string{
				`{"step_index":0,"source":"USER","type":"USER_INPUT","status":"DONE","content":"work"}`,
				`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"go test"}}]}`,
				`{"step_index":2,"source":"MODEL","type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: conv-1/task-2"}`,
				`{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"Waiting for tests."}`,
				"{\"step_index\":4,\"source\":\"SYSTEM\",\"type\":\"SYSTEM_MESSAGE\",\"status\":\"DONE\",\"content\":\"The following is a <SYSTEM_MESSAGE> not actually sent by the user. It is provided by the system as important information to pay attention to.\\n\\n<SYSTEM_MESSAGE>\\n[Message] timestamp=2026-12-26T19:00:00Z sender=conv-1/task-2 priority=HIGH content=done\\n</SYSTEM_MESSAGE>\"}",
			},
		},
		{
			harness: "pi",
			toolLines: []string{
				`{"type":"session","version":3,"id":"s1"}`,
				`{"type":"message","id":"a1","message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"go test"}}]}}`,
			},
			modelLines: []string{
				`{"type":"session","version":3,"id":"s1"}`,
				`{"type":"message","id":"a1","message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"go test"}}]}}`,
				`{"type":"message","id":"r1","message":{"role":"toolResult","toolCallId":"c1","content":[{"type":"text","text":"ok"}]}}`,
			},
		},
		{
			harness: "hermes",
			toolLines: []string{
				`=== Hermes subagent live transcript ===`,
				`00:00:01 user     | kickoff: do work`,
				`00:00:02 tool     | -> terminal(go test ./...)`,
			},
			modelLines: []string{
				`=== Hermes subagent live transcript ===`,
				`00:00:01 user     | kickoff: do work`,
				`00:00:02 tool     | -> terminal(go test ./...)`,
				`00:00:03 result   | terminal ok 25m: PASS`,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.harness, func(t *testing.T) {
			d := lsDef("native-"+tc.harness, true)
			now := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
			trPath := filepath.Join(t.TempDir(), "transcript.jsonl")
			writeAt(t, trPath, now, tc.toolLines...)

			e := wf.NewEngine(wf.MemJournal(), wf.NewAdapters(), wf.EngineOptions{
				Defs:  []*wf.Def{d},
				RunID: "r1",
				Clock: func() time.Time { return now },
			}).(*wf.Engine)
			id, err := e.Run(d, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			ins, err := e.HandOut(id, 1)
			if err != nil || len(ins) != 1 {
				t.Fatalf("HandOut = %+v, %v", ins, err)
			}
			if err := e.Started(id, ins[0].Name, wf.Claim{Harness: tc.harness, Session: "s1", Agent: "a1", Transcript: trPath}); err != nil {
				t.Fatal(err)
			}
			if _, err := e.Prompt(id, ins[0].Name); err != nil {
				t.Fatal(err)
			}

			// 19m in tool execution (< 20m ToolQuietAfter) -> stays running;
			// 35m in silent tool execution -> quiet (not stalled); tool finish restores running.
			now = now.Add(19 * time.Minute)
			if _, err := e.HandOut(id, 0); err != nil {
				t.Fatal(err)
			}
			if st, _ := e.Status(id); st.Units[0].State != "running" {
				t.Fatalf("%s at 19m inside tool: state = %q, want running", tc.harness, st.Units[0].State)
			}
			now = now.Add(16 * time.Minute)
			if _, err := e.HandOut(id, 0); err != nil {
				t.Fatal(err)
			}
			if st, _ := e.Status(id); st.Units[0].State != "quiet" {
				t.Fatalf("%s at 35m inside silent tool: state = %q, want quiet", tc.harness, st.Units[0].State)
			}

			// Tool finishes -> model turn starts at t=35m -> 19m quiet still running -> 21m quiet stalls!
			writeAt(t, trPath, now, tc.modelLines...)
			now = now.Add(19 * time.Minute)
			if _, err := e.HandOut(id, 0); err != nil {
				t.Fatal(err)
			}
			if st, _ := e.Status(id); st.Units[0].State != "running" {
				t.Fatalf("%s 19m after tool finished: state = %q, want running", tc.harness, st.Units[0].State)
			}
			now = now.Add(2 * time.Minute)
			if _, err := e.HandOut(id, 0); err != nil {
				t.Fatal(err)
			}
			if st, _ := e.Status(id); st.Units[0].State != "stalled" {
				t.Fatalf("%s 21m into silent model turn: state = %q, want stalled", tc.harness, st.Units[0].State)
			}
		})
	}
}

// Unobservable units (opencode, Generic, custom --headless-cmd) ask the
// coordinator to check after 30m of silence without calling the unit "stalled".
// A custom --headless-cmd that keeps writing stdout refreshes liveness from mtime.
func TestUnobservableUnitsAskQuietNeverStalled(t *testing.T) {
	for _, hName := range []string{"opencode", "generic"} {
		t.Run("native-"+hName, func(t *testing.T) {
			d := lsDef("unobs-"+hName, true)
			now := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
			e := wf.NewEngine(wf.MemJournal(), wf.NewAdapters(), wf.EngineOptions{
				Defs:  []*wf.Def{d},
				RunID: "r1",
				Clock: func() time.Time { return now },
			}).(*wf.Engine)
			id, err := e.Run(d, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			ins, err := e.HandOut(id, 1)
			if err != nil || len(ins) != 1 {
				t.Fatalf("HandOut = %+v, %v", ins, err)
			}
			if err := e.Started(id, ins[0].Name, wf.Claim{Harness: hName, Session: "s1", Agent: "a1"}); err != nil {
				t.Fatal(err)
			}
			if _, err := e.Prompt(id, ins[0].Name); err != nil {
				t.Fatal(err)
			}
			now = now.Add(30*time.Minute + time.Second)
			co := wf.Coordinator{Harness: hName, Session: "s1"}
			res, err := e.NextWait(id, 0, co, time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Stalled) != 0 || len(res.Quiet) != 1 || res.Quiet[0].Name != ins[0].Name || res.Status() != wf.NextStatusQuiet || res.Status().Turn() != wf.TurnContinue {
				t.Fatalf("NextWait Stalled=%+v Quiet=%+v Status=%q, want one Quiet check", res.Stalled, res.Quiet, res.Status())
			}
			text := wf.RenderNext(res, hName, func(verb string, args ...string) string {
				return strings.Join(append([]string{"workflow", verb}, args...), " ")
			})
			if !strings.Contains(text, "quiet "+ins[0].Name+":") || strings.Contains(text, "stalled") {
				t.Fatalf("RenderNext must say quiet, not stalled:\n%s", text)
			}
			st, _ := e.Status(id)
			if st.Units[0].State != "quiet" {
				t.Fatalf("status state = %q, want quiet", st.Units[0].State)
			}
			driveText := wf.RenderDriveStatus(st, func(wf.UnitStatus) hn.HeadlessReading { return hn.HeadlessReading{} })
			if !strings.Contains(driveText, "quiet") || strings.Contains(driveText, "stalled") {
				t.Fatalf("RenderDriveStatus must say quiet, not stalled:\n%s", driveText)
			}
			evRes, _ := e.Wait(id, 0, time.Millisecond)
			if evs := eventsOf(evRes, wf.EventStall); len(evs) != 0 {
				t.Fatalf("unobservable quiet emitted EventStall: %+v", evs)
			}
			// Heartbeat active revives it to running.
			if err := e.Heartbeat(id, wf.HeartbeatTarget{Name: ins[0].Name}, true); err != nil {
				t.Fatal(err)
			}
			if st, _ := e.Status(id); st.Units[0].State != "running" {
				t.Fatalf("state after heartbeat active = %q, want running", st.Units[0].State)
			}
		})
	}

	t.Run("custom-headless-cmd", func(t *testing.T) {
		e, id, ins, proc, now := spawnHeadlessUnit(t, "claude", func(o *wf.EngineOptions) {
			o.Headless = &wf.HeadlessConfig{
				Cmd: map[string][]string{"claude": {"custom-runner", "{unit}"}},
			}
		}, wf.SpawnOptions{SingleShot: true})
		out := proc.outPath()
		start := *now

		// While custom stdout keeps updating every 15m, unit stays running past 45m.
		for _, mins := range []time.Duration{15, 30, 45} {
			*now = start.Add(mins * time.Minute)
			writeAt(t, out, *now, "custom progress line")
			if _, err := e.HandOutAs(id, 0, wf.Coordinator{Harness: "codex", Session: "coord-1"}); err != nil {
				t.Fatal(err)
			}
			if st, _ := e.Status(id); st.Units[0].State != "running" {
				t.Fatalf("at %dm with advancing stdout: state = %q, want running", mins, st.Units[0].State)
			}
		}

		// After 31m of silence on unknown format -> quiet (not stalled).
		*now = start.Add(76 * time.Minute)
		if _, err := e.HandOutAs(id, 0, wf.Coordinator{Harness: "codex", Session: "coord-1"}); err != nil {
			t.Fatal(err)
		}
		if st, _ := e.Status(id); st.Units[0].State != "quiet" {
			t.Fatalf("31m after last custom stdout write: state = %q, want quiet", st.Units[0].State)
		}
		if evRes, _ := e.Wait(id, 0, time.Millisecond); len(eventsOf(evRes, wf.EventStall)) != 0 {
			t.Fatalf("custom headless quiet must not emit EventStall for %s", ins.Name)
		}
	})
}

// NextWait blocking while a unit is in ActivityTool wakes periodically so that
// once the tool completes and the subsequent model turn stalls, NextWait
// surfaces the stall without waiting out a long timeout.
func TestNextWaitDetectsModelTurnStallAfterToolCompletes(t *testing.T) {
	d := lsDef("tool-then-stall", true)
	trPath := filepath.Join(t.TempDir(), "claude.jsonl")
	writeAt(t, trPath, time.Now(),
		`{"type":"user","message":{"role":"user","content":"work"}}`,
		`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"t1","name":"Bash"}]}}`,
	)
	e := wf.NewEngine(wf.MemJournal(), wf.NewAdapters(), wf.EngineOptions{
		Defs:         []*wf.Def{d},
		RunID:        "r1",
		StallDefault: 120 * time.Millisecond,
	}).(*wf.Engine)
	id, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ins, err := e.HandOut(id, 1)
	if err != nil || len(ins) != 1 {
		t.Fatalf("HandOut = %+v, %v", ins, err)
	}
	if err := e.Started(id, ins[0].Name, wf.Claim{Harness: "claude", Session: "s1", Agent: "a1", Transcript: trPath}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Prompt(id, ins[0].Name); err != nil {
		t.Fatal(err)
	}

	// Complete the tool shortly after NextWait begins blocking.
	go func() {
		time.Sleep(80 * time.Millisecond)
		writeAt(t, trPath, time.Now(),
			`{"type":"user","message":{"role":"user","content":"work"}}`,
			`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"t1","name":"Bash"}]}}`,
			`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}}`,
		)
	}()

	res, err := e.NextWait(id, 1, wf.Coordinator{Harness: "claude", Session: "s1"}, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Stalled) != 1 || len(res.Quiet) != 0 || res.Status() != wf.NextStatusStalled || res.Stalled[0].Name != ins[0].Name {
		t.Fatalf("NextWait = %+v (status %q), want confirmed model-turn stall for %s", res, res.Status(), ins[0].Name)
	}
}

// A resumed headless launch updates RestartedAt/HeadlessAt, so liveAt() resets
// the stall clock and does not immediately false-stall against the prior launch's
// old StartedAt.
func TestHeadlessInPlaceResumeResetsStallClock(t *testing.T) {
	d := clFamilyDef("resume-clock", wf.FamilyNamed("agy"), wf.TierStandard)
	now := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
	proc := &mutableProc{}
	e := wf.NewEngine(wf.MemJournal(), wf.NewAdapters(), wf.EngineOptions{
		Defs:            []*wf.Def{d},
		RunID:           "r1",
		StateRoot:       t.TempDir(),
		Workspace:       t.TempDir(),
		HeadlessProcess: proc,
		Harness:         "codex",
		Clock:           func() time.Time { return now },
		HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
			return wf.HarnessCheckedData{Available: true}
		},
	}).(*wf.Engine)
	id, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := wf.Coordinator{Harness: "codex", Session: "coord-1"}
	ins, err := e.HandOutAs(id, 1, co)
	if err != nil || len(ins) != 1 {
		t.Fatalf("HandOutAs = %+v, %v", ins, err)
	}
	if _, err := e.SpawnWith(id, ins[0].Claim, co, nil, wf.SpawnOptions{SingleShot: true}); err != nil {
		t.Fatal(err)
	}
	firstOut := proc.outPath()
	writeAt(t, firstOut, now,
		`{"event":"init","conversation_id":"agy-sess-1"}`,
		`{"event":"result","result":{"status":"SUCCESS","response":"forgot done"}}`,
	)
	// First launch exits at t=25m -> recovery offer -> resume in place at t=26m.
	proc.setState(wf.HeadlessExited)
	now = now.Add(25 * time.Minute)
	recIns, err := e.HandOutAs(id, 1, co)
	if err != nil || len(recIns) != 1 || recIns[0].Kind != wf.InstructionRecovery {
		t.Fatalf("expected recovery offer, got %+v, %v", recIns, err)
	}
	now = now.Add(time.Minute) // t=26m
	if err := e.Recover(id, ins[0].Name, wf.RecoveryResume); err != nil {
		t.Fatal(err)
	}
	resumeIns, err := e.HandOutAs(id, 1, co)
	if err != nil || len(resumeIns) != 1 || resumeIns[0].ResumeSession == "" {
		t.Fatalf("expected resume hand-out, got %+v, %v", resumeIns, err)
	}
	if _, err := e.SpawnWith(id, resumeIns[0].Claim, co, nil, wf.SpawnOptions{SingleShot: true}); err != nil {
		t.Fatal(err)
	}
	resumedOut := proc.outPath()
	writeAt(t, resumedOut, now, `{"event":"init","conversation_id":"agy-sess-1"}`)

	// At t=30m (4m after resume, 30m after original StartedAt): must NOT stall!
	now = now.Add(4 * time.Minute)
	if _, err := e.HandOutAs(id, 0, co); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "running" {
		t.Fatalf("4m after in-place resume: state = %q, want running", st.Units[0].State)
	}

	// Done succeeds cleanly.
	if _, err := e.Done(id, ins[0].Name, wf.Submission{Output: json.RawMessage(`{"OK":true}`)}); err != nil {
		t.Fatalf("Done after resume: %v", err)
	}
}

// Explicit Map.Lease(10m) must also defer while a tool call is visibly
// executing, renew once the tool completes, and stall only if the subsequent
// model turn goes quiet past the lease.
func TestMapLeaseDeferredDuringToolCall(t *testing.T) {
	kid := wf.New("kid")
	child := wf.Typed[lItem, lRes](kid)
	work := wf.NewAgent[lWork, lOut](kid)
	kdone := wf.NewTerminal[lKDon](kid, wf.Success)
	work.Spec(wf.PromptText("Work."), wf.Retry(wf.Const(2), work.To(kdone, "gave up")))
	next := work.To(kdone, "done")
	work.Route(func(lOut, wf.Ctx) wf.Edge[lWork] { return next }, next)
	d := wf.New("map-lease-tool")
	src := wf.FromObservation[lItem](wf.Observe[[]lItem]("x", "items", nil))
	wf.NewMap[lFan, lItem, string, lRes](d, src, func(i lItem) string { return i.ID }, child).Lease(10 * time.Minute)
	wf.NewTerminal[lEnd](d, wf.Success)

	now := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
	trPath := filepath.Join(t.TempDir(), "codex-rollout.jsonl")
	writeAt(t, trPath, now,
		`{"type":"event_msg","payload":{"type":"task_started"}}`,
		`{"type":"response_item","payload":{"type":"custom_tool_call","call_id":"c1","name":"exec","input":"go test ./..."}}`,
	)
	j := wf.MemJournal()
	e := wf.NewEngine(j, wf.NewAdapters(), wf.EngineOptions{
		Defs:  []*wf.Def{d},
		RunID: "r1",
		Clock: func() time.Time { return now },
	}).(*wf.Engine)
	id, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	unlock, err := j.Lock(id)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := j.Records(id)
	if err == nil {
		err = j.Append(wf.JournalRecord{
			Kind: wf.JournalChildSpawned, Run: id, DefHash: recs[0].DefHash, At: now,
			Data: mustJSON(t, wf.ChildSpawnedData{ID: "kid-1", Def: "kid", State: "lFan"}),
		})
	}
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	ins, err := e.HandOut(id, 1)
	if err != nil || len(ins) != 1 {
		t.Fatalf("HandOut = %+v, %v", ins, err)
	}
	if err := e.Started(id, ins[0].Name, wf.Claim{Harness: "codex", Session: "s1", Agent: "a1", Transcript: trPath}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Prompt(id, ins[0].Name); err != nil {
		t.Fatal(err)
	}

	// 15m into the tool call (past 10m Map.Lease): must stay running!
	now = now.Add(15 * time.Minute)
	if _, err := e.HandOut(id, 0); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "running" {
		t.Fatalf("15m into tool call under 10m Map.Lease: state = %q, want running", st.Units[0].State)
	}

	// Tool finishes at t=15m -> lease renews to t=25m; at t=24m still running, at t=26m stalled!
	writeAt(t, trPath, now,
		`{"type":"event_msg","payload":{"type":"task_started"}}`,
		`{"type":"response_item","payload":{"type":"custom_tool_call","call_id":"c1","name":"exec","input":"go test ./..."}}`,
		`{"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"c1","output":"ok"}}`,
	)
	now = now.Add(9 * time.Minute)
	if _, err := e.HandOut(id, 0); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "running" {
		t.Fatalf("9m after tool completed: state = %q, want running", st.Units[0].State)
	}
	now = now.Add(2 * time.Minute)
	if _, err := e.HandOut(id, 0); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "stalled" {
		t.Fatalf("11m into quiet model turn under 10m Map.Lease: state = %q, want stalled", st.Units[0].State)
	}
}

// A native Codex rollout containing only header/setup records (session_meta,
// turn_context) has not entered a model turn: past 20m StallDefault it stays
// running, and past 30m FetchedLease it becomes UnitQuiet with NextStatusQuiet
// (never UnitStalled / NextStatusStalled). Only after positive turn evidence
// (task_started) goes quiet past StallDefault is it flagged stalled.
func TestCodexSessionMetaOnlyRolloutIsQuietNotStalled(t *testing.T) {
	d := lsDef("codex-preturn", true)
	now := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
	trPath := filepath.Join(t.TempDir(), "rollout.jsonl")
	writeAt(t, trPath, now,
		`{"type":"session_meta","payload":{"id":"sess-1"}}`,
		`{"type":"turn_context","payload":{"cwd":"/work"}}`,
	)
	e := wf.NewEngine(wf.MemJournal(), wf.NewAdapters(), wf.EngineOptions{
		Defs:  []*wf.Def{d},
		RunID: "r1",
		Clock: func() time.Time { return now },
	}).(*wf.Engine)
	id, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ins, err := e.HandOut(id, 1)
	if err != nil || len(ins) != 1 {
		t.Fatalf("HandOut = %+v, %v", ins, err)
	}
	if err := e.Started(id, ins[0].Name, wf.Claim{Harness: "codex", Session: "s1", Agent: "a1", Transcript: trPath}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Prompt(id, ins[0].Name); err != nil {
		t.Fatal(err)
	}

	// Past 20m StallDefault: not in an observable model turn, stays running.
	now = now.Add(21 * time.Minute)
	if _, err := e.HandOut(id, 0); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.Status(id); st.Units[0].State != "running" {
		t.Fatalf("21m with session_meta only: state = %q, want running", st.Units[0].State)
	}

	// Past 30m FetchedLease: quiet check-in, NOT stalled.
	now = now.Add(10 * time.Minute)
	co := wf.Coordinator{Harness: "codex", Session: "s1"}
	res, err := e.NextWait(id, 0, co, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status() != wf.NextStatusQuiet || len(res.Stalled) != 0 || len(res.Quiet) != 1 || res.Quiet[0].Name != ins[0].Name {
		t.Fatalf("31m with session_meta only: status=%q stalled=%+v quiet=%+v, want quiet", res.Status(), res.Stalled, res.Quiet)
	}
	if st, _ := e.Status(id); st.Units[0].State != "quiet" {
		t.Fatalf("31m status = %q, want quiet", st.Units[0].State)
	}
	if evRes, _ := e.Wait(id, 0, time.Millisecond); len(eventsOf(evRes, wf.EventStall)) != 0 {
		t.Fatalf("session_meta-only quiet must not emit EventStall")
	}

	// Turn starts -> clears quiet; 21m later without writes -> confirmed model-turn stall.
	writeAt(t, trPath, now.Add(time.Minute),
		`{"type":"session_meta","payload":{"id":"sess-1"}}`,
		`{"type":"turn_context","payload":{"cwd":"/work"}}`,
		`{"type":"event_msg","payload":{"type":"task_started"}}`,
	)
	now = now.Add(22 * time.Minute)
	res, err = e.NextWait(id, 0, co, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if res.Status() != wf.NextStatusStalled || len(res.Stalled) != 1 || len(res.Quiet) != 0 || res.Stalled[0].Name != ins[0].Name {
		t.Fatalf("21m after task_started: status=%q stalled=%+v quiet=%+v, want stalled", res.Status(), res.Stalled, res.Quiet)
	}
}
