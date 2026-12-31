package wf_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	harnesspkg "github.com/alepar/super/harness"
	"github.com/alepar/super/wf"
)

type (
	TaskGraph    struct{}
	TaskWorker   struct{}
	tqiDone      struct{}
	tqiPartial   struct{}
	tqiStop      struct{}
	tqiTaskItem  struct{ ID string }
	tqiWorkerOut struct {
		TaskID string `json:"taskId"`
	}
)

func tqiTaskGraphDef() *wf.Def {
	child := wf.New("TaskChild")
	worker := wf.NewAgent[TaskWorker, tqiWorkerOut](child)
	cdone := wf.NewTerminal[tqiDone](child, wf.Success)
	cstop := wf.NewTerminal[tqiStop](child, wf.Stopped)
	child.OnFailure(wf.Blocked, cstop)
	child.OnFailure(wf.Unavailable, cstop)
	worker.Spec(
		wf.PromptText("Execute graph task {{in}}", wf.As("in", wf.ChildInput())),
		wf.Retry[TaskWorker](wf.Const(1), worker.To(cstop, "exhausted")),
	)
	worker.Dispatch(wf.ModelTier(wf.TierStandard), wf.OnFamily(wf.FamilyNamed("agy")))
	worker.Then(worker.To(cdone, "ok"))
	wf.Yield(cdone, func(c wf.Ctx) tqiWorkerOut { return wf.OutputOf(c, worker) })
	wf.Yield(cstop, func(wf.Ctx) tqiWorkerOut { return tqiWorkerOut{} })
	typedChild := wf.Typed[tqiTaskItem, tqiWorkerOut](child).Def()

	d := wf.New("tqi-graph")
	g := wf.NewSpawnGraph[TaskGraph](d, func(wf.Ctx) (wf.GraphSpec, error) {
		return wf.GraphSpec{
			Nodes: []wf.NodeSpec{
				{ID: "T4A", Template: "task", Input: tqiTaskItem{ID: "T4A"}},
				{ID: "T4B", Template: "task", Input: tqiTaskItem{ID: "T4B"}},
			},
		}, nil
	})
	g.Template("task", typedChild)
	g.Bounds(wf.GraphBounds{MaxNodes: 4, MaxDepth: 2})
	end := wf.NewTerminal[tqiDone](d, wf.Success)
	partial := wf.NewTerminal[tqiPartial](d, wf.Partial)
	stop := wf.NewTerminal[tqiStop](d, wf.Stopped)
	d.OnFailure(wf.Blocked, stop)
	g.Join(wf.AllSettled(), g.To(end, "done"), g.To(partial, "partial"))
	return d
}

// TestOpaqueStatusHandleInTextViews verifies that every headless launch mints an
// opaque handle surfaced in RenderStatus, status --json, and tool-quiet
// RenderNext prompts (and mirrored into HeadlessConfig.HandleEnv when set).
func TestOpaqueStatusHandleInTextViews(t *testing.T) {
	rec := newCmdRecorder(t)
	d := clFamilyDef("tqi-handle", wf.FamilyNamed("agy"), wf.TierStandard)
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	proc := &mutableProc{}
	state := t.TempDir()
	opts := rec.opts(wf.EngineOptions{
		Defs:            []*wf.Def{d},
		RunID:           "r-handle",
		StateRoot:       state,
		HeadlessProcess: proc,
		Harness:         "claude",
		Headless:        &wf.HeadlessConfig{HandleEnv: "CUSTOM_CHILD_HANDLE"},
		Clock:           func() time.Time { return now },
		RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
		HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
			return wf.HarnessCheckedData{Available: true}
		},
	})
	e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), opts).(*wf.Engine)
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := wf.Coordinator{Harness: "claude", Session: "coord-h"}
	ins, err := e.HandOutAs(run, 1, co)
	if err != nil || len(ins) != 1 {
		t.Fatalf("HandOutAs = %+v, %v", ins, err)
	}
	if _, err := e.SpawnWith(run, ins[0].Claim, co, nil, wf.SpawnOptions{SingleShot: true}); err != nil {
		t.Fatal(err)
	}
	writeAt(t, proc.outPath(), now,
		`{"event":"init","conversation_id":"agy-conv-h1"}`,
		`{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","step_type":"tool","tool_name":"run_command","command":"node --test --test-timeout=0"}}`,
	)

	st, err := e.Status(run)
	if err != nil || len(st.Units) != 1 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
	handle := st.Units[0].Handle
	if !strings.HasPrefix(handle, "wf-") {
		t.Fatalf("Handle = %q, want wf-<16hex>", handle)
	}

	statusText := wf.RenderStatus(st)
	if !strings.Contains(statusText, "  on agy (pid 7777)  handle="+handle) {
		t.Errorf("RenderStatus missing handle column:\n%s", statusText)
	}

	// Verify handle= is omitted in RenderStatus when UnitStatus.Handle is empty (e.g. pre-handle historical unit).
	noHandleText := wf.RenderStatus(wf.RunStatus{
		Units: []wf.UnitStatus{{Name: "u#1", State: "running", Harness: "agy", Pid: 7777}},
	})
	if strings.Contains(noHandleText, "handle=") {
		t.Errorf("RenderStatus printed handle= when empty:\n%s", noHandleText)
	}

	// Advance past 20m default ToolQuietAfter: NextWait surfaces tool-quiet with handle, tool name, and valid whole-line commands.
	now = now.Add(20*time.Minute + time.Second)
	nr, err := e.NextWait(run, 0, co, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if nr.Status() != wf.NextStatusQuiet || len(nr.Quiet) != 1 || !nr.Quiet[0].ToolQuiet || nr.Quiet[0].Handle != handle || nr.Quiet[0].Headless != "agy" {
		t.Fatalf("NextWait = %+v, want 1 tool-quiet agy unit with handle %s", nr, handle)
	}
	renderedNext := wf.RenderNext(nr, "claude", rec.l(run))
	for _, want := range []string{
		"quiet " + ins[0].Name + ":",
		"handle=" + handle,
		"inside a tool call with no new output since",
		"last tool: run_command",
	} {
		if !strings.Contains(renderedNext, want) {
			t.Errorf("RenderNext missing %q:\n%s", want, renderedNext)
		}
	}
	// Every printed command (tail, heartbeat active, interrupt, heartbeat died) must stand alone on its line.
	if n := rec.check(t, "tool-quiet next", renderedNext); n != 4 {
		t.Errorf("tool-quiet RenderNext command lines = %d, want 4:\n%s", n, renderedNext)
	}
}

// TestBoundedToolQuietRearmAndDrivePause verifies controllable-clock 20m tool-quiet
// timing, explicit `heartbeat active` rearming another full 20m window without
// auto-kill or retry burn, and `RunDriver` pausing on due tool-quiet units.
func TestBoundedToolQuietRearmAndDrivePause(t *testing.T) {
	d := hrSingleAgentDef("tqi-quiet-drive", "agy", false)
	now := time.Date(2026, 12, 30, 14, 0, 0, 0, time.UTC)
	proc := newHRProc()
	state, ws, bin := t.TempDir(), t.TempDir(), makeHRStubBins(t, true)
	var childOut string
	proc.onStart = func(idx, pid int, _ []string, _ []string, _, stdout, _, _ string) error {
		proc.setRunning(pid, true)
		childOut = stdout
		if idx == 1 {
			writeAt(t, stdout, now,
				`{"event":"init","conversation_id":"agy-q-1"}`,
				`{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","step_type":"tool","tool_name":"run_command"}}`,
			)
		} else {
			writeAt(t, stdout, now,
				`{"event":"init","conversation_id":"agy-q-1"}`,
				`{"event":"result","result":{"status":"SUCCESS","response":"completed"}}`,
			)
		}
		return nil
	}
	e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
		Defs:            []*wf.Def{d},
		RunID:           "r-qd",
		StateRoot:       state,
		Workspace:       ws,
		Harness:         "claude",
		Headless:        &wf.HeadlessConfig{All: "agy", HandleEnv: "CHILD_HANDLE"},
		HeadlessProcess: proc,
		Clock:           func() time.Time { return now },
		RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
		HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
			return wf.HarnessCheckedData{Available: true}
		},
	}).(*wf.Engine)
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var drvOut bytes.Buffer
	co := wf.Coordinator{Harness: "claude", Session: "drv-q"}
	drv := &wf.RunDriver{
		Run:         run,
		Coordinator: co,
		Environ:     []string{"PATH=" + bin},
		SingleShot:  true,
		Out:         &drvOut,
	}

	// Step 1 spawns hrWork#1.
	if st, err := drv.Step(e); err != nil || st != wf.DriveGoing {
		t.Fatalf("Step 1 = %v, %v", st, err)
	}
	if childOut == "" {
		t.Fatal("expected child stdout path")
	}

	// At 19m59s: still inside 20m ToolQuietAfter -> DriveGoing, state "running", 0 stops.
	now = now.Add(20*time.Minute - time.Second)
	if st, err := drv.Step(e); err != nil || st != wf.DriveGoing {
		t.Fatalf("at 19m59s Step = %v, %v, want DriveGoing", st, err)
	}
	if rs, _ := e.Status(run); rs.Units[0].State != "running" {
		t.Fatalf("at 19m59s unit state = %q, want running", rs.Units[0].State)
	}
	if proc.stops[9001] != 0 {
		t.Fatalf("child must never be auto-killed on quiet; stops=%d", proc.stops[9001])
	}

	// At 20m01s: transitions to UnitQuiet and RunDriver pauses with Kind=="quiet" and actionable commands.
	now = now.Add(2 * time.Second)
	if st, err := drv.Step(e); err != nil || st != wf.DrivePaused {
		t.Fatalf("at 20m01s Step = %v, %v, want DrivePaused", st, err)
	}
	if len(drv.Paused) != 1 || drv.Paused[0].Kind != "quiet" || drv.Paused[0].Unit != "hrWork#1" || !strings.Contains(drv.Paused[0].Prompt, "interrupt") {
		t.Fatalf("DrivePause = %+v, want quiet pause naming interrupt", drv.Paused)
	}
	if proc.stops[9001] != 0 {
		t.Fatalf("tool-quiet pause must not kill child; stops=%d", proc.stops[9001])
	}
	// Re-stepping RunDriver before answering still pauses immediately rather than spinning silently.
	if st, err := drv.Step(e); err != nil || st != wf.DrivePaused {
		t.Fatalf("unanswered quiet re-step = %v, %v, want DrivePaused", st, err)
	}

	// Explicit heartbeat active rearms a full 20m window!
	if err := e.HeartbeatAs(run, wf.HeartbeatTarget{Name: "hrWork#1", Note: "legitimate long suite"}, true, co); err != nil {
		t.Fatal(err)
	}
	if rs, _ := e.Status(run); rs.Units[0].State != "running" || rs.Units[0].Attempt != 1 {
		t.Fatalf("after heartbeat active: unit = %+v, want running attempt 1", rs.Units[0])
	}
	now = now.Add(19 * time.Minute)
	if st, err := drv.Step(e); err != nil || st != wf.DriveGoing {
		t.Fatalf("19m after heartbeat active rearm: Step = %v, %v, want DriveGoing", st, err)
	}

	// 21m after heartbeat active: quiet again -> interrupt with --resume-text steers in place on attempt 1!
	now = now.Add(2 * time.Minute)
	if st, err := drv.Step(e); err != nil || st != wf.DrivePaused {
		t.Fatalf("21m after heartbeat active: Step = %v, %v, want DrivePaused", st, err)
	}
	ires, err := e.InterruptWith(run, "hrWork#1", wf.InterruptOptions{
		Reason:     "hung node --test --test-timeout=0",
		ResumeText: "rerun focused tests with a finite timeout",
	}, co)
	if err != nil {
		t.Fatalf("InterruptWith(--resume-text): %v", err)
	}
	if !ires.Resumed || ires.ResumeSession != "agy-q-1" || proc.stops[9001] != 1 {
		t.Fatalf("InterruptResult = %+v, stops=%d, want Resumed=true agy-q-1 stops=1", ires, proc.stops[9001])
	}

	// Next RunDriver.Step spawns the resumed session (--resume agy-q-1) with operator guidance on stdin, still on attempt 1!
	drvOut.Reset()
	if st, err := drv.Step(e); err != nil || st != wf.DriveGoing {
		t.Fatalf("Step after interrupt --resume-text = %v, %v", st, err)
	}
	if !strings.Contains(drvOut.String(), "resumed hrWork#1 on agy:") || !strings.Contains(drvOut.String(), "session agy-q-1") {
		t.Errorf("driver output missing resumed launch:\n%s", drvOut.String())
	}
	if len(proc.stdins) != 2 || !strings.Contains(proc.stdins[1], "rerun focused tests with a finite timeout") {
		t.Errorf("resumed stdin missing guidance:\n%v", proc.stdins)
	}
	proc.setRunning(9002, false)
	if _, err := e.Done(run, "hrWork#1", wf.Submission{Output: json.RawMessage(`{"summary":"fixed"}`)}); err != nil {
		t.Fatal(err)
	}
	if st, err := drv.Step(e); err != nil || st != wf.DriveSucceeded {
		t.Fatalf("final Step = %v, %v, want DriveSucceeded", st, err)
	}

	// Verify RunDriver does NOT pause on non-tool quiet/stalled states (only tool-quiet pauses drive).
	t.Run("non-tool quiet or model-turn stalled keeps existing drive behavior", func(t *testing.T) {
		stateNT := t.TempDir()
		nowNT := time.Date(2026, 12, 30, 16, 0, 0, 0, time.UTC)
		procNT := newHRProc()
		procNT.onStart = func(_ int, pid int, _ []string, _ []string, _, stdout, _, _ string) error {
			procNT.setRunning(pid, true)
			// Active model turn (not ActivityTool): past StallDefault becomes UnitStalled, not tool-quiet.
			writeAt(t, stdout, nowNT,
				`{"event":"init","conversation_id":"agy-nt-1"}`,
				`{"event":"step_update","step_update":{"step_index":1,"state":"DONE","step_type":"agent_response"}}`,
			)
			return nil
		}
		eNT := wf.NewEngine(wf.FileJournal(stateNT), wf.NewAdapters(), wf.EngineOptions{
			Defs:            []*wf.Def{d},
			RunID:           "r-nt",
			StateRoot:       stateNT,
			Workspace:       ws,
			Harness:         "claude",
			Headless:        &wf.HeadlessConfig{All: "agy"},
			HeadlessProcess: procNT,
			Clock:           func() time.Time { return nowNT },
			RunDir:          func(r wf.RunID) string { return filepath.Join(stateNT, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		}).(*wf.Engine)
		runNT, err := eNT.Run(d, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		drvNT := &wf.RunDriver{
			Run:         runNT,
			Coordinator: co,
			Environ:     []string{"PATH=" + bin},
			SingleShot:  true,
		}
		if st, err := drvNT.Step(eNT); err != nil || st != wf.DriveGoing {
			t.Fatalf("Step 1 = %v, %v", st, err)
		}
		nowNT = nowNT.Add(25 * time.Minute)
		if st, err := drvNT.Step(eNT); err != nil || st != wf.DriveGoing {
			t.Fatalf("model-turn stalled Step = %v, %v, want DriveGoing (no new pause outside tool-quiet)", st, err)
		}
		if rs, _ := eNT.Status(runNT); rs.Units[0].State != "stalled" {
			t.Fatalf("unit state = %q, want stalled", rs.Units[0].State)
		}
	})
}

// TestInterruptGraphNodeIsolatesSiblings verifies that interrupting a graph
// node unit such as `tqiGraph/T4A/tqiWorker#1` stops and drains only T4A's
// headless child without disturbing sibling `tqiGraph/T4B/tqiWorker#1`, and
// works via both CLI `interrupt` and operator `dev interrupt`.
func TestInterruptGraphNodeIsolatesSiblings(t *testing.T) {
	def := tqiTaskGraphDef()
	adapters := wf.NewAdapters()

	state, ws, bin := t.TempDir(), t.TempDir(), makeHRStubBins(t, true)
	proc := newHRProc()
	unitPids := map[string]int{}
	var mu sync.Mutex
	proc.onStart = func(idx, pid int, _ []string, _ []string, stdin, stdout, _, _ string) error {
		proc.setRunning(pid, true)
		convID := fmt.Sprintf("agy-graph-%d", idx)
		writeAt(t, stdout, time.Now(),
			fmt.Sprintf(`{"event":"init","conversation_id":%q}`, convID),
			`{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","step_type":"tool","tool_name":"run_command"}}`,
		)
		mu.Lock()
		if strings.Contains(stdin, "T4A") || strings.Contains(stdin, "TaskGraph/T4A/") {
			unitPids["T4A"] = pid
		} else if strings.Contains(stdin, "T4B") || strings.Contains(stdin, "TaskGraph/T4B/") {
			unitPids["T4B"] = pid
		}
		mu.Unlock()
		return nil
	}

	e := wf.NewEngine(wf.FileJournal(state), adapters, wf.EngineOptions{
		Defs:            []*wf.Def{def},
		RunID:           "r-graph",
		StateRoot:       state,
		Workspace:       ws,
		Harness:         "claude",
		HeadlessProcess: proc,
		RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
		HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
			return wf.HarnessCheckedData{Available: true}
		},
	}).(*wf.Engine)
	run, err := e.Run(def, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := wf.Coordinator{Harness: "claude", Session: "coord-g"}
	ins, err := e.HandOutAs(run, 2, co)
	if err != nil || len(ins) != 2 {
		t.Fatalf("HandOutAs = %+v, %v, want 2 graph units", ins, err)
	}
	var unitA, unitB wf.Instruction
	for _, in := range ins {
		switch in.Name {
		case "TaskGraph/T4A/TaskWorker#1":
			unitA = in
		case "TaskGraph/T4B/TaskWorker#1":
			unitB = in
		default:
			t.Fatalf("unexpected graph unit name %q", in.Name)
		}
		if _, err := e.SpawnWith(run, in.Claim, co, []string{"PATH=" + bin}, wf.SpawnOptions{SingleShot: true}); err != nil {
			t.Fatal(err)
		}
	}
	pidA, pidB := unitPids["T4A"], unitPids["T4B"]
	if pidA == 0 || pidB == 0 || pidA == pidB {
		t.Fatalf("expected distinct pids for T4A and T4B, got %+v", unitPids)
	}

	// Interrupt ONLY T4A (two-step without --resume-text first, then operator dev interrupt guards checked too).
	ires, err := e.InterruptWith(run, unitA.Name, wf.InterruptOptions{Reason: "stuck test"}, co)
	if err != nil {
		t.Fatalf("InterruptWith(%s): %v", unitA.Name, err)
	}
	if ires.Resumed || ires.ResumeSession != "agy-graph-1" && ires.ResumeSession != "agy-graph-2" {
		t.Fatalf("InterruptResult = %+v, want open resumable recovery offer", ires)
	}
	if proc.stops[pidA] != 1 {
		t.Fatalf("expected 1 stop on T4A pid %d, got %d", pidA, proc.stops[pidA])
	}
	if proc.stops[pidB] != 0 {
		t.Fatalf("sibling T4B pid %d must not be stopped; stops=%d", pidB, proc.stops[pidB])
	}

	// Sibling T4B remains running and settles cleanly while T4A sits in RecoveryOffered.
	stMid, err := e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range stMid.Units {
		if u.Name == unitB.Name && u.State != "running" {
			t.Fatalf("sibling T4B state = %q, want running", u.State)
		}
	}
	proc.setRunning(pidB, false)
	if _, err := e.Done(run, unitB.Name, wf.Submission{Output: json.RawMessage(`{"taskId":"T4B"}`)}); err != nil {
		t.Fatalf("sibling T4B Done: %v", err)
	}

	// Repeated interrupt on T4A while its recovery offer is open fails cleanly without emitting a second offer.
	if _, err := e.InterruptWith(run, unitA.Name, wf.InterruptOptions{}, co); !errors.Is(err, wf.ErrRejected) {
		t.Fatalf("repeated InterruptWith while recovery open = %v, want ErrRejected", err)
	}

	// Answer recovery on T4A with resume --resume-text, spawn resumed T4A, and complete the graph run.
	if err := e.RecoverWith(run, unitA.Name, wf.RecoveryResume, wf.RecoverOptions{ResumeText: "use --test-timeout=5000"}); err != nil {
		t.Fatalf("RecoverWith(resume): %v", err)
	}
	// Interrupt while PendingResume is queued is also rejected cleanly.
	if _, err := e.InterruptWith(run, unitA.Name, wf.InterruptOptions{}, co); !errors.Is(err, wf.ErrRejected) {
		t.Fatalf("InterruptWith while PendingResume queued = %v, want ErrRejected", err)
	}

	resumeIns, err := e.HandOutAs(run, 1, co)
	if err != nil || len(resumeIns) != 1 || resumeIns[0].Name != unitA.Name || resumeIns[0].ResumeSession == "" {
		t.Fatalf("resume HandOutAs = %+v, %v", resumeIns, err)
	}
	spRes, err := e.SpawnWith(run, resumeIns[0].Claim, co, []string{"PATH=" + bin}, wf.SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatalf("SpawnWith(resumed T4A): %v", err)
	}
	proc.setRunning(spRes.Pid, false)
	if _, err := e.Done(run, unitA.Name, wf.Submission{Output: json.RawMessage(`{"taskId":"T4A"}`)}); err != nil {
		t.Fatalf("resumed T4A Done: %v", err)
	}
	// Stale interrupt on retired T4A is rejected cleanly.
	if _, err := e.InterruptWith(run, unitA.Name, wf.InterruptOptions{}, co); !errors.Is(err, wf.ErrRejected) {
		t.Fatalf("stale InterruptWith on retired unit = %v, want ErrRejected", err)
	}
	finalSt, err := e.Status(run)
	if err != nil || finalSt.Phase != wf.RunEnded || finalSt.Outcome != wf.Success {
		t.Fatalf("final graph status = %+v, %v, want ended/success", finalSt, err)
	}
}

// TestInterruptRacesNonResumableAndOperatorGuards covers:
// 1. Non-resumable child (no session emitted / custom cmd) fallback with LostCap=1 exemption on restart;
// 2. Drain timeout refusal (no conflicting offer while group still drains, then clean recovery once exited);
// 3. Child completion (`wf done`) racing during the unlocked drain window (no conflicting offer over UnitDone);
// 4. Operator `dev interrupt` CLI access from a generic shell vs agent refusal.
func TestInterruptRacesNonResumableAndOperatorGuards(t *testing.T) {
	t.Run("non-resumable child fallback and LostCap exemption", func(t *testing.T) {
		def := hrSingleAgentDef("tqi-nonres", "codex", false)
		state, ws, bin := t.TempDir(), t.TempDir(), makeHRStubBins(t, true)
		proc := newHRProc()
		proc.onStart = func(idx, pid int, _ []string, _ []string, _, stdout, _, _ string) error {
			proc.setRunning(pid, true)
			// Empty stream (interrupted before emitting thread.started): unresumable.
			_ = os.WriteFile(stdout, nil, 0o600)
			return nil
		}
		// Set LostCap: 1 to prove LostCauseInterrupted on RecoveryRestart is exempt from LostCap!
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
			Defs:            []*wf.Def{def},
			RunID:           "r-nr",
			StateRoot:       state,
			Workspace:       ws,
			Harness:         "claude",
			LostCap:         1,
			HeadlessProcess: proc,
			RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		}).(*wf.Engine)
		run, err := e.Run(def, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		co := wf.Coordinator{Harness: "claude", Session: "coord-nr"}
		ins, _ := e.HandOutAs(run, 1, co)
		if _, err := e.SpawnWith(run, ins[0].Claim, co, []string{"PATH=" + bin}, wf.SpawnOptions{SingleShot: true}); err != nil {
			t.Fatal(err)
		}

		// InterruptWith(--resume-text) stops the child, commits 1 clean RecoveryOffered, and rejects resume clearly.
		_, err = e.InterruptWith(run, ins[0].Name, wf.InterruptOptions{ResumeText: "try resume"}, co)
		if !errors.Is(err, wf.ErrRejected) || !strings.Contains(err.Error(), "cannot be resumed in place") {
			t.Fatalf("InterruptWith(--resume-text) on unresumable child = %v, want ErrRejected naming fallback", err)
		}
		recIns, err := e.HandOutAs(run, 1, co)
		if err != nil || len(recIns) != 1 || recIns[0].Kind != wf.InstructionRecovery || recIns[0].Recovery == nil || !recIns[0].Recovery.Interrupted || recIns[0].Recovery.ResumeSession != "" {
			t.Fatalf("expected single open interrupted recovery offer, got %+v, %v", recIns, err)
		}

		// Restarting via RecoverWith(restart --note) uses LostCauseInterrupted, so even at LostCap=1 it re-offers hrWork#2 instead of failing at LostCap!
		if err := e.RecoverWith(run, ins[0].Name, wf.RecoveryRestart, wf.RecoverOptions{PromptNote: "fresh attempt with finite timeout"}); err != nil {
			t.Fatalf("RecoverWith(restart): %v", err)
		}
		nextIns, err := e.HandOutAs(run, 1, co)
		if err != nil || len(nextIns) != 1 || nextIns[0].Name != "hrWork#2" {
			t.Fatalf("after interrupted restart at LostCap=1: got %+v, %v, want hrWork#2", nextIns, err)
		}
	})

	t.Run("drain timeout leaves no premature offer and child completion race preserves done", func(t *testing.T) {
		def := hrSingleAgentDef("tqi-race", "claude", false)
		state, ws, bin := t.TempDir(), t.TempDir(), makeHRStubBins(t, true)
		proc := newHRProc()
		// Override Stop and State so we can simulate slow draining and a child
		// completing (`wf done`) during the unlocked drain window.
		keepDraining := true
		var onDrainPoll func()
		origProc := &raceHeadlessProc{
			inner: proc,
			onState: func(h wf.HeadlessStartedData) wf.HeadlessState {
				if onDrainPoll != nil {
					fn := onDrainPoll
					onDrainPoll = nil
					fn()
				}
				return proc.State(h)
			},
			onStop: func(h wf.HeadlessStartedData) {
				if keepDraining {
					proc.mu.Lock()
					proc.stops[h.Pid]++
					proc.states[h.Pid] = wf.HeadlessDraining
					proc.mu.Unlock()
					return
				}
				proc.mu.Lock()
				proc.stops[h.Pid]++
				proc.states[h.Pid] = wf.HeadlessDraining
				proc.mu.Unlock()
			},
		}
		proc.onStart = func(idx, pid int, _ []string, _ []string, _, stdout, _, _ string) error {
			proc.setRunning(pid, true)
			_ = os.WriteFile(stdout, []byte(`{"type":"system","subtype":"init","session_id":"cl-race"}`+"\n"), 0o600)
			return nil
		}
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
			Defs:            []*wf.Def{def},
			RunID:           "r-race",
			StateRoot:       state,
			Workspace:       ws,
			Harness:         "codex",
			HeadlessProcess: origProc,
			RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		}).(*wf.Engine)
		t.Cleanup(wf.SetSpawnStopWait(60 * time.Millisecond))

		run, err := e.Run(def, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		co := wf.Coordinator{Harness: "codex", Session: "coord-r"}
		ins, _ := e.HandOutAs(run, 1, co)
		sp, err := e.SpawnWith(run, ins[0].Claim, co, []string{"PATH=" + bin}, wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatal(err)
		}

		// 1. Drain timeout: process stays HeadlessDraining past spawnStopWait -> error, NO recovery offer yet!
		if _, err := e.InterruptWith(run, ins[0].Name, wf.InterruptOptions{}, co); err == nil || !strings.Contains(err.Error(), "still draining") {
			t.Fatalf("expected drain timeout error, got %v", err)
		}
		if st, _ := e.Status(run); len(st.Recoveries) != 0 || st.Units[0].State != "running" {
			t.Fatalf("must not open recovery while process group still drains: %+v", st)
		}

		// 2. Child completes (`Done`) racing during the unlocked drain poll -> InterruptWith sees settled unit and writes NO conflicting offer!
		keepDraining = false
		proc.setRunning(sp.Pid, true)
		var pollCount int
		onDrainPoll = nil
		origProc.onState = func(h wf.HeadlessStartedData) wf.HeadlessState {
			st := proc.State(h)
			if st == wf.HeadlessDraining {
				pollCount++
				if pollCount == 2 {
					// Phase 1 has unlocked and we are inside Phase 2's unlocked drain poll!
					if _, derr := e.Done(run, ins[0].Name, wf.Submission{Output: json.RawMessage(`{"summary":"beat interrupt"}`)}); derr != nil {
						t.Errorf("racing Done failed: %v", derr)
					}
					_ = proc.Stop(h)
					return wf.HeadlessExited
				}
			}
			return st
		}
		if _, err := e.InterruptWith(run, ins[0].Name, wf.InterruptOptions{ResumeText: "too late"}, co); !errors.Is(err, wf.ErrRejected) {
			t.Fatalf("expected ErrRejected when child completed during drain, got %v", err)
		}
		if st, _ := e.Status(run); st.Phase != wf.RunEnded || st.Outcome != wf.Success || len(st.Recoveries) != 0 {
			t.Fatalf("expected clean RunEnded/Success with zero conflicting recoveries, got %+v", st)
		}
	})

	t.Run("CLI dev interrupt guards and real supervised process group drain", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("supervised subprocess test runs on linux")
		}
		e := newHeadlessE2E(t, "claude")
		// Write a wrapper for codex that spawns a hung grandchild sleep in the same process group!
		gcPidFile := filepath.Join(t.TempDir(), "grandchild.pid")
		realFake := filepath.Join(e.fakes, "codex")
		origScript, err := os.ReadFile(realFake)
		if err != nil {
			t.Fatal(err)
		}
		// Extract the test binary from origScript or invoke os.Executable() directly.
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		_ = origScript
		wrapper := fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = \"exec\" ] && [ \"$2\" != \"resume\" ] && [ \"$2\" != \"fork\" ] && [ \"$2\" != \"--help\" ]; then\n  if [ \"$WF_TEST_HUNG_TOOL\" = \"1\" ]; then\n    sleep 120 &\n    echo $! > %q\n    printf '%%s\\n' '{\"type\":\"thread.started\",\"thread_id\":\"th-live-int\"}'\n    printf '%%s\\n' '{\"type\":\"turn.started\"}'\n    printf '%%s\\n' '{\"type\":\"item.started\",\"item\":{\"id\":\"c1\",\"type\":\"command_execution\",\"command\":\"node --test --test-timeout=0\"}}'\n    wait\n    exit 0\n  fi\nfi\nWF_TEST_FAKE_HEADLESS=1 WF_TEST_FAKE_NAME=codex exec %q \"$@\"\n", gcPidFile, exe)
		if err := os.WriteFile(realFake, []byte(wrapper), 0o755); err != nil {
			t.Fatal(err)
		}

		t.Setenv("WF_TEST_HUNG_TOOL", "1")
		e.must("run", "family-codex", "--run-id", "r1", "--workspace", e.ws, "--child-handle-env", "OPAQUE_CHILD_HANDLE")
		insJSON := e.must("next", "r1", "1", "--json")
		var offered []wf.Instruction
		if err := json.Unmarshal([]byte(insJSON), &offered); err != nil || len(offered) != 1 {
			t.Fatalf("next --json = %s, %v", insJSON, err)
		}
		e.must("spawn", "r1", "--claim", offered[0].Claim, "--single-shot")

		// Wait until grandchild sleep is spawned and status --full shows the opaque handle.
		var gcPid int
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(30 * time.Millisecond) {
			if raw, err := os.ReadFile(gcPidFile); err == nil {
				gcPid, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
				if gcPid > 0 {
					break
				}
			}
		}
		if gcPid <= 0 {
			t.Fatal("hung grandchild tool process never started")
		}
		fullStatus := e.must("status", "r1", "--full")
		if !strings.Contains(fullStatus, "  handle=wf-") {
			t.Errorf("status --full missing opaque handle=:\n%s", fullStatus)
		}

		// `dev interrupt` from an agent harness (claude) is refused; from a plain generic operator shell it succeeds, kills the entire process group (including gcPid), and queues in-place resume!
		if code, _, er := e.call("dev", "interrupt", "r1", "clAsk#1"); code == 0 || !strings.Contains(er, "reserved for a person") {
			t.Fatalf("dev interrupt from claude exited %d: %s", code, er)
		}
		var opOut, opErr bytes.Buffer
		if code := wf.CLIWithEnv(e.cfg, []string{"dev", "interrupt", "r1", "clAsk#1", "--reason", "hung tool", "--resume-text", "run with finite timeout", "--state-dir", e.state}, &opOut, &opErr, func(string) string { return "" }); code != 0 {
			t.Fatalf("operator dev interrupt exited %d: %s%s", code, opOut.String(), opErr.String())
		}
		if !strings.Contains(opOut.String(), "queued resume of session th-live-int") {
			t.Errorf("unexpected dev interrupt output: %s", opOut.String())
		}
		// Verify the hung grandchild sleep process is completely dead (neither live nor non-zombie)!
		if testLinuxProcLive(gcPid) {
			t.Fatalf("hung grandchild pid %d survived supervisor process-group drain", gcPid)
		}

		// Relaunch resumed session cleanly to completion.
		t.Setenv("WF_TEST_HUNG_TOOL", "0")
		t.Setenv("WF_TEST_FAKE_MODE", "single")
		resumedJSON := e.must("next", "r1", "1", "--json")
		var resumedOffers []wf.Instruction
		if err := json.Unmarshal([]byte(resumedJSON), &resumedOffers); err != nil || len(resumedOffers) != 1 || resumedOffers[0].ResumeSession != "th-live-int" {
			t.Fatalf("expected resumed offer for th-live-int, got %s (%v)", resumedJSON, err)
		}
		e.must("spawn", "r1", "--claim", resumedOffers[0].Claim, "--single-shot")
		if j := e.waitJournal(`"run_ended"`); !strings.Contains(j, `"Outcome":"success"`) {
			t.Fatalf("resumed run did not finish in success:\n%s", j)
		}
	})

	t.Run("driven codex app-server protocol interrupt and historical journal compatibility", func(t *testing.T) {
		def := hrSingleAgentDef("tqi-driven-proto", "codex", false)
		state, ws, bin := t.TempDir(), t.TempDir(), makeHRStubBins(t, true)
		proc := newHRProc()
		// Simulate a protocol-driven codex-app-server-v2 stream that flushed
		// thread.started + turn.completed on turn/interrupt shutdown:
		// Interrupted=true must prevent RunDriver from auto-restarting it as a
		// normal HeadlessEndTurn!
		proc.onStart = func(idx, pid int, _ []string, _ []string, _, stdout, _, _ string) error {
			proc.setRunning(pid, true)
			_ = os.WriteFile(stdout, []byte(strings.Join([]string{
				`{"type":"thread.started","thread_id":"th-proto-1"}`,
				`{"type":"turn.started"}`,
				`{"type":"turn.completed","usage":{"input_tokens":400,"cached_input_tokens":100,"output_tokens":30}}`,
			}, "\n")+"\n"), 0o600)
			return nil
		}
		j := wf.FileJournal(state)
		e := wf.NewEngine(j, wf.NewAdapters(), wf.EngineOptions{
			Defs:            []*wf.Def{def},
			RunID:           "r-proto",
			StateRoot:       state,
			Workspace:       ws,
			Harness:         "claude",
			Headless:        &wf.HeadlessConfig{All: "codex"},
			HeadlessProcess: proc,
			RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		}).(*wf.Engine)
		run, err := e.Run(def, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		co := wf.Coordinator{Harness: "claude", Session: "coord-proto"}
		drv := &wf.RunDriver{
			Run:         run,
			Coordinator: co,
			Environ:     []string{"PATH=" + bin},
			SingleShot:  true,
		}
		if st, err := drv.Step(e); err != nil || st != wf.DriveGoing {
			t.Fatalf("Step 1 = %v, %v", st, err)
		}

		// Interrupt without --resume-text: even though stream has turn.completed (HeadlessEndTurn),
		// RunDriver must pause for operator/coordinator choice rather than auto-restarting!
		ires, err := e.InterruptWith(run, "hrWork#1", wf.InterruptOptions{Reason: "protocol steer"}, co)
		if err != nil || ires.ResumeSession != "th-proto-1" {
			t.Fatalf("InterruptWith = %+v, %v, want ResumeSession=th-proto-1", ires, err)
		}
		if st, err := drv.Step(e); err != nil || st != wf.DrivePaused || len(drv.Paused) != 1 || !strings.Contains(drv.Paused[0].Reason, "interrupted") {
			t.Fatalf("RunDriver must pause on interrupted offer rather than auto-restart: st=%v err=%v paused=%+v", st, err, drv.Paused)
		}

		// Also verify historical journal compatibility: an older journal's RecoveryOfferedData
		// with no `interrupted` JSON key still folds as Interrupted=false so RunDriver auto-restarts HeadlessEndTurn.
		stateHist := t.TempDir()
		jHist := wf.FileJournal(stateHist)
		eHist := wf.NewEngine(jHist, wf.NewAdapters(), wf.EngineOptions{
			Defs:            []*wf.Def{def},
			RunID:           "r-hist",
			StateRoot:       stateHist,
			Workspace:       ws,
			Harness:         "claude",
			Headless:        &wf.HeadlessConfig{All: "codex"},
			HeadlessProcess: proc,
			RunDir:          func(r wf.RunID) string { return filepath.Join(stateHist, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		}).(*wf.Engine)
		runHist, err := eHist.Run(def, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		drvHist := &wf.RunDriver{
			Run:         runHist,
			Coordinator: co,
			Environ:     []string{"PATH=" + bin},
			SingleShot:  true,
		}
		if st, err := drvHist.Step(eHist); err != nil || st != wf.DriveGoing {
			t.Fatalf("hist Step 1 = %v, %v", st, err)
		}
		// Child exits normally without interrupt -> RecoveryOffered has Interrupted omitted -> RunDriver auto-restarts!
		proc.setRunning(9002, false)
		if st, err := drvHist.Step(eHist); err != nil || st != wf.DriveGoing {
			t.Fatalf("hist Step 2 (legacy un-interrupted HeadlessEndTurn) = %v, %v, want auto-restart DriveGoing", st, err)
		}
	})

	t.Run("non-single-shot drain fence, already-exited rejection, and partial usage on interrupt", func(t *testing.T) {
		def := hrSingleAgentDef("tqi-drain-fence", "codex", false)
		state, ws, bin := t.TempDir(), t.TempDir(), makeHRStubBins(t, true)
		inner := newHRProc()
		groupStillDraining := true
		drainingPolls := 0
		var e *wf.Engine
		var run wf.RunID
		co := wf.Coordinator{Harness: "claude", Session: "coord-fence"}
		var drv *wf.RunDriver

		rproc := &raceHeadlessProc{
			inner: inner,
		}
		inner.onStart = func(idx, pid int, _ []string, _ []string, _, stdout, _, _ string) error {
			inner.setRunning(pid, true)
			line := `{"type":"thread.started","thread_id":"th-fence-1"}` + "\n" +
				`{"type":"item.started","item":{"id":"cmd1","type":"command_execution","command":"sleep 3600"}}` + "\n"
			_ = os.WriteFile(stdout, []byte(line), 0o600)
			return nil
		}
		rproc.onStop = func(h wf.HeadlessStartedData) {
			inner.setRunning(h.Pid, false)
		}
		rproc.onState = func(h wf.HeadlessStartedData) wf.HeadlessState {
			if inner.State(h) == wf.HeadlessRunning {
				return wf.HeadlessRunning
			}
			// Simulate a non-single-shot launch whose main CLI exited on SIGTERM
			// while a tool subprocess in its process group is still draining:
			// SingleShot==false sees HeadlessExited unless loseGoneHeadless forces
			// SingleShot=true for a pending interrupt.
			if groupStillDraining {
				if !h.SingleShot {
					return wf.HeadlessExited
				}
				drainingPolls++
				if drainingPolls == 1 {
					// Concurrent RunDriver.Step during unlocked Phase 2 drain must NOT
					// open an early un-interrupted RecoveryOffered while draining!
					if _, err := e.Status(run); err != nil {
						t.Errorf("concurrent Status during drain: %v", err)
					}
					return wf.HeadlessDraining
				}
				groupStillDraining = false
				// Now simulate concurrent loseGoneHeadless winning the lock right as
				// Quiet becomes true, BEFORE Phase 3 of InterruptWith re-locks!
				if st, err := drv.Step(e); err != nil || st != wf.DrivePaused {
					t.Errorf("concurrent drv.Step after drain = %v, %v, want DrivePaused (Interrupted preserved)", st, err)
				}
			}
			return wf.HeadlessExited
		}

		e = wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
			Defs:            []*wf.Def{def},
			RunID:           "r-fence",
			StateRoot:       state,
			Workspace:       ws,
			Harness:         "claude",
			Headless:        &wf.HeadlessConfig{All: "codex"},
			HeadlessProcess: rproc,
			RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		}).(*wf.Engine)
		var err error
		run, err = e.Run(def, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		drv = &wf.RunDriver{
			Run:         run,
			Coordinator: co,
			Environ:     []string{"PATH=" + bin},
			SingleShot:  false,
		}
		ins, err := e.HandOutAs(run, 1, co)
		if err != nil || len(ins) != 1 {
			t.Fatalf("HandOutAs: %v %+v", err, ins)
		}
		// Non-single-shot spawn + prompt fetch to claim the unit.
		if _, err := e.SpawnWith(run, ins[0].Claim, co, []string{"PATH=" + bin}, wf.SpawnOptions{SingleShot: false}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.PromptFetchAs(run, ins[0].Name, ins[0].Claim, harnesspkg.Caller{Harness: "codex", Session: "coord-fence", Agent: "th-fence-1", Is: harnesspkg.IsChild, FromEnv: true}); err != nil {
			t.Fatal(err)
		}

		ires, err := e.InterruptWith(run, ins[0].Name, wf.InterruptOptions{Reason: "fence check"}, co)
		if err != nil {
			t.Fatalf("InterruptWith with concurrent drain poll and drv.Step: %v", err)
		}
		if ires.ResumeSession != "th-fence-1" {
			t.Fatalf("InterruptResult = %+v, want ResumeSession=th-fence-1", ires)
		}
		recIns, err := e.HandOutAs(run, 1, co)
		if err != nil || len(recIns) != 1 || recIns[0].Recovery == nil || !recIns[0].Recovery.Interrupted || !strings.Contains(recIns[0].Recovery.Cause, "fence check") {
			t.Fatalf("RecoveryView after concurrent loseGoneHeadless = %+v (err=%v), want Interrupted=true with reason", recIns, err)
		}

		// Retiring the interrupted mid-turn attempt via restart must record Partial=true usage
		// and exempt the loss from LostCap.
		if err := e.RecoverWith(run, ins[0].Name, wf.RecoveryRestart, wf.RecoverOptions{}); err != nil {
			t.Fatalf("RecoverWith restart: %v", err)
		}
		urep, err := e.Usage(run)
		if err != nil || len(urep.Units) != 1 || !urep.Units[0].Partial {
			t.Fatalf("Usage after interrupted mid-turn restart = %+v (err=%v), want 1 unit with Partial=true", urep.Units, err)
		}

		// Spawn attempt #2 and let it exit on its own BEFORE InterruptWith:
		// InterruptWith must reject an already-exited un-interrupted process!
		ins2, err := e.HandOutAs(run, 1, co)
		if err != nil || len(ins2) != 1 {
			t.Fatalf("HandOutAs #2: %v %+v", err, ins2)
		}
		rproc.onState = nil
		rproc.onStop = nil
		if _, err := e.SpawnWith(run, ins2[0].Claim, co, []string{"PATH=" + bin}, wf.SpawnOptions{SingleShot: true}); err != nil {
			t.Fatal(err)
		}
		inner.setRunning(9002, false)
		if _, err := e.InterruptWith(run, ins2[0].Name, wf.InterruptOptions{}, co); !errors.Is(err, wf.ErrRejected) {
			t.Fatalf("InterruptWith on already-exited child = %v, want ErrRejected", err)
		}
	})

	t.Run("failed stop retains error with retry guidance while accepting observed drain", func(t *testing.T) {
		def := hrSingleAgentDef("tqi-stop-err", "codex", false)
		state, ws, bin := t.TempDir(), t.TempDir(), makeHRStubBins(t, true)
		inner := newHRProc()
		inner.onStart = func(idx, pid int, _ []string, _ []string, _, stdout, _, _ string) error {
			inner.setRunning(pid, true)
			_ = os.WriteFile(stdout, []byte(`{"type":"thread.started","thread_id":"th-stoperr-1"}`+"\n"), 0o600)
			return nil
		}
		rproc := &raceHeadlessProc{inner: inner}
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
			Defs:            []*wf.Def{def},
			RunID:           "r-stoperr",
			StateRoot:       state,
			Workspace:       ws,
			Harness:         "claude",
			Headless:        &wf.HeadlessConfig{All: "codex"},
			HeadlessProcess: rproc,
			RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		}).(*wf.Engine)
		run, err := e.Run(def, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		co := wf.Coordinator{Harness: "claude", Session: "coord-stoperr"}
		ins, err := e.HandOutAs(run, 1, co)
		if err != nil || len(ins) != 1 {
			t.Fatalf("HandOutAs: %v %+v", err, ins)
		}
		if _, err := e.SpawnWith(run, ins[0].Claim, co, []string{"PATH=" + bin}, wf.SpawnOptions{SingleShot: true}); err != nil {
			t.Fatal(err)
		}

		// 1. Stop fails and process stays live: must retain stop error, NOT claim
		// "stop signaled", leave process live & recovery offer pending, and offer clear retry guidance.
		restoreWait := wf.SetSpawnStopWait(60 * time.Millisecond)
		defer restoreWait()
		errStopDenied := errors.New("read-only stop directory")
		rproc.onStopErr = func(wf.HeadlessStartedData) error {
			return errStopDenied
		}
		_, err = e.InterruptWith(run, ins[0].Name, wf.InterruptOptions{Reason: "retryable stop failure"}, co)
		if err == nil || !errors.Is(err, errStopDenied) {
			t.Fatalf("InterruptWith on failed Stop = %v, want wrapped %v", err, errStopDenied)
		}
		if strings.Contains(err.Error(), "stop signaled") || !strings.Contains(err.Error(), "re-run interrupt") {
			t.Fatalf("failed Stop error should not claim stop signaled and must include retry guidance: %v", err)
		}
		midIns, err := e.HandOutAs(run, 1, co)
		if err != nil || (len(midIns) > 0 && midIns[0].Recovery != nil) {
			t.Fatalf("live child after failed Stop must not open recovery prematurely: %+v (%v)", midIns, err)
		}

		// 2. Retry once Stop clears: drains and opens the single Interrupted=true offer preserving original reason.
		rproc.onStopErr = nil
		ires, err := e.InterruptWith(run, ins[0].Name, wf.InterruptOptions{}, co)
		if err != nil || ires.ResumeSession != "th-stoperr-1" {
			t.Fatalf("retry InterruptWith = %+v, %v, want ResumeSession=th-stoperr-1", ires, err)
		}
		recIns, err := e.HandOutAs(run, 1, co)
		if err != nil || len(recIns) != 1 || recIns[0].Recovery == nil || !recIns[0].Recovery.Interrupted || !strings.Contains(recIns[0].Recovery.Cause, "retryable stop failure") {
			t.Fatalf("RecoveryView after retry = %+v (%v), want Interrupted=true with reason", recIns, err)
		}

		// 3. Restart into attempt #2: if Stop returns an error yet the process actually exits/drains,
		// InterruptWith still accepts the observed successful drain.
		if err := e.RecoverWith(run, ins[0].Name, wf.RecoveryRestart, wf.RecoverOptions{}); err != nil {
			t.Fatal(err)
		}
		ins2, err := e.HandOutAs(run, 1, co)
		if err != nil || len(ins2) != 1 {
			t.Fatalf("HandOutAs #2: %v %+v", err, ins2)
		}
		if _, err := e.SpawnWith(run, ins2[0].Claim, co, []string{"PATH=" + bin}, wf.SpawnOptions{SingleShot: true}); err != nil {
			t.Fatal(err)
		}
		rproc.onStopErr = func(h wf.HeadlessStartedData) error {
			inner.setRunning(h.Pid, false)
			return errors.New("late stop write sync warning")
		}
		if _, err := e.InterruptWith(run, ins2[0].Name, wf.InterruptOptions{Reason: "observed drain"}, co); err != nil {
			t.Fatalf("InterruptWith with observed drain despite Stop error failed: %v", err)
		}
		recIns2, err := e.HandOutAs(run, 1, co)
		if err != nil || len(recIns2) != 1 || recIns2[0].Recovery == nil || !recIns2[0].Recovery.Interrupted {
			t.Fatalf("RecoveryView after observed drain = %+v (%v), want Interrupted=true", recIns2, err)
		}
	})
}

type raceHeadlessProc struct {
	inner     *hrScriptedProc
	onState   func(wf.HeadlessStartedData) wf.HeadlessState
	onStop    func(wf.HeadlessStartedData)
	onStopErr func(wf.HeadlessStartedData) error
}

func (r *raceHeadlessProc) Start(argv, env []string, dir, stdin, stdout, stderr, status string) (int, uint64, error) {
	return r.inner.Start(argv, env, dir, stdin, stdout, stderr, status)
}

func (r *raceHeadlessProc) State(h wf.HeadlessStartedData) wf.HeadlessState {
	if r.onState != nil {
		return r.onState(h)
	}
	return r.inner.State(h)
}

func (r *raceHeadlessProc) Stop(h wf.HeadlessStartedData) error {
	if r.onStopErr != nil {
		return r.onStopErr(h)
	}
	if r.onStop != nil {
		r.onStop(h)
		return nil
	}
	return r.inner.Stop(h)
}

func (r *raceHeadlessProc) Sandboxed() string                      { return "" }
func (r *raceHeadlessProc) CanMessage(wf.HeadlessStartedData) bool { return false }
func (r *raceHeadlessProc) SendMessage(context.Context, wf.HeadlessStartedData, harnesspkg.DriveMessage) (harnesspkg.DriveMessageAck, error) {
	return harnesspkg.DriveMessageAck{OK: false, Code: "unsupported"}, nil
}

func testLinuxProcLive(pid int) bool {
	if pid <= 0 || syscall.Kill(pid, 0) != nil {
		return false
	}
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	s := string(b)
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return false
	}
	f := strings.Fields(s[i+1:])
	return len(f) == 0 || f[0] != "Z"
}
