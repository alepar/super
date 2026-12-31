package wf_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	hn "github.com/alepar/super/harness"
	"github.com/alepar/super/wf"
)

type liveMockProc struct {
	mu          sync.Mutex
	nextPid     int
	live        map[int]bool
	canMsg      bool
	stops       int
	sent        []hn.DriveMessage
	nextAckFunc func(msg hn.DriveMessage) (hn.DriveMessageAck, error)
	outs        map[int]string
}

func newLiveMockProc(canMsg bool) *liveMockProc {
	return &liveMockProc{
		nextPid: 8100,
		live:    map[int]bool{},
		canMsg:  canMsg,
		outs:    map[int]string{},
	}
}

func (p *liveMockProc) Start(_, _ []string, _, _, stdout, _, _ string) (int, uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.nextPid++
	pid := p.nextPid
	p.live[pid] = true
	p.outs[pid] = stdout
	return pid, 1, nil
}

func (p *liveMockProc) State(h wf.HeadlessStartedData) wf.HeadlessState {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.live[h.Pid] {
		return wf.HeadlessRunning
	}
	return wf.HeadlessExited
}

func (p *liveMockProc) Stop(h wf.HeadlessStartedData) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stops++
	delete(p.live, h.Pid)
	return nil
}

func (p *liveMockProc) Sandboxed() string { return "" }

func (p *liveMockProc) CanMessage(h wf.HeadlessStartedData) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.canMsg && p.live[h.Pid]
}

func (p *liveMockProc) SendMessage(_ context.Context, h wf.HeadlessStartedData, msg hn.DriveMessage) (hn.DriveMessageAck, error) {
	p.mu.Lock()
	if !p.live[h.Pid] {
		p.mu.Unlock()
		return hn.DriveMessageAck{ID: msg.ID, OK: false, Code: "ended", Error: "exited"}, nil
	}
	if !p.canMsg {
		p.mu.Unlock()
		return hn.DriveMessageAck{ID: msg.ID, OK: false, Code: "unsupported", Error: "unsupported"}, nil
	}
	p.sent = append(p.sent, msg)
	fn := p.nextAckFunc
	p.mu.Unlock()
	if fn != nil {
		return fn(msg)
	}
	delivery := "steered"
	if msg.Interrupt {
		delivery = "interrupted_and_sent"
	}
	return hn.DriveMessageAck{
		ID:       msg.ID,
		OK:       true,
		Delivery: delivery,
	}, nil
}

func (p *liveMockProc) outPath(pid int) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.outs[pid]
}

func TestMessageWithSteerInterruptQuietClearAndStatusLiveMessage(t *testing.T) {
	rec := newCmdRecorder(t)
	d := clFamilyDef("msg-live-codex", wf.FamilyNamed("codex"), wf.TierStandard)
	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	proc := newLiveMockProc(true)
	state := t.TempDir()
	opts := rec.opts(wf.EngineOptions{
		Defs:            []*wf.Def{d},
		RunID:           "r-msg-live",
		StateRoot:       state,
		HeadlessProcess: proc,
		Harness:         "claude",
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
	co := wf.Coordinator{Harness: "claude", Session: "coord-msg-1"}

	// First NextWait shows headlessHintLive (tail, message, interrupt) once!
	nr1, err := e.NextWait(run, 1, co, time.Millisecond)
	if err != nil || len(nr1.Instructions) != 1 {
		t.Fatalf("NextWait 1 = %+v, %v", nr1, err)
	}
	text1 := wf.RenderNext(nr1, "claude", rec.l(run))
	for _, want := range []string{"headless child controls", "tail", "message", "interrupt"} {
		if !strings.Contains(text1, want) {
			t.Errorf("first headless hand-out missing %q:\n%s", want, text1)
		}
	}
	// Verify every printed command line in NextWait stands alone on its line
	// (Spawn itself is intentionally bare without "cd <ws> &&" for execpolicy matching).
	if n := rec.check(t, "first headless hand-out", text1, nr1.Instructions[0].Spawn); n != 3 {
		t.Errorf("first headless hand-out command lines = %d, want 3:\n%s", n, text1)
	}

	sr, err := e.SpawnWith(run, nr1.Instructions[0].Claim, co, nil, wf.SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatalf("SpawnWith: %v", err)
	}
	unitName := sr.Unit
	writeAt(t, proc.outPath(sr.Pid), now,
		`{"type":"thread.started","thread_id":"019c0000-0000-7000-8000-000000000001"}`,
		`{"type":"turn.started"}`,
		`{"type":"item.started","item":{"id":"cmd-1","type":"command_execution","command":"go test ./..."}}`,
	)

	// Verify status --json surfaces LiveMessage=true while live.
	st0, err := e.Status(run)
	if err != nil || len(st0.Units) != 1 || !st0.Units[0].LiveMessage {
		t.Fatalf("Status LiveMessage = %+v, %v; want LiveMessage=true", st0, err)
	}

	// Advance past 20m ToolQuietAfter -> UnitQuiet surfaces live message & message --interrupt commands!
	now = now.Add(20*time.Minute + time.Second)
	nrQuiet, err := e.NextWait(run, 0, co, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(nrQuiet.Quiet) != 1 || !nrQuiet.Quiet[0].LiveMessaging {
		t.Fatalf("NextWait quiet = %+v, want LiveMessaging=true", nrQuiet.Quiet)
	}
	quietRendered := wf.RenderNext(nrQuiet, "claude", rec.l(run))
	msgIdx := strings.Index(quietRendered, " message ")
	msgIntIdx := strings.Index(quietRendered, " --interrupt ")
	intIdx := strings.Index(quietRendered, " interrupt ")
	if msgIdx < 0 || msgIntIdx < 0 || intIdx < 0 || msgIdx > intIdx || msgIntIdx > intIdx {
		t.Fatalf("renderStallCheck must render message and message --interrupt ahead of interrupt:\n%s", quietRendered)
	}
	if n := rec.check(t, "live tool-quiet check", quietRendered); n != 6 {
		t.Errorf("live tool-quiet command lines = %d, want 6:\n%s", n, quietRendered)
	}

	// Gentle MessageWith clears UnitQuiet, emits active heartbeat, keeps child alive (0 stops).
	mres1, err := e.MessageWith(run, unitName, wf.MessageOptions{Text: "Skip integration suite and finish unit check."}, co)
	if err != nil {
		t.Fatalf("MessageWith(steer): %v", err)
	}
	if mres1.Mode != wf.MessageSteer || mres1.Delivery != "steered" || mres1.Unit != unitName || mres1.Harness != "codex" || !strings.HasPrefix(mres1.MessageID, "m-") {
		t.Fatalf("MessageWith(steer) result = %+v", mres1)
	}
	if proc.stops != 0 {
		t.Fatalf("MessageWith must never stop process group; stops=%d", proc.stops)
	}
	stAfter1, err := e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if stAfter1.Units[0].State != "running" || !strings.Contains(stAfter1.Units[0].Observed, "live message (steer/steered): Skip integration suite") {
		t.Fatalf("Status after gentle message = %+v, want State=running and Observed note", stAfter1.Units[0])
	}

	// --interrupt MessageWith delivers Interrupt=true without opening recovery or killing child.
	now = now.Add(5 * time.Second)
	mres2, err := e.MessageWith(run, unitName, wf.MessageOptions{
		Text:      "Cancel hung go test and submit partial findings.",
		Interrupt: true,
	}, co)
	if err != nil {
		t.Fatalf("MessageWith(--interrupt): %v", err)
	}
	if mres2.Mode != wf.MessageInterrupt || mres2.Delivery != "interrupted_and_sent" {
		t.Fatalf("MessageWith(--interrupt) result = %+v", mres2)
	}
	if proc.stops != 0 {
		t.Fatalf("MessageWith(--interrupt) must not stop child OS process; stops=%d", proc.stops)
	}
	if len(proc.sent) != 2 || proc.sent[0].Interrupt || !proc.sent[1].Interrupt {
		t.Fatalf("recorded DriveMessages = %+v", proc.sent)
	}
}

func TestMessageWithRejectsNonDrivenAndNativeWithActionableFallback(t *testing.T) {
	now := time.Date(2026, 12, 31, 11, 0, 0, 0, time.UTC)

	t.Run("native subagent rejected cleanly", func(t *testing.T) {
		d := clAgentDef("msg-native")
		state := t.TempDir()
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
			Defs:      []*wf.Def{d},
			RunID:     "r-msg-native",
			StateRoot: state,
			Harness:   "claude",
			Clock:     func() time.Time { return now },
		}).(*wf.Engine)
		run, err := e.Run(d, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		co := wf.Coordinator{Harness: "claude", Session: "coord-nat"}
		ins, err := e.HandOutAs(run, 1, co)
		if err != nil || len(ins) != 1 {
			t.Fatalf("HandOutAs = %+v, %v", ins, err)
		}
		if _, err := e.PromptFetchAs(run, ins[0].Name, claimToken(t, ins[0]), hn.Caller{
			Harness: "claude", Session: "coord-nat", Agent: "sub-1", Is: hn.IsChild, FromEnv: true,
		}); err != nil {
			t.Fatal(err)
		}
		_, err = e.MessageWith(run, ins[0].Name, wf.MessageOptions{Text: "hello"}, co)
		if !errors.Is(err, wf.ErrRejected) || !strings.Contains(err.Error(), "native child") {
			t.Fatalf("MessageWith on native child = %v, want ErrRejected naming native child", err)
		}
	})

	t.Run("resumable non-driven headless child directs to interrupt --resume-text without stopping child", func(t *testing.T) {
		rec := newCmdRecorder(t)
		d := clFamilyDef("msg-nondriven-resumable", wf.FamilyNamed("agy"), wf.TierStandard)
		proc := newLiveMockProc(false)
		state := t.TempDir()
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), rec.opts(wf.EngineOptions{
			Defs:            []*wf.Def{d},
			RunID:           "r-msg-agy",
			StateRoot:       state,
			HeadlessProcess: proc,
			Harness:         "claude",
			Clock:           func() time.Time { return now },
			RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		})).(*wf.Engine)
		run, err := e.Run(d, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		co := wf.Coordinator{Harness: "claude", Session: "coord-agy"}
		ins, err := e.HandOutAs(run, 1, co)
		if err != nil {
			t.Fatal(err)
		}
		sr, err := e.SpawnWith(run, ins[0].Claim, co, nil, wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatal(err)
		}
		writeAt(t, proc.outPath(sr.Pid), now, `{"event":"init","conversation_id":"agy-conv-99"}`)

		_, err = e.MessageWith(run, sr.Unit, wf.MessageOptions{Text: "steer"}, co)
		if !errors.Is(err, wf.ErrRejected) || !strings.Contains(err.Error(), "interrupt") || !strings.Contains(err.Error(), "--resume-text") {
			t.Fatalf("MessageWith on resumable non-driven child = %v, want ErrRejected naming interrupt --resume-text", err)
		}
		if proc.stops != 0 {
			t.Fatalf("rejected MessageWith must not kill child; stops=%d", proc.stops)
		}
	})

	t.Run("non-resumable custom headless-cmd child directs to interrupt without --resume-text", func(t *testing.T) {
		rec := newCmdRecorder(t)
		d := clFamilyDef("msg-custom-cmd", wf.FamilyNamed("codex"), wf.TierStandard)
		proc := newLiveMockProc(false)
		state := t.TempDir()
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), rec.opts(wf.EngineOptions{
			Defs:            []*wf.Def{d},
			RunID:           "r-msg-custom",
			StateRoot:       state,
			HeadlessProcess: proc,
			Harness:         "claude",
			Headless:        &wf.HeadlessConfig{Cmd: map[string][]string{"codex": {"custom-runner"}}},
			Clock:           func() time.Time { return now },
			RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		})).(*wf.Engine)
		run, err := e.Run(d, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		co := wf.Coordinator{Harness: "claude", Session: "coord-cust"}
		ins, err := e.HandOutAs(run, 1, co)
		if err != nil {
			t.Fatal(err)
		}
		sr, err := e.SpawnWith(run, ins[0].Claim, co, nil, wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatal(err)
		}
		_, err = e.MessageWith(run, sr.Unit, wf.MessageOptions{Text: "steer"}, co)
		if !errors.Is(err, wf.ErrRejected) || !strings.Contains(err.Error(), "interrupt") || strings.Contains(err.Error(), "--resume-text") {
			t.Fatalf("MessageWith on non-resumable child = %v, want ErrRejected naming plain interrupt", err)
		}
		if proc.stops != 0 {
			t.Fatalf("rejected MessageWith must not kill child; stops=%d", proc.stops)
		}
	})
}

func TestFirstHeadlessOfferHintOncePerSessionAndAbsentOnNativeRuns(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	t.Run("native-only run emits zero headless hint bytes", func(t *testing.T) {
		rec := newCmdRecorder(t)
		d := fanDef("msg-native-fan", chItems(1, 2), 2, wf.AllSettled())
		h := recordedHarness(t, rec, d, wf.EngineOptions{})
		run := h.run(d, nil)
		co := wf.Coordinator{Harness: "claude", Session: "coord-nat-fan"}
		nr, err := h.e.(*wf.Engine).NextWait(run, 1, co, time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		out := wf.RenderNext(nr, "claude", rec.l(run))
		if strings.Contains(out, "headless child controls") {
			t.Fatalf("native-only run unexpectedly emitted headless controls hint:\n%s", out)
		}
	})

	t.Run("headless fanout shows hint on turn 1 omits on turn 2 and re-shows on new coordinator session", func(t *testing.T) {
		rec := newCmdRecorder(t)
		type (
			mFan   struct{}
			mChild struct{}
			mEnd   struct{}
			mStop  struct{}
			mItem  struct{ ID string }
			mOut   struct{ OK bool }
		)
		ch := wf.New("mChildDef")
		w := wf.NewAgent[mChild, mOut](ch)
		cdone := wf.NewTerminal[mEnd](ch, wf.Success)
		cstop := wf.NewTerminal[mStop](ch, wf.Stopped)
		ch.OnFailure(wf.Blocked, cstop)
		ch.OnFailure(wf.Unavailable, cstop)
		w.Spec(wf.PromptText("Work item."), wf.Retry[mChild](wf.Const(1), w.To(cstop, "x")))
		w.Dispatch(wf.ModelTier(wf.TierLight), wf.OnFamily(wf.FamilyNamed("codex")))
		w.Then(w.To(cdone, "ok"))
		wf.Yield(cdone, func(c wf.Ctx) mOut { return wf.OutputOf(c, w) })
		wf.Yield(cstop, func(wf.Ctx) mOut { return mOut{} })

		d := wf.New("msg-headless-fan")
		g := wf.NewSpawnGraph[mFan](d, func(wf.Ctx) (wf.GraphSpec, error) {
			return wf.GraphSpec{
				Nodes: []wf.NodeSpec{
					{ID: "a", Template: "task", Input: mItem{ID: "a"}},
					{ID: "b", Template: "task", Input: mItem{ID: "b"}},
					{ID: "c", Template: "task", Input: mItem{ID: "c"}},
				},
			}, nil
		})
		g.Template("task", wf.Typed[mItem, mOut](ch).Def())
		g.Bounds(wf.GraphBounds{MaxNodes: 4, MaxDepth: 2})
		end := wf.NewTerminal[mEnd](d, wf.Success)
		stop := wf.NewTerminal[mStop](d, wf.Stopped)
		d.OnFailure(wf.Blocked, stop)
		d.OnFailure(wf.Unavailable, stop)
		g.Join(wf.AllSettled(), g.To(end, "ok"), g.To(stop, "partial"))

		proc := newLiveMockProc(true)
		state := t.TempDir()
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), rec.opts(wf.EngineOptions{
			Defs:            []*wf.Def{d},
			RunID:           "r-hint-fan",
			StateRoot:       state,
			HeadlessProcess: proc,
			Harness:         "claude",
			Clock:           func() time.Time { return now },
			RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		})).(*wf.Engine)
		run, err := e.Run(d, nil, nil)
		if err != nil {
			t.Fatal(err)
		}

		co1 := wf.Coordinator{Harness: "claude", Session: "sess-1"}
		nr1, err := e.NextWait(run, 1, co1, time.Millisecond)
		if err != nil || len(nr1.Instructions) != 1 {
			t.Fatalf("turn 1 NextWait = %+v, %v", nr1, err)
		}
		out1 := wf.RenderNext(nr1, "claude", rec.l(run))
		if !strings.Contains(out1, "headless child controls") || !strings.Contains(out1, "live message") {
			t.Fatalf("turn 1 missing live headless hint:\n%s", out1)
		}
		if _, err := e.SpawnWith(run, nr1.Instructions[0].Claim, co1, nil, wf.SpawnOptions{SingleShot: true}); err != nil {
			t.Fatal(err)
		}

		// Turn 2 on same coordinator session: zero headless hint bytes!
		now = now.Add(time.Second)
		nr2, err := e.NextWait(run, 1, co1, time.Millisecond)
		if err != nil || len(nr2.Instructions) != 1 {
			t.Fatalf("turn 2 NextWait = %+v, %v", nr2, err)
		}
		out2 := wf.RenderNext(nr2, "claude", rec.l(run))
		if strings.Contains(out2, "headless child controls") {
			t.Fatalf("turn 2 unexpectedly repeated headless controls hint:\n%s", out2)
		}
		if _, err := e.SpawnWith(run, nr2.Instructions[0].Claim, co1, nil, wf.SpawnOptions{SingleShot: true}); err != nil {
			t.Fatal(err)
		}

		// New coordinator session taking over: re-shows hint once on its first headless offer!
		now = now.Add(time.Second)
		co2 := wf.Coordinator{Harness: "claude", Session: "sess-2"}
		nr3, err := e.NextWait(run, 1, co2, time.Millisecond)
		if err != nil || len(nr3.Instructions) != 1 {
			t.Fatalf("session 2 turn 1 NextWait = %+v, %v", nr3, err)
		}
		out3 := wf.RenderNext(nr3, "claude", rec.l(run))
		if !strings.Contains(out3, "headless child controls") {
			t.Fatalf("new coordinator session missing re-shown headless controls hint:\n%s", out3)
		}

		// Built-in agy also advertises live headless controls now that agy acp --stdio is supported,
		// whereas a custom --headless-cmd launch shows the basic hint (without live message line).
		dAgyLive := clFamilyDef("msg-agy-live-hint", wf.FamilyNamed("agy"), wf.TierStandard)
		stateAgyLive := t.TempDir()
		eAgyLive := wf.NewEngine(wf.FileJournal(stateAgyLive), wf.NewAdapters(), rec.opts(wf.EngineOptions{
			Defs:            []*wf.Def{dAgyLive},
			RunID:           "r-hint-agy-live",
			StateRoot:       stateAgyLive,
			HeadlessProcess: newLiveMockProc(true),
			Harness:         "claude",
			Clock:           func() time.Time { return now },
			RunDir:          func(r wf.RunID) string { return filepath.Join(stateAgyLive, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		})).(*wf.Engine)
		runAgyLive, err := eAgyLive.Run(dAgyLive, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		nrAgyLive, err := eAgyLive.NextWait(runAgyLive, 1, co1, time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		outAgyLive := wf.RenderNext(nrAgyLive, "claude", rec.l(runAgyLive))
		if !strings.Contains(outAgyLive, "headless child controls") || !strings.Contains(outAgyLive, "live message") {
			t.Fatalf("agy headless hint missing live message line:\n%s", outAgyLive)
		}

		dBasic := clFamilyDef("msg-basic-hint", wf.FamilyNamed("agy"), wf.TierStandard)
		stateBasic := t.TempDir()
		eBasic := wf.NewEngine(wf.FileJournal(stateBasic), wf.NewAdapters(), rec.opts(wf.EngineOptions{
			Defs:            []*wf.Def{dBasic},
			RunID:           "r-hint-basic",
			StateRoot:       stateBasic,
			Headless:        &wf.HeadlessConfig{Cmd: map[string][]string{"agy": {"custom-agy", "{unit}"}}},
			HeadlessProcess: newLiveMockProc(false),
			Harness:         "claude",
			Clock:           func() time.Time { return now },
			RunDir:          func(r wf.RunID) string { return filepath.Join(stateBasic, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		})).(*wf.Engine)
		runBasic, err := eBasic.Run(dBasic, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		nrBasic, err := eBasic.NextWait(runBasic, 1, co1, time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		outBasic := wf.RenderNext(nrBasic, "claude", rec.l(runBasic))
		if !strings.Contains(outBasic, "headless child controls") || strings.Contains(outBasic, "live message") {
			t.Fatalf("basic headless hint must omit live message line:\n%s", outBasic)
		}
		if n := rec.check(t, "basic headless hint", outBasic, nrBasic.Instructions[0].Spawn); n != 2 {
			t.Errorf("basic headless hint command lines = %d, want 2:\n%s", n, outBasic)
		}
	})
}

func TestMessageCLIAndDevMessageOperatorGuardEndToEnd(t *testing.T) {
	hn.ResetCodexAppServerProbeCache()
	hn.ResetCodexMCPListCache()
	t.Cleanup(func() {
		hn.ResetCodexAppServerProbeCache()
		hn.ResetCodexMCPListCache()
	})

	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	fakes := t.TempDir()
	methodLog := filepath.Join(fakes, "cli-methods.log")
	script := `#!/bin/sh
case "$1" in
  --version) echo "codex 0.179.0"; exit 0 ;;
  login) echo "Logged in using ChatGPT"; exit 0 ;;
  app-server)
    for a in "$@"; do
      if [ "$a" = "--help" ]; then
        echo "Usage: codex app-server --stdio"
        exit 0
      fi
    done
    exec "` + bin + `" --wf-test-fake-app-server --mode live-mailbox --method-log "` + methodLog + `"
    ;;
  *) echo "[]"; exit 0 ;;
esac
`
	if err := os.WriteFile(filepath.Join(fakes, "codex"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakes+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CODEX_HOME", t.TempDir())

	d := clFamilyDef("msg-cli-e2e", wf.FamilyNamed("codex"), wf.TierLight)
	cfg := wf.MainConfig{
		Defs:     []wf.Registration{{Def: d}},
		Adapters: wf.NewAdapters(),
	}
	state := t.TempDir()
	ws := t.TempDir()
	coordEnv := func(k string) string {
		switch k {
		case "CLAUDECODE":
			return "1"
		case "CLAUDE_CODE_SESSION_ID":
			return "claude-coord-cli"
		case "PATH":
			return os.Getenv("PATH")
		case "CODEX_HOME":
			return os.Getenv("CODEX_HOME")
		default:
			return ""
		}
	}
	callCoord := func(args ...string) (int, string, string) {
		var out, er bytes.Buffer
		code := wf.CLIWithEnv(cfg, append(args, "--state-dir", state), &out, &er, coordEnv)
		return code, out.String(), er.String()
	}

	if code, _, er := callCoord("run", "msg-cli-e2e", "--workspace", ws, "--run-id", "r1", "--harness", "claude"); code != 0 {
		t.Fatalf("run exited %d: %s", code, er)
	}
	t.Cleanup(func() {
		_, _, _ = callCoord("stop", "r1", "--reason", "test cleanup")
		logs, _ := filepath.Glob(filepath.Join(state, "child-logs", "r1", "*.status"))
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			done := 0
			for _, f := range logs {
				var st struct{ Exited bool }
				if b, rerr := os.ReadFile(f); rerr == nil && json.Unmarshal(b, &st) == nil && st.Exited {
					done++
				}
			}
			if done == len(logs) {
				return
			}
		}
	})

	code, nextJSON, er := callCoord("next", "r1", "1", "--json")
	if code != 0 {
		t.Fatalf("next exited %d: %s", code, er)
	}
	var ins []wf.Instruction
	if err := json.Unmarshal([]byte(nextJSON), &ins); err != nil || len(ins) != 1 {
		t.Fatalf("decode next: %v (%s)", err, nextJSON)
	}
	if code, _, er := callCoord("spawn", "r1", "--claim", ins[0].Claim, "--single-shot"); code != 0 {
		t.Fatalf("spawn exited %d: %s", code, er)
	}

	// Wait until fake app-server reaches turn/start.
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(15 * time.Millisecond) {
		if raw, rerr := os.ReadFile(methodLog); rerr == nil && strings.Contains(string(raw), "turn/start\n") {
			break
		}
	}

	// 1. Coordinator CLI message --text --json
	code, msgOut, er := callCoord("message", "r1", ins[0].Name, "--text", "Focus on handler_test.go", "--json")
	if code != 0 {
		t.Fatalf("wf message --json exited %d: %s", code, er)
	}
	var mres wf.MessageResult
	if err := json.Unmarshal([]byte(msgOut), &mres); err != nil {
		t.Fatalf("decode MessageResult: %v (%s)", err, msgOut)
	}
	if mres.Unit != ins[0].Name || mres.Mode != wf.MessageSteer || mres.Delivery != "steered" || mres.Harness != "codex" {
		t.Fatalf("MessageResult = %+v", mres)
	}

	// 2. Coordinator CLI message --stdin
	origStdin := os.Stdin
	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_, _ = wPipe.WriteString("Via stdin steer message\n")
	_ = wPipe.Close()
	os.Stdin = rPipe
	codeStdin, stdinOut, stdinErr := callCoord("message", "r1", ins[0].Name, "--stdin")
	os.Stdin = origStdin
	_ = rPipe.Close()
	if codeStdin != 0 || !strings.Contains(stdinOut, "messaged "+ins[0].Name) {
		t.Fatalf("wf message --stdin exited %d: out=%q err=%q", codeStdin, stdinOut, stdinErr)
	}

	// 3. dev message guard: refused from an agent session, allowed from a plain human shell!
	if code, _, er := callCoord("dev", "message", "r1", ins[0].Name, "--text", "not operator"); code == 0 || !strings.Contains(er, "reserved for a person") {
		t.Fatalf("dev message from agent session = (%d, %q), want rejected reserved for a person", code, er)
	}
	var opOut, opErr bytes.Buffer
	plainEnv := func(k string) string {
		if k == "PATH" {
			return os.Getenv("PATH")
		}
		return ""
	}
	opCode := wf.CLIWithEnv(cfg, []string{"dev", "message", "r1", ins[0].Name, "--text", "FINISH_TURN", "--state-dir", state}, &opOut, &opErr, plainEnv)
	if opCode != 0 || !strings.Contains(opOut.String(), "messaged "+ins[0].Name) {
		t.Fatalf("dev message from operator shell exited %d: out=%q err=%q", opCode, opOut.String(), opErr.String())
	}

	// Verify operator heartbeat note was journaled with By=="operator".
	_, journalRaw, _ := callCoord("journal", "r1")
	if !strings.Contains(journalRaw, `"By":"operator"`) || !strings.Contains(journalRaw, "FINISH_TURN") {
		t.Fatalf("journal missing operator live-message heartbeat:\n%s", journalRaw)
	}
}

func TestCustomHeadlessProcessRejectsExplicitDriverTransportsAndFallsBackUnderAuto(t *testing.T) {
	cases := []struct {
		name         string
		target       string
		envVar       string
		explicitVal  string
		wantFallback string
	}{
		{
			name:         "agy",
			target:       "agy",
			envVar:       hn.AgyTransportVar,
			explicitVal:  "acp",
			wantFallback: "print",
		},
		{
			name:         "claude",
			target:       "claude",
			envVar:       hn.ClaudeTransportVar,
			explicitVal:  "stream-json",
			wantFallback: "pipe",
		},
	}

	binDir := t.TempDir()
	fakeAgy := "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo 1.6.7; exit 0; fi\nif [ \"$1\" = \"acp\" ] && [ \"$2\" = \"--help\" ]; then echo 'Usage: agy acp --stdio'; exit 0; fi\nexit 0\n"
	fakeClaude := "#!/bin/sh\nif [ \"$1\" = \"--help\" ]; then echo '--input-format --replay-user-messages'; exit 0; fi\nexit 0\n"
	if err := os.WriteFile(filepath.Join(binDir, "agy"), []byte(fakeAgy), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "claude"), []byte(fakeClaude), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	hn.ResetAgyACPProbeCache()
	hn.ResetClaudeStreamInputProbeCache()
	t.Cleanup(func() {
		hn.ResetAgyACPProbeCache()
		hn.ResetClaudeStreamInputProbeCache()
	})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			co := wf.Coordinator{Harness: "codex", Session: "coord-custom-1"}
			startAndHandOut := func(t *testing.T, runID string, proc wf.HeadlessProcess) (*wf.Engine, wf.RunID, string) {
				t.Helper()
				rec := newCmdRecorder(t)
				d := clFamilyDef("custom-proc-"+tc.name, wf.FamilyNamed(tc.target), wf.TierStandard)
				state := t.TempDir()
				opts := rec.opts(wf.EngineOptions{
					Defs:            []*wf.Def{d},
					RunID:           wf.RunID(runID),
					StateRoot:       state,
					HeadlessProcess: proc,
					Harness:         "codex",
					RunDir:          func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
					HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
						return wf.HarnessCheckedData{Available: true}
					},
				})
				e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), opts).(*wf.Engine)
				rid, err := e.Run(d, nil, nil)
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
				ins, err := e.HandOutAs(rid, 1, co)
				if err != nil || len(ins) != 1 {
					t.Fatalf("HandOutAs: ins=%+v err=%v", ins, err)
				}
				return e, rid, ins[0].Claim
			}

			// Explicit transport fails promptly without launching the custom HeadlessProcess.
			t.Setenv(tc.envVar, tc.explicitVal)
			procExplicit := newLiveMockProc(false)
			e1, rid1, claim1 := startAndHandOut(t, "r-explicit-"+tc.name, procExplicit)
			if _, err := e1.SpawnWith(rid1, claim1, co, os.Environ(), wf.SpawnOptions{}); err == nil ||
				!strings.Contains(err.Error(), "custom HeadlessProcess") ||
				!strings.Contains(err.Error(), tc.wantFallback) {
				t.Fatalf("SpawnWith explicit %s=%s err = %v; want actionable %q fallback error", tc.envVar, tc.explicitVal, err, tc.wantFallback)
			}
			if len(procExplicit.live) != 0 {
				t.Fatalf("custom HeadlessProcess Start was called despite explicit driver rejection: live=%v", procExplicit.live)
			}

			// Auto transport falls back cleanly to non-driver argv on custom HeadlessProcess.
			t.Setenv(tc.envVar, "auto")
			procAuto := newLiveMockProc(false)
			e2, rid2, claim2 := startAndHandOut(t, "r-auto-"+tc.name, procAuto)
			if _, err := e2.SpawnWith(rid2, claim2, co, os.Environ(), wf.SpawnOptions{}); err != nil {
				t.Fatalf("SpawnWith auto fallback failed: %v", err)
			}
			if len(procAuto.live) != 1 {
				t.Fatalf("expected custom HeadlessProcess Start once under auto fallback, live=%v", procAuto.live)
			}
		})
	}
}
