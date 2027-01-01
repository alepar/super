package wf_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/alepar/super/form"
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
	sendCtxFunc func(ctx context.Context, msg hn.DriveMessage) (hn.DriveMessageAck, error)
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

func (p *liveMockProc) SendMessage(ctx context.Context, h wf.HeadlessStartedData, msg hn.DriveMessage) (hn.DriveMessageAck, error) {
	p.mu.Lock()
	if !p.live[h.Pid] {
		p.mu.Unlock()
		return hn.DriveMessageAck{ID: msg.ID, OK: false, Code: "ended", Undelivered: true, Error: "exited"}, nil
	}
	if !p.canMsg {
		p.mu.Unlock()
		return hn.DriveMessageAck{ID: msg.ID, OK: false, Code: "unsupported", Undelivered: true, Error: "unsupported"}, nil
	}
	p.sent = append(p.sent, msg)
	ctxFn := p.sendCtxFunc
	fn := p.nextAckFunc
	p.mu.Unlock()
	if ctxFn != nil {
		return ctxFn(ctx, msg)
	}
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

	t.Run("programmatic agy coordinator with workspace renders unchained interrupt fallback on undrained rejection", func(t *testing.T) {
		rec := newCmdRecorder(t)
		d := clFamilyDef("msg-agy-coord-unchained", wf.FamilyNamed("codex"), wf.TierStandard)
		proc := newLiveMockProc(true)
		proc.nextAckFunc = func(msg hn.DriveMessage) (hn.DriveMessageAck, error) {
			return hn.DriveMessageAck{
				ID:    msg.ID,
				OK:    false,
				Code:  "undrained",
				Error: "interrupted worker command process remained running after cancellation",
			}, nil
		}
		state := t.TempDir()
		ws := t.TempDir()
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), rec.opts(wf.EngineOptions{
			Defs:            []*wf.Def{d},
			RunID:           "r-msg-agy-unchained",
			StateRoot:       state,
			Workspace:       ws,
			HeadlessProcess: proc,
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
		co := wf.Coordinator{Harness: "agy", Session: "agy-coord-1"}
		ins, err := e.HandOutAs(run, 1, co)
		if err != nil {
			t.Fatal(err)
		}
		sr, err := e.SpawnWith(run, ins[0].Claim, co, nil, wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatal(err)
		}
		writeAt(t, proc.outPath(sr.Pid), now, `{"type":"thread.started","thread_id":"019c0000-0000-7000-8000-000000000099"}`)

		_, err = e.MessageWith(run, sr.Unit, wf.MessageOptions{Text: "cancel tool", Interrupt: true}, co)
		if !errors.Is(err, wf.ErrRejected) || !strings.Contains(err.Error(), "interrupt") || !strings.Contains(err.Error(), "--resume-text") {
			t.Fatalf("MessageWith undrained rejection = %v, want ErrRejected naming interrupt --resume-text", err)
		}
		if strings.Contains(err.Error(), "&&") {
			t.Fatalf("agy coordinator fallback command must be unchained (no &&):\n%s", err.Error())
		}
		wantUnchained := "  " + wf.WfLine(rec.bin, rec.state, run, "interrupt", sr.Unit, "--resume-text", "<guidance>")
		if !strings.Contains(err.Error(), "\n"+wantUnchained) {
			t.Fatalf("agy coordinator fallback missing exact unchained command %q:\n%s", wantUnchained, err.Error())
		}
	})

	t.Run("distinguishes confirmed pre-delivery rejection from caller timeout stale ack and post-dispatch ambiguity", func(t *testing.T) {
		rec := newCmdRecorder(t)
		d := clFamilyDef("msg-outcome-class", wf.FamilyNamed("codex"), wf.TierStandard)
		proc := newLiveMockProc(true)
		state := t.TempDir()
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), rec.opts(wf.EngineOptions{
			Defs:            []*wf.Def{d},
			RunID:           "r-msg-outcomes",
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
		co := wf.Coordinator{Harness: "claude", Session: "coord-outcomes"}
		ins, err := e.HandOutAs(run, 1, co)
		if err != nil {
			t.Fatal(err)
		}
		sr, err := e.SpawnWith(run, ins[0].Claim, co, nil, wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatal(err)
		}
		writeAt(t, proc.outPath(sr.Pid), now, `{"type":"thread.started","thread_id":"019c0000-0000-7000-8000-000000000101"}`)

		assertUnknownNoReplay := func(label string, gotErr error) {
			t.Helper()
			if !errors.Is(gotErr, wf.ErrMessageOutcomeUnknown) {
				t.Fatalf("%s: err = %v, want errors.Is(wf.ErrMessageOutcomeUnknown)", label, gotErr)
			}
			if errors.Is(gotErr, wf.ErrRejected) {
				t.Fatalf("%s: unknown outcome must NOT match wf.ErrRejected: %v", label, gotErr)
			}
			if strings.Contains(gotErr.Error(), "--resume-text") || strings.Contains(gotErr.Error(), " wf interrupt ") {
				t.Fatalf("%s: unknown outcome must never suggest supervised replay:\n%s", label, gotErr.Error())
			}
			st, stErr := e.Status(run)
			if stErr != nil {
				t.Fatal(stErr)
			}
			if strings.Contains(st.Units[0].Observed, "live message") {
				t.Fatalf("%s: unknown outcome must not journal active live-message heartbeat: %+v", label, st.Units[0])
			}
		}

		// 1. Short caller timeout while dispatched request is still running.
		proc.mu.Lock()
		proc.sendCtxFunc = func(ctx context.Context, _ hn.DriveMessage) (hn.DriveMessageAck, error) {
			<-ctx.Done()
			return hn.DriveMessageAck{}, ctx.Err()
		}
		proc.mu.Unlock()
		_, err = e.MessageWith(run, sr.Unit, wf.MessageOptions{
			Text:      "Caller timeout follow-up",
			Interrupt: true,
			Timeout:   20 * time.Millisecond,
		}, co)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("caller timeout err = %v, want context.DeadlineExceeded", err)
		}
		assertUnknownNoReplay("caller_timeout", err)

		// 2. Stale acknowledgement ID (both OK=true and OK=false/Undelivered=true) must be rejected as unknown.
		proc.mu.Lock()
		proc.sendCtxFunc = nil
		proc.mu.Unlock()
		for _, staleAck := range []hn.DriveMessageAck{
			{ID: "m-0000000000009999", OK: true, Delivery: "interrupted_and_sent"},
			{ID: "m-0000000000009999", OK: false, Code: "undrained", Undelivered: true, Error: "stale"},
		} {
			ackCopy := staleAck
			proc.mu.Lock()
			proc.nextAckFunc = func(hn.DriveMessage) (hn.DriveMessageAck, error) { return ackCopy, nil }
			proc.mu.Unlock()
			_, err = e.MessageWith(run, sr.Unit, wf.MessageOptions{Text: "Stale ack check", Interrupt: true}, co)
			assertUnknownNoReplay("stale_ack", err)
		}

		// 3. Ambiguous post-dispatch outcomes (or unattested v0.53.0 supervisor timeout/rpc_error with Undelivered=false).
		for _, code := range []string{"unknown", "timeout", "rpc_error"} {
			c := code
			proc.mu.Lock()
			proc.nextAckFunc = func(msg hn.DriveMessage) (hn.DriveMessageAck, error) {
				return hn.DriveMessageAck{ID: msg.ID, OK: false, Code: c, Undelivered: false, Error: "post-dispatch " + c}, nil
			}
			proc.mu.Unlock()
			_, err = e.MessageWith(run, sr.Unit, wf.MessageOptions{Text: "Ambiguous " + c, Interrupt: true}, co)
			assertUnknownNoReplay("ambiguous_"+c, err)
		}

		// 4. Confirmed pre-delivery rejection (Undelivered=true on rpc_error/timeout) DOES return ErrRejected + runnable interrupt command!
		for _, code := range []string{"rpc_error", "timeout"} {
			c := code
			proc.mu.Lock()
			proc.nextAckFunc = func(msg hn.DriveMessage) (hn.DriveMessageAck, error) {
				return hn.DriveMessageAck{ID: msg.ID, OK: false, Code: c, Undelivered: true, Error: "pre-delivery " + c}, nil
			}
			proc.mu.Unlock()
			_, err = e.MessageWith(run, sr.Unit, wf.MessageOptions{Text: "Pre-delivery " + c, Interrupt: true}, co)
			if !errors.Is(err, wf.ErrRejected) || errors.Is(err, wf.ErrMessageOutcomeUnknown) {
				t.Fatalf("pre-delivery %s err = %v, want wf.ErrRejected", c, err)
			}
			if n := rec.check(t, "pre-delivery "+c, err.Error()); n != 1 {
				t.Fatalf("pre-delivery %s fallback command count = %d, want 1:\n%s", c, n, err.Error())
			}
		}

		// 5. Code=="ended": Undelivered=false (post-write EOF / worker exited without ack) is unknown,
		// whereas Undelivered=true is ErrRejected ("ended before the message could be delivered")!
		proc.mu.Lock()
		proc.nextAckFunc = func(msg hn.DriveMessage) (hn.DriveMessageAck, error) {
			return hn.DriveMessageAck{ID: msg.ID, OK: false, Code: "ended", Undelivered: false, Error: "post-write EOF"}, nil
		}
		proc.mu.Unlock()
		_, err = e.MessageWith(run, sr.Unit, wf.MessageOptions{Text: "Post-write EOF", Interrupt: true}, co)
		assertUnknownNoReplay("ended_undelivered_false", err)
		if strings.Contains(err.Error(), "ended before the message could be delivered") {
			t.Fatalf("ended with Undelivered=false must NOT claim ended before delivery:\n%s", err.Error())
		}

		proc.mu.Lock()
		proc.nextAckFunc = func(msg hn.DriveMessage) (hn.DriveMessageAck, error) {
			return hn.DriveMessageAck{ID: msg.ID, OK: false, Code: "ended", Undelivered: true, Error: "exited before dispatch"}, nil
		}
		proc.mu.Unlock()
		_, err = e.MessageWith(run, sr.Unit, wf.MessageOptions{Text: "Pre-dispatch exit", Interrupt: true}, co)
		if !errors.Is(err, wf.ErrRejected) || !strings.Contains(err.Error(), "ended before the message could be delivered") {
			t.Fatalf("ended with Undelivered=true err = %v, want ErrRejected ended before delivery", err)
		}
		if strings.Contains(err.Error(), "--resume-text") || strings.Contains(err.Error(), " wf interrupt ") {
			t.Fatalf("ended worker must not print interrupt command:\n%s", err.Error())
		}

		// 6. Code=="pending_turn" (Undelivered=true): confirmed undelivered for THIS message (ErrRejected),
		// advises inspecting the earlier pending turn WITHOUT printing supervised interrupt replay!
		proc.mu.Lock()
		proc.nextAckFunc = func(msg hn.DriveMessage) (hn.DriveMessageAck, error) {
			return hn.DriveMessageAck{
				ID:          msg.ID,
				OK:          false,
				Code:        "pending_turn",
				Undelivered: true,
				Error:       "prior turn/start is still awaiting response from codex app-server",
			}, nil
		}
		proc.mu.Unlock()
		_, err = e.MessageWith(run, sr.Unit, wf.MessageOptions{Text: "Blocked behind pending turn"}, co)
		if !errors.Is(err, wf.ErrRejected) || errors.Is(err, wf.ErrMessageOutcomeUnknown) {
			t.Fatalf("pending_turn err = %v, want wf.ErrRejected", err)
		}
		if !strings.Contains(err.Error(), "previous turn/start is still pending") {
			t.Fatalf("pending_turn err missing previous-turn inspection guidance:\n%s", err.Error())
		}
		if strings.Contains(err.Error(), "--resume-text") || strings.Contains(err.Error(), " wf interrupt ") {
			t.Fatalf("pending_turn must NEVER suggest supervised replay that could disrupt the earlier turn:\n%s", err.Error())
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

	// 4. CLI exit code mapping for post-write mid-send exit (unknown -> exitInfra=6)
	// vs already-exited pre-dispatch check (ErrRejected -> exitRejected=4) using the
	// existing EXIT_MID_SEND synthetic fixture!
	if code, _, er := callCoord("run", "msg-cli-e2e", "--workspace", ws, "--run-id", "r2", "--harness", "claude"); code != 0 {
		t.Fatalf("run r2 exited %d: %s", code, er)
	}
	t.Cleanup(func() { _, _, _ = callCoord("stop", "r2", "--reason", "test cleanup") })
	code2, nextJSON2, er2 := callCoord("next", "r2", "1", "--json")
	if code2 != 0 {
		t.Fatalf("next r2 exited %d: %s", code2, er2)
	}
	var ins2 []wf.Instruction
	if err := json.Unmarshal([]byte(nextJSON2), &ins2); err != nil || len(ins2) != 1 {
		t.Fatalf("decode next r2: %v (%s)", err, nextJSON2)
	}
	if code, _, er := callCoord("spawn", "r2", "--claim", ins2[0].Claim, "--single-shot"); code != 0 {
		t.Fatalf("spawn r2 exited %d: %s", code, er)
	}
	// Wait until r2's fake app-server records a second turn/start in methodLog.
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(15 * time.Millisecond) {
		if raw, rerr := os.ReadFile(methodLog); rerr == nil && strings.Count(string(raw), "turn/start\n") >= 2 {
			break
		}
	}
	midCode, _, midErr := callCoord("message", "r2", ins2[0].Name, "--text", "EXIT_MID_SEND")
	if midCode != 6 {
		t.Fatalf("CLI message(EXIT_MID_SEND) exited %d, want 6 (exitInfra for ErrMessageOutcomeUnknown): %s", midCode, midErr)
	}
	if strings.Contains(midErr, "ended before the message could be delivered") || strings.Contains(midErr, "--resume-text") {
		t.Fatalf("post-write EXIT_MID_SEND stderr must not claim ended-before-delivery or replay:\n%s", midErr)
	}

	// Wait until r2's status file records Exited: true, then verify pre-dispatch message exits 4 (exitRejected)!
	r2Logs, _ := filepath.Glob(filepath.Join(state, "child-logs", "r2", "*.status"))
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var st struct{ Exited, Quiet bool }
		if len(r2Logs) > 0 {
			if b, rerr := os.ReadFile(r2Logs[0]); rerr == nil && json.Unmarshal(b, &st) == nil && st.Exited && st.Quiet {
				break
			}
		}
	}
	afterCode, _, afterErr := callCoord("message", "r2", ins2[0].Name, "--text", "after exit")
	if afterCode != 4 {
		t.Fatalf("CLI message on already-exited child exited %d, want 4 (exitRejected): %s", afterCode, afterErr)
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

type fakeSupervisedCodexState struct {
	Handle             string   `json:"handle"`
	ThreadID           string   `json:"threadId"`
	AppPid             int      `json:"appPid"`
	MCPPid             int      `json:"mcpPid"`
	CodeModePid        int      `json:"codeModePid"`
	CmdPid             int      `json:"cmdPid"`
	CmdParentPid       int      `json:"cmdParentPid"`
	CmdGrandchildPid   int      `json:"cmdGrandchildPid"`
	TurnStarts         int      `json:"turnStarts"`
	TurnTexts          []string `json:"turnTexts"`
	ResumedThreadID    string   `json:"resumedThreadId"`
	ForkedFromThreadID string   `json:"forkedFromThreadId"`
	ForkEphemeral      bool     `json:"forkEphemeral"`
}

func linuxProcAliveNonZombie(pid int) bool {
	if pid <= 0 {
		return false
	}
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	st, err := form.ParseLinuxProcStat(string(b))
	return err == nil && st.State != 'Z'
}

func readFakeSupervisedCodexState(path string) (fakeSupervisedCodexState, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fakeSupervisedCodexState{}, false
	}
	var st fakeSupervisedCodexState
	if json.Unmarshal(raw, &st) != nil {
		return fakeSupervisedCodexState{}, false
	}
	return st, true
}

func TestMessageCodexLiveInterruptCommandDrainAndFallbackEndToEnd(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux /proc supervised process-tree E2E test")
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	buildTwoSiblingCodexDef := func(defName string) *wf.Def {
		type (
			dFan   struct{}
			dChild struct{}
			dEnd   struct{}
			dStop  struct{}
			dItem  struct{ ID string }
			dOut   struct{ OK bool }
		)
		ch := wf.New(defName + "-child")
		w := wf.NewAgent[dChild, dOut](ch)
		cdone := wf.NewTerminal[dEnd](ch, wf.Success)
		cstop := wf.NewTerminal[dStop](ch, wf.Stopped)
		ch.OnFailure(wf.Blocked, cstop)
		ch.OnFailure(wf.Unavailable, cstop)
		w.Spec(wf.PromptText("Execute sibling unit work."), wf.Retry[dChild](wf.Const(1), w.To(cstop, "x")))
		w.Dispatch(wf.ModelTier(wf.TierLight), wf.OnFamily(wf.FamilyNamed("codex")))
		w.Then(w.To(cdone, "ok"))
		wf.Yield(cdone, func(c wf.Ctx) dOut { return wf.OutputOf(c, w) })
		wf.Yield(cstop, func(wf.Ctx) dOut { return dOut{} })

		d := wf.New(defName)
		g := wf.NewSpawnGraph[dFan](d, func(wf.Ctx) (wf.GraphSpec, error) {
			return wf.GraphSpec{
				Nodes: []wf.NodeSpec{
					{ID: "u1", Template: "task", Input: dItem{ID: "u1"}},
					{ID: "u2", Template: "task", Input: dItem{ID: "u2"}},
				},
			}, nil
		})
		g.Template("task", wf.Typed[dItem, dOut](ch).Def())
		g.Bounds(wf.GraphBounds{MaxNodes: 4, MaxDepth: 2})
		end := wf.NewTerminal[dEnd](d, wf.Success)
		stop := wf.NewTerminal[dStop](d, wf.Stopped)
		d.OnFailure(wf.Blocked, stop)
		d.OnFailure(wf.Unavailable, stop)
		g.Join(wf.AllSettled(), g.To(end, "ok"), g.To(stop, "partial"))
		return d
	}

	setupTwoLiveSiblings := func(t *testing.T, drainMode string) (
		rec *cmdRecorder,
		e *wf.Engine,
		run wf.RunID,
		co wf.Coordinator,
		controlDir string,
		sr1, sr2 wf.SpawnResult,
		u1, u2 fakeSupervisedCodexState,
	) {
		t.Helper()
		hn.ResetCodexAppServerProbeCache()
		hn.ResetCodexMCPListCache()
		t.Cleanup(func() {
			hn.ResetCodexAppServerProbeCache()
			hn.ResetCodexMCPListCache()
		})

		fakes := t.TempDir()
		controlDir = filepath.Join(fakes, "ctl")
		if err := os.MkdirAll(controlDir, 0o700); err != nil {
			t.Fatal(err)
		}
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
    exec "` + bin + `" --wf-test-fake-app-server --mode live-mailbox --control-dir "` + controlDir + `" --drain-mode "` + drainMode + `"
    ;;
  *) echo "[]"; exit 0 ;;
esac
`
		if err := os.WriteFile(filepath.Join(fakes, "codex"), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", fakes+string(os.PathListSeparator)+os.Getenv("PATH"))
		t.Setenv("CODEX_HOME", t.TempDir())

		rec = newCmdRecorder(t)
		d := buildTwoSiblingCodexDef("codex-live-drain-" + drainMode)
		state := t.TempDir()
		opts := rec.opts(wf.EngineOptions{
			Defs:      []*wf.Def{d},
			RunID:     wf.RunID("r-drain-" + drainMode),
			StateRoot: state,
			Harness:   "claude",
			RunDir:    func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		})
		e = wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), opts).(*wf.Engine)
		var rerr error
		run, rerr = e.Run(d, nil, nil)
		if rerr != nil {
			t.Fatal(rerr)
		}
		co = wf.Coordinator{Harness: "claude", Session: "coord-drain-" + drainMode}

		var trackedPids []int
		t.Cleanup(func() {
			_ = e.Stop(run, "test cleanup")
			logs, _ := filepath.Glob(filepath.Join(state, "child-logs", string(run), "*.status"))
			for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
				quiet := 0
				for _, f := range logs {
					var st struct{ Quiet bool }
					if b, err := os.ReadFile(f); err == nil && json.Unmarshal(b, &st) == nil && st.Quiet {
						quiet++
					}
				}
				if quiet == len(logs) {
					break
				}
			}
			for _, pid := range trackedPids {
				if pid > 0 {
					_ = syscall.Kill(pid, syscall.SIGKILL)
				}
			}
		})

		nr, err := e.NextWait(run, 2, co, time.Second)
		if err != nil || len(nr.Instructions) != 2 {
			t.Fatalf("NextWait(2) = %+v, %v", nr, err)
		}
		sr1, err = e.SpawnWith(run, nr.Instructions[0].Claim, co, os.Environ(), wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatalf("SpawnWith unit 1: %v", err)
		}
		sr2, err = e.SpawnWith(run, nr.Instructions[1].Claim, co, os.Environ(), wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatalf("SpawnWith unit 2: %v", err)
		}

		waitReady := func(pid int) fakeSupervisedCodexState {
			p := filepath.Join(controlDir, strconv.Itoa(pid)+".state.json")
			for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(15 * time.Millisecond) {
				st, ok := readFakeSupervisedCodexState(p)
				if ok && st.TurnStarts >= 1 && st.AppPid > 0 && st.MCPPid > 0 && st.CmdPid > 0 && st.CmdGrandchildPid > 0 {
					return st
				}
			}
			t.Fatalf("timed out waiting for fake app-server pid %d to start MCP + command children", pid)
			return fakeSupervisedCodexState{}
		}
		u1 = waitReady(sr1.Pid)
		u2 = waitReady(sr2.Pid)
		trackedPids = append(trackedPids,
			u1.AppPid, u1.MCPPid, u1.CmdPid, u1.CmdGrandchildPid,
			u2.AppPid, u2.MCPPid, u2.CmdPid, u2.CmdGrandchildPid,
		)
		for _, pid := range trackedPids {
			if !linuxProcAliveNonZombie(pid) {
				t.Fatalf("expected live non-zombie process %d before interrupt", pid)
			}
		}
		return
	}

	t.Run("supported_path_drains_command_tree_before_turn_2_and_preserves_mcp_and_sibling", func(t *testing.T) {
		_, e, run, co, controlDir, sr1, _, u1, u2 := setupTwoLiveSiblings(t, "supported")

		mres, err := e.MessageWith(run, sr1.Unit, wf.MessageOptions{
			Text:      "Pivot to Turn 2 after real OS command drain",
			Interrupt: true,
		}, co)
		if err != nil {
			t.Fatalf("MessageWith(--interrupt): %v", err)
		}
		if mres.Mode != wf.MessageInterrupt || mres.Delivery != "interrupted_and_sent" {
			t.Fatalf("MessageResult = %+v, want Mode=interrupt Delivery=interrupted_and_sent", mres)
		}

		// MessageWith must not return until Unit 1's real command child AND grandchild are dead!
		if linuxProcAliveNonZombie(u1.CmdPid) || linuxProcAliveNonZombie(u1.CmdGrandchildPid) {
			t.Fatalf("Unit 1 command tree still alive on MessageWith return: cmdPid=%d(%v) grandPid=%d(%v)",
				u1.CmdPid, linuxProcAliveNonZombie(u1.CmdPid), u1.CmdGrandchildPid, linuxProcAliveNonZombie(u1.CmdGrandchildPid))
		}
		// Unit 1 app-server AND its simulated long-lived stdio MCP child process MUST remain alive!
		if !linuxProcAliveNonZombie(u1.AppPid) || !linuxProcAliveNonZombie(u1.MCPPid) {
			t.Fatalf("Unit 1 app-server or stdio MCP child died during live --interrupt: app=%v mcp=%v",
				linuxProcAliveNonZombie(u1.AppPid), linuxProcAliveNonZombie(u1.MCPPid))
		}
		// Sibling Unit 2's app-server, MCP child, and running command tree MUST all remain alive!
		for _, pid := range []int{u2.AppPid, u2.MCPPid, u2.CmdPid, u2.CmdGrandchildPid} {
			if !linuxProcAliveNonZombie(pid) {
				t.Fatalf("Sibling Unit 2 process %d was affected by Unit 1 --interrupt", pid)
			}
		}

		// Verify Turn 2 started on the exact same Codex thread session with the message text.
		u1After, ok := readFakeSupervisedCodexState(filepath.Join(controlDir, strconv.Itoa(sr1.Pid)+".state.json"))
		if !ok || u1After.ThreadID != u1.ThreadID || u1After.TurnStarts != 2 || len(u1After.TurnTexts) != 2 ||
			u1After.TurnTexts[1] != "Pivot to Turn 2 after real OS command drain" {
			t.Fatalf("Unit 1 state after --interrupt = %+v, want same ThreadID %s and TurnStarts=2", u1After, u1.ThreadID)
		}
	})

	t.Run("unsupported_fallback_rejects_with_runnable_interrupt_resume_command_and_interrupt_with_drains_and_resumes", func(t *testing.T) {
		rec, e, run, co, controlDir, sr1, _, u1, u2 := setupTwoLiveSiblings(t, "unsupported")

		_, err := e.MessageWith(run, sr1.Unit, wf.MessageOptions{
			Text:      "Attempt live interrupt without terminal lifecycle support",
			Interrupt: true,
		}, co)
		if !errors.Is(err, wf.ErrRejected) {
			t.Fatalf("MessageWith(--interrupt) err = %v, want wf.ErrRejected", err)
		}
		if !strings.Contains(err.Error(), "interrupt") || !strings.Contains(err.Error(), "--resume-text") {
			t.Fatalf("fallback error missing interrupt --resume-text hint:\n%s", err.Error())
		}
		if n := rec.check(t, "unsupported message --interrupt fallback", err.Error()); n != 1 {
			t.Fatalf("fallback error printed command count = %d, want 1 valid runnable command:\n%s", n, err.Error())
		}

		// Verify Turn 2 was NOT started and NO active live-message heartbeat was journaled!
		u1Mid, ok := readFakeSupervisedCodexState(filepath.Join(controlDir, strconv.Itoa(sr1.Pid)+".state.json"))
		if !ok || u1Mid.TurnStarts != 1 {
			t.Fatalf("Unit 1 state after rejected --interrupt = %+v, want TurnStarts=1", u1Mid)
		}
		stMid, err := e.Status(run)
		if err != nil {
			t.Fatal(err)
		}
		for _, us := range stMid.Units {
			if us.Name == sr1.Unit && strings.Contains(us.Observed, "live message") {
				t.Fatalf("rejected MessageWith must not record an active live-message heartbeat: %+v", us)
			}
		}

		// Now execute the suggested supervised fallback: Engine.InterruptWith(..., ResumeText: ...)!
		ires, err := e.InterruptWith(run, sr1.Unit, wf.InterruptOptions{
			ResumeText: "Resume cleanly after supervised group drain",
		}, co)
		if err != nil {
			t.Fatalf("InterruptWith(--resume-text): %v", err)
		}
		if !ires.Resumed || ires.ResumeSession != u1.ThreadID {
			t.Fatalf("InterruptResult = %+v, want Resumed=true ResumeSession=%s", ires, u1.ThreadID)
		}

		// Unit 1's entire lingering command process group (AppPid, MCPPid, CmdPid, CmdGrandchildPid) must be dead!
		for _, pid := range []int{u1.AppPid, u1.MCPPid, u1.CmdPid, u1.CmdGrandchildPid} {
			if linuxProcAliveNonZombie(pid) {
				t.Fatalf("Unit 1 process %d remained alive after InterruptWith returned", pid)
			}
		}
		// Sibling Unit 2 must remain 100% untouched and running!
		for _, pid := range []int{u2.AppPid, u2.MCPPid, u2.CmdPid, u2.CmdGrandchildPid} {
			if !linuxProcAliveNonZombie(pid) {
				t.Fatalf("Sibling Unit 2 process %d was affected by Unit 1 InterruptWith", pid)
			}
		}

		// Verify in-place resume is queued for Unit 1's exact Codex thread ID and spawns via thread/resume!
		nrResume, err := e.NextWait(run, 1, co, time.Second)
		if err != nil || len(nrResume.Instructions) != 1 ||
			nrResume.Instructions[0].Name != sr1.Unit || nrResume.Instructions[0].ResumeSession != u1.ThreadID {
			t.Fatalf("NextWait(resume) = %+v, %v; want ResumeSession=%s", nrResume, err, u1.ThreadID)
		}
		srResume, err := e.SpawnWith(run, nrResume.Instructions[0].Claim, co, os.Environ(), wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatalf("SpawnWith(resumed unit 1): %v", err)
		}
		t.Cleanup(func() {
			if srResume.Pid > 0 {
				_ = syscall.Kill(-srResume.Pid, syscall.SIGKILL)
			}
		})
		resumeStatePath := filepath.Join(controlDir, strconv.Itoa(srResume.Pid)+".state.json")
		var resumed fakeSupervisedCodexState
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(15 * time.Millisecond) {
			if st, ok := readFakeSupervisedCodexState(resumeStatePath); ok && st.TurnStarts >= 1 {
				resumed = st
				break
			}
		}
		if resumed.ResumedThreadID != u1.ThreadID || len(resumed.TurnTexts) == 0 ||
			!strings.Contains(resumed.TurnTexts[0], "Resume cleanly after supervised group drain") {
			t.Fatalf("resumed fake app-server state = %+v, want ResumedThreadID=%s with resume guidance", resumed, u1.ThreadID)
		}
	})

	t.Run("short_caller_timeout_with_delayed_ack_returns_unknown_without_replay_while_follow_up_runs_and_mailbox_recovers", func(t *testing.T) {
		_, e, run, co, controlDir, sr1, _, u1, _ := setupTwoLiveSiblings(t, "delayed-ack")

		// Use a 150ms caller timeout (> 50ms supervisor control poll) while the
		// fake app-server holds thread/backgroundTerminals/terminate on .release
		// so the request is guaranteed already dispatched when MessageWith times out.
		_, err := e.MessageWith(run, sr1.Unit, wf.MessageOptions{
			Text:      "Dispatched follow-up despite short caller timeout",
			Interrupt: true,
			Timeout:   150 * time.Millisecond,
		}, co)
		if !errors.Is(err, wf.ErrMessageOutcomeUnknown) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("short-timeout MessageWith err = %v, want ErrMessageOutcomeUnknown + DeadlineExceeded", err)
		}
		if errors.Is(err, wf.ErrRejected) {
			t.Fatalf("short-timeout MessageWith must not classify as ErrRejected: %v", err)
		}
		if strings.Contains(err.Error(), "--resume-text") || strings.Contains(err.Error(), " wf interrupt ") {
			t.Fatalf("short-timeout unknown delivery must NOT suggest supervised replay:\n%s", err.Error())
		}
		dispatchedMarker := filepath.Join(controlDir, strconv.Itoa(sr1.Pid)+".dispatched")
		if _, serr := os.Stat(dispatchedMarker); serr != nil {
			t.Fatalf("expected request to be dispatched before caller timeout (%s): %v", dispatchedMarker, serr)
		}

		// Release the fake app-server's drain and confirm the already-dispatched
		// request finishes draining Unit 1's command and starts Turn 2 in the background!
		if werr := os.WriteFile(filepath.Join(controlDir, strconv.Itoa(sr1.Pid)+".release"), []byte("1\n"), 0o600); werr != nil {
			t.Fatal(werr)
		}
		statePath := filepath.Join(controlDir, strconv.Itoa(sr1.Pid)+".state.json")
		var u1After fakeSupervisedCodexState
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(15 * time.Millisecond) {
			st, ok := readFakeSupervisedCodexState(statePath)
			if ok && st.TurnStarts == 2 {
				u1After = st
				break
			}
		}
		if u1After.TurnStarts != 2 || len(u1After.TurnTexts) != 2 ||
			u1After.TurnTexts[1] != "Dispatched follow-up despite short caller timeout" {
			t.Fatalf("expected dispatched follow-up to start Turn 2 in background, got %+v", u1After)
		}
		if linuxProcAliveNonZombie(u1.CmdPid) || linuxProcAliveNonZombie(u1.CmdGrandchildPid) {
			t.Fatalf("Unit 1 command tree survived background drain: cmd=%v grand=%v",
				linuxProcAliveNonZombie(u1.CmdPid), linuxProcAliveNonZombie(u1.CmdGrandchildPid))
		}

		// Verify a subsequent gentle message still delivers cleanly into Turn 2 without
		// colliding with the delayed ack left by the timed-out first request.
		mres2, err := e.MessageWith(run, sr1.Unit, wf.MessageOptions{
			Text: "Steer into Turn 2 after delayed ack",
		}, co)
		if err != nil {
			t.Fatalf("subsequent MessageWith(steer) after delayed ack: %v", err)
		}
		if mres2.Delivery != "steered" {
			t.Fatalf("subsequent MessageResult = %+v, want Delivery=steered", mres2)
		}
	})

	t.Run("ephemeral_fork_single_shot_with_late_code_mode_host_and_helper_descendant_command_preserves_live_session_and_sibling", func(t *testing.T) {
		hn.ResetCodexAppServerProbeCache()
		hn.ResetCodexMCPListCache()
		t.Cleanup(func() {
			hn.ResetCodexAppServerProbeCache()
			hn.ResetCodexMCPListCache()
		})

		linkOrCopyExe := func(src, dst string) {
			if os.Link(src, dst) == nil {
				return
			}
			inF, err := os.Open(src)
			if err != nil {
				t.Fatal(err)
			}
			defer inF.Close()
			outF, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(outF, inF); err != nil {
				_ = outF.Close()
				t.Fatal(err)
			}
			if err := outF.Close(); err != nil {
				t.Fatal(err)
			}
		}

		// Place hardlinked real ELF binaries codex and codex-code-mode-host in the same
		// versioned package bin directory on the test binary's filesystem, and expose
		// codex on PATH via a symlink (mirroring standalone Codex 0.180.0 layout).
		standinRoot, err := os.MkdirTemp(filepath.Dir(bin), "wf-codex-standin-")
		if err != nil {
			standinRoot = t.TempDir()
		} else {
			t.Cleanup(func() { _ = os.RemoveAll(standinRoot) })
		}
		pkgBin := filepath.Join(standinRoot, "packages", "standalone", "0.180.0", "bin")
		localBin := filepath.Join(standinRoot, "local", "bin")
		for _, d := range []string{pkgBin, localBin} {
			if err := os.MkdirAll(d, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		linkOrCopyExe(bin, filepath.Join(pkgBin, "codex"))
		linkOrCopyExe(bin, filepath.Join(pkgBin, "codex-code-mode-host"))
		if err := os.Symlink(filepath.Join(pkgBin, "codex"), filepath.Join(localBin, "codex")); err != nil {
			t.Fatal(err)
		}

		controlDir := filepath.Join(t.TempDir(), "ctl-code-mode")
		if err := os.MkdirAll(controlDir, 0o700); err != nil {
			t.Fatal(err)
		}

		t.Setenv("PATH", localBin+string(os.PathListSeparator)+os.Getenv("PATH"))
		t.Setenv("CODEX_HOME", t.TempDir())
		t.Setenv("WF_TEST_FAKE_CODEX_STANDIN", "1")
		t.Setenv("WF_TEST_FAKE_CODEX_CONTROL_DIR", controlDir)
		t.Setenv("WF_TEST_FAKE_CODEX_DRAIN_MODE", "supported")
		t.Setenv("WF_TEST_FAKE_CODEX_SPAWN_CODE_MODE", "1")
		t.Setenv("WF_TEST_FAKE_CODEX_CMD_PARENT", "helper")

		// Build a workflow with a parent Codex scout followed by a 2-sibling SpawnGraph
		// that forks from the scout (producing ephemeral leaf forks under --single-shot).
		type (
			dScout struct{}
			dFan   struct{}
			dChild struct{}
			dEnd   struct{}
			dStop  struct{}
			dItem  struct{ ID string }
			dOut   struct{ OK bool }
		)
		ch := wf.New("cm-fork-child")
		cw := wf.NewAgent[dChild, dOut](ch)
		cdone := wf.NewTerminal[dEnd](ch, wf.Success)
		cstop := wf.NewTerminal[dStop](ch, wf.Stopped)
		ch.OnFailure(wf.Blocked, cstop)
		ch.OnFailure(wf.Unavailable, cstop)
		cw.Spec(wf.PromptText("Execute forked single-shot sibling work."), wf.Retry[dChild](wf.Const(1), cw.To(cstop, "x")))
		cw.Dispatch(wf.ModelTier(wf.TierLight), wf.OnFamily(wf.FamilyNamed("codex")))
		cw.Then(cw.To(cdone, "ok"))
		wf.Yield(cdone, func(c wf.Ctx) dOut { return wf.OutputOf(c, cw) })
		wf.Yield(cstop, func(wf.Ctx) dOut { return dOut{} })

		d := wf.New("codex-live-code-mode-fork")
		scout := wf.NewAgent[dScout, dOut](d)
		end := wf.NewTerminal[dEnd](d, wf.Success)
		stop := wf.NewTerminal[dStop](d, wf.Stopped)
		d.OnFailure(wf.Blocked, stop)
		d.OnFailure(wf.Unavailable, stop)
		scout.Spec(wf.PromptText("Seed parent session."), wf.Retry[dScout](wf.Const(1), scout.To(stop, "x")))
		scout.Dispatch(wf.ModelTier(wf.TierLight), wf.OnFamily(wf.FamilyNamed("codex")))
		g := wf.NewSpawnGraph[dFan](d, func(wf.Ctx) (wf.GraphSpec, error) {
			return wf.GraphSpec{
				Nodes: []wf.NodeSpec{
					{ID: "u1", Template: "task", Input: dItem{ID: "u1"}},
					{ID: "u2", Template: "task", Input: dItem{ID: "u2"}},
				},
			}, nil
		})
		g.Template("task", wf.Typed[dItem, dOut](ch).Def())
		g.Bounds(wf.GraphBounds{MaxNodes: 4, MaxDepth: 2})
		g.Dispatch(wf.ForkFrom(scout))
		scout.Then(scout.To(g, "fan"))
		g.Join(wf.AllSettled(), g.To(end, "ok"), g.To(stop, "partial"))

		rec := newCmdRecorder(t)
		state := t.TempDir()
		opts := rec.opts(wf.EngineOptions{
			Defs:      []*wf.Def{d},
			RunID:     wf.RunID("r-code-mode-fork"),
			StateRoot: state,
			Harness:   "claude",
			RunDir:    func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		})
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), opts).(*wf.Engine)
		wf.SkipForkSessionVerify(e)

		run, err := e.Run(d, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		co := wf.Coordinator{Harness: "claude", Session: "coord-code-mode-fork"}

		var trackedPids []int
		t.Cleanup(func() {
			_ = e.Stop(run, "test cleanup")
			logs, _ := filepath.Glob(filepath.Join(state, "child-logs", string(run), "*.status"))
			for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
				quiet := 0
				for _, f := range logs {
					var st struct{ Quiet bool }
					if b, err := os.ReadFile(f); err == nil && json.Unmarshal(b, &st) == nil && st.Quiet {
						quiet++
					}
				}
				if quiet == len(logs) {
					break
				}
			}
			for _, pid := range trackedPids {
				if pid > 0 {
					_ = syscall.Kill(pid, syscall.SIGKILL)
				}
			}
		})

		// 1. Run parent scout (helper-only quick turn) and settle it so leaf forks inherit its session.
		t.Setenv("WF_TEST_FAKE_CODEX_HELPER_ONLY", "1")
		nrScout, err := e.NextWait(run, 1, co, time.Second)
		if err != nil || len(nrScout.Instructions) != 1 {
			t.Fatalf("NextWait(scout) = %+v, %v", nrScout, err)
		}
		srScout, err := e.SpawnWith(run, nrScout.Instructions[0].Claim, co, os.Environ(), wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatalf("SpawnWith(scout): %v", err)
		}
		scoutStatePath := filepath.Join(controlDir, strconv.Itoa(srScout.Pid)+".state.json")
		var scoutSt fakeSupervisedCodexState
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(15 * time.Millisecond) {
			if st, ok := readFakeSupervisedCodexState(scoutStatePath); ok && st.TurnStarts >= 1 && st.CodeModePid > 0 {
				scoutSt = st
				break
			}
		}
		trackedPids = append(trackedPids, scoutSt.AppPid, scoutSt.MCPPid, scoutSt.CodeModePid)
		if _, err := e.MessageWith(run, srScout.Unit, wf.MessageOptions{Text: "FINISH_TURN"}, co); err != nil {
			t.Fatalf("finish scout turn: %v", err)
		}
		if _, err := e.Done(run, srScout.Unit, wf.Submission{Output: json.RawMessage(`{"OK":true}`)}); err != nil {
			t.Fatalf("Done(scout): %v", err)
		}

		// 2. Spawn the two forked ephemeral --single-shot sibling units, each starting
		// codex-code-mode-host during Turn 1 and spawning a real command subtree UNDER codex-code-mode-host.
		t.Setenv("WF_TEST_FAKE_CODEX_HELPER_ONLY", "0")
		nrKids, err := e.NextWait(run, 2, co, time.Second)
		if err != nil || len(nrKids.Instructions) != 2 {
			t.Fatalf("NextWait(children) = %+v, %v", nrKids, err)
		}
		sr1, err := e.SpawnWith(run, nrKids.Instructions[0].Claim, co, os.Environ(), wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatalf("SpawnWith(u1): %v", err)
		}
		sr2, err := e.SpawnWith(run, nrKids.Instructions[1].Claim, co, os.Environ(), wf.SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatalf("SpawnWith(u2): %v", err)
		}

		waitChildReady := func(pid int) fakeSupervisedCodexState {
			p := filepath.Join(controlDir, strconv.Itoa(pid)+".state.json")
			for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(15 * time.Millisecond) {
				st, ok := readFakeSupervisedCodexState(p)
				if ok && st.TurnStarts >= 1 && st.AppPid > 0 && st.MCPPid > 0 && st.CodeModePid > 0 && st.CmdPid > 0 && st.CmdGrandchildPid > 0 {
					return st
				}
			}
			t.Fatalf("timed out waiting for forked child pid %d to start helper + helper-descended command", pid)
			return fakeSupervisedCodexState{}
		}
		u1 := waitChildReady(sr1.Pid)
		u2 := waitChildReady(sr2.Pid)
		trackedPids = append(trackedPids,
			u1.AppPid, u1.MCPPid, u1.CodeModePid, u1.CmdPid, u1.CmdGrandchildPid,
			u2.AppPid, u2.MCPPid, u2.CodeModePid, u2.CmdPid, u2.CmdGrandchildPid,
		)

		if !u1.ForkEphemeral || u1.ForkedFromThreadID != scoutSt.ThreadID {
			t.Fatalf("u1 fork state = %+v, want ForkEphemeral=true ForkedFromThreadID=%s", u1, scoutSt.ThreadID)
		}
		if u1.CmdParentPid != u1.CodeModePid {
			t.Fatalf("u1 CmdParentPid = %d, want helper CodeModePid %d", u1.CmdParentPid, u1.CodeModePid)
		}

		// Interrupt 1 (active command descended from codex-code-mode-host):
		// must drain CmdPid and CmdGrandchildPid while preserving AppPid, MCPPid, CodeModePid,
		// live ephemeral forked ThreadID, and all of sibling u2.
		mres1, err := e.MessageWith(run, sr1.Unit, wf.MessageOptions{
			Text:      "Turn 2 on preserved forked single-shot thread",
			Interrupt: true,
		}, co)
		if err != nil {
			t.Fatalf("Turn 1 MessageWith(--interrupt): %v", err)
		}
		if mres1.Delivery != "interrupted_and_sent" {
			t.Fatalf("mres1 = %+v, want Delivery=interrupted_and_sent", mres1)
		}
		if linuxProcAliveNonZombie(u1.CmdPid) || linuxProcAliveNonZombie(u1.CmdGrandchildPid) {
			t.Fatalf("u1 helper-descended command tree survived --interrupt: cmd=%v grand=%v",
				linuxProcAliveNonZombie(u1.CmdPid), linuxProcAliveNonZombie(u1.CmdGrandchildPid))
		}
		for _, pid := range []int{u1.AppPid, u1.MCPPid, u1.CodeModePid} {
			if !linuxProcAliveNonZombie(pid) {
				t.Fatalf("u1 live worker/service process %d died during --interrupt", pid)
			}
		}
		for _, pid := range []int{u2.AppPid, u2.MCPPid, u2.CodeModePid, u2.CmdPid, u2.CmdGrandchildPid} {
			if !linuxProcAliveNonZombie(pid) {
				t.Fatalf("sibling u2 process %d was disturbed by u1 --interrupt", pid)
			}
		}

		// Interrupt 2 (helper-only Turn 2, no active command, codex-code-mode-host still running):
		mres2, err := e.MessageWith(run, sr1.Unit, wf.MessageOptions{
			Text:      "Turn 3 after helper-only interrupt",
			Interrupt: true,
		}, co)
		if err != nil {
			t.Fatalf("Turn 2 helper-only MessageWith(--interrupt): %v", err)
		}
		if mres2.Delivery != "interrupted_and_sent" {
			t.Fatalf("mres2 = %+v, want Delivery=interrupted_and_sent", mres2)
		}
		if !linuxProcAliveNonZombie(u1.CodeModePid) {
			t.Fatalf("u1 codex-code-mode-host (%d) died during helper-only --interrupt", u1.CodeModePid)
		}

		// Gentle steer on Turn 3 while codex-code-mode-host remains alive:
		mres3, err := e.MessageWith(run, sr1.Unit, wf.MessageOptions{
			Text:      "FINISH_TURN",
			Interrupt: false,
		}, co)
		if err != nil {
			t.Fatalf("Turn 3 gentle MessageWith(steer): %v", err)
		}
		if mres3.Delivery != "steered" {
			t.Fatalf("mres3 = %+v, want Delivery=steered", mres3)
		}

		u1Final, ok := readFakeSupervisedCodexState(filepath.Join(controlDir, strconv.Itoa(sr1.Pid)+".state.json"))
		if !ok || u1Final.ThreadID != u1.ThreadID || u1Final.TurnStarts != 3 {
			t.Fatalf("u1 final state = %+v, want preserved ThreadID=%s and TurnStarts=3", u1Final, u1.ThreadID)
		}
	})
}
