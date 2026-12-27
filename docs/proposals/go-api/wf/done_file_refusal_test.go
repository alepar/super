package wf_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	hn "github.com/alepar/super-workflow/docs/proposals/go-api/harness"
	"github.com/alepar/super-workflow/docs/proposals/go-api/wf"
)

type (
	dfrAsk  struct{}
	dfrCalc struct{}
	dfrCmd  struct{}
	dfrSub  struct{}
	dfrDone struct{}
	dfrStop struct{}
)

type dfrOut struct {
	Val string `json:"val" description:"validated value"`
}

func hasRuleProblem(probs []wf.Problem, rule wf.RuleID) bool {
	for _, p := range probs {
		if p.Rule == rule {
			return true
		}
	}
	return false
}

func buildDFRDef(name string, maxAttempts int, maxRefusals *int, headlessClaude bool, withObs bool) *wf.Def {
	d := wf.New(name)
	a := wf.NewAgent[dfrAsk, dfrOut](d)
	done := wf.NewTerminal[dfrDone](d, wf.Success)
	stop := wf.NewTerminal[dfrStop](d, wf.Stopped)
	d.OnFailure(wf.Blocked, stop)
	d.OnFailure(wf.Unavailable, stop)

	pol := wf.Retry[dfrAsk](wf.Const(maxAttempts), a.To(stop, "gave up"))
	if maxRefusals != nil {
		pol = pol.MaxRefusals(*maxRefusals)
	}
	a.Spec(
		wf.PromptText("Produce val=good."),
		pol,
		wf.Checkf("val-good", func(o dfrOut, _ wf.Ctx) error {
			if o.Val != "good" {
				return errors.New("val must be good, got " + o.Val)
			}
			return nil
		}),
	)
	if withObs {
		a.Observes(wf.Observe[bool]("x", "ready", nil))
	}
	if headlessClaude {
		a.Dispatch(wf.OnFamily(wf.FamilyNamed("claude")), wf.ModelTier(wf.TierLight))
	}
	a.Then(a.To(done, "ok"))
	return d
}

func TestMaxRefusalsLintInspectRenderAndHash(t *testing.T) {
	if wf.DefaultMaxSubmissionRefusals != 5 {
		t.Fatalf("DefaultMaxSubmissionRefusals = %d, want 5", wf.DefaultMaxSubmissionRefusals)
	}

	// 1. Negative MaxRefusals on an Agent is rejected by RuleAgentRetry.
	neg := -1
	dNeg := buildDFRDef("dfr-neg", 1, &neg, false, false)
	if probs := dNeg.Lint(); !hasRuleProblem(probs, wf.RuleAgentRetry) {
		t.Fatalf("MaxRefusals(-1) lint = %+v, want RuleAgentRetry", probs)
	}

	// 2. MaxRefusals on Compute, Command, and Sub is rejected by RuleAgentRetry.
	t.Run("non-agent-states", func(t *testing.T) {
		dComp := wf.New("dfr-comp")
		comp := wf.NewCompute[dfrCalc, dfrOut](dComp, func(wf.Ctx) (dfrOut, error) { return dfrOut{Val: "good"}, nil })
		cDone := wf.NewTerminal[dfrDone](dComp, wf.Success)
		cStop := wf.NewTerminal[dfrStop](dComp, wf.Stopped)
		comp.Retry(wf.Retry[dfrCalc](wf.Const(2), comp.To(cStop, "stop")).MaxRefusals(2))
		comp.Then(comp.To(cDone, "ok"))
		if probs := dComp.Lint(); !hasRuleProblem(probs, wf.RuleAgentRetry) {
			t.Fatalf("Compute MaxRefusals lint = %+v, want RuleAgentRetry", probs)
		}

		dCmd := wf.New("dfr-cmd")
		cmd := wf.NewCommand[dfrCmd](dCmd, "true")
		mDone := wf.NewTerminal[dfrDone](dCmd, wf.Success)
		mStop := wf.NewTerminal[dfrStop](dCmd, wf.Stopped)
		cmd.Retry(wf.Retry[dfrCmd](wf.Const(2), cmd.To(mStop, "stop")).MaxRefusals(2))
		cmd.Then(cmd.To(mDone, "ok"))
		if probs := dCmd.Lint(); !hasRuleProblem(probs, wf.RuleAgentRetry) {
			t.Fatalf("Command MaxRefusals lint = %+v, want RuleAgentRetry", probs)
		}

		child := wf.New("dfr-child")
		cTerm := wf.NewTerminal[dfrDone](child, wf.Success)
		wf.Yield(cTerm, func(wf.Ctx) dfrOut { return dfrOut{Val: "ok"} })
		typedChild := wf.Typed[struct{}, dfrOut](child)

		dSub := wf.New("dfr-sub")
		sub := wf.NewSub[dfrSub, struct{}, dfrOut](dSub, typedChild, func(wf.Ctx) struct{} { return struct{}{} })
		sDone := wf.NewTerminal[dfrDone](dSub, wf.Success)
		sStop := wf.NewTerminal[dfrStop](dSub, wf.Stopped)
		sub.Retry(wf.Retry[dfrSub](wf.Const(2), sub.To(sStop, "stop")).MaxRefusals(2))
		sub.Exits(wf.OnExit[dfrDone](sub.To(sDone, "ok")))
		if probs := dSub.Lint(); !hasRuleProblem(probs, wf.RuleAgentRetry) {
			t.Fatalf("Sub MaxRefusals lint = %+v, want RuleAgentRetry", probs)
		}
	})

	// 3. Valid MaxRefusals(0), MaxRefusals(1), MaxRefusals(3): lint clean, Inspect, Render, Hash.
	zero, one, three := 0, 1, 3
	dUnset := buildDFRDef("dfr-hash", 2, nil, false, false)
	dZero := buildDFRDef("dfr-hash", 2, &zero, false, false)
	dOne := buildDFRDef("dfr-hash", 2, &one, false, false)
	dThree := buildDFRDef("dfr-hash", 2, &three, false, false)

	for label, def := range map[string]*wf.Def{"unset": dUnset, "zero": dZero, "one": dOne, "three": dThree} {
		if probs := def.Lint(); len(probs) != 0 {
			t.Fatalf("%s lint = %+v, want clean", label, probs)
		}
	}
	if v := wf.Inspect(dUnset); v.States[0].Retry.MaxRefusals != 0 {
		t.Fatalf("unset RetryView.MaxRefusals = %d, want 0", v.States[0].Retry.MaxRefusals)
	}
	if v := wf.Inspect(dThree); v.States[0].Retry.MaxRefusals != 3 {
		t.Fatalf("MaxRefusals(3) RetryView.MaxRefusals = %d, want 3", v.States[0].Retry.MaxRefusals)
	}
	if r := dUnset.Render(); strings.Contains(r, "max-refusals=") {
		t.Fatalf("unset Render unexpectedly contains max-refusals:\n%s", r)
	}
	if r := dThree.Render(); !strings.Contains(r, "max-refusals=3") {
		t.Fatalf("MaxRefusals(3) Render missing max-refusals=3:\n%s", r)
	}
	if dUnset.Hash() != dZero.Hash() {
		t.Fatalf("MaxRefusals(0) changed default definition hash: unset=%s zero=%s", dUnset.Hash(), dZero.Hash())
	}
	if dUnset.Hash() == dThree.Hash() || dOne.Hash() == dThree.Hash() {
		t.Fatalf("distinct MaxRefusals collided in Hash: unset=%s one=%s three=%s", dUnset.Hash(), dOne.Hash(), dThree.Hash())
	}
}

func makeFakeClaudeBin(t *testing.T) (string, string) {
	t.Helper()
	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	claudePath := filepath.Join(binDir, "claude")
	script := "#!/bin/sh\nif [ \"${1:-}\" = \"--version\" ]; then echo 'claude 2.1.358'; exit 0; fi\nif [ \"${1:-}\" = \"auth\" ] && [ \"${2:-}\" = \"status\" ]; then echo '{\"loggedIn\":true,\"authMethod\":\"claude.ai\"}'; exit 0; fi\nexit 0\n"
	if err := os.WriteFile(claudePath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return binDir, claudePath
}

func TestDoneFileDeliveryOpenSelfCorrectionUsageSettledAndReplay(t *testing.T) {
	three := 3
	d := buildDFRDef("dfr-self-correct", 2, &three, true, true)

	rt := newFakeRuntime()
	rt.set("x", "ready", nil, true)
	reg := wf.NewAdapters()
	if err := reg.Register(rt); err != nil {
		t.Fatal(err)
	}

	binDir, fakeClaude := makeFakeClaudeBin(t)
	stateDir, wsDir := t.TempDir(), t.TempDir()
	homeDir := t.TempDir()
	cfg := wf.MainConfig{
		Adapters: reg,
		Defs:     []wf.Registration{{Def: d}},
	}
	envMap := map[string]string{
		"PATH": binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME": homeDir,
	}
	callCLI := func(args ...string) (int, string, string) {
		var out, errOut bytes.Buffer
		code := wf.CLIWithEnv(cfg, append(args, "--state-dir", stateDir), &out, &errOut, func(k string) string { return envMap[k] })
		return code, out.String(), errOut.String()
	}

	if code, o, e := callCLI("run", "dfr-self-correct", "--run-id", "r-sc", "--workspace", wsDir, "--headless", "claude", "--family-bin", "claude="+fakeClaude); code != 0 {
		t.Fatalf("run exited %d: %s %s", code, o, e)
	}
	code, nextOut, errStr := callCLI("next", "r-sc", "1", "--json")
	if code != 0 {
		t.Fatalf("next exited %d: %s %s", code, nextOut, errStr)
	}
	var ins []wf.Instruction
	if err := json.Unmarshal([]byte(nextOut), &ins); err != nil || len(ins) != 1 {
		t.Fatalf("decode next: %v (%s)", err, nextOut)
	}
	u := ins[0]

	// Spawn a single-shot headless child process double so we can assert .settled marker behavior!
	proc := &envCaptureProc{}
	eng := wf.NewEngine(wf.FileJournal(stateDir), reg, wf.EngineOptions{
		Defs:            []*wf.Def{d},
		StateRoot:       stateDir,
		Workspace:       wsDir,
		Harness:         "codex",
		HeadlessProcess: proc,
		HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
			return wf.HarnessCheckedData{Available: true}
		},
		RunDir: func(id wf.RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
	}).(*wf.Engine)
	if _, err := eng.SpawnWith("r-sc", u.Claim, wf.Coordinator{Harness: "codex", Session: "coord-sc"}, []string{"PATH=" + envMap["PATH"], "HOME=" + homeDir}, wf.SpawnOptions{SingleShot: true}); err != nil {
		t.Fatalf("SpawnWith: %v", err)
	}
	var settledPath string
	for _, kv := range proc.envs[0] {
		if path, ok := strings.CutPrefix(kv, hn.SettleFileVar+"="); ok {
			settledPath = path
		}
	}
	if settledPath == "" {
		t.Fatalf("expected %s in leaf claude child env: %v", hn.SettleFileVar, proc.envs[0])
	}
	fileExists := func(p string) bool {
		_, err := os.Stat(p)
		return err == nil
	}

	// Verify delivered prompt documents open-attempt file wf done without legacy validate loop.
	deliveredStdin := proc.stdins[0]
	for _, forbidden := range []string{
		"--stdin",
		"<<'EOF'",
		"First run it with validate in place of done",
		"refused done spends your attempt",
		"A refused done spends your attempt",
		"Check your result first",
	} {
		if strings.Contains(deliveredStdin, forbidden) {
			t.Errorf("file-delivery prompt contains legacy/stdin wording %q:\n%s", forbidden, deliveredStdin)
		}
	}
	if !strings.Contains(deliveredStdin, u.Output) || !strings.Contains(deliveredStdin, "keeps your attempt open on exit 5") {
		t.Errorf("file-delivery prompt missing allocated output or open-attempt guidance:\n%s", deliveredStdin)
	}

	// Refusal 1 (decode error via implicit allocated file) -> exit 5, Left == 2, zero JournalSubmitted, no .settled.
	if err := os.MkdirAll(filepath.Dir(u.Output), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(u.Output, []byte(`{"val":123}`), 0o600); err != nil {
		t.Fatal(err)
	}
	before, err := wf.ReadJournal(stateDir, "r-sc")
	if err != nil {
		t.Fatal(err)
	}
	code, _, doneErr := callCLI("done", "r-sc", "--claim", u.Claim, "--escalated", "git status: sandbox: ran")
	if code != 5 || !strings.Contains(doneErr, "attempt is still open") || strings.Contains(doneErr, "this attempt is spent") {
		t.Fatalf("refusal 1 = (%d, %q), want exit 5 with open attempt", code, doneErr)
	}
	if fileExists(settledPath) {
		t.Fatal(".settled must NOT be written on open file-delivered refusal 1")
	}
	after1, err := wf.ReadJournal(stateDir, "r-sc")
	if err != nil {
		t.Fatal(err)
	}
	delta1 := after1[len(before):]
	if len(delta1) != 1 || delta1[0].Kind != wf.JournalSubmissionRefused {
		t.Fatalf("refusal 1 journal delta = %+v, want single JournalSubmissionRefused (no submitted/observed/degraded)", delta1)
	}
	var sr1 wf.SubmissionRefusedData
	if err := json.Unmarshal(delta1[0].Data, &sr1); err != nil || sr1.Left != 2 {
		t.Fatalf("refusal 1 data = %+v (err=%v), want Left=2", sr1, err)
	}

	// Refusal 2 (Checkf failure via explicit --output <allocated>) -> exit 5, Left == 1, no .settled.
	if err := os.WriteFile(u.Output, []byte(`{"val":"wrong"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	code, _, doneErr = callCLI("done", "r-sc", "--claim", u.Claim, "--output", u.Output)
	if code != 5 || !strings.Contains(doneErr, "attempt is still open") || !strings.Contains(doneErr, "val must be good") {
		t.Fatalf("refusal 2 = (%d, %q), want exit 5 naming Checkf reason", code, doneErr)
	}
	if fileExists(settledPath) {
		t.Fatal(".settled must NOT be written on open file-delivered refusal 2")
	}
	after2, err := wf.ReadJournal(stateDir, "r-sc")
	if err != nil {
		t.Fatal(err)
	}
	delta2 := after2[len(after1):]
	if len(delta2) != 1 || delta2[0].Kind != wf.JournalSubmissionRefused {
		t.Fatalf("refusal 2 journal delta = %+v, want single JournalSubmissionRefused", delta2)
	}
	var sr2 wf.SubmissionRefusedData
	if err := json.Unmarshal(delta2[0].Data, &sr2); err != nil || sr2.Left != 1 {
		t.Fatalf("refusal 2 data = %+v (err=%v), want Left=1", sr2, err)
	}

	// Explicit wf validate still works cleanly without recording anything.
	code, _, valErr := callCLI("validate", "r-sc", "--claim", u.Claim)
	if code != 5 || !strings.Contains(valErr, "nothing was recorded") {
		t.Fatalf("explicit validate = (%d, %q), want exit 5", code, valErr)
	}
	if afterVal, err := wf.ReadJournal(stateDir, "r-sc"); err != nil || len(afterVal) != len(after2) {
		t.Fatalf("validate mutated journal: before=%d after=%d err=%v", len(after2), len(afterVal), err)
	}

	// Fix file in place -> exit 0 on Attempt 1, writes .settled, records SubmissionRefusals == 2, replays cleanly!
	if err := os.WriteFile(u.Output, []byte(`{"val":"good"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	code, doneOut, doneErr := callCLI("done", "r-sc", "--claim", u.Claim, "--usage", "tokens=321", "--escalated", "git status: sandbox: ran")
	if code != 0 {
		t.Fatalf("corrected done exited %d: out=%s err=%s", code, doneOut, doneErr)
	}
	if !fileExists(settledPath) {
		t.Fatalf("expected %s to exist after accepted file-delivered done", settledPath)
	}

	// Drive to terminal (named=false CLI drives immediately, check status & usage).
	st, err := eng.Status("r-sc")
	if err != nil || st.Phase != wf.RunEnded || st.Outcome != wf.Success {
		t.Fatalf("Status = (%+v, %v), want ended Success", st, err)
	}
	urep, err := eng.Usage("r-sc")
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	if len(urep.Units) != 1 || urep.Units[0].Attempt != 1 || urep.Units[0].SubmissionRefusals != 2 || urep.Units[0].Outcome != wf.UnitOutcomeAccepted {
		t.Fatalf("Usage.Units = %+v, want 1 row with Attempt=1 SubmissionRefusals=2 Outcome=accepted", urep.Units)
	}

	recs, err := wf.ReadJournal(stateDir, "r-sc")
	if err != nil {
		t.Fatal(err)
	}
	rep, err := wf.Replay(recs, d, filepath.Join(stateDir, "runs", "r-sc"))
	if err != nil || rep.Stop.Kind != "ended" || len(rep.Differences) != 0 || len(rep.Stale) != 0 {
		t.Fatalf("Replay = %+v (stale=%+v), err=%v", rep, rep.Stale, err)
	}
}

func TestDoneFileDeliveryCapExhaustionAndPrecedence(t *testing.T) {
	runCapCase := func(t *testing.T, label string, stateCap *int, wantCap int) {
		t.Helper()
		t.Run(label, func(t *testing.T) {
			d := buildDFRDef("dfr-cap-"+label, 2, stateCap, true, false)
			binDir, fakeClaude := makeFakeClaudeBin(t)
			stateDir, wsDir, homeDir := t.TempDir(), t.TempDir(), t.TempDir()

			proc := &envCaptureProc{}
			mkEng := func() *wf.Engine {
				return wf.NewEngine(wf.FileJournal(stateDir), wf.NewAdapters(), wf.EngineOptions{
					Defs:            []*wf.Def{d},
					StateRoot:       stateDir,
					Workspace:       wsDir,
					Harness:         "codex",
					Headless:        &wf.HeadlessConfig{All: "claude", Bins: map[string]string{"claude": fakeClaude}},
					HeadlessProcess: proc,
					HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
						return wf.HarnessCheckedData{Available: true}
					},
					RunDir: func(id wf.RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
					Clock:  func() time.Time { return time.Date(2026, 12, 26, 13, 0, 0, 0, time.UTC) },
				}).(*wf.Engine)
			}

			eng := mkEng()
			runID, err := eng.Run(d, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			co := wf.Coordinator{Harness: "codex", Session: "coord-cap"}
			ins1, err := eng.HandOutAs(runID, 1, co)
			if err != nil || len(ins1) != 1 {
				t.Fatalf("HandOutAs #1 = %+v, %v", ins1, err)
			}
			u1 := ins1[0]
			if _, err := eng.SpawnWith(runID, u1.Claim, co, []string{"PATH=" + binDir + string(os.PathListSeparator) + os.Getenv("PATH"), "HOME=" + homeDir}, wf.SpawnOptions{SingleShot: true}); err != nil {
				t.Fatalf("SpawnWith #1: %v", err)
			}
			var settled1 string
			for _, kv := range proc.envs[0] {
				if p, ok := strings.CutPrefix(kv, hn.SettleFileVar+"="); ok {
					settled1 = p
				}
			}

			submitFile := func(unit wf.Instruction, body string) wf.SubmitResult {
				t.Helper()
				if err := os.MkdirAll(filepath.Dir(unit.Output), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(unit.Output, []byte(body), 0o600); err != nil {
					t.Fatal(err)
				}
				cfg := wf.MainConfig{Defs: []wf.Registration{{Def: d}}}
				var out, errOut bytes.Buffer
				code := wf.CLI(cfg, []string{"done", string(runID), "--claim", unit.Claim, "--state-dir", stateDir}, &out, &errOut)
				if body == `{"val":"good"}` {
					if code != 0 {
						t.Fatalf("expected exit 0, got %d: %s", code, errOut.String())
					}
				} else if code != 5 {
					t.Fatalf("expected exit 5, got %d: %s", code, errOut.String())
				}
				var res wf.SubmitResult
				if err := json.Unmarshal(out.Bytes(), &res); err != nil {
					t.Fatalf("decode SubmitResult: %v (%s)", err, out.String())
				}
				return res
			}

			for i := 1; i <= wantCap; i++ {
				res := submitFile(u1, `{"val":"bad"}`)
				if i < wantCap {
					if res.Class != wf.Refused || !res.AttemptOpen {
						t.Fatalf("refusal %d/%d = %+v, want Refused with AttemptOpen=true", i, wantCap, res)
					}
				} else {
					if res.Class != wf.Refused || res.AttemptOpen {
						t.Fatalf("cap refusal %d/%d = %+v, want Refused with AttemptOpen=false (attempt spent)", i, wantCap, res)
					}
				}
				if _, err := os.Stat(settled1); err == nil {
					t.Fatalf(".settled must NOT exist after refusal %d/%d (even when attempt is spent)", i, wantCap)
				}
			}

			// Verify Left countdowns in journaled SubmissionRefusedData records for Attempt 1.
			recs1, err := wf.ReadJournal(stateDir, runID)
			if err != nil {
				t.Fatal(err)
			}
			var gotLefts []int
			for _, r := range recs1 {
				if r.Kind == wf.JournalSubmissionRefused && r.Attempt == 1 {
					var srd wf.SubmissionRefusedData
					if err := json.Unmarshal(r.Data, &srd); err != nil {
						t.Fatal(err)
					}
					gotLefts = append(gotLefts, srd.Left)
				}
			}
			var wantLefts []int
			for i := 1; i < wantCap; i++ {
				wantLefts = append(wantLefts, wantCap-i)
			}
			if !slices.Equal(gotLefts, wantLefts) {
				t.Fatalf("Attempt 1 SubmissionRefused Lefts = %v, want %v", gotLefts, wantLefts)
			}

			// Attempt 2 is queued with PreviousRefusal and a fresh refusal budget!
			eng2 := mkEng()
			ins2, err := eng2.HandOutAs(runID, 1, co)
			if err != nil || len(ins2) != 1 || ins2[0].Attempt != 2 {
				t.Fatalf("HandOutAs #2 = %+v, %v; want Attempt 2", ins2, err)
			}
			u2 := ins2[0]
			if len(u2.PreviousRefusal) == 0 || !strings.Contains(u2.PreviousRefusal[0], "val must be good") {
				t.Fatalf("Attempt 2 PreviousRefusal = %v, want Checkf reason", u2.PreviousRefusal)
			}
			if _, err := eng2.SpawnWith(runID, u2.Claim, co, []string{"PATH=" + binDir + string(os.PathListSeparator) + os.Getenv("PATH"), "HOME=" + homeDir}, wf.SpawnOptions{SingleShot: true}); err != nil {
				t.Fatalf("SpawnWith #2: %v", err)
			}
			if wantCap > 1 {
				// Take one open refusal on Attempt 2 to verify refusal counter reset across attempts.
				res := submitFile(u2, `{"val":"still-bad"}`)
				if !res.AttemptOpen {
					t.Fatalf("Attempt 2 refusal 1 should stay open, got %+v", res)
				}
			}
			resOK := submitFile(u2, `{"val":"good"}`)
			if resOK.Class != wf.Accepted {
				t.Fatalf("Attempt 2 good submission = %+v, want Accepted", resOK)
			}

			urep, err := mkEng().Usage(runID)
			if err != nil {
				t.Fatal(err)
			}
			if len(urep.Units) != 2 {
				t.Fatalf("Usage.Units = %+v, want 2 attempt rows", urep.Units)
			}
			if urep.Units[0].Attempt != 1 || urep.Units[0].Outcome != wf.UnitOutcomeRefused || urep.Units[0].SubmissionRefusals != wantCap-1 {
				t.Fatalf("Attempt 1 usage = %+v, want Outcome=refused SubmissionRefusals=%d", urep.Units[0], wantCap-1)
			}
			wantAtt2Refusals := 0
			if wantCap > 1 {
				wantAtt2Refusals = 1
			}
			if urep.Units[1].Attempt != 2 || urep.Units[1].Outcome != wf.UnitOutcomeAccepted || urep.Units[1].SubmissionRefusals != wantAtt2Refusals || urep.Units[1].LaunchCause != wf.LaunchCauseRefusal {
				t.Fatalf("Attempt 2 usage = %+v, want Outcome=accepted SubmissionRefusals=%d LaunchCause=refusal", urep.Units[1], wantAtt2Refusals)
			}

			finalRecs, err := wf.ReadJournal(stateDir, runID)
			if err != nil {
				t.Fatal(err)
			}
			rep, err := wf.Replay(finalRecs, d, filepath.Join(stateDir, "runs", string(runID)))
			if err != nil || rep.Stop.Kind != "ended" || len(rep.Differences) != 0 || len(rep.Stale) != 0 {
				t.Fatalf("Replay = %+v (stale=%+v), err=%v", rep, rep.Stale, err)
			}
		})
	}

	one, three, zero := 1, 3, 0
	runCapCase(t, "MaxRefusals_1", &one, 1)
	runCapCase(t, "MaxRefusals_3", &three, 3)
	runCapCase(t, "MaxRefusals_0_UsesDefault5", &zero, wf.DefaultMaxSubmissionRefusals)
	runCapCase(t, "DefaultMaxSubmissionRefusals_5", nil, wf.DefaultMaxSubmissionRefusals)
}

func TestDoneMissingOutputInteractsUniformlyWithMaxRefusals(t *testing.T) {
	startClaimed := func(t *testing.T, maxRefusals *int) (wf.MainConfig, string, *wf.Def, wf.Instruction) {
		t.Helper()
		d := buildDFRDef("dfr-missing", 2, maxRefusals, false, false)
		stateDir, wsDir := t.TempDir(), t.TempDir()
		cfg := wf.MainConfig{Defs: []wf.Registration{{Def: d}}}
		call := func(args ...string) (int, string, string) {
			var o, e bytes.Buffer
			c := wf.CLI(cfg, append(args, "--state-dir", stateDir), &o, &e)
			return c, o.String(), e.String()
		}
		if c, o, e := call("run", "dfr-missing", "--run-id", "r-mo", "--workspace", wsDir); c != 0 {
			t.Fatalf("run: %d %s %s", c, o, e)
		}
		c, nextOut, e := call("next", "r-mo", "1", "--json")
		if c != 0 {
			t.Fatalf("next: %d %s %s", c, nextOut, e)
		}
		var ins []wf.Instruction
		if err := json.Unmarshal([]byte(nextOut), &ins); err != nil || len(ins) != 1 {
			t.Fatalf("decode next: %v", err)
		}
		if c, o, e := call("prompt", "r-mo", "--claim", ins[0].Claim); c != 0 {
			t.Fatalf("prompt: %d %s %s", c, o, e)
		}
		return cfg, stateDir, d, ins[0]
	}

	t.Run("MaxRefusals_1_first_missing_output_spends_attempt", func(t *testing.T) {
		one := 1
		cfg, stateDir, d, u1 := startClaimed(t, &one)
		var out, errOut bytes.Buffer
		code := wf.CLI(cfg, []string{"done", "r-mo", "--claim", u1.Claim, "--state-dir", stateDir}, &out, &errOut)
		if code != 5 || !strings.Contains(errOut.String(), "this attempt is spent") || strings.Contains(errOut.String(), "attempt is still open") {
			t.Fatalf("MaxRefusals(1) missing output = (%d, %q), want immediate spent attempt", code, errOut.String())
		}
		// Settle Attempt 2 cleanly and verify Replay.
		out.Reset()
		errOut.Reset()
		if c := wf.CLI(cfg, []string{"next", "r-mo", "1", "--json", "--state-dir", stateDir}, &out, &errOut); c != 0 {
			t.Fatalf("next 2: %d %s", c, errOut.String())
		}
		var ins2 []wf.Instruction
		if err := json.Unmarshal(out.Bytes(), &ins2); err != nil || len(ins2) != 1 || ins2[0].Attempt != 2 {
			t.Fatalf("Attempt 2 next = %+v, %v", ins2, err)
		}
		out.Reset()
		errOut.Reset()
		if c := wf.CLI(cfg, []string{"prompt", "r-mo", "--claim", ins2[0].Claim, "--state-dir", stateDir}, &out, &errOut); c != 0 {
			t.Fatalf("prompt 2: %d %s", c, errOut.String())
		}
		if err := os.WriteFile(ins2[0].Output, []byte(`{"val":"good"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		out.Reset()
		errOut.Reset()
		if c := wf.CLI(cfg, []string{"done", "r-mo", "--claim", ins2[0].Claim, "--state-dir", stateDir}, &out, &errOut); c != 0 {
			t.Fatalf("done 2: %d %s", c, errOut.String())
		}
		recs, err := wf.ReadJournal(stateDir, "r-mo")
		if err != nil {
			t.Fatal(err)
		}
		rep, err := wf.Replay(recs, d, filepath.Join(stateDir, "runs", "r-mo"))
		if err != nil || rep.Stop.Kind != "ended" || len(rep.Differences) != 0 || len(rep.Stale) != 0 {
			t.Fatalf("Replay = %+v (stale=%+v), err=%v", rep, rep.Stale, err)
		}
	})

	t.Run("MaxRefusals_3_shared_counter_between_missing_output_and_bad_file", func(t *testing.T) {
		three := 3
		cfg, stateDir, _, u1 := startClaimed(t, &three)
		callDone := func() (int, string, string) {
			var o, e bytes.Buffer
			c := wf.CLI(cfg, []string{"done", "r-mo", "--claim", u1.Claim, "--state-dir", stateDir}, &o, &e)
			return c, o.String(), e.String()
		}

		// 1. Missing output -> open refusal 1/3 (Left == 2).
		if c, _, e := callDone(); c != 5 || !strings.Contains(e, "attempt is still open") {
			t.Fatalf("call 1 (missing) = (%d, %q), want open refusal", c, e)
		}
		// 2. Bad file -> open refusal 2/3 (Left == 1).
		if err := os.WriteFile(u1.Output, []byte(`{"val":"bad"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if c, _, e := callDone(); c != 5 || !strings.Contains(e, "attempt is still open") {
			t.Fatalf("call 2 (bad file) = (%d, %q), want open refusal", c, e)
		}
		// 3. Remove file and call done again -> in.Refusals+1 == 3 >= 3 spends the attempt (no extra grace refusal beyond cap)!
		if err := os.Remove(u1.Output); err != nil {
			t.Fatal(err)
		}
		if c, _, e := callDone(); c != 5 || !strings.Contains(e, "this attempt is spent") {
			t.Fatalf("call 3 (missing at cap) = (%d, %q), want spent attempt", c, e)
		}

		recs, err := wf.ReadJournal(stateDir, "r-mo")
		if err != nil {
			t.Fatal(err)
		}
		var lefts []int
		for _, r := range recs {
			if r.Kind == wf.JournalSubmissionRefused {
				var srd wf.SubmissionRefusedData
				if err := json.Unmarshal(r.Data, &srd); err != nil {
					t.Fatal(err)
				}
				lefts = append(lefts, srd.Left)
			}
		}
		if !slices.Equal(lefts, []int{2, 1}) {
			t.Fatalf("shared missing/file refusal Lefts = %v, want [2 1]", lefts)
		}
	})
}

func TestDoneStdinAndFileDeliveryParity(t *testing.T) {
	type snapshot struct {
		codes     []int
		openFlags []bool
		lefts     []int
		kinds     []wf.JournalKind
		outcome   wf.Outcome
		unitRows  int
		att1Ref   int
		att2Ref   int
		att2Cause wf.LaunchCause
	}

	runScenario := func(t *testing.T, useStdin bool) snapshot {
		t.Helper()
		three := 3
		d := buildDFRDef("dfr-parity", 2, &three, false, false)
		stateDir, wsDir := t.TempDir(), t.TempDir()
		cfg := wf.MainConfig{Defs: []wf.Registration{{Def: d}}}
		call := func(args ...string) (int, string, string) {
			var o, e bytes.Buffer
			c := wf.CLI(cfg, append(args, "--state-dir", stateDir), &o, &e)
			return c, o.String(), e.String()
		}
		submit := func(u wf.Instruction, payload string) (int, wf.SubmitResult) {
			var code int
			var outStr, errStr string
			if useStdin {
				code, outStr, errStr = runCLIWithStdin(t, cfg, []string{"done", "r-par", "--claim", u.Claim, "--state-dir", stateDir, "--stdin"}, payload)
			} else {
				if err := os.MkdirAll(filepath.Dir(u.Output), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(u.Output, []byte(payload), 0o600); err != nil {
					t.Fatal(err)
				}
				code, outStr, errStr = call("done", "r-par", "--claim", u.Claim)
			}
			var res wf.SubmitResult
			if err := json.Unmarshal([]byte(outStr), &res); err != nil {
				t.Fatalf("unmarshal SubmitResult (useStdin=%v, code=%d, err=%s): %v (%s)", useStdin, code, errStr, err, outStr)
			}
			return code, res
		}

		if c, o, e := call("run", "dfr-parity", "--run-id", "r-par", "--workspace", wsDir); c != 0 {
			t.Fatalf("run: %d %s %s", c, o, e)
		}
		_, next1, _ := call("next", "r-par", "1", "--json")
		var ins1 []wf.Instruction
		if err := json.Unmarshal([]byte(next1), &ins1); err != nil || len(ins1) != 1 {
			t.Fatal(err)
		}
		if c, _, e := call("prompt", "r-par", "--claim", ins1[0].Claim); c != 0 {
			t.Fatalf("prompt 1: %d %s", c, e)
		}

		var snap snapshot
		// Attempt 1: 3 refusals (exhausts MaxRefusals(3) on 3rd).
		for _, bad := range []string{`not-json`, `{"val":"bad1"}`, `{"val":"bad2"}`} {
			code, res := submit(ins1[0], bad)
			snap.codes = append(snap.codes, code)
			snap.openFlags = append(snap.openFlags, res.AttemptOpen)
		}

		// Attempt 2: 1 open refusal, then valid JSON -> Success!
		_, next2, _ := call("next", "r-par", "1", "--json")
		var ins2 []wf.Instruction
		if err := json.Unmarshal([]byte(next2), &ins2); err != nil || len(ins2) != 1 {
			t.Fatal(err)
		}
		if c, _, e := call("prompt", "r-par", "--claim", ins2[0].Claim); c != 0 {
			t.Fatalf("prompt 2: %d %s", c, e)
		}
		for _, payload := range []string{`{"val":"bad-a2"}`, `{"val":"good"}`} {
			code, res := submit(ins2[0], payload)
			snap.codes = append(snap.codes, code)
			snap.openFlags = append(snap.openFlags, res.AttemptOpen)
		}

		recs, err := wf.ReadJournal(stateDir, "r-par")
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range recs {
			snap.kinds = append(snap.kinds, r.Kind)
			if r.Kind == wf.JournalSubmissionRefused {
				var srd wf.SubmissionRefusedData
				if err := json.Unmarshal(r.Data, &srd); err != nil {
					t.Fatal(err)
				}
				snap.lefts = append(snap.lefts, srd.Left)
			}
		}

		eng := wf.NewEngine(wf.FileJournal(stateDir), wf.NewAdapters(), wf.EngineOptions{
			Defs:      []*wf.Def{d},
			StateRoot: stateDir,
			Workspace: wsDir,
		}).(*wf.Engine)
		st, err := eng.Status("r-par")
		if err != nil {
			t.Fatal(err)
		}
		snap.outcome = st.Outcome
		urep, err := eng.Usage("r-par")
		if err != nil {
			t.Fatal(err)
		}
		snap.unitRows = len(urep.Units)
		if len(urep.Units) == 2 {
			snap.att1Ref = urep.Units[0].SubmissionRefusals
			snap.att2Ref = urep.Units[1].SubmissionRefusals
			snap.att2Cause = urep.Units[1].LaunchCause
		}
		return snap
	}

	stdinSnap := runScenario(t, true)
	fileSnap := runScenario(t, false)

	if !slices.Equal(stdinSnap.codes, fileSnap.codes) ||
		!slices.Equal(stdinSnap.openFlags, fileSnap.openFlags) ||
		!slices.Equal(stdinSnap.lefts, fileSnap.lefts) ||
		!slices.Equal(stdinSnap.kinds, fileSnap.kinds) ||
		stdinSnap.outcome != fileSnap.outcome ||
		stdinSnap.unitRows != fileSnap.unitRows ||
		stdinSnap.att1Ref != fileSnap.att1Ref ||
		stdinSnap.att2Ref != fileSnap.att2Ref ||
		stdinSnap.att2Cause != fileSnap.att2Cause {
		t.Fatalf("stdin vs file parity mismatch:\nstdin = %+v\nfile  = %+v", stdinSnap, fileSnap)
	}
}
