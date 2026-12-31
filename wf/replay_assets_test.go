package wf_test

import (
	"path/filepath"
	"testing"

	"github.com/alepar/super/shell"
	"github.com/alepar/super/wf"
	"github.com/alepar/super/wftest"
)

type (
	rpaStep struct{}
	rpaDone struct{}
)

// A run started with --assets records that external override in run_started;
// its replay binds {assets} to it, not to the replaying binary's embedded
// assets, so a warning-mode run's journal replays cleanly under a new build.
func TestReplayBindsTheRunsPinnedAssets(t *testing.T) {
	installed := pinRoot(t, "installed")
	workspace := t.TempDir()
	state := filepath.Join(workspace, "state")
	d := wf.New("replay-assets")
	assets := wftest.MemAssets(d, map[string]string{"p.md": "dev"})
	step := wf.NewCompute[rpaStep, bool](d, func(wf.Ctx) (bool, error) { return true, nil })
	done := wf.NewTerminal[rpaDone](d, wf.Success)
	edge := step.To(done, "ran").With(shell.Effect(wf.KeyOf("assets", "run"), shell.Run("printf", "%s", assets.File("p.md").Ref())))
	step.Route(func(bool, wf.Ctx) wf.Edge[rpaStep] { return edge }, edge)
	h := newHarnessOpts(t, d, shell.Runtime(shell.Config{}), wf.EngineOptions{Workspace: workspace, StateRoot: state, Assets: installed,
		RunDir: func(run wf.RunID) string { return filepath.Join(state, "runs", string(run)) }})
	run := h.run(d, nil)
	h.next(run)
	if st := h.status(run); st.Phase != wf.RunEnded {
		t.Fatalf("recorded run did not end: %+v", st)
	}
	report, err := wf.Replay(h.records(run), d, filepath.Join(state, "runs", string(run)))
	if err != nil || report.Stop.Kind != "ended" || len(report.Differences) != 0 {
		t.Fatalf("replay of a run started with --assets: %v\n%s", err, report)
	}
}

type (
	rpfStep struct{}
	rpfAsk  struct{}
	rpfDone struct{}
)

// Replay answers effects from the journal without applying them, while an agent
// reading an embedded PromptFile and binding a {records}/args.md path replays
// cleanly against the recorded journal.
func TestReplayReadsAPromptFileAnEffectWroteFromTheSourceRun(t *testing.T) {
	workspace := t.TempDir()
	state := filepath.Join(workspace, "state")
	d := wf.New("replay-prompt-file")
	assets := wftest.MemAssets(d, map[string]string{"review.md": "review [ARGS]"})
	step := wf.NewCompute[rpfStep, bool](d, func(wf.Ctx) (bool, error) { return true, nil })
	ask := wf.NewAgent[rpfAsk, apOut](d)
	done := wf.NewTerminal[rpfDone](d, wf.Success)
	d.OnFailure(wf.Blocked, done)
	write := step.To(ask, "args written").With(shell.Effect(wf.KeyOf("args", "write"),
		shell.Run("bash", "-c", `mkdir -p "$(dirname "$1")" && printf 'review the args' > "$1"`, "write", wf.PathTemplate("{records}/args.md"))))
	step.Route(func(bool, wf.Ctx) wf.Edge[rpfStep] { return write }, write)
	end := ask.To(done, "reviewed")
	ask.Spec(wf.PromptFile(assets.File("review.md"), wf.Bound("ARGS", "{records}/args.md")), wf.Retry[rpfAsk](wf.Const(1), end))
	ask.Route(func(apOut, wf.Ctx) wf.Edge[rpfAsk] { return end }, end)
	h := newHarnessOpts(t, d, shell.Runtime(shell.Config{}), wf.EngineOptions{Workspace: workspace, StateRoot: state,
		RunDir: func(run wf.RunID) string { return filepath.Join(state, "runs", string(run)) }})
	run := h.run(d, nil)
	if st := h.drive(run, map[string][]string{"rpfAsk": {`{"OK":true}`}}); st.Phase != wf.RunEnded || st.Terminal != "rpfDone" {
		t.Fatalf("recorded run = %+v, want ended at rpfDone", st)
	}
	report, err := wf.Replay(h.records(run), d, filepath.Join(state, "runs", string(run)))
	if err != nil || report.Stop.Kind != "ended" || len(report.Differences) != 0 {
		t.Fatalf("replay of a records-bound prompt file: %v\n%s", err, report)
	}
}

// An unchanged structural definition whose external and embedded prompts differ
// reports the same structural hash for Then and Now.
func TestReplayReportsTheHashItRanOn(t *testing.T) {
	installed := pinRoot(t, "installed prompt")
	workspace := t.TempDir()
	state := filepath.Join(workspace, "state")
	d := pinDef("dev prompt")
	h := newHarnessOpts(t, d, nil, wf.EngineOptions{Workspace: workspace, StateRoot: state, Assets: installed,
		RunDir: func(run wf.RunID) string { return filepath.Join(state, "runs", string(run)) }})
	run := h.run(d, nil)
	if st := h.drive(run, map[string][]string{"apAsk": {`{"OK":true}`}}); st.Phase != wf.RunEnded {
		t.Fatalf("recorded run = %+v, want ended", st)
	}
	report, err := wf.Replay(h.records(run), d, filepath.Join(state, "runs", string(run)))
	if err != nil || report.Stop.Kind != "ended" {
		t.Fatalf("replay: %v\n%s", err, report)
	}
	if report.Then != report.Now || report.Now != d.Hash() {
		t.Errorf("recorded on %s, replayed on %s (def %s): want matching structural hash", report.Then, report.Now, d.Hash())
	}
}
