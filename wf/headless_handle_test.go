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

	"github.com/alepar/super/childenv"
	harnesspkg "github.com/alepar/super/harness"

	wf "github.com/alepar/super/wf"
)

func hhDef(t *testing.T, name, family string) *wf.Def {
	t.Helper()
	type hhStep struct{}
	type hhOut struct{ OK bool }
	type hhDone struct{}
	type hhStop struct{}
	d := wf.New(name)
	a := wf.NewAgent[hhStep, hhOut](d)
	done := wf.NewTerminal[hhDone](d, wf.Success)
	stop := wf.NewTerminal[hhStop](d, wf.Stopped)
	d.OnFailure(wf.Blocked, stop)
	d.OnFailure(wf.Unavailable, stop)
	a.Spec(wf.PromptText("Do the task."), wf.Retry[hhStep](wf.Const(2), a.To(stop, "exhausted")))
	a.Dispatch(wf.ModelTier(wf.TierLight), wf.OnFamily(wf.FamilyNamed(family)))
	a.Then(a.To(done, "ok"))
	return d
}

func hhRig(t *testing.T, family, coord string, opts wf.EngineOptions) *drRig {
	t.Helper()
	r := newDrRig(t, hhDef(t, "hh-"+family, family), coord, drTurnEnded, opts)
	r.step(wf.DriveGoing)
	return r
}

// A run that names a child-handle variable starts every headless child with
// it set to a handle the engine minted for that start: the first child and
// the one restarted after it get different handles, and each one's is the
// same in its environment, its launch record and status. The coordinator's
// own copy of the variable, and the identities the run drops (here a pane
// and a terminal id, as a workflow seating children in herdr-threads
// does), do not reach the child.
func TestHeadlessChildCarriesAMintedHandle(t *testing.T) {
	cfg := &wf.HeadlessConfig{HandleEnv: "HERDR_THREADS_SEAT_NAME", EnvDrop: []string{"HERDR_PANE_ID", "HC_TERMINAL_ID"}}
	r := newDrRig(t, hhDef(t, "handle", "claude"), "codex", drTurnEnded, wf.EngineOptions{Headless: cfg})
	r.d.Environ = []string{"KEEP=1", "HERDR_THREADS_SEAT_NAME=the-coordinators-own", "HERDR_PANE_ID=p1", "HC_TERMINAL_ID=t1"}
	seen := map[string]bool{}
	for start := 1; start <= 2; start++ {
		// The first step starts a child; after it ends its turn without
		// reporting, the next two offer and take the restart.
		for r.p.starts < start {
			r.step(wf.DriveGoing)
		}
		recs := journalOf(t, r, wf.JournalHeadlessStarted)
		handle := recs[len(recs)-1].Handle
		if handle == "" || handle == "the-coordinators-own" || seen[handle] {
			t.Fatalf("start %d: the launch record's handle is %q, want a newly minted one", start, handle)
		}
		seen[handle] = true
		var named []string
		for _, kv := range r.p.env {
			if kv != "KEEP=1" && len(harnesspkg.ScrubbedEnv([]string{kv}, []string{"HERDR_*", "HC_*"})) == 0 {
				named = append(named, kv)
			}
		}
		// What the supervisor then starts the child with: its own
		// normalization of that environment, in the child's directory.
		launch := childenv.InDir(childenv.For(childenv.Command, r.p.env), t.TempDir())
		if !slices.Contains(launch, "HERDR_THREADS_SEAT_NAME="+handle) || !slices.Contains(launch, harnesspkg.HandleVar+"="+handle) {
			t.Errorf("start %d: the handle %s does not survive the supervisor's launch environment: %q", start, handle, launch)
		}
		if !slices.Equal(named, []string{"HERDR_THREADS_SEAT_NAME=" + handle}) || !slices.Contains(r.p.env, "KEEP=1") {
			t.Errorf("start %d: of the seat identities the child got %q, want only its handle %s", start, named, handle)
		}
		st, err := r.e.Status(r.d.Run)
		if err != nil {
			t.Fatal(err)
		}
		wantUnit := recs[len(recs)-1].Name
		foundUnit := false
		var shown []string
		for _, u := range st.Units {
			if u.Handle != "" {
				shown = append(shown, u.Handle)
			}
			if u.Name == wantUnit && u.Handle == handle {
				foundUnit = true
			}
		}
		if !foundUnit || len(shown) != start {
			t.Errorf("start %d: status shows handles %q (found %s=%s: %v), want %d handles including %s", start, shown, wantUnit, handle, foundUnit, start, handle)
		}
		if text := wf.RenderStatus(st); !strings.Contains(text, "  handle="+handle) {
			t.Errorf("start %d: RenderStatus lacks opaque handle=%s:\n%s", start, handle, text)
		}
	}
}

// Even without --child-handle-env, every headless child launch (plain starts,
// restarts, and in-place session resumes) mints a fresh wf-<16hex> handle,
// scrubs any inherited SUPER_WF_HANDLE, exports SUPER_WF_HANDLE alongside
// SUPER_WF_PARENT, surfaces handle=<handle> in RenderStatus and units[].handle
// in status --json without exposing claim tokens, and preserves --no-profile /
// --profile none / --profile-file opt-outs.
func TestHeadlessChildAlwaysMintsDefaultHandle(t *testing.T) {
	r := newDrRig(t, hhDef(t, "default-handle", "claude"), "codex", drTurnEnded, wf.EngineOptions{})
	r.d.Environ = []string{
		"KEEP=1",
		harnesspkg.HandleVar + "=wf-inherited00000000",
		harnesspkg.ClaimVar + "=inheritedclaim00",
	}
	seen := map[string]bool{}
	for start := 1; start <= 2; start++ {
		for r.p.starts < start {
			r.step(wf.DriveGoing)
		}
		recs := journalOf(t, r, wf.JournalHeadlessStarted)
		rec := recs[len(recs)-1]
		handle := rec.Handle
		if !strings.HasPrefix(handle, "wf-") || len(handle) != 19 || handle == "wf-inherited00000000" || seen[handle] || handle == rec.Claim || strings.Contains(handle, rec.Claim) {
			t.Fatalf("start %d: unexpected minted handle %q (claim=%q)", start, handle, rec.Claim)
		}
		seen[handle] = true

		var gotHandles []string
		for _, kv := range r.p.env {
			if strings.HasPrefix(kv, harnesspkg.HandleVar+"=") {
				gotHandles = append(gotHandles, kv)
			}
		}
		if !slices.Equal(gotHandles, []string{harnesspkg.HandleVar + "=" + handle}) {
			t.Fatalf("start %d: child env SUPER_WF_HANDLE entries = %q, want single %s=%s", start, gotHandles, harnesspkg.HandleVar, handle)
		}
		launch := childenv.InDir(childenv.For(childenv.Command, r.p.env), t.TempDir())
		if !slices.Contains(launch, harnesspkg.HandleVar+"="+handle) {
			t.Fatalf("start %d: %s=%s lost through childenv.For", start, harnesspkg.HandleVar, handle)
		}
		st, err := r.e.Status(r.d.Run)
		if err != nil {
			t.Fatal(err)
		}
		text := wf.RenderStatus(st)
		if !strings.Contains(text, "  handle="+handle) {
			t.Errorf("start %d: RenderStatus lacks handle=%s:\n%s", start, handle, text)
		}
		if strings.Contains(text, rec.Claim) {
			t.Errorf("start %d: RenderStatus leaked claim token %s:\n%s", start, rec.Claim, text)
		}
		rawJSON, err := json.Marshal(st)
		if err != nil {
			t.Fatal(err)
		}
		if st.Units[0].Handle != handle || !strings.Contains(string(rawJSON), `"Handle":"`+handle+`"`) {
			t.Errorf("start %d: status --json missing Handle=%s: %s", start, handle, string(rawJSON))
		}
	}

	// Verify in-place session resume mints a fresh SUPER_WF_HANDLE distinct from the initial launch
	// (and mirrors into --child-handle-env when set), and CLI opt-outs (--no-profile, --profile none,
	// --profile-file) remain untouched while still minting SUPER_WF_HANDLE.
	t.Run("resumed launch mints fresh SUPER_WF_HANDLE and preserves profile opt-outs", func(t *testing.T) {
		def := hrSingleAgentDef("hh-resume-handle", "agy", false)
		state, ws, bin := t.TempDir(), t.TempDir(), makeHRStubBins(t, true)
		proc := newHRProc()
		proc.onStart = func(idx, pid int, _ []string, _ []string, _, stdout, _, _ string) error {
			proc.setRunning(pid, true)
			_ = os.WriteFile(stdout, []byte(`{"event":"init","conversation_id":"agy-rh-1"}`+"\n"), 0o600)
			return nil
		}
		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
			Defs:            []*wf.Def{def},
			RunID:           "r-rh",
			StateRoot:       state,
			Workspace:       ws,
			Harness:         "claude",
			Headless:        &wf.HeadlessConfig{HandleEnv: "MIRROR_HANDLE"},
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
		co := wf.Coordinator{Harness: "claude", Session: "coord-rh"}
		ins1, _ := e.HandOutAs(run, 1, co)
		baseEnv := []string{"PATH=" + bin, harnesspkg.HandleVar + "=wf-stale111111111111", "MIRROR_HANDLE=wf-stale222222222222"}
		if _, err := e.SpawnWith(run, ins1[0].Claim, co, baseEnv, wf.SpawnOptions{SingleShot: true}); err != nil {
			t.Fatal(err)
		}
		st1, _ := e.Status(run)
		h1 := st1.Units[0].Handle
		if !strings.HasPrefix(h1, "wf-") || h1 == "wf-stale111111111111" {
			t.Fatalf("launch 1 handle = %q", h1)
		}
		if !slices.Contains(proc.envs[0], harnesspkg.HandleVar+"="+h1) || !slices.Contains(proc.envs[0], "MIRROR_HANDLE="+h1) {
			t.Fatalf("launch 1 env missing SUPER_WF_HANDLE/MIRROR_HANDLE=%s: %v", h1, proc.envs[0])
		}

		// Interrupt into in-place resume and spawn resumed process -> must mint a new handle h2 != h1!
		if _, err := e.InterruptWith(run, ins1[0].Name, wf.InterruptOptions{ResumeText: "continue"}, co); err != nil {
			t.Fatal(err)
		}
		ins2, _ := e.HandOutAs(run, 1, co)
		if _, err := e.SpawnWith(run, ins2[0].Claim, co, baseEnv, wf.SpawnOptions{SingleShot: true}); err != nil {
			t.Fatal(err)
		}
		st2, _ := e.Status(run)
		h2 := st2.Units[0].Handle
		if !strings.HasPrefix(h2, "wf-") || h2 == h1 || h2 == "wf-stale111111111111" {
			t.Fatalf("resumed launch handle = %q, want fresh handle != %q", h2, h1)
		}
		if !slices.Contains(proc.envs[1], harnesspkg.HandleVar+"="+h2) || !slices.Contains(proc.envs[1], "MIRROR_HANDLE="+h2) {
			t.Fatalf("resumed launch env missing SUPER_WF_HANDLE/MIRROR_HANDLE=%s: %v", h2, proc.envs[1])
		}
		if !strings.Contains(wf.RenderStatus(st2), "  handle="+h2) {
			t.Errorf("RenderStatus after resume lacks handle=%s:\n%s", h2, wf.RenderStatus(st2))
		}

		// Verify --no-profile, --profile none, and --profile-file skip broken XDG shared profiles.toml unchanged.
		badXDG := t.TempDir()
		if err := os.MkdirAll(filepath.Join(badXDG, "super"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(badXDG, "super", "profiles.toml"), []byte("invalid === toml\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		validProf := filepath.Join(t.TempDir(), "custom.toml")
		if err := os.WriteFile(validProf, []byte("default = \"p\"\n[profiles.p]\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg := wf.MainConfig{Defs: []wf.Registration{{Def: def}}}
		for i, extra := range [][]string{{"--no-profile"}, {"--profile", "none"}, {"--profile-file", validProf}} {
			var out, errOut bytes.Buffer
			args := append([]string{"run", def.Name(), "--run-id", "opt-" + string(rune('a'+i)), "--workspace", ws, "--state-dir", t.TempDir()}, extra...)
			code := wf.CLIWithEnv(cfg, args, &out, &errOut, func(k string) string {
				if k == "XDG_CONFIG_HOME" {
					return badXDG
				}
				return ""
			})
			if code != 0 {
				t.Fatalf("run %v failed under broken XDG profiles.toml (exit %d): %s", extra, code, errOut.String())
			}
		}
	})
}

// The handle variable cannot be one the launch of a child owns: the unit
// binding, a harness's identity or login home, or a billing variable. A
// run naming one is refused on the library path before anything is
// journaled, and the flag refuses it on the command line.
func TestHandleVariableCannotBeOneTheLaunchOwns(t *testing.T) {
	def := hhDef(t, "handle-reserved", "claude")
	for _, name := range []string{harnesspkg.ParentVar, harnesspkg.ClaimVar, harnesspkg.HandleVar, "ANTHROPIC_API_KEY", "CLAUDE_CONFIG_DIR", "CODEX_HOME", "CLAUDE_CODE_SESSION_ID", "PWD", "PATH", "HOME", "GIT_DIR", "GIT_NAMESPACE", "1BAD", "A=B", "a b"} {
		j := wf.MemJournal()
		e := wf.NewEngine(j, wf.NewAdapters(), wf.EngineOptions{Defs: []*wf.Def{def}, RunID: "r1", StateRoot: t.TempDir(), Harness: "codex", Headless: &wf.HeadlessConfig{HandleEnv: name}}).(*wf.Engine)
		if _, err := e.Run(def, nil, nil); !errors.Is(err, wf.ErrRejected) {
			t.Errorf("a run with the handle variable %q: %v, want it refused", name, err)
		}
		if recs, _ := j.Records("r1"); len(recs) != 0 {
			t.Errorf("the refused run with %q journaled %d records", name, len(recs))
		}
		var out, errOut bytes.Buffer
		if code := wf.CLI(wf.MainConfig{}, []string{"run", "x", "--child-handle-env", name}, &out, &errOut); code == 0 || !strings.Contains(errOut.String(), "child-handle-env") {
			t.Errorf("run --child-handle-env %q was not refused by the flag (exit %d):\n%s", name, code, errOut.String())
		}
	}
	// Overrides of SUPER_WF_HANDLE via --child-env-set or profiles.toml env_set / handle_env are also rejected.
	jSet := wf.MemJournal()
	eSet := wf.NewEngine(jSet, wf.NewAdapters(), wf.EngineOptions{
		Defs: []*wf.Def{def}, RunID: "r-set", StateRoot: t.TempDir(), Harness: "codex",
		Headless: &wf.HeadlessConfig{EnvSet: map[string]string{harnesspkg.HandleVar: "wf-custom"}},
	}).(*wf.Engine)
	if _, err := eSet.Run(def, nil, nil); !errors.Is(err, wf.ErrRejected) {
		t.Errorf("EnvSet[%s] = %v, want ErrRejected", harnesspkg.HandleVar, err)
	}
	var outSet, errSet bytes.Buffer
	if code := wf.CLI(wf.MainConfig{Defs: []wf.Registration{{Def: def}}}, []string{"run", def.Name(), "--child-env-set", harnesspkg.HandleVar + "=wf-custom"}, &outSet, &errSet); code == 0 {
		t.Errorf("run --child-env-set %s=... succeeded unexpectedly", harnesspkg.HandleVar)
	}
	for _, badTOML := range []string{
		"[profiles.p.headless]\nhandle_env = \"SUPER_WF_HANDLE\"\n",
		"[profiles.p.headless.env_set]\nSUPER_WF_HANDLE = \"wf-custom\"\n",
	} {
		if _, err := wf.ParseProfileFile("test.toml", []byte(badTOML)); err == nil {
			t.Errorf("ParseProfileFile(%q) succeeded, want SUPER_WF_HANDLE override rejected", badTOML)
		}
	}
}

// The child's bindings to its unit are in its environment once each, with
// the handle beside them: the handle replaced neither.
func TestHandleLeavesTheUnitBindingsAlone(t *testing.T) {
	r := hhRig(t, "claude", "codex", wf.EngineOptions{Headless: &wf.HeadlessConfig{HandleEnv: "SEAT_NAME"}})
	recs := journalOf(t, r, wf.JournalHeadlessStarted)
	rec := recs[len(recs)-1]
	if !slices.Contains(r.p.env, harnesspkg.ClaimVar+"="+rec.Claim) ||
		!slices.Contains(r.p.env, harnesspkg.HandleVar+"="+rec.Handle) ||
		!slices.Contains(r.p.env, "SEAT_NAME="+rec.Handle) {
		t.Errorf("the child's environment lacks its claim or its handles: %+v", rec)
	}
}
