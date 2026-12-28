package wf

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	ha "github.com/alepar/super-workflow/docs/proposals/go-api/harness"
)

type sentinelGuard struct {
	t        *testing.T
	file     string
	dangling string
	wantBody []byte
	wantMod  time.Time
}

func newSentinelGuard(t *testing.T) sentinelGuard {
	t.Helper()
	extDir := t.TempDir()
	extFile := filepath.Join(extDir, "external-target.txt")
	body := []byte("external target sentinel bytes - must remain untouched\n")
	if err := os.WriteFile(extFile, body, 0o600); err != nil {
		t.Fatal(err)
	}
	fixed := time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC)
	if err := os.Chtimes(extFile, fixed, fixed); err != nil {
		t.Fatal(err)
	}
	st, err := os.Lstat(extFile)
	if err != nil {
		t.Fatal(err)
	}
	return sentinelGuard{
		t:        t,
		file:     extFile,
		dangling: filepath.Join(extDir, "never-created.txt"),
		wantBody: body,
		wantMod:  st.ModTime(),
	}
}

func (s sentinelGuard) assertUntouched(where string) {
	s.t.Helper()
	st, err := os.Lstat(s.file)
	if err != nil {
		s.t.Fatalf("%s: sentinel stat failed: %v", where, err)
	}
	if !st.Mode().IsRegular() {
		s.t.Fatalf("%s: sentinel mode = %v, want regular", where, st.Mode())
	}
	if !st.ModTime().Equal(s.wantMod) {
		s.t.Fatalf("%s: sentinel mtime mutated: got %v, want %v", where, st.ModTime(), s.wantMod)
	}
	got, err := os.ReadFile(s.file)
	if err != nil {
		s.t.Fatalf("%s: sentinel read failed: %v", where, err)
	}
	if string(got) != string(s.wantBody) {
		s.t.Fatalf("%s: sentinel content mutated: got %q, want %q", where, got, s.wantBody)
	}
	if _, err := os.Lstat(s.dangling); !errors.Is(err, os.ErrNotExist) {
		s.t.Fatalf("%s: dangling target was created or altered: err=%v", where, err)
	}
}

func assertRegularContent(t *testing.T, where, path, want string) {
	t.Helper()
	st, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("%s: lstat %s: %v", where, path, err)
	}
	if !st.Mode().IsRegular() {
		t.Fatalf("%s: %s mode = %v, want regular file", where, path, st.Mode())
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%s: read %s: %v", where, path, err)
	}
	if string(b) != want {
		t.Fatalf("%s: %s content = %q, want %q", where, path, b, want)
	}
}

func hardeningSimpleDef(name, prompt string) *Def {
	type (
		step struct{}
		ans  struct{ OK bool }
		done struct{}
		stop struct{}
	)
	d := New(name)
	a := NewAgent[step, ans](d).Labels("worker")
	ok := NewTerminal[done](d, Success)
	st := NewTerminal[stop](d, Stopped)
	a.Spec(PromptText(prompt), Retry[step](Const(1), a.To(st, "exhausted")))
	toOK := a.To(ok, "ok")
	a.Route(func(ans, Ctx) Edge[step] { return toOK }, toOK)
	a.Dispatch(ModelTier(TierTop), OnFamily(FamilyNamed("claude")))
	return d
}

func TestSymlinkHardeningControlFilesPreserveExternalTarget(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX O_NOFOLLOW/*at hardening test")
	}

	t.Run("brief_and_tmp_symlinks_replaced_atomically", func(t *testing.T) {
		sg := newSentinelGuard(t)
		stateDir := t.TempDir()
		d := hardeningSimpleDef("hardening-brief", "do brief work")
		p := newHDMockProc()
		e := NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
			Defs:            []*Def{d},
			RunID:           "r-brief",
			StateRoot:       stateDir,
			Workspace:       t.TempDir(),
			Harness:         "generic",
			HeadlessProcess: p,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
		}).(*Engine)

		run, err := e.Run(d, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		co := Coordinator{Harness: "generic", Session: "coord-brief", Program: true}
		ins, err := e.HandOutAs(run, 1, co)
		if err != nil || len(ins) != 1 {
			t.Fatalf("HandOutAs = %+v, %v", ins, err)
		}
		briefPath := strings.TrimSuffix(ins[0].ErrLog, ".stderr") + ".brief"
		if err := os.MkdirAll(filepath.Dir(briefPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sg.file, briefPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sg.file, briefPath+".tmp"); err != nil {
			t.Fatal(err)
		}

		if _, err := e.Spawn(run, ins[0].Claim, co, nil); err != nil {
			t.Fatalf("Spawn with planted .brief symlink: %v", err)
		}
		sg.assertUntouched("spawn .brief")
		st, err := os.Lstat(briefPath)
		if err != nil || !st.Mode().IsRegular() {
			t.Fatalf(".brief after Spawn = %v, %v; want regular file", st, err)
		}
	})

	t.Run("stop_replaces_symlink_loop_and_obstructing_dir", func(t *testing.T) {
		sg := newSentinelGuard(t)
		stateDir := t.TempDir()
		logDir := filepath.Join(stateDir, "child-logs")
		if err := os.MkdirAll(logDir, 0o755); err != nil {
			t.Fatal(err)
		}
		proc := osProcess{roots: []string{stateDir}}
		statusPath := filepath.Join(logDir, "wf-1.status")
		stopFile := headlessStopPath(statusPath)
		h := HeadlessStartedData{Status: statusPath}

		// 1. Live symlink to sentinel.
		_ = os.Remove(statusPath)
		if err := os.Symlink(sg.file, stopFile); err != nil {
			t.Fatal(err)
		}
		if err := proc.Stop(h); err != nil {
			t.Fatalf("Stop over live symlink: %v", err)
		}
		sg.assertUntouched("Stop live symlink")
		assertRegularContent(t, "Stop live symlink", stopFile, "stop\n")

		// 2. Mutual symlink loop.
		_ = os.Remove(stopFile)
		_ = os.Remove(statusPath)
		loopPeer := stopFile + ".peer"
		if err := os.Symlink(loopPeer, stopFile); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(stopFile, loopPeer); err != nil {
			t.Fatal(err)
		}
		if err := proc.Stop(h); err != nil {
			t.Fatalf("Stop over symlink loop: %v", err)
		}
		sg.assertUntouched("Stop symlink loop")
		assertRegularContent(t, "Stop symlink loop", stopFile, "stop\n")

		// 3. Non-empty 0500 obstructing directory containing a symlink to sentinel.
		_ = os.Remove(stopFile)
		_ = os.Remove(statusPath)
		innerDir := filepath.Join(stopFile, "nested")
		if err := os.MkdirAll(innerDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sg.file, filepath.Join(innerDir, "trap")); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(innerDir, 0o500); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(stopFile, 0o500); err != nil {
			t.Fatal(err)
		}
		if err := proc.Stop(h); err != nil {
			_ = os.Chmod(stopFile, 0o755)
			_ = os.Chmod(innerDir, 0o755)
			t.Fatalf("Stop over obstructing directory: %v", err)
		}
		sg.assertUntouched("Stop obstructing directory")
		assertRegularContent(t, "Stop obstructing directory", stopFile, "stop\n")
	})

	t.Run("supervisor_stderr_stdout_and_alive_symlinks", func(t *testing.T) {
		sg := newSentinelGuard(t)
		stateDir := t.TempDir()
		logDir := filepath.Join(stateDir, "child-logs")
		if err := os.MkdirAll(logDir, 0o755); err != nil {
			t.Fatal(err)
		}
		proc := osProcess{roots: []string{stateDir}}

		// .stderr symlink refused before starting supervisor.
		base1 := filepath.Join(logDir, "wf-err")
		if err := os.WriteFile(base1+".brief", []byte("brief\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sg.file, base1+".stderr"); err != nil {
			t.Fatal(err)
		}
		if _, _, err := proc.Start([]string{"true"}, os.Environ(), logDir, base1+".brief", base1+".stdout", base1+".stderr", base1+".status"); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Start with symlinked .stderr = %v, want ErrUnsafePath", err)
		}
		sg.assertUntouched("Start symlinked .stderr")

		// .stdout symlink refused by supervisor without writing sentinel.
		base2 := filepath.Join(logDir, "wf-out")
		if err := os.WriteFile(base2+".brief", []byte("brief\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sg.file, base2+".stdout"); err != nil {
			t.Fatal(err)
		}
		if _, _, err := proc.Start([]string{"sh", "-c", "echo hi"}, os.Environ(), logDir, base2+".brief", base2+".stdout", base2+".stderr", base2+".status"); err == nil {
			t.Fatal("Start with symlinked .stdout succeeded, want refusal")
		}
		sg.assertUntouched("Start symlinked .stdout")

		// .alive live symlink and dangling symlink never read as fresh heartbeat and never mutated via touch.
		base3 := filepath.Join(logDir, "wf-alive")
		status3 := base3 + ".status"
		alive3 := headlessAlivePath(status3)
		if err := os.Symlink(sg.file, alive3); err != nil {
			t.Fatal(err)
		}
		if supervisorBeatsIn(stateDir, status3) {
			t.Fatal("supervisorBeatsIn followed live .alive symlink")
		}
		if err := touch(alive3); err != nil {
			t.Fatalf("touch over live .alive symlink: %v", err)
		}
		sg.assertUntouched("touch live .alive symlink")
		assertRegularContent(t, "touch live .alive", alive3, "")

		_ = os.Remove(alive3)
		if err := os.Symlink(sg.dangling, alive3); err != nil {
			t.Fatal(err)
		}
		if supervisorBeatsIn(stateDir, status3) {
			t.Fatal("supervisorBeatsIn followed dangling .alive symlink")
		}
		if err := touch(alive3); err != nil {
			t.Fatalf("touch over dangling .alive symlink: %v", err)
		}
		sg.assertUntouched("touch dangling .alive symlink")
		assertRegularContent(t, "touch dangling .alive", alive3, "")
	})

	t.Run("prompt_data_page_and_deliver_prompt_same_size_symlinks", func(t *testing.T) {
		sg := newSentinelGuard(t)
		stateDir := t.TempDir()
		runDir := filepath.Join(stateDir, "runs", "r-prompt")
		if err := os.MkdirAll(runDir, 0o755); err != nil {
			t.Fatal(err)
		}

		// Payload intentionally has the exact same byte length as sg.wantBody so a
		// naive os.Stat size check would treat the symlink as already cached.
		sameLenPayload := strings.Repeat("P", len(sg.wantBody))
		if len(sameLenPayload) != len(sg.wantBody) {
			t.Fatal("payload length mismatch")
		}

		// 1. deliverPrompt (prompt/<hash>/prompt.md and prompt.md.tmp).
		unitName := "step"
		sum := sha256.Sum256([]byte(unitName + "\x00" + sameLenPayload))
		pDir := filepath.Join(runDir, "prompt", hex.EncodeToString(sum[:8]))
		pBody := filepath.Join(pDir, promptBodyFile)
		if err := os.MkdirAll(pDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sg.file, pBody); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sg.file, pBody+".tmp"); err != nil {
			t.Fatal(err)
		}
		if _, _, err := deliverPrompt(sameLenPayload, runDir, unitName, func(b string) string { return b }); err != nil {
			t.Fatalf("deliverPrompt over planted symlinks: %v", err)
		}
		sg.assertUntouched("deliverPrompt")
		assertRegularContent(t, "deliverPrompt", pBody, sameLenPayload)

		// 2. promptSpill (prompt-files/<unit>/attempt-1/001.txt and .tmp).
		e := &Engine{opts: EngineOptions{StateRoot: stateDir, RunDir: func(r RunID) string { return filepath.Join(stateDir, "runs", string(r)) }}}
		c := &cycle{e: e, run: "r-prompt"}
		spillTarget := filepath.Join(runDir, promptFilesDir, slugName(unitName), "attempt-1", "001.txt")
		if err := os.MkdirAll(filepath.Dir(spillTarget), 0o755); err != nil {
			t.Fatal(err)
		}
		// 2a. External symlink at spillTarget is refused without touching sentinel.
		if err := os.Symlink(sg.file, spillTarget); err != nil {
			t.Fatal(err)
		}
		var pkt1 PromptPacket
		if _, err := c.promptSpill(&unit{Name: unitName}, 1, &pkt1)(feedBlock{Payload: sameLenPayload}); err == nil {
			t.Fatal("promptSpill over external symlink succeeded, want refusal")
		}
		sg.assertUntouched("promptSpill external symlink")

		// 2b. Intra-root same-size symlink at spillTarget + external symlink at .tmp
		// passes confinedRunPath and is atomically replaced without modifying either target.
		_ = os.Remove(spillTarget)
		intraTarget := filepath.Join(runDir, "intra-sentinel.txt")
		if err := os.WriteFile(intraTarget, sg.wantBody, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(intraTarget, spillTarget); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sg.file, spillTarget+".tmp"); err != nil {
			t.Fatal(err)
		}
		var pkt2 PromptPacket
		if _, err := c.promptSpill(&unit{Name: unitName}, 1, &pkt2)(feedBlock{Payload: sameLenPayload}); err != nil {
			t.Fatalf("promptSpill over intra-root symlink + .tmp symlink: %v", err)
		}
		sg.assertUntouched("promptSpill .tmp symlink")
		assertRegularContent(t, "promptSpill intraTarget preserved", intraTarget, string(sg.wantBody))
		assertRegularContent(t, "promptSpill", spillTarget, sameLenPayload)
	})

	t.Run("coordinator_lock_intent_lock_and_effects_out", func(t *testing.T) {
		sg := newSentinelGuard(t)
		stateDir := t.TempDir()
		run := RunID("r-locks")
		runDir := filepath.Join(stateDir, "runs", string(run))
		if err := os.MkdirAll(filepath.Join(runDir, "coordinators"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(runDir, "effects"), 0o755); err != nil {
			t.Fatal(err)
		}

		e := &Engine{opts: EngineOptions{
			StateRoot: stateDir,
			RunDir:    func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
		}}
		coordLock := e.coordinatorLockPath(run, "sess1")
		if err := os.Symlink(sg.file, coordLock); err != nil {
			t.Fatal(err)
		}
		release := e.holdCoordinatorLock(run, "sess1")
		defer release()
		if live, pid := e.coordinatorLive(run, "sess1"); live || pid != "" {
			t.Fatalf("coordinatorLive over planted symlink = (%v, %q), want (false, \"\")", live, pid)
		}
		sg.assertUntouched("coordinators/<session>.lock")

		intentLock := intentLockPath(runDir, 7)
		if err := os.Symlink(sg.file, intentLock); err != nil {
			t.Fatal(err)
		}
		if _, err := acquireIntentLock(runDir, 7); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("acquireIntentLock over symlink = %v, want ErrUnsafePath", err)
		}
		if intentLockHeld(runDir, 7) {
			t.Fatal("intentLockHeld returned true for symlink")
		}
		sg.assertUntouched("effects/<seq>.lock")

		// effects/<seq>.out replaces symlink atomically without touching sentinel.
		outFile := filepath.Join(runDir, "effects", "9.out")
		if err := os.Symlink(sg.file, outFile); err != nil {
			t.Fatal(err)
		}
		c := &cycle{e: e, run: run}
		bigOut := strings.Repeat("x", OutputTail+256)
		rr, cut := c.cutResult(RunResult{Stdout: bigOut}, 9, 0)
		if !cut || rr.Output != outFile {
			t.Fatalf("cutResult = (%+v, %v), want cut output at %s", rr, cut, outFile)
		}
		sg.assertUntouched("effects/<seq>.out")
		st, err := os.Lstat(outFile)
		if err != nil || !st.Mode().IsRegular() {
			t.Fatalf("effects/9.out after cutResult = %v, %v; want regular file", st, err)
		}

		// Symlinked effects/ directory refuses cutResult without writing outside runDir.
		extEffects := t.TempDir()
		_ = os.RemoveAll(filepath.Join(runDir, "effects"))
		if err := os.Symlink(extEffects, filepath.Join(runDir, "effects")); err != nil {
			t.Fatal(err)
		}
		if _, cut := c.cutResult(RunResult{Stdout: bigOut}, 10, 0); cut {
			t.Fatal("cutResult wrote through symlinked effects/ directory")
		}
		if ents, _ := os.ReadDir(extEffects); len(ents) != 0 {
			t.Fatalf("external effects dir received files: %v", ents)
		}
	})

	t.Run("file_journal_and_sqlite_journal_refuse_symlinks", func(t *testing.T) {
		sg := newSentinelGuard(t)

		lockedAppend := func(j Journal, run RunID) error {
			unlock, err := j.Lock(run)
			if err != nil {
				return err
			}
			defer unlock()
			return j.Append(JournalRecord{Run: run, Kind: JournalNote})
		}
		lockedRead := func(j Journal, run RunID) error {
			unlock, err := j.Lock(run)
			if err != nil {
				return err
			}
			defer unlock()
			_, err = j.Records(run)
			return err
		}

		// 1. LegacyJSONLJournal refuses symlinked journal.jsonl and symlinked lock.
		stateFile := t.TempDir()
		runDirFile := filepath.Join(stateFile, "runs", "r-fj")
		if err := os.MkdirAll(runDirFile, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(sg.file, filepath.Join(runDirFile, "journal.jsonl")); err != nil {
			t.Fatal(err)
		}
		fj := LegacyJSONLJournal(stateFile)
		if _, err := ReadJournal(stateFile, "r-fj"); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("ReadJournal over symlinked journal.jsonl = %v, want ErrUnsafePath", err)
		}
		if err := lockedRead(fj, "r-fj"); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("LegacyJSONLJournal.Records over symlinked journal.jsonl = %v, want ErrUnsafePath", err)
		}
		if err := lockedAppend(fj, "r-fj"); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("LegacyJSONLJournal.Append over symlinked journal.jsonl = %v, want ErrUnsafePath", err)
		}
		sg.assertUntouched("LegacyJSONLJournal journal.jsonl symlink")

		_ = os.Remove(filepath.Join(runDirFile, "journal.jsonl"))
		_ = os.Remove(filepath.Join(runDirFile, "lock"))
		if err := os.Symlink(sg.file, filepath.Join(runDirFile, "lock")); err != nil {
			t.Fatal(err)
		}
		if err := lockedAppend(fj, "r-fj"); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("LegacyJSONLJournal.Lock over symlinked lock = %v, want ErrUnsafePath", err)
		}
		sg.assertUntouched("LegacyJSONLJournal lock symlink")

		// 2. FileJournal (SQLite) refuses symlinked run.db, run.db-wal, run.db-shm before sql.Open.
		for _, badName := range []string{"run.db", "run.db-wal", "run.db-shm"} {
			stateSQL := t.TempDir()
			runDirSQL := filepath.Join(stateSQL, "runs", "r-sql")
			if err := os.MkdirAll(runDirSQL, 0o755); err != nil {
				t.Fatal(err)
			}
			sj := FileJournal(stateSQL)
			if badName != "run.db" {
				// Seed a real run.db first so ReadJournal enters the SQLite reader and checks sidecars.
				if err := lockedAppend(sj, "r-sql"); err != nil {
					t.Fatalf("seed SQLite run before planting %s: %v", badName, err)
				}
				_ = os.Remove(filepath.Join(runDirSQL, badName))
			}
			if err := os.Symlink(sg.file, filepath.Join(runDirSQL, badName)); err != nil {
				t.Fatal(err)
			}
			if err := lockedAppend(sj, "r-sql"); !errors.Is(err, ErrUnsafePath) {
				t.Fatalf("FileJournal(SQLite).Append over symlinked %s = %v, want ErrUnsafePath", badName, err)
			}
			if _, err := ReadJournal(stateSQL, "r-sql"); !errors.Is(err, ErrUnsafePath) {
				t.Fatalf("ReadJournal(SQLite) over symlinked %s = %v, want ErrUnsafePath", badName, err)
			}
			sg.assertUntouched("FileJournal(SQLite) " + badName + " symlink")
		}
	})

	t.Run("fork_pending_and_run_id_symlinks", func(t *testing.T) {
		sg := newSentinelGuard(t)
		stateDir := t.TempDir()
		forkRun := RunID("r-fork")
		forkDir := filepath.Join(stateDir, "runs", string(forkRun))
		if err := os.MkdirAll(forkDir, 0o755); err != nil {
			t.Fatal(err)
		}
		e := &Engine{opts: EngineOptions{
			StateRoot: stateDir,
			RunDir:    func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
		}}
		fp := filepath.Join(forkDir, forkMarker)
		if err := os.Symlink(sg.file, fp); err != nil {
			t.Fatal(err)
		}
		d := RewoundData{From: "r-src", Seq: 4}
		if e.forkPending(forkRun, d) {
			t.Fatal("forkPending followed symlink")
		}
		if err := e.markFork(forkRun, d); err != nil {
			t.Fatalf("markFork over symlink: %v", err)
		}
		sg.assertUntouched("fork.pending")
		if !e.forkPending(forkRun, d) {
			t.Fatal("forkPending false after markFork")
		}

		// Symlinked run directory inside stateDir/runs refuses markFork.
		symFork := RunID("r-sym-fork")
		if err := os.Symlink(t.TempDir(), filepath.Join(stateDir, "runs", string(symFork))); err != nil {
			t.Fatal(err)
		}
		if err := e.markFork(symFork, d); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("markFork through symlinked run dir = %v, want ErrUnsafePath", err)
		}

		// run-id in stateDir replaces planted symlink atomically without touching sentinel.
		ridPath := filepath.Join(stateDir, runIDFile)
		if err := os.Symlink(sg.file, ridPath); err != nil {
			t.Fatal(err)
		}
		if err := updateRunIDFileIfPresent(stateDir, "r-ignored"); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("updateRunIDFileIfPresent on symlink = %v, want ErrUnsafePath", err)
		}
		sg.assertUntouched("updateRunIDFileIfPresent symlink")
		if err := writeRunIDFile(stateDir, "r-current"); err != nil {
			t.Fatalf("writeRunIDFile over symlink: %v", err)
		}
		sg.assertUntouched("writeRunIDFile")
		assertRegularContent(t, "writeRunIDFile", ridPath, "r-current\n")
		if err := updateRunIDFileIfPresent(stateDir, "r-next"); err != nil {
			t.Fatalf("updateRunIDFileIfPresent on regular file: %v", err)
		}
		assertRegularContent(t, "updateRunIDFileIfPresent", ridPath, "r-next\n")
	})
}

func TestStopUnblockableWithSabotagedStopEntryAndPendingLaunch(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("process sessions and POSIX symlinks")
	}

	t.Run("live_supervised_child_stopped_despite_symlink_loop_or_directory", func(t *testing.T) {
		for _, mode := range []string{"symlink_loop", "obstructing_dir"} {
			t.Run(mode, func(t *testing.T) {
				sg := newSentinelGuard(t)
				h := startTestChild(t, "sh", "-c", "sleep 60")
				waitState(t, h, HeadlessRunning)
				root := filepath.Dir(h.Status)
				stopFile := headlessStopPath(h.Status)

				if mode == "symlink_loop" {
					peer := stopFile + ".loop"
					if err := os.Symlink(peer, stopFile); err != nil {
						t.Fatal(err)
					}
					if err := os.Symlink(stopFile, peer); err != nil {
						t.Fatal(err)
					}
				} else {
					sub := filepath.Join(stopFile, "sub")
					if err := os.MkdirAll(sub, 0o755); err != nil {
						t.Fatal(err)
					}
					if err := os.Symlink(sg.file, filepath.Join(sub, "ext")); err != nil {
						t.Fatal(err)
					}
					if err := os.Chmod(sub, 0o500); err != nil {
						t.Fatal(err)
					}
					if err := os.Chmod(stopFile, 0o500); err != nil {
						t.Fatal(err)
					}
				}

				if err := (osProcess{roots: []string{root}}).Stop(h); err != nil {
					t.Fatalf("Stop(%s): %v", mode, err)
				}
				sg.assertUntouched("live Stop " + mode)
				waitState(t, h, HeadlessExited)
			})
		}
	})

	t.Run("pending_launch_abandoned_when_stop_entry_sabotaged", func(t *testing.T) {
		sg := newSentinelGuard(t)
		stateDir := t.TempDir()
		logDir := filepath.Join(stateDir, "child-logs")
		if err := os.MkdirAll(logDir, 0o755); err != nil {
			t.Fatal(err)
		}
		statusPath := filepath.Join(logDir, "wf-pending.status")
		stopFile := headlessStopPath(statusPath)
		// Plant a symlink loop at .stop before the pending launch claims .status.
		peer := stopFile + ".peer"
		if err := os.Symlink(peer, stopFile); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(stopFile, peer); err != nil {
			t.Fatal(err)
		}

		proc := osProcess{roots: []string{stateDir}}
		if err := proc.Stop(HeadlessStartedData{Status: statusPath}); err != nil {
			t.Fatalf("Stop pending launch: %v", err)
		}
		sg.assertUntouched("pending launch Stop")

		st, err := readHeadlessStatusIn(stateDir, statusPath)
		if err != nil || st.Err != headlessAbandoned || !st.Exited || !st.Quiet {
			t.Fatalf("status after Stop on pending launch = %+v, %v; want Err=%q Exited=true Quiet=true", st, err, headlessAbandoned)
		}
		claimed, err := claimHeadlessLaunchIn(stateDir, statusPath, headlessStatus{Pid: 99999})
		if err != nil || claimed {
			t.Fatalf("late claimHeadlessLaunchIn = (%v, %v), want (false, nil)", claimed, err)
		}
	})
}

func TestSafefsConstraintsEndToEndEngine(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permissions and symlinks")
	}

	runComplete := func(t *testing.T, j Journal, opts EngineOptions) {
		t.Helper()
		d := hardeningSimpleDef("e2e-hardening", "First line.\n"+strings.Repeat("Detailed task body. ", 200)+"\nFinal line.")
		opts.Defs = []*Def{d}
		opts.PagedPrompts = true
		if opts.Harness == "" {
			opts.Harness = "generic"
		}
		e := NewEngine(j, NewAdapters(), opts).(*Engine)
		run, err := e.Run(d, nil, nil)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		co := Coordinator{Harness: "generic", Session: "coord-e2e", Program: true}
		ins, err := e.HandOutAs(run, 1, co)
		if err != nil || len(ins) != 1 {
			t.Fatalf("HandOutAs = %+v, %v", ins, err)
		}
		if _, err := e.PromptClaim(run, ins[0].Name, ins[0].Claim); err != nil {
			t.Fatalf("PromptClaim: %v", err)
		}
		for {
			pg, err := e.PromptPage(run, ins[0].Name, "", ha.Caller{}, PromptPageRequest{})
			if err != nil {
				t.Fatalf("PromptPage: %v", err)
			}
			if pg.Page == pg.Pages {
				break
			}
		}
		if _, err := e.Done(run, ins[0].Name, Submission{Output: json.RawMessage(`{"OK":true}`)}); err != nil {
			t.Fatalf("Done: %v", err)
		}
		st, err := e.Status(run)
		if err != nil || st.Phase != RunEnded || st.Outcome != Success {
			t.Fatalf("Status = %+v, %v; want RunEnded/Success", st, err)
		}
	}

	t.Run("constraint1_symlinked_stateroot_and_workspace", func(t *testing.T) {
		for _, kind := range []string{"file", "sqlite"} {
			t.Run(kind, func(t *testing.T) {
				realState := filepath.Join(t.TempDir(), "real-state")
				realWS := filepath.Join(t.TempDir(), "real-ws")
				if err := os.MkdirAll(realState, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(realWS, 0o755); err != nil {
					t.Fatal(err)
				}
				linkDir := t.TempDir()
				symState := filepath.Join(linkDir, "state-link")
				symWS := filepath.Join(linkDir, "ws-link")
				if err := os.Symlink(realState, symState); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(realWS, symWS); err != nil {
					t.Fatal(err)
				}
				var j Journal
				if kind == "sqlite" {
					j = FileJournal(symState)
				} else {
					j = LegacyJSONLJournal(symState)
				}
				runComplete(t, j, EngineOptions{
					StateRoot: symState,
					Workspace: symWS,
				})
			})
		}
	})

	t.Run("constraint2_search_only_0100_ancestor_above_stateroot", func(t *testing.T) {
		outer := filepath.Join(t.TempDir(), "search-only")
		stateDir := filepath.Join(outer, "nested", "state")
		wsDir := filepath.Join(outer, "nested", "ws")
		if err := os.MkdirAll(stateDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(wsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(outer, 0o100); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(outer, 0o700) })

		runComplete(t, FileJournal(stateDir), EngineOptions{
			StateRoot: stateDir,
			Workspace: wsDir,
		})
	})

	t.Run("constraint4_relative_paths_and_custom_rundir_outside_stateroot", func(t *testing.T) {
		t.Chdir(t.TempDir())
		relState := filepath.Join("rel", "state")
		relWS := filepath.Join("rel", "ws")
		if err := os.MkdirAll(relWS, 0o755); err != nil {
			t.Fatal(err)
		}
		runComplete(t, FileJournal(relState), EngineOptions{
			StateRoot: relState,
			Workspace: relWS,
		})

		// Library caller passing a FileJournal outside StateRoot.
		separateJournalRoot := t.TempDir()
		separateStateRoot := t.TempDir()
		runComplete(t, FileJournal(separateJournalRoot), EngineOptions{
			StateRoot: separateStateRoot,
			Workspace: t.TempDir(),
		})
	})
}
