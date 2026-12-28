package wf_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	hn "github.com/alepar/super-workflow/docs/proposals/go-api/harness"
	"github.com/alepar/super-workflow/docs/proposals/go-api/wf"
)

type cleanupItem struct{ ID, Workdir string }

func TestWorktreeRemovalWaitsForOpenUnitWorkspace(t *testing.T) {
	for _, state := range []string{"pending", "handed", "claimed", "recovery", "sibling-directory", "quorum", "quorum-live", "quorum-failed", "crash-applied", "intent-recovery", "apply-failed"} {
		t.Run(state, func(t *testing.T) {
			claimed := state == "claimed" || state == "recovery" || (state == "quorum-live" || state == "quorum-failed")
			root := t.TempDir()
			target := filepath.Join(root, "task")
			child := wf.New("cleanup-item")
			a := wf.NewAgent[eA, eOut](child)
			done, bad := twoTerminals(child)
			a.Spec(wf.PromptText("work {{item}}", wf.ChildInput()), wf.Retry(wf.Const(1), a.To(bad, "failed")))
			a.Then(a.To(done, "clean up").With(wf.ExternalEffect{Adapter: "git", Op: "worktree_remove", Args: map[string]any{"path": target}, Key: wf.KeyOf("remove", "{id}")}))
			wf.Yield(done, func(wf.Ctx) bool { return true })
			wf.Yield(bad, func(wf.Ctx) bool { return false })
			d := wf.New("cleanup-open")
			other := filepath.Join(target, "subdir")
			if state == "sibling-directory" {
				other = target + "-other"
			}
			m := wf.NewMap[chFan, cleanupItem, string, bool](d, wf.FromValues(cleanupItem{"one", target}, cleanupItem{"two", other}), func(i cleanupItem) string { return i.ID }, wf.Typed[cleanupItem, bool](child))
			end := wf.NewTerminal[chMerged](d, wf.Success)
			policy := wf.AllSettled()
			if state == "quorum" || (state == "quorum-live" || state == "quorum-failed") {
				policy = wf.Quorum(1)
			}
			m.Parallel(2).Join(policy, m.To(end, "done"), m.To(end, "failed"))
			w := newWorld()
			w.status["remove/one"] = wf.EffectNotDone
			w.status["remove/two"] = wf.EffectNotDone
			h := newHarness(t, d, w)
			h.e = wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}, Workspace: root})
			run := h.run(d, nil)
			count := 2
			if state == "pending" {
				count = 1
			}
			units := h.handOut(run, count)
			if len(units) != count {
				t.Fatalf("units: %+v", units)
			}
			if err := h.e.Started(run, units[0].Name, claim("one")); err != nil {
				t.Fatal(err)
			}
			if claimed {
				if err := h.e.Started(run, units[1].Name, claim("two")); err != nil {
					t.Fatal(err)
				}
			}
			var cj *crashJournal
			if state == "intent-recovery" {
				cj = &crashJournal{Journal: h.j, kind: wf.JournalCleanupDeferred, armed: true}
				h.e = wf.NewEngine(cj, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}})
			}
			_, firstErr := h.e.Done(run, units[0].Name, wf.Submission{Output: json.RawMessage(`{}`)})
			if state == "intent-recovery" {
				// The crash is in the drive after done's result was
				// accepted: done reports the result, not the crash.
				if firstErr != nil || cj.armed {
					t.Fatalf("crash before defer: err %v, crashed %v", firstErr, !cj.armed)
				}
				// Model an older/crashed engine that already wrote the effect intent.
				payload, _ := json.Marshal(wf.EffectIntentData{Index: 0, Effect: wf.EffectData{Kind: "external", Adapter: "git", Op: "worktree_remove", Key: "remove/one", Args: map[string]any{"path": target}}})
				unlock, err := h.j.Lock(run)
				if err != nil {
					t.Fatal(err)
				}
				err = h.j.Append(wf.JournalRecord{Run: run, Instance: units[0].Child, State: "eA", Kind: wf.JournalEffectIntent, Data: payload})
				unlock()
				if err != nil {
					t.Fatal(err)
				}
				h.e = wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}})
			} else if firstErr != nil {
				t.Fatal(firstErr)
			}
			h.handOut(run, 0)
			if state == "quorum" || (state == "quorum-live" || state == "quorum-failed") {
				statusOf(t, h.status(run), wf.RunEnded, "chMerged")
				if state == "quorum-live" || state == "quorum-failed" {
					if len(w.applied) != 0 || len(h.status(run).PendingCleanups) != 1 {
						t.Fatal("ended run lost live workspace protection or pending cleanup")
					}
					h.e = wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}})
					h.handOut(run, 0)
					if len(w.applied) != 0 {
						t.Fatal("restart removed live workspace of settled child")
					}
					var err error
					if state == "quorum-failed" {
						_, err = h.e.Failed(run, units[1].Name, "failed")
					} else {
						_, err = h.e.Done(run, units[1].Name, wf.Submission{Output: json.RawMessage(`{}`)})
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				if len(w.applied) != 1 || len(h.status(run).PendingCleanups) != 0 || len(h.kind(run, wf.JournalCleanupApplied)) != 1 {
					t.Fatal("quorum cleanup did not drain")
				}
				return
			}
			wantApplied := 0
			if state == "sibling-directory" {
				wantApplied = 1
			}
			if len(w.applied) != wantApplied || len(h.kind(run, wf.JournalEffectIntent)) != wantApplied+map[bool]int{true: 1}[state == "intent-recovery"] {
				t.Fatal("removed worktree while another open unit still uses it")
			}
			if state == "recovery" {
				pending := h.status(run).PendingCleanups
				if len(pending) != 1 || pending[0].Deferred == 0 || pending[0].Instance != units[0].Child || pending[0].Effect != "git.worktree_remove" {
					t.Fatalf("pending cleanup status: %+v", pending)
				}
				h.e = wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}})
				h.handOut(run, 0)
				if len(w.applied) != 0 || len(h.status(run).PendingCleanups) != 1 {
					t.Fatal("restart lost deferred cleanup")
				}
			}
			if state == "pending" {
				more := h.handOut(run, 1)
				if len(more) != 1 {
					t.Fatalf("pending handout: %+v", more)
				}
				units = append(units, more[0])
			}
			if !claimed {
				if err := h.e.Started(run, units[1].Name, claim("two")); err != nil {
					t.Fatal(err)
				}
			}
			if state == "crash-applied" {
				cj := &crashJournal{Journal: h.j, kind: wf.JournalCleanupApplied, armed: true}
				h.e = wf.NewEngine(cj, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}})
			}
			if state == "apply-failed" {
				w.failOp["git.worktree_remove"] = true
			}
			_, doneErr := h.e.Done(run, units[1].Name, wf.Submission{Output: json.RawMessage(`{}`)})
			if state == "crash-applied" {
				if doneErr != nil {
					t.Fatalf("cleanup crash after the accepted result surfaced: %v", doneErr)
				}
				if len(h.kind(run, wf.JournalCleanupApplied)) != 0 || len(h.status(run).PendingCleanups) != 1 {
					t.Fatal("crash falsely marked cleanup applied")
				}
				w.status["remove/one"] = wf.EffectDone
				h.e = wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}})
			} else if state == "apply-failed" {
				if doneErr != nil || len(h.kind(run, wf.JournalCleanupApplied)) != 0 || len(h.status(run).PendingCleanups) != 1 {
					t.Fatal("failed cleanup was not retained")
				}
				w.failOp["git.worktree_remove"] = false
				h.e = wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}})
			} else if doneErr != nil {
				t.Fatal(doneErr)
			}
			h.handOut(run, 0)
			statusOf(t, h.status(run), wf.RunEnded, "chMerged")
			wantAttempts := 2
			if state == "apply-failed" {
				wantAttempts++
			}
			if len(w.applied) != wantAttempts {
				t.Fatalf("cleanup did not resume: %d effects", len(w.applied))
			}
			if state == "claimed" {
				replay, err := wf.Replay(h.records(run), d, "")
				if err != nil || replay.Stop.Kind != "ended" {
					t.Fatalf("deferred cleanup replay: %+v, %v", replay, err)
				}
			}
		})
	}
}

func TestPrintedCommandEscapesDeletedWorkingDirectory(t *testing.T) {
	root := filepath.Join(t.TempDir(), "workspace with ' quote")
	if err := os.Mkdir(root, 0755); err != nil {
		t.Fatal(err)
	}
	d, _ := simple("deleted-cwd", wf.PromptText("work"))
	h := newHarness(t, d, nil)
	h.e = wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}, Workspace: root,
		SubmitLine: func(wf.RunID, string) string { return "pwd" },
		VerbLine:   func(wf.RunID, string, ...string) string { return "pwd" },
	})
	run := h.run(d, nil)
	// A restarted caller can have a different cwd or Workspace option. Commands
	// must keep using the stable root recorded when this run was created.
	h.e = wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}, Workspace: t.TempDir(),
		SubmitLine: func(wf.RunID, string) string { return "pwd" },
		VerbLine:   func(wf.RunID, string, ...string) string { return "pwd" },
	})
	ins := h.next(run)
	if len(ins) != 1 {
		t.Fatalf("instructions: %+v", ins)
	}
	units := h.handOut(h.run(d, nil), 1)
	if len(units) != 1 {
		t.Fatalf("units: %+v", units)
	}
	if command, ok := wf.BriefCommand(units[0].Brief); !ok || !strings.HasPrefix(command, "cd ") {
		t.Fatalf("workspace advice broke brief command extraction: %q, %v", command, ok)
	}
	doomed := filepath.Join(t.TempDir(), "removed")
	if err := os.Mkdir(doomed, 0755); err != nil {
		t.Fatal(err)
	}
	// The shell remains in the directory after removing its last name. The
	// printed command must move to the stable run root before doing work.
	cmd := exec.Command("sh", "-c", "cd "+quoteForSh(doomed)+" && rmdir "+quoteForSh(doomed)+" && "+ins[0].Submit)
	got, err := cmd.CombinedOutput()
	if err != nil || strings.TrimSpace(string(got)) != root {
		t.Fatalf("printed command %q from deleted cwd: %v, %q", ins[0].Submit, err, got)
	}
}

func TestBootstrapNamesToolWorkingDirectory(t *testing.T) {
	root := t.TempDir()
	d, _ := simple("bootstrap-cwd", wf.PromptText("work"))
	for _, tc := range []struct {
		harness    string
		wantAdvice bool
	}{
		{"generic", true},
		{"codex", true},
		{"claude", false},
	} {
		t.Run(tc.harness, func(t *testing.T) {
			h := newHarness(t, d, nil)
			h.e = wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{d}, Workspace: root, Harness: tc.harness})
			run := h.run(d, nil)
			text := wf.Bootstrap(h.status(run), "/bin/workflow", t.TempDir())
			if !strings.Contains(text, root) || !strings.Contains(text, "cd "+root+" && ") {
				t.Fatalf("%s bootstrap lacks stable cd command:\n%s", tc.harness, text)
			}
			hasAdvice := strings.Contains(text, "shell tool working-directory (workdir/cwd)")
			if hasAdvice != tc.wantAdvice {
				t.Fatalf("%s bootstrap hasAdvice=%v, want %v:\n%s", tc.harness, hasAdvice, tc.wantAdvice, text)
			}
		})
	}
}

func TestHarnessSpecificShellWorkdirAdvice(t *testing.T) {
	const adviceNeedle = "shell tool working-directory (workdir/cwd)"

	// 1. BriefCommand extracts command from Claude briefs (no workdir line), Codex briefs, and legacy pre-line-1 briefs.
	legacyBrief := "For workflow commands, set the shell tool working-directory (workdir/cwd) to /ws; never inherit a removable task directory.\n" +
		"You are a child agent for one unit of work. Run: cd /ws && workflow prompt r1 --claim abc\nThen do what that prints."
	if cmd, ok := wf.BriefCommand(legacyBrief); !ok || cmd != "cd /ws && workflow prompt r1 --claim abc" {
		t.Fatalf("BriefCommand(legacy) = (%q, %v)", cmd, ok)
	}

	// 2. Cross-harness handout, childPage (spilled large prompt), singleShotPrompt, headlessResumePrompt, and PromptShapeHash parity.
	largeTask := strings.Repeat("Inspect module structure carefully.\n", 250) // forces deliverPrompt spill -> childPage
	bin := makeAllStubBins(t)
	dShared := wf.New("workdir-large-shared")
	aShared := wf.NewAgent[eA, eOut](dShared)
	doneShared, badShared := twoTerminals(dShared)
	aShared.Spec(wf.PromptText(largeTask), wf.Retry(wf.Const(2), aShared.To(badShared, "failed")))
	aShared.Dispatch(wf.OnFamily(wf.FamilyOther), wf.Writable())
	okShared := aShared.To(doneShared, "ok")
	aShared.Route(func(eOut, wf.Ctx) wf.Edge[eA] { return okShared }, okShared)
	shapeHashes := map[string]string{}

	for _, tc := range []struct {
		name         string
		coordHarness string
		childHarness string
		wantAdvice   bool
	}{
		{"codex coordinator -> claude child", "codex", "claude", false},
		{"claude coordinator -> codex child", "claude", "codex", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, ws := t.TempDir(), t.TempDir()
			dLarge := dShared

			proc := &envCaptureProc{}
			e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
				Defs:            []*wf.Def{dLarge},
				RunID:           wf.RunID("r-" + tc.childHarness),
				StateRoot:       state,
				Workspace:       ws,
				Binary:          "/bin/wf",
				Harness:         tc.coordHarness,
				HeadlessProcess: proc,
				HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
					return wf.HarnessCheckedData{Available: true}
				},
				RunDir: func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			}).(*wf.Engine)

			run, err := e.Run(dLarge, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			co := wf.Coordinator{Harness: tc.coordHarness, Session: "coord-1"}
			ins, err := e.HandOutAs(run, 1, co)
			if err != nil || len(ins) != 1 {
				t.Fatalf("HandOutAs: %v", err)
			}

			// Brief uses child harness advice and remains parseable by BriefCommand.
			if got := strings.Contains(ins[0].Brief, adviceNeedle); got != tc.wantAdvice {
				t.Fatalf("%s hand-out brief hasAdvice=%v, want %v:\n%s", tc.name, got, tc.wantAdvice, ins[0].Brief)
			}
			if cmd, ok := wf.BriefCommand(ins[0].Brief); !ok || !strings.HasPrefix(cmd, "cd "+ws+" && ") {
				t.Fatalf("%s BriefCommand = (%q, %v)", tc.name, cmd, ok)
			}

			// Non-single-shot spawn brief + childPage fetch.
			environ := []string{"PATH=" + bin, "SUPER_WF_CODEX_TRANSPORT=exec", "HOME=" + state}
			sr, err := e.SpawnWith(run, ins[0].Claim, co, environ, wf.SpawnOptions{SingleShot: false})
			if err != nil {
				t.Fatalf("SpawnWith(non-single-shot): %v", err)
			}
			briefBytes, err := os.ReadFile(strings.TrimSuffix(sr.ErrLog, ".stderr") + ".brief")
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(string(briefBytes), adviceNeedle); got != tc.wantAdvice {
				t.Fatalf("%s spawn .brief hasAdvice=%v, want %v:\n%s", tc.name, got, tc.wantAdvice, string(briefBytes))
			}

			childCaller := hn.Caller{Harness: tc.childHarness, Session: co.Session, Agent: "child-1", Is: hn.IsChild, FromEnv: true}
			pf, err := e.PromptFetchAs(run, ins[0].Name, ins[0].Claim, childCaller)
			if err != nil {
				t.Fatalf("Prompt(childPage): %v", err)
			}
			if got := strings.Contains(pf.Delivered, adviceNeedle); got != tc.wantAdvice {
				t.Fatalf("%s childPage hasAdvice=%v, want %v:\n%s", tc.name, got, tc.wantAdvice, pf.Delivered)
			}
			if !strings.Contains(pf.Delivered, "cd "+ws+" && ") {
				t.Fatalf("%s childPage missing cd %s &&:\n%s", tc.name, ws, pf.Delivered)
			}
			shapeHashes[tc.childHarness] = pf.PromptShapeHash

			// Single-shot spawn + in-place headless resume prompt on a second run.
			run2ID := wf.RunID("r2-" + tc.childHarness)
			e2 := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
				Defs:            []*wf.Def{dLarge},
				RunID:           run2ID,
				StateRoot:       state,
				Workspace:       ws,
				Binary:          "/bin/wf",
				Harness:         tc.coordHarness,
				HeadlessProcess: proc,
				HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
					return wf.HarnessCheckedData{Available: true}
				},
				RunDir: func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
			}).(*wf.Engine)
			run2, err := e2.Run(dLarge, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			ins2, err := e2.HandOutAs(run2, 1, co)
			if err != nil || len(ins2) != 1 {
				t.Fatalf("HandOutAs(run2): %v", err)
			}
			sr2, err := e2.SpawnWith(run2, ins2[0].Claim, co, environ, wf.SpawnOptions{SingleShot: true})
			if err != nil {
				t.Fatalf("SpawnWith(SingleShot): %v", err)
			}
			ssBrief, err := os.ReadFile(strings.TrimSuffix(sr2.ErrLog, ".stderr") + ".brief")
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(string(ssBrief), adviceNeedle); got != tc.wantAdvice {
				t.Fatalf("%s singleShotPrompt hasAdvice=%v, want %v:\n%s", tc.name, got, tc.wantAdvice, string(ssBrief))
			}

			// Simulate a clean turn end without submission so recovery offers in-place resume, then verify headlessResumePrompt.
			var stream string
			if tc.childHarness == "claude" {
				stream = `{"type":"system","subtype":"init","session_id":"` + sr2.Session + `"}` + "\n" +
					`{"type":"assistant","message":{"content":[{"type":"text","text":"working"}]}}` + "\n" +
					`{"type":"result","subtype":"error_max_turns","is_error":true}` + "\n"
			} else {
				stream = `{"type":"thread.started","thread_id":"019d-res-1"}` + "\n" +
					`{"type":"item.completed","item":{"id":"i1","type":"agent_message","text":"working"}}` + "\n" +
					`{"type":"turn.failed","error":{"message":"interrupted"}}` + "\n"
			}
			if err := os.WriteFile(sr2.Stream, []byte(stream), 0o600); err != nil {
				t.Fatal(err)
			}
			recOffer, err := e2.HandOutAs(run2, 1, co)
			if err != nil || len(recOffer) != 1 || recOffer[0].Kind != wf.InstructionRecovery {
				t.Fatalf("expected recovery offer, got %+v, %v", recOffer, err)
			}
			if err := e2.RecoverWith(run2, ins2[0].Name, "resume", wf.RecoverOptions{ResumeText: "finish up"}); err != nil {
				t.Fatalf("RecoverWith(resume): %v", err)
			}
			resIns, err := e2.HandOutAs(run2, 1, co)
			if err != nil || len(resIns) != 1 {
				t.Fatalf("HandOutAs(resume): %v", err)
			}
			srRes, err := e2.SpawnWith(run2, resIns[0].Claim, co, environ, wf.SpawnOptions{SingleShot: true})
			if err != nil {
				t.Fatalf("SpawnWith(resume): %v", err)
			}
			resBrief, err := os.ReadFile(strings.TrimSuffix(srRes.ErrLog, ".stderr") + ".brief")
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(string(resBrief), adviceNeedle); got != tc.wantAdvice {
				t.Fatalf("%s headlessResumePrompt hasAdvice=%v, want %v:\n%s", tc.name, got, tc.wantAdvice, string(resBrief))
			}
			if !strings.Contains(string(resBrief), "cd "+ws+" && ") {
				t.Fatalf("%s headlessResumePrompt missing cd %s &&:\n%s", tc.name, ws, string(resBrief))
			}
		})
	}
	if shapeHashes["claude"] == "" || shapeHashes["claude"] != shapeHashes["codex"] {
		t.Fatalf("cross-harness PromptShapeHash mismatch: claude=%q codex=%q", shapeHashes["claude"], shapeHashes["codex"])
	}
}
