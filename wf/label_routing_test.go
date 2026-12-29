package wf_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	hn "github.com/alepar/super/harness"
	"github.com/alepar/super/wf"
	"github.com/alepar/super/wftest"
)

type (
	lrtStepA   struct{}
	lrtStepB   struct{}
	lrtStepC   struct{}
	lrtSub     struct{}
	lrtGraph   struct{}
	lrtDone    struct{}
	lrtStopped struct{}

	lrtOut struct {
		OK bool `json:"ok"`
	}
)

func lastHandOutHarness(t *testing.T, recs []wf.JournalRecord) string {
	t.Helper()
	for i := len(recs) - 1; i >= 0; i-- {
		if recs[i].Kind != wf.JournalHandedOut {
			continue
		}
		var d wf.HandedOutData
		if err := json.Unmarshal(recs[i].Data, &d); err != nil {
			t.Fatal(err)
		}
		if d.Spawn != nil {
			return d.Spawn.Harness
		}
		return ""
	}
	t.Fatal("no handed_out record")
	return ""
}

func buildMultiLabelDef(name string) *wf.Def {
	sub := wf.New("research-sub").Labels("design")
	a := wf.NewAgent[lrtStepA, lrtOut](sub).Labels("research")
	b := wf.NewAgent[lrtStepB, lrtOut](sub).Labels("roast")
	subOK := wf.NewTerminal[lrtDone](sub, wf.Success)
	subStop := wf.NewTerminal[lrtStopped](sub, wf.Stopped)
	sub.OnFailure(wf.Blocked, subStop)
	a.Spec(wf.PromptText("research"), wf.Retry[lrtStepA](wf.Const(1), a.To(subStop, "stop")))
	a.Dispatch(wf.ModelTier(wf.TierStrong))
	a.Then(a.To(b, "to-roast"))
	b.Spec(wf.PromptText("roast"), wf.Retry[lrtStepB](wf.Const(1), b.To(subStop, "stop")))
	b.Dispatch(wf.ModelTier(wf.TierStandard))
	b.Then(b.To(subOK, "done"))
	wf.Yield(subOK, func(wf.Ctx) lrtOut { return lrtOut{OK: true} })
	wf.Yield(subStop, func(wf.Ctx) lrtOut { return lrtOut{} })

	root := wf.New(name)
	s := wf.NewSub[lrtSub](root, wf.Typed[string, lrtOut](sub), func(wf.Ctx) string { return "in" })
	done := wf.NewTerminal[lrtDone](root, wf.Success)
	stop := wf.NewTerminal[lrtStopped](root, wf.Stopped)
	s.Exits(
		wf.OnExit[lrtDone](s.To(done, "ok")),
		wf.OnExit[lrtStopped](s.To(stop, "stopped")),
	)
	return root
}

func TestLabelRoutingMultiLabelPrecedenceAndComposition(t *testing.T) {
	def := buildMultiLabelDef("lr-multi")

	// lrtSub/lrtStepA carries inherited "design" + own "research".
	t.Run("research_before_design", func(t *testing.T) {
		mm, rules, err := wf.ParseModelMapSpec("@research=sonnet,@design=opus")
		if err != nil {
			t.Fatal(err)
		}
		h := newHarnessOpts(t, def, nil, wf.EngineOptions{Harness: "claude", ModelMap: mm, LabelRules: rules})
		run := h.run(def, nil)
		e := h.e.(*wf.Engine)
		ins, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
		if err != nil || len(agentsOf(ins)) != 1 {
			t.Fatalf("HandOutAs = %+v, %v", ins, err)
		}
		if got := agentsOf(ins)[0].Dispatch.Model; got != "sonnet" {
			t.Fatalf("Dispatch.Model = %q, want sonnet (@research wins over @design)", got)
		}
	})

	t.Run("design_before_research_repeatable_flags", func(t *testing.T) {
		mm, rules, err := wf.ParseModelMapSpec("@design=opus", "@research=sonnet")
		if err != nil {
			t.Fatal(err)
		}
		h := newHarnessOpts(t, def, nil, wf.EngineOptions{Harness: "claude", ModelMap: mm, LabelRules: rules})
		run := h.run(def, nil)
		e := h.e.(*wf.Engine)
		ins, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
		if err != nil || len(agentsOf(ins)) != 1 {
			t.Fatalf("HandOutAs = %+v, %v", ins, err)
		}
		if got := agentsOf(ins)[0].Dispatch.Model; got != "opus" {
			t.Fatalf("Dispatch.Model = %q, want opus (@design wins over @research)", got)
		}
	})

	t.Run("per_dimension_independent_composition_and_agy_display_name", func(t *testing.T) {
		// lrtSub/lrtStepB carries ["design", "roast"]:
		// @design.effort=low sets effort on both lrtStepA and lrtStepB, while @roast=Gemini Carbon (High)
		// sets model on lrtStepB and @roast.effort=high loses to earlier @design.effort=low.
		mm, rules, err := wf.ParseModelMapSpec("@design.effort=low,@roast=Gemini Carbon (High),@roast.effort=high")
		if err != nil {
			t.Fatal(err)
		}
		h := newHarnessOpts(t, def, nil, wf.EngineOptions{Harness: "agy", ModelMap: mm, LabelRules: rules})
		run := h.run(def, nil)
		e := h.e.(*wf.Engine)

		insA, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "agy", Session: "agy-1"})
		if err != nil || len(agentsOf(insA)) != 1 {
			t.Fatalf("stepA HandOutAs = %+v, %v", insA, err)
		}
		uA := agentsOf(insA)[0]
		if uA.Dispatch.Model != "Gemini Carbon (Low)" || uA.Dispatch.Effort != "low" {
			t.Fatalf("stepA Dispatch = %+v, want Gemini Carbon (Low) at low", uA.Dispatch)
		}
		if _, err := e.PromptFetchAs(run, uA.Name, claimToken(t, uA), segChild("agy", "agy-1", "kid-a")); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Done(run, uA.Name, wf.Submission{Output: json.RawMessage(`{"ok":true}`)}); err != nil {
			t.Fatal(err)
		}

		insB, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "agy", Session: "agy-1"})
		if err != nil || len(agentsOf(insB)) != 1 {
			t.Fatalf("stepB HandOutAs = %+v, %v", insB, err)
		}
		uB := agentsOf(insB)[0]
		if uB.Dispatch.Model != "Gemini Carbon (Low)" || uB.Dispatch.Effort != "low" {
			t.Fatalf("stepB Dispatch = %+v, want Gemini Carbon (Low) at low", uB.Dispatch)
		}
	})
}

func TestLabelRoutingCrossHarnessModelBarrier(t *testing.T) {
	def := buildMultiLabelDef("lr-barrier")

	cases := []struct {
		name        string
		spec        string
		wantHarness string
		wantModel   string
	}{
		{
			name:        "later_unqualified_label_does_not_leak_across_harness_switch",
			spec:        "@research.harness=codex,@design=opus",
			wantHarness: "codex",
			wantModel:   "gpt-6.2-sol",
		},
		{
			name:        "same_label_model_before_harness",
			spec:        "@research=gpt-6.2-sol,@research.harness=codex",
			wantHarness: "codex",
			wantModel:   "gpt-6.2-sol",
		},
		{
			name:        "same_label_model_after_harness",
			spec:        "@research.harness=codex,@research=gpt-6.2-sol",
			wantHarness: "codex",
			wantModel:   "gpt-6.2-sol",
		},
		{
			name:        "later_label_with_matching_target_harness_applies",
			spec:        "@research.harness=codex,@design.harness=codex,@design=gpt-6.2-sol",
			wantHarness: "codex",
			wantModel:   "gpt-6.2-sol",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mm, rules, err := wf.ParseModelMapSpec(tc.spec)
			if err != nil {
				t.Fatal(err)
			}
			h := newHarnessOpts(t, def, nil, wf.EngineOptions{
				Harness:    "claude",
				ModelMap:   mm,
				LabelRules: rules,
				HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
					return wf.HarnessCheckedData{Available: true}
				},
			})
			run := h.run(def, nil)
			e := h.e.(*wf.Engine)
			ins, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
			if err != nil || len(agentsOf(ins)) != 1 {
				t.Fatalf("HandOutAs = %+v, %v", ins, err)
			}
			u := agentsOf(ins)[0]
			if gotH := lastHandOutHarness(t, h.records(run)); gotH != tc.wantHarness {
				t.Fatalf("HandOutSpawn.Harness = %q, want %q", gotH, tc.wantHarness)
			}
			if u.Dispatch.Model != tc.wantModel {
				t.Fatalf("Dispatch.Model = %q, want %q", u.Dispatch.Model, tc.wantModel)
			}
		})
	}
}

func TestLabelRoutingStaticOnFamilyPrimaryHarnessGuard(t *testing.T) {
	// Models super-plan's DesignRoast subgraph: shared label "roast-design" covers a
	// primary-harness reviewer and a static OnFamily(FamilyOther) peer reviewer.
	d := wf.New("lr-roast-family").Labels("roast-design")
	primary := wf.NewAgent[lrtStepA, lrtOut](d)
	peer := wf.NewAgent[lrtStepB, lrtOut](d)
	done := wf.NewTerminal[lrtDone](d, wf.Success)
	stop := wf.NewTerminal[lrtStopped](d, wf.Stopped)
	d.OnFailure(wf.Blocked, stop)

	primary.Spec(wf.PromptText("primary roast"), wf.Retry[lrtStepA](wf.Const(1), primary.To(stop, "stop")))
	primary.Dispatch(wf.ModelTier(wf.TierStrong))
	primary.Then(primary.To(peer, "to-peer"))

	peer.Spec(wf.PromptText("peer roast"), wf.Retry[lrtStepB](wf.Const(1), peer.To(stop, "stop")))
	peer.Dispatch(wf.ModelTier(wf.TierStrong), wf.OnFamily(wf.FamilyOther))
	peer.Then(peer.To(done, "done"))

	mm, rules, err := wf.ParseModelMapSpec("@roast-design=sonnet")
	if err != nil {
		t.Fatal(err)
	}
	h := newHarnessOpts(t, d, nil, wf.EngineOptions{
		Harness:    "claude",
		ModelMap:   mm,
		LabelRules: rules,
		HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
			return wf.HarnessCheckedData{Available: true}
		},
	})
	run := h.run(d, nil)
	e := h.e.(*wf.Engine)

	// Unit 1 (primary claude): @roast-design=sonnet applies.
	ins1, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
	if err != nil || len(agentsOf(ins1)) != 1 {
		t.Fatalf("primary HandOutAs = %+v, %v", ins1, err)
	}
	u1 := agentsOf(ins1)[0]
	if gotH := lastHandOutHarness(t, h.records(run)); gotH != "" || u1.Dispatch.Model != "sonnet" {
		t.Fatalf("primary unit = harness %q model %q, want native claude model sonnet", gotH, u1.Dispatch.Model)
	}
	if _, err := e.PromptFetchAs(run, u1.Name, claimToken(t, u1), segChild("claude", "cl-1", "kid-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Done(run, u1.Name, wf.Submission{Output: json.RawMessage(`{"ok":true}`)}); err != nil {
		t.Fatal(err)
	}

	// Unit 2 (peer OnFamily(FamilyOther) -> codex): unqualified @roast-design=sonnet does NOT cross onto codex.
	ins2, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
	if err != nil || len(agentsOf(ins2)) != 1 {
		t.Fatalf("peer HandOutAs = %+v, %v", ins2, err)
	}
	u2 := agentsOf(ins2)[0]
	if gotH := lastHandOutHarness(t, h.records(run)); gotH != "codex" || u2.Dispatch.Model != "gpt-6.2-sol" {
		t.Fatalf("peer unit = harness %q model %q, want codex model gpt-6.2-sol", gotH, u2.Dispatch.Model)
	}
}

func TestLabelRoutingDispatchPrecedenceAndEscalation(t *testing.T) {
	t.Run("overrides_nodespec_static_dispatch_tier_map_and_untiered_states", func(t *testing.T) {
		worker := wf.New("sg-worker")
		wa := wf.NewAgent[lrtStepA, lrtOut](worker).Labels("worker")
		wOK := wf.NewTerminal[lrtDone](worker, wf.Success)
		wStop := wf.NewTerminal[lrtStopped](worker, wf.Stopped)
		worker.OnFailure(wf.Blocked, wStop)
		wa.Spec(wf.PromptText("worker"), wf.Retry[lrtStepA](wf.Const(1), wa.To(wStop, "stop")))
		wa.Dispatch(wf.Model("haiku"), wf.Effort("max"), wf.OnFamily(wf.FamilyNamed("claude")))
		wa.Then(wa.To(wOK, "done"))
		wf.Yield(wOK, func(wf.Ctx) lrtOut { return lrtOut{OK: true} })
		wf.Yield(wStop, func(wf.Ctx) lrtOut { return lrtOut{} })

		d := wf.New("lr-precedence")
		g := wf.NewSpawnGraph[lrtGraph](d, func(wf.Ctx) (wf.GraphSpec, error) {
			return wf.GraphSpec{
				Nodes: []wf.NodeSpec{{
					ID:       "n1",
					Template: "w",
					Input:    "x",
					Model:    "sonnet",
					Tier:     wf.TierLight,
					Effort:   "low",
					Family:   wf.FamilyNamed("claude"),
				}},
			}, nil
		})
		g.Template("w", wf.Typed[string, lrtOut](worker).Def())
		g.Bounds(wf.GraphBounds{MaxNodes: 2, MaxDepth: 2})

		untiered := wf.NewAgent[lrtStepB, lrtOut](d).Labels("plain")
		clearEff := wf.NewAgent[lrtStepC, lrtOut](d).Labels("clear")
		done := wf.NewTerminal[lrtDone](d, wf.Success)
		stop := wf.NewTerminal[lrtStopped](d, wf.Stopped)
		d.OnFailure(wf.Blocked, stop)

		g.Join(wf.AllSettled(), g.To(untiered, "to-plain"), g.To(stop, "partial"))

		// Untiered agent state (no ModelTier, no Model).
		untiered.Spec(wf.PromptText("untiered"), wf.Retry[lrtStepB](wf.Const(1), untiered.To(stop, "stop")))
		untiered.Then(untiered.To(clearEff, "to-clear"))

		// Agent state with static wf.Effort("high") cleared by @clear.effort=harness default.
		clearEff.Spec(wf.PromptText("clear effort"), wf.Retry[lrtStepC](wf.Const(1), clearEff.To(stop, "stop")))
		clearEff.Dispatch(wf.ModelTier(wf.TierStrong), wf.Effort("high"))
		clearEff.Then(clearEff.To(done, "done"))

		mm, rules, err := wf.ParseModelMapSpec(
			"all=haiku,all.effort=max",
			"@worker.harness=codex,@worker=gpt-6.2-sol,@worker.effort=medium",
			"@plain=sonnet,@plain.effort=low",
			"@clear.effort=harness default",
		)
		if err != nil {
			t.Fatal(err)
		}
		h := newHarnessOpts(t, d, nil, wf.EngineOptions{
			Harness:    "claude",
			ModelMap:   mm,
			LabelRules: rules,
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		})
		run := h.run(d, nil)
		e := h.e.(*wf.Engine)

		// 1. SpawnGraph NodeSpec + static Agent.Dispatch are both overridden by @worker.* rules.
		ins1, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
		if err != nil || len(agentsOf(ins1)) != 1 {
			t.Fatalf("graph node HandOutAs = %+v, %v", ins1, err)
		}
		u1 := agentsOf(ins1)[0]
		if gotH := lastHandOutHarness(t, h.records(run)); gotH != "codex" || u1.Dispatch.Model != "gpt-6.2-sol" || u1.Dispatch.Effort != "medium" {
			t.Fatalf("graph unit = harness=%q dispatch=%+v, want codex / gpt-6.2-sol / medium", gotH, u1.Dispatch)
		}
		if _, err := e.PromptFetchAs(run, u1.Name, claimToken(t, u1), segChild("codex", "cl-1", "kid-1")); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Done(run, u1.Name, wf.Submission{Output: json.RawMessage(`{"ok":true}`)}); err != nil {
			t.Fatal(err)
		}

		// 2. Untiered state is matched by @plain=sonnet,@plain.effort=low (whereas all=haiku does not touch untiered states).
		ins2, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
		if err != nil || len(agentsOf(ins2)) != 1 {
			t.Fatalf("untiered HandOutAs = %+v, %v", ins2, err)
		}
		u2 := agentsOf(ins2)[0]
		if u2.Dispatch.Model != "sonnet" || u2.Dispatch.Effort != "low" {
			t.Fatalf("untiered Dispatch = %+v, want model=sonnet effort=low", u2.Dispatch)
		}
		if _, err := e.PromptFetchAs(run, u2.Name, claimToken(t, u2), segChild("claude", "cl-1", "kid-2")); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Done(run, u2.Name, wf.Submission{Output: json.RawMessage(`{"ok":true}`)}); err != nil {
			t.Fatal(err)
		}

		// 3. @clear.effort=harness default clears static wf.Effort("high") and all.effort=max to "".
		ins3, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
		if err != nil || len(agentsOf(ins3)) != 1 {
			t.Fatalf("clearEffort HandOutAs = %+v, %v", ins3, err)
		}
		u3 := agentsOf(ins3)[0]
		if u3.Dispatch.Model != "haiku" || u3.Dispatch.Effort != "" {
			t.Fatalf("clearEffort Dispatch = %+v, want model=haiku effort=\"\"", u3.Dispatch)
		}
	})

	t.Run("retry_escalation_from_label_effort_base", func(t *testing.T) {
		for _, noEsc := range []bool{false, true} {
			name := "escalates"
			if noEsc {
				name = "pinned_when_disabled"
			}
			t.Run(name, func(t *testing.T) {
				d := wf.New("lr-esc-" + name)
				a := wf.NewAgent[lrtStepA, lrtOut](d).Labels("focus")
				done := wf.NewTerminal[lrtDone](d, wf.Success)
				stop := wf.NewTerminal[lrtStopped](d, wf.Stopped)
				d.OnFailure(wf.Blocked, stop)
				a.Spec(
					wf.PromptText("try"),
					wf.Retry[lrtStepA](wf.Const(2), a.To(stop, "exhausted")),
					wf.Checkf[lrtOut]("ok", func(o lrtOut, _ wf.Ctx) error {
						if !o.OK {
							return errors.New("not ok")
						}
						return nil
					}),
				)
				a.Dispatch(wf.ModelTier(wf.TierStrong), wf.Effort("high"))
				a.Then(a.To(done, "ok"))

				_, rules, err := wf.ParseModelMapSpec("@focus.effort=low")
				if err != nil {
					t.Fatal(err)
				}
				h := newHarnessOpts(t, d, nil, wf.EngineOptions{
					Harness:           "claude",
					LabelRules:        rules,
					NoEscalateRetries: noEsc,
				})
				run := h.run(d, nil)
				e := h.e.(*wf.Engine)

				ins1, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
				if err != nil || len(agentsOf(ins1)) != 1 {
					t.Fatalf("attempt 1 HandOutAs = %+v, %v", ins1, err)
				}
				u1 := agentsOf(ins1)[0]
				if u1.Dispatch.Effort != "low" {
					t.Fatalf("attempt 1 effort = %q, want low", u1.Dispatch.Effort)
				}
				if _, err := e.PromptFetchAs(run, u1.Name, claimToken(t, u1), segChild("claude", "cl-1", "kid-1")); err != nil {
					t.Fatal(err)
				}
				if _, err := e.Done(run, u1.Name, wf.Submission{Output: json.RawMessage(`{"ok":false}`)}); err != nil {
					t.Fatal(err)
				}

				ins2, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
				if err != nil || len(agentsOf(ins2)) != 1 {
					t.Fatalf("attempt 2 HandOutAs = %+v, %v", ins2, err)
				}
				want2 := "medium"
				if noEsc {
					want2 = "low"
				}
				if got2 := agentsOf(ins2)[0].Dispatch.Effort; got2 != want2 {
					t.Fatalf("attempt 2 effort = %q, want %q", got2, want2)
				}
			})
		}
	})
}

func TestLabelRoutingLifecycleJournalAndReplay(t *testing.T) {
	def := buildMultiLabelDef("lr-lifecycle")

	// 1. Legacy journal records without LabelRules fold cleanly.
	t.Run("legacy_journal_without_label_rules", func(t *testing.T) {
		h := newHarnessOpts(t, def, nil, wf.EngineOptions{})
		unlock, err := h.j.Lock("legacy-lr")
		if err != nil {
			t.Fatal(err)
		}
		rawStarted := json.RawMessage(`{"Def":"lr-lifecycle","Harness":"claude","Models":{"strong":"opus","standard":"sonnet"}}`)
		rawBind, _ := json.Marshal(wf.CoordinatorData{Harness: "claude", Session: "cl-legacy", SegmentStart: 1})
		for _, r := range []wf.JournalRecord{
			{Kind: wf.JournalRunStarted, Run: "legacy-lr", Seq: 1, DefHash: def.Hash(), At: h.now, Data: rawStarted},
			{Kind: wf.JournalCoordinator, Run: "legacy-lr", Seq: 2, DefHash: def.Hash(), At: h.now, Data: rawBind},
		} {
			if err := h.j.Append(r); err != nil {
				t.Fatal(err)
			}
		}
		unlock()
		st, err := h.e.(*wf.Engine).Status("legacy-lr")
		if err != nil {
			t.Fatal(err)
		}
		if len(st.Segments) != 1 || len(st.Segments[0].LabelRules) != 0 {
			t.Fatalf("legacy Status.Segments = %+v", st.Segments)
		}
	})

	// 2. Boundary-only label rules (ModelMap == nil, len(LabelRules) > 0), stop -> resume order flip,
	//    live attach order sensitivity, replay, and --continue inheritance.
	t.Run("resume_replay_continue_and_attach_order_sensitivity", func(t *testing.T) {
		for _, k := range []string{"CLAUDE_CODE_SESSION_ID", "CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CODEX_THREAD_ID", "CODEX_SESSION_ID", "HERMES_SESSION_ID"} {
			t.Setenv(k, "")
		}
		state := filepath.Join(t.TempDir(), "state")
		ws := t.TempDir()

		// Start via CLI with repeatable --model-map flags (only @label rules, zero tier keys).
		code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-lr",
			"--harness", "claude", "--model-map", "@research=sonnet", "--model-map", "@design=opus")
		if code != 0 {
			t.Fatalf("run create failed (%d): %s", code, er)
		}

		// Live attach with identical rule order succeeds; swapped rule order is refused.
		if code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-lr",
			"--harness", "claude", "--model-map", "@research=sonnet,@design=opus"); code != 0 {
			t.Fatalf("attach with matching order failed (%d): %s", code, er)
		}
		if code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-lr",
			"--harness", "claude", "--model-map", "@design=opus,@research=sonnet"); code != 2 || !strings.Contains(er, "already running with --model-map") {
			t.Fatalf("attach with swapped rule order = (%d, %q), want exit 2 refusal", code, er)
		}

		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
			Defs:      []*wf.Def{def},
			StateRoot: state,
			Workspace: ws,
			Snapshots: true,
			RunDir:    func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
		}).(*wf.Engine)

		wantRules1 := []wf.LabelRule{
			{Label: "research", Attr: wf.LabelRuleModel, Value: "sonnet"},
			{Label: "design", Attr: wf.LabelRuleModel, Value: "opus"},
		}
		st1, err := e.Status("r-lr")
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(st1.Models.LabelRules, wantRules1) || st1.Models.From != "start" {
			t.Fatalf("initial status models = %+v", st1.Models)
		}
		// Bind segment 1 via HandOutAs and verify SegmentView carries ModelsFromMap and LabelRules.
		if _, err := e.HandOutAs("r-lr", 1, wf.Coordinator{Harness: "claude", Session: "cl-1"}); err != nil {
			t.Fatal(err)
		}
		st1Bound, err := e.Status("r-lr")
		if err != nil {
			t.Fatal(err)
		}
		if st1Bound.Segments[0].ModelsFrom != "start" || !reflect.DeepEqual(st1Bound.Segments[0].LabelRules, wantRules1) {
			t.Fatalf("bound segment 0 = %+v", st1Bound.Segments[0])
		}

		// Stop and resume with reversed label rule order (@design=opus before @research=sonnet).
		mustSingle(t, def, "wf", "stop", "--state-dir", state, "--reason", "flip-priority")
		if code, _, er := singleCLI(def, "wf", "resume", "--state-dir", state, "--operator", "op", "--reason", "flip",
			"--model-map", "@design=opus,@research=sonnet"); code != 0 {
			t.Fatalf("resume failed (%d): %s", code, er)
		}

		ins, err := e.HandOutAs("r-lr", 1, wf.Coordinator{Harness: "claude", Session: "cl-2"})
		if err != nil || len(agentsOf(ins)) != 1 {
			t.Fatalf("HandOutAs after resume = %+v, %v", ins, err)
		}
		uA := agentsOf(ins)[0]
		if uA.Dispatch.Model != "opus" {
			t.Fatalf("after priority flip, Dispatch.Model = %q, want opus", uA.Dispatch.Model)
		}
		st2Bound, err := e.Status("r-lr")
		if err != nil {
			t.Fatal(err)
		}
		if len(st2Bound.Segments) < 2 || st2Bound.Segments[1].ModelsFrom != wf.ModelsFromMap {
			t.Fatalf("resumed segment 1 = %+v, want ModelsFromMap", st2Bound.Segments)
		}

		// Replay verifies deterministic fold across RunStarted + Resumed LabelRules.
		recs, err := wf.ReadJournal(state, "r-lr")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wf.Replay(recs, def, filepath.Join(state, "runs", "r-lr")); err != nil {
			t.Fatalf("Replay failed: %v", err)
		}

		// Complete both steps so we can test --continue inheritance.
		if _, err := e.PromptFetchAs("r-lr", uA.Name, claimToken(t, uA), segChild("claude", "cl-2", "kid-a")); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Done("r-lr", uA.Name, wf.Submission{Output: json.RawMessage(`{"ok":true}`)}); err != nil {
			t.Fatal(err)
		}
		insB, err := e.HandOutAs("r-lr", 1, wf.Coordinator{Harness: "claude", Session: "cl-2"})
		if err != nil || len(agentsOf(insB)) != 1 {
			t.Fatalf("stepB HandOutAs = %+v, %v", insB, err)
		}
		uB := agentsOf(insB)[0]
		if _, err := e.PromptFetchAs("r-lr", uB.Name, claimToken(t, uB), segChild("claude", "cl-2", "kid-b")); err != nil {
			t.Fatal(err)
		}
		if _, err := e.Done("r-lr", uB.Name, wf.Submission{Output: json.RawMessage(`{"ok":true}`)}); err != nil {
			t.Fatal(err)
		}

		// Settle the parent Sub -> root terminal transition so r-lr is Ended.
		endIns, err := e.HandOutAs("r-lr", 1, wf.Coordinator{Harness: "claude", Session: "cl-2"})
		if err != nil || len(endIns) != 1 || endIns[0].Kind != wf.InstructionEnded {
			t.Fatalf("final HandOutAs = %+v, %v; want InstructionEnded", endIns, err)
		}

		// --continue successor run without --model-map inherits the active segment's LabelRules in order.
		keyedDef := buildMultiLabelDef("lr-lifecycle-keyed")
		keyedDef.RunKey(keyedDef.Param("topic"))
		kState, kWs := filepath.Join(t.TempDir(), "kstate"), t.TempDir()
		_, firstOut, er := singleCLI(keyedDef, "run", "--state-dir", kState, "--workspace", kWs,
			"--param", "topic=t1", "--harness", "claude", "--model-map", "@design=opus,@research=sonnet")
		if er == "" {
			t.Fatal("expected bootstrap output")
		}
		firstID := wf.RunID(strings.TrimSpace(firstOut))
		ke := wf.NewEngine(wf.FileJournal(kState), wf.NewAdapters(), wf.EngineOptions{
			Defs:      []*wf.Def{keyedDef},
			StateRoot: kState,
			Workspace: kWs,
			RunDir:    func(r wf.RunID) string { return filepath.Join(kState, "runs", string(r)) },
		}).(*wf.Engine)
		for range 2 {
			kins, err := ke.HandOutAs(firstID, 1, wf.Coordinator{Harness: "claude", Session: "kcl"})
			if err != nil || len(agentsOf(kins)) != 1 {
				t.Fatalf("keyed HandOutAs = %+v, %v", kins, err)
			}
			ku := agentsOf(kins)[0]
			if _, err := ke.PromptFetchAs(firstID, ku.Name, claimToken(t, ku), segChild("claude", "kcl", "kkid")); err != nil {
				t.Fatal(err)
			}
			if _, err := ke.Done(firstID, ku.Name, wf.Submission{Output: json.RawMessage(`{"ok":true}`)}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := ke.HandOutAs(firstID, 1, wf.Coordinator{Harness: "claude", Session: "kcl"}); err != nil {
			t.Fatal(err)
		}

		wantRules2 := []wf.LabelRule{
			{Label: "design", Attr: wf.LabelRuleModel, Value: "opus"},
			{Label: "research", Attr: wf.LabelRuleModel, Value: "sonnet"},
		}
		codeNext, nextOut, er := singleCLI(keyedDef, "run", "--state-dir", kState, "--workspace", kWs,
			"--param", "topic=t1", "--continue", string(firstID), "--harness", "claude")
		if codeNext != 0 {
			t.Fatalf("run --continue failed (%d): %s", codeNext, er)
		}
		nextRun := wf.RunID(strings.TrimSpace(nextOut))
		if nextRun != firstID+".2" {
			t.Fatalf("successor run ID = %q, want %s.2", nextRun, firstID)
		}
		stNext, err := ke.Status(nextRun)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(stNext.Models.LabelRules, wantRules2) {
			t.Fatalf("successor LabelRules = %+v, want %+v", stNext.Models.LabelRules, wantRules2)
		}
	})

	// 3. Rewind fork identity distinguishes swapped @label rule order.
	t.Run("rewind_fork_id_distinguishes_rule_order", func(t *testing.T) {
		ld := wf.New("lr-died-def").Labels("design")
		la := wf.NewAgent[lrtStepA, lrtOut](ld).Labels("research")
		lOK := wf.NewTerminal[lrtDone](ld, wf.Success)
		lStop := wf.NewTerminal[lrtStopped](ld, wf.Stopped)
		ld.OnFailure(wf.Blocked, lStop)
		la.Spec(
			wf.PromptText("work"),
			wf.Retry[lrtStepA](wf.Const(1), la.To(lStop, "exhausted")),
		)
		toOK, toDied := la.To(lOK, "ok"), la.To(lStop, "died")
		la.Route(func(o lrtOut, _ wf.Ctx) wf.Edge[lrtStepA] {
			if !o.OK {
				return toDied
			}
			return toOK
		}, toOK, toDied)

		lh := newHarnessOpts(t, ld, nil, wf.EngineOptions{Harness: "claude"})
		lrun := lh.run(ld, nil)
		le := lh.e.(*wf.Engine)
		ins, err := le.HandOutAs(lrun, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
		if err != nil || len(agentsOf(ins)) != 1 {
			t.Fatalf("HandOutAs = %+v, %v", ins, err)
		}
		u := agentsOf(ins)[0]
		if _, err := le.PromptFetchAs(lrun, u.Name, claimToken(t, u), segChild("claude", "cl-1", "kid")); err != nil {
			t.Fatal(err)
		}
		if _, err := le.Done(lrun, u.Name, wf.Submission{Output: json.RawMessage(`{"ok":false}`)}); err != nil {
			t.Fatal(err)
		}

		_, rulesA, _ := wf.ParseModelMapSpec("@research=sonnet,@design=opus")
		_, rulesB, _ := wf.ParseModelMapSpec("@design=opus,@research=sonnet")
		beA := wf.NewEngine(lh.j, lh.reg, wf.EngineOptions{Defs: []*wf.Def{ld}, Clock: func() time.Time { return lh.now }, BoundaryLabelRules: rulesA}).(*wf.Engine)
		beB := wf.NewEngine(lh.j, lh.reg, wf.EngineOptions{Defs: []*wf.Def{ld}, Clock: func() time.Time { return lh.now }, BoundaryLabelRules: rulesB}).(*wf.Engine)

		repA, err := beA.Rewind(lrun, "died")
		if err != nil {
			t.Fatalf("Rewind A: %v", err)
		}
		repB, err := beB.Rewind(lrun, "died")
		if err != nil {
			t.Fatalf("Rewind B: %v", err)
		}
		if repA.Run == repB.Run {
			t.Fatalf("swapped label rule order collided on rewind run ID %q", repA.Run)
		}
	})
}

func TestLabelRoutingValidationAndRefusals(t *testing.T) {
	for _, k := range []string{"CLAUDE_CODE_SESSION_ID", "CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CODEX_THREAD_ID", "CODEX_SESSION_ID", "HERMES_SESSION_ID"} {
		t.Setenv(k, "")
	}
	labeledDef := buildMultiLabelDef("lr-val")
	unlabeledDef := tierDef("lr-unlabeled", wf.ModelTier(wf.TierStrong))

	t.Run("unknown_label_at_run_resume_rewind_and_fanout", func(t *testing.T) {
		state := filepath.Join(t.TempDir(), "state")
		ws := t.TempDir()

		// 1. Definition with labels lists valid @ labels.
		code, _, er := singleCLI(labeledDef, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-bad",
			"--harness", "claude", "--model-map", "@typo=opus")
		if code != 2 || !strings.Contains(er, `unknown label "@typo"`) || !strings.Contains(er, "@design, @research, @roast") {
			t.Fatalf("run unknown label = (%d, %q)", code, er)
		}

		// 2. Definition with zero agent labels says so explicitly.
		code, _, er = singleCLI(unlabeledDef, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-nolbl",
			"--harness", "claude", "--model-map", "@anything=opus")
		if code != 2 || !strings.Contains(er, "declares no agent labels") {
			t.Fatalf("run unlabeled def = (%d, %q)", code, er)
		}

		// 3. Start a valid run, stop it, and check resume / dev rewind / dev fanout.
		if code, _, er := singleCLI(labeledDef, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-ok",
			"--harness", "claude"); code != 0 {
			t.Fatalf("run ok = (%d, %s)", code, er)
		}
		mustSingle(t, labeledDef, "wf", "stop", "--state-dir", state, "--reason", "check")

		if code, _, er := singleCLI(labeledDef, "wf", "resume", "--state-dir", state, "--operator", "op", "--reason", "r",
			"--model-map", "@typo=opus"); code != 2 || !strings.Contains(er, `unknown label "@typo"`) {
			t.Fatalf("resume unknown label = (%d, %q)", code, er)
		}
		multiCfg := wf.MainConfig{Defs: []wf.Registration{{Def: labeledDef}}}
		if code, _, er := cliCall(multiCfg, "dev", "rewind", "r-ok", "--to", "died", "--state-dir", state,
			"--model-map", "@typo=opus"); code != 2 || !strings.Contains(er, `unknown label "@typo"`) {
			t.Fatalf("rewind unknown label = (%d, %q)", code, er)
		}
		if code, _, er := cliCall(multiCfg, "dev", "fanout", "r-ok", "--state-dir", state,
			"--out", t.TempDir(), "--coordinator-cmd", `["true"]`, "--model-map", "@typo=opus"); code != 2 || !strings.Contains(er, `unknown label "@typo"`) {
			t.Fatalf("fanout unknown label = (%d, %q)", code, er)
		}
	})

	t.Run("invalid_effort_and_unknown_harness", func(t *testing.T) {
		state, ws := filepath.Join(t.TempDir(), "state"), t.TempDir()
		if code, _, er := singleCLI(labeledDef, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-eff", "--harness", "claude",
			"--model-map", "@design.effort=turbo"); code != 2 || !strings.Contains(er, "effort \"turbo\" is not one of") || !strings.Contains(er, "harness default") {
			t.Fatalf("bad effort = (%d, %q)", code, er)
		}
		if code, _, er := singleCLI(labeledDef, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-h", "--harness", "claude",
			"--model-map", "@design.harness=bogus"); code != 2 || !strings.Contains(er, `unknown harness "bogus"`) {
			t.Fatalf("bad harness = (%d, %q)", code, er)
		}
	})

	t.Run("non_headless_pi_target_harness_checks", func(t *testing.T) {
		state, ws := filepath.Join(t.TempDir(), "state"), t.TempDir()

		// Headless claude refuses @design.harness=pi.
		_, rules, _ := wf.ParseModelMapSpec("@design.harness=pi")
		eHL := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
			Defs:       []*wf.Def{labeledDef},
			StateRoot:  state,
			Workspace:  ws,
			Headless:   &wf.HeadlessConfig{All: "claude"},
			LabelRules: rules,
		})
		if _, err := eHL.Run(labeledDef, nil, nil); err == nil || !strings.Contains(err.Error(), "bad --model-map") || !strings.Contains(err.Error(), "harness pi has no headless launch") {
			t.Fatalf("headless claude -> pi = %v, want headless refusal", err)
		}

		// Interactive claude coordinator refuses @design.harness=pi.
		if code, _, er := singleCLI(labeledDef, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-cl-pi",
			"--harness", "claude", "--model-map", "@design.harness=pi"); code != 2 || !strings.Contains(er, "harness pi has no headless launch for claude coordinator") {
			t.Fatalf("interactive claude -> pi = (%d, %q)", code, er)
		}

		// Interactive pi coordinator accepts @design.harness=pi (native self-harness dispatch).
		if code, _, er := singleCLI(labeledDef, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-pi-pi",
			"--harness", "pi", "--model-map", "@design.harness=pi"); code != 0 {
			t.Fatalf("interactive pi -> pi failed (%d): %s", code, er)
		}
	})

	t.Run("agy_interactive_vs_headless_model_validation", func(t *testing.T) {
		state, ws := filepath.Join(t.TempDir(), "state"), t.TempDir()

		// Interactive agy accepts both tier alias "flash" and display name "Gemini Neon (High)", and refuses headless slug.
		if code, _, er := singleCLI(labeledDef, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-agy-1",
			"--harness", "agy", "--model-map", "@research=flash,@roast=Gemini Neon (High)"); code != 0 {
			t.Fatalf("interactive agy valid models failed (%d): %s", code, er)
		}
		if code, _, er := singleCLI(labeledDef, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-agy-bad",
			"--harness", "agy", "--model-map", "@research=gemini-3.8-flash-high"); code != 2 || !strings.Contains(er, "inherit, flash_lite, flash, pro") {
			t.Fatalf("interactive agy headless slug = (%d, %q)", code, er)
		}

		// Headless agy refuses interactive tier alias "flash" and display name "Gemini Neon (High)", and accepts canonical slug.
		for _, bad := range []string{"@research=flash", "@research=Gemini Neon (High)"} {
			_, rules, err := wf.ParseModelMapSpec(bad)
			if err != nil {
				t.Fatal(err)
			}
			e := wf.NewEngine(wf.FileJournal(t.TempDir()), wf.NewAdapters(), wf.EngineOptions{
				Defs:       []*wf.Def{labeledDef},
				Headless:   &wf.HeadlessConfig{All: "agy"},
				LabelRules: rules,
				HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
					return wf.HarnessCheckedData{Available: true}
				},
			})
			if _, err := e.Run(labeledDef, nil, nil); err == nil || !strings.Contains(err.Error(), "bad --model-map") {
				t.Fatalf("headless agy unexpectedly accepted %q: %v", bad, err)
			}
		}

		_, okRules, _ := wf.ParseModelMapSpec("@research=gemini-3.8-flash-high")
		eOK := wf.NewEngine(wf.FileJournal(t.TempDir()), wf.NewAdapters(), wf.EngineOptions{
			Defs:       []*wf.Def{labeledDef},
			Headless:   &wf.HeadlessConfig{All: "agy"},
			LabelRules: okRules,
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
		})
		if _, err := eOK.Run(labeledDef, nil, nil); err != nil {
			t.Fatalf("headless agy canonical slug failed: %v", err)
		}
	})

	t.Run("direct_go_model_map_rejects_at_keys", func(t *testing.T) {
		e := wf.NewEngine(wf.FileJournal(t.TempDir()), wf.NewAdapters(), wf.EngineOptions{
			Defs:     []*wf.Def{labeledDef},
			Harness:  "claude",
			ModelMap: map[string]string{"@design": "opus"},
		})
		if _, err := e.Run(labeledDef, nil, nil); err == nil || !strings.Contains(err.Error(), "use LabelRules / ParseModelMapSpec") {
			t.Fatalf("direct ModelMap[@design] = %v, want bad --model-map error", err)
		}
	})
}

func TestLabelRoutingCrossHarnessDispatchAndTemplates(t *testing.T) {
	assets := t.TempDir()
	const tmpl = `UNIT={{ITEM}}
CLASS={{MODEL_CLASS}}
{{#match @model}}
{{#when claude}}
FAMILY=CLAUDE
{{#when gpt}}
FAMILY=GPT
{{#when gemini}}
FAMILY=GEMINI
{{#otherwise}}
FAMILY=OTHER
{{/match}}
{{#match @class}}
{{#when light}}
TCLASS=LIGHT
{{#when standard}}
TCLASS=STANDARD
{{#when strong}}
TCLASS=STRONG
{{#when top}}
TCLASS=TOP
{{#otherwise}}
TCLASS=OTHER
{{/match}}
`
	if err := os.WriteFile(filepath.Join(assets, "work.tmpl.md"), []byte(tmpl), 0o600); err != nil {
		t.Fatal(err)
	}

	buildTwoStep := func(name string) *wf.Def {
		d := wf.New(name)
		d.Assets(assets)
		s1 := wf.NewAgent[lrtStepA, lrtOut](d).Labels("design")
		s2 := wf.NewAgent[lrtStepB, lrtOut](d).Labels("code")
		done := wf.NewTerminal[lrtDone](d, wf.Success)
		stop := wf.NewTerminal[lrtStopped](d, wf.Stopped)
		d.OnFailure(wf.Blocked, stop)
		d.OnFailure(wf.Unavailable, stop)

		s1.Spec(
			wf.PromptTemplate("{assets}/work.tmpl.md", wf.ModelClass(), wf.Label("ITEM", wf.Bound("ITEM", "design-step"))),
			wf.Retry[lrtStepA](wf.Const(1), s1.To(stop, "stop")),
		)
		s1.Dispatch(wf.ModelTier(wf.TierStrong))
		s1.Then(s1.To(s2, "to-code"))

		s2.Spec(
			wf.PromptTemplate("{assets}/work.tmpl.md", wf.ModelClass(), wf.Label("ITEM", wf.Bound("ITEM", "code-step"))),
			wf.Retry[lrtStepB](wf.Const(1), s2.To(stop, "stop")),
		)
		s2.Dispatch(wf.ModelTier(wf.TierStrong))
		s2.Then(s2.To(done, "done"))
		return d
	}

	t.Run("interactive_claude_coordinator_preflights_and_spawns_codex_child", func(t *testing.T) {
		def := buildTwoStep("lr-interactive-xh")
		mm, rules, err := wf.ParseModelMapSpec("@design=opus,@code.harness=codex,@code=gpt-6.2-sol")
		if err != nil {
			t.Fatal(err)
		}
		var checkedHarnesses []string
		state, ws := t.TempDir(), t.TempDir()
		j := wf.FileJournal(state)
		e := wf.NewEngine(j, wf.NewAdapters(), wf.EngineOptions{
			Defs:       []*wf.Def{def},
			StateRoot:  state,
			Workspace:  ws,
			Binary:     "workflow",
			Harness:    "claude",
			ModelMap:   mm,
			LabelRules: rules,
			HeadlessCheck: func(target, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				checkedHarnesses = append(checkedHarnesses, target)
				return wf.HarnessCheckedData{Harness: target, Available: true}
			},
		}).(*wf.Engine)

		run, err := e.Run(def, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		st, err := e.Status(run)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := st.Models.Children["codex"]; !ok {
			t.Fatalf("Status.Models.Children = %+v, want codex child table populated", st.Models.Children)
		}

		// Step 1 (@design) binds the segment (triggering checkChildHarnesses for codex!) and hands out native claude.
		ins1, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
		if err != nil || len(agentsOf(ins1)) != 1 {
			t.Fatalf("step 1 HandOutAs = %+v, %v", ins1, err)
		}
		if !slices.Contains(checkedHarnesses, "codex") {
			t.Fatalf("checkedHarnesses = %v, want codex preflighted on segment bind", checkedHarnesses)
		}
		u1 := agentsOf(ins1)[0]
		recs1, err := wf.ReadJournal(state, run)
		if err != nil {
			t.Fatal(err)
		}
		if gotH := lastHandOutHarness(t, recs1); gotH != "" || u1.Dispatch.Model != "opus" || u1.Spawn != "" {
			t.Fatalf("step 1 = harness=%q model=%q spawn=%q", gotH, u1.Dispatch.Model, u1.Spawn)
		}
		pf1, err := e.PromptFetchAs(run, u1.Name, claimToken(t, u1), segChild("claude", "cl-1", "kid-1"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(pf1.Prompt, "CLASS=`frontier`") || !strings.Contains(pf1.Prompt, "FAMILY=CLAUDE") {
			t.Fatalf("step 1 prompt missing claude/frontier classification:\n%s", pf1.Prompt)
		}
		if _, err := e.Done(run, u1.Name, wf.Submission{Output: json.RawMessage(`{"ok":true}`)}); err != nil {
			t.Fatal(err)
		}

		// Step 2 (@code) routes cross-harness via workflow spawn --claim ... onto codex with gpt-6.2-sol.
		ins2, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: "claude", Session: "cl-1"})
		if err != nil || len(agentsOf(ins2)) != 1 {
			t.Fatalf("step 2 HandOutAs = %+v, %v", ins2, err)
		}
		u2 := agentsOf(ins2)[0]
		recs2, err := wf.ReadJournal(state, run)
		if err != nil {
			t.Fatal(err)
		}
		if gotH := lastHandOutHarness(t, recs2); gotH != "codex" || u2.Dispatch.Model != "gpt-6.2-sol" || !strings.Contains(u2.Spawn, "workflow spawn ") || !strings.Contains(u2.Spawn, " --claim ") {
			t.Fatalf("step 2 = harness=%q model=%q spawn=%q, want codex spawn --claim", gotH, u2.Dispatch.Model, u2.Spawn)
		}
		pf2, err := e.PromptFetchAs(run, u2.Name, claimToken(t, u2), segChild("codex", "cl-1", "kid-2"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(pf2.Prompt, "CLASS=`frontier`") || !strings.Contains(pf2.Prompt, "FAMILY=GPT") || !strings.Contains(pf2.Prompt, "TCLASS=STRONG") {
			t.Fatalf("step 2 prompt missing GPT Strong classification:\n%s", pf2.Prompt)
		}
	})

	t.Run("headless_cross_harness_dispatch_launches_claude_then_codex", func(t *testing.T) {
		def := buildTwoStep("lr-headless-xh")
		mm, rules, err := wf.ParseModelMapSpec("@design=opus,@code.harness=codex,@code=gpt-6.2-sol")
		if err != nil {
			t.Fatal(err)
		}
		state, ws, bin := t.TempDir(), t.TempDir(), makeStubBins(t)
		proc := newFFProc()
		proc.onStart = func(idx int, _ int, argv []string, out string) {
			if idx == 1 {
				sid := argAfter(argv, "--session-id")
				_ = os.WriteFile(out, []byte(claudeAgentTurnStream(sid, "claude-opus-4-6", 200, 0, 0, 20)), 0o600)
			} else {
				_ = os.WriteFile(out, []byte(codexTurnStream("thread-code-1", 200, 0, 20)), 0o600)
			}
		}

		e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
			Defs:            []*wf.Def{def},
			RunID:           "r-hl-xh",
			StateRoot:       state,
			Workspace:       ws,
			Headless:        &wf.HeadlessConfig{All: "claude"},
			ModelMap:        mm,
			LabelRules:      rules,
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
				return wf.HarnessCheckedData{Available: true}
			},
			RunDir: func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
		}).(*wf.Engine)

		run, err := e.Run(def, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		drv := &wf.RunDriver{
			Run:         run,
			Coordinator: wf.Coordinator{Harness: "claude", Session: "hl-1"},
			Environ:     []string{"PATH=" + bin, "CODEX_HOME=" + t.TempDir()},
			SingleShot:  true,
			Out:         &bytes.Buffer{},
		}

		// Launch 1: @design on claude with --model opus.
		if st, err := drv.Step(e); err != nil || st != wf.DriveGoing {
			t.Fatalf("step 1 Drive = %v, %v", st, err)
		}
		if filepath.Base(proc.argvs[0][0]) != "claude" || argAfter(proc.argvs[0], "--model") != "opus" {
			t.Fatalf("step 1 argv = %q, want claude --model opus", proc.argvs[0])
		}
		if !strings.Contains(proc.stdins[0], "CLASS=`frontier`") || !strings.Contains(proc.stdins[0], "FAMILY=CLAUDE") {
			t.Fatalf("step 1 stdin:\n%s", proc.stdins[0])
		}
		if _, err := e.Done(run, "lrtStepA#1", wf.Submission{Output: json.RawMessage(`{"ok":true}`)}); err != nil {
			t.Fatal(err)
		}

		// Launch 2: @code on codex with -m gpt-6.2-sol.
		if st, err := drv.Step(e); err != nil || st != wf.DriveGoing {
			t.Fatalf("step 2 Drive = %v, %v", st, err)
		}
		if filepath.Base(proc.argvs[1][0]) != "codex" || argAfter(proc.argvs[1], "-m") != "gpt-6.2-sol" {
			t.Fatalf("step 2 argv = %q, want codex -m gpt-6.2-sol", proc.argvs[1])
		}
		if !strings.Contains(proc.stdins[1], "CLASS=`frontier`") || !strings.Contains(proc.stdins[1], "FAMILY=GPT") || !strings.Contains(proc.stdins[1], "TCLASS=STRONG") {
			t.Fatalf("step 2 stdin:\n%s", proc.stdins[1])
		}
	})

	t.Run("wftest_with_model_map_spec_and_label_rules_agy_display_models", func(t *testing.T) {
		def := buildTwoStep("lr-wftest-agy")
		tr := wftest.New(def,
			wftest.WithTB(t),
			wftest.WithHarness("agy"),
			wftest.WithModelMapSpec("@design=Gemini Neon (High),@code=Gemini Hydrogen (Low)"),
		).Run(
			wftest.SubmitAt("lrtStepA", lrtOut{OK: true}),
			wftest.SubmitAt("lrtStepB", lrtOut{OK: true}),
		)

		var issued []wf.InstructionIssuedData
		for _, r := range tr.Journal() {
			if r.Kind == wf.JournalInstructionIssued {
				var d wf.InstructionIssuedData
				if err := json.Unmarshal(r.Data, &d); err != nil {
					t.Fatal(err)
				}
				issued = append(issued, d)
			}
		}
		if len(issued) != 2 {
			t.Fatalf("issued = %d, want 2", len(issued))
		}
		if issued[0].Dispatch.Model != "Gemini Neon (High)" || issued[0].ModelClass != hn.ModelClassFrontier ||
			!strings.Contains(issued[0].Prompt, "FAMILY=GEMINI") || !strings.Contains(issued[0].Prompt, "TCLASS=TOP") {
			t.Fatalf("step 1 issued = model=%q class=%q prompt:\n%s", issued[0].Dispatch.Model, issued[0].ModelClass, issued[0].Prompt)
		}
		if issued[1].Dispatch.Model != "Gemini Hydrogen (Low)" || issued[1].ModelClass != hn.ModelClassCompact ||
			!strings.Contains(issued[1].Prompt, "FAMILY=GEMINI") || !strings.Contains(issued[1].Prompt, "TCLASS=LIGHT") {
			t.Fatalf("step 2 issued = model=%q class=%q prompt:\n%s", issued[1].Dispatch.Model, issued[1].ModelClass, issued[1].Prompt)
		}

		// Also verify wftest.WithLabelRules directly.
		tr2 := wftest.New(def,
			wftest.WithTB(t),
			wftest.WithHarness("claude"),
			wftest.WithLabelRules(wf.LabelRule{Label: "design", Attr: wf.LabelRuleModel, Value: "haiku"}),
		).Run(
			wftest.SubmitAt("lrtStepA", lrtOut{OK: true}),
			wftest.SubmitAt("lrtStepB", lrtOut{OK: true}),
		)
		if tr2.Terminal() != "lrtDone" {
			t.Fatalf("WithLabelRules terminal = %q, want lrtDone", tr2.Terminal())
		}
	})
}

func TestEarlyModelDiscoveryRefusalAndHint(t *testing.T) {
	for _, k := range []string{"CLAUDE_CODE_SESSION_ID", "CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CODEX_THREAD_ID", "CODEX_SESSION_ID", "HERMES_SESSION_ID"} {
		t.Setenv(k, "")
	}
	hn.ResetModelDiscoveryCache()
	t.Cleanup(hn.ResetModelDiscoveryCache)

	def := buildMultiLabelDef("lr-discover")

	t.Run("agy_live_models_list_validates_interactive_and_headless_at_run", func(t *testing.T) {
		fakeBin := t.TempDir()
		fakeAgy := filepath.Join(fakeBin, "agy")
		const agyScript = "#!/bin/sh\n" +
			"if [ \"$1\" = \"models\" ]; then\n" +
			"  printf 'Fetching available models...\\n'\n" +
			"  printf 'gemini-4-neon-high\\tGemini Neon (High)\\n'\n" +
			"  printf 'gemini-4-carbon-high\\tGemini Carbon (High)\\n'\n" +
			"  exit 0\n" +
			"fi\n" +
			"exit 1\n"
		if err := os.WriteFile(fakeAgy, []byte(agyScript), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", fakeBin+string(os.PathListSeparator)+os.Getenv("PATH"))
		hn.ResetModelDiscoveryCache()

		state, ws := filepath.Join(t.TempDir(), "state"), t.TempDir()

		// Supported interactive display name from `agy models` col 2 succeeds.
		if code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-agy-ok",
			"--harness", "agy", "--model-map", "@roast=Gemini Neon (High)"); code != 0 {
			t.Fatalf("supported agy display model failed (%d): %s", code, er)
		}

		// Structurally valid display name NOT in `agy models` col 2 fails fast at `run` (exit 2) with DiscoveryHint!
		code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-agy-missing",
			"--harness", "agy", "--model-map", "@roast=Gemini Nonexistent (High)")
		if code != 2 {
			t.Fatalf("unsupported agy display model exit = %d, want 2; stderr:\n%s", code, er)
		}
		for _, want := range []string{
			"refused:",
			`model "Gemini Nonexistent (High)" is not in agy's supported models`,
			`"Gemini Neon (High)"`,
			"fix: run agy models",
		} {
			if !strings.Contains(er, want) {
				t.Errorf("agy refusal stderr missing %q:\n%s", want, er)
			}
		}

		// Headless agy checks col 1 slugs (+ derived unsuffixed base slugs + inherit) from `agy models`.
		_, okRules, _ := wf.ParseModelMapSpec("@roast=gemini-4-neon-high")
		eOK := wf.NewEngine(wf.FileJournal(t.TempDir()), wf.NewAdapters(), wf.EngineOptions{
			Defs:       []*wf.Def{def},
			Headless:   &wf.HeadlessConfig{All: "agy", Bins: map[string]string{"agy": fakeAgy}},
			LabelRules: okRules,
		})
		if _, err := eOK.Run(def, nil, nil); err != nil {
			t.Fatalf("supported headless agy slug failed: %v", err)
		}

		// Unsuffixed base slug derived from `agy models` passes live discovery and accepts .effort.
		_, baseRules, _ := wf.ParseModelMapSpec("@roast=gemini-4-carbon,@roast.effort=low")
		eBase := wf.NewEngine(wf.FileJournal(t.TempDir()), wf.NewAdapters(), wf.EngineOptions{
			Defs:       []*wf.Def{def},
			Headless:   &wf.HeadlessConfig{All: "agy", Bins: map[string]string{"agy": fakeAgy}},
			LabelRules: baseRules,
		})
		if _, err := eBase.Run(def, nil, nil); err != nil {
			t.Fatalf("unsuffixed base agy slug + effort failed: %v", err)
		}

		// Explicit conflicting model+effort pairs are refused at run preflight across label, all, and tier maps.
		for _, tc := range []struct {
			name string
			args []string
		}{
			{"headless all conflict", []string{"--headless", "agy", "--model-map", "all=gemini-4-carbon-high,all.effort=low"}},
			{"headless tier + all.effort conflict", []string{"--headless", "agy", "--model-map", "strong=gemini-4-carbon-high,all.effort=low"}},
			{"headless label conflict", []string{"--headless", "agy", "--model-map", "@roast=gemini-4-carbon-high,@roast.effort=low"}},
			{"cross-harness label conflict", []string{"--harness", "claude", "--model-map", "@roast.harness=agy,@roast=gemini-4-carbon-high,@roast.effort=low"}},
			{"multi-label state conflict", []string{"--harness", "claude", "--model-map", "@roast.harness=agy,@roast=gemini-4-carbon-high,@design.effort=low"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				runArgs := append([]string{"run", "--state-dir", filepath.Join(t.TempDir(), "s"), "--workspace", ws, "--run-id", "r-conf"}, tc.args...)
				code, _, er := singleCLI(def, runArgs...)
				if code != 2 || !strings.Contains(er, "refused:") || !strings.Contains(er, "conflicts with effort") || !strings.Contains(er, "fix:") {
					t.Fatalf("run(%v) = (%d, %q), want exit 2 model-effort conflict refusal", tc.args, code, er)
				}
			})
		}

		// Matching effort, harness default override, and unsuffixed base slug pass run preflight.
		for _, tc := range []struct {
			name string
			args []string
		}{
			{"matching effort overrides all.effort", []string{"--headless", "agy", "--model-map", "strong=gemini-4-carbon-high,strong.effort=high,all.effort=low"}},
			{"harness default clears all.effort", []string{"--headless", "agy", "--model-map", "strong=gemini-4-carbon-high,strong.effort=harness default,all.effort=low"}},
			{"cross-harness matching label effort", []string{"--harness", "claude", "--model-map", "@roast.harness=agy,@roast=gemini-4-carbon-high,@roast.effort=high"}},
			{"unsuffixed base slug with low effort", []string{"--headless", "agy", "--model-map", "@roast=gemini-4-carbon,@roast.effort=low"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				runArgs := append([]string{"run", "--state-dir", filepath.Join(t.TempDir(), "s"), "--workspace", ws, "--run-id", "r-ok"}, tc.args...)
				if code, _, er := singleCLI(def, runArgs...); code != 0 {
					t.Fatalf("run(%v) failed (%d): %s", tc.args, code, er)
				}
			})
		}

		_, badRules, _ := wf.ParseModelMapSpec("@roast=gemini-4-bogus-slug")
		eBad := wf.NewEngine(wf.FileJournal(t.TempDir()), wf.NewAdapters(), wf.EngineOptions{
			Defs:       []*wf.Def{def},
			Headless:   &wf.HeadlessConfig{All: "agy", Bins: map[string]string{"agy": fakeAgy}},
			LabelRules: badRules,
		})
		if _, err := eBad.Run(def, nil, nil); err == nil || !strings.Contains(err.Error(), "not in agy's supported models") || !strings.Contains(err.Error(), "fix: run agy models") {
			t.Fatalf("unsupported headless agy slug = %v, want discovery refusal with fix hint", err)
		}
	})

	t.Run("codex_public_catalog_validates_early_at_run_resume_rewind_and_fanout", func(t *testing.T) {
		codexHome := t.TempDir()
		const cacheJSON = `{"models":[{"slug":"gpt-5.9-bogus"}]}`
		if err := os.WriteFile(filepath.Join(codexHome, "models_cache.json"), []byte(cacheJSON), 0o600); err != nil {
			t.Fatal(err)
		}
		useCodexCatalog(t, `{"models":[{"slug":"gpt-5.3-codex","visibility":"hide"},{"slug":"gpt-5.4-mini","visibility":"list"}]}`)
		t.Setenv("CODEX_HOME", codexHome)

		state, ws := filepath.Join(t.TempDir(), "state"), t.TempDir()

		// Exact legacy slug from the public catalog succeeds.
		if code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-cx-ok",
			"--harness", "codex", "--model-map", "strong=gpt-5.3-codex"); code != 0 {
			t.Fatalf("supported codex slug failed (%d): %s", code, er)
		}

		// Unsupported slug fails immediately at `run` with exit 2, preview, and catalog fix hint.
		code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-cx-bad",
			"--harness", "codex", "--model-map", "strong=gpt-5.9-bogus")
		if code != 2 {
			t.Fatalf("unsupported codex slug exit = %d, want 2; stderr:\n%s", code, er)
		}
		for _, want := range []string{
			"refused:",
			`model "gpt-5.9-bogus" is not in codex's supported models (gpt-5.3-codex, gpt-5.4-mini)`,
			"fix: run codex debug models",
		} {
			if !strings.Contains(er, want) {
				t.Errorf("codex run refusal stderr missing %q:\n%s", want, er)
			}
		}

		// Start and stop a claude run, then verify resume, dev rewind, and dev fanout fail fast on explicit codex bad models!
		bState, bWs := filepath.Join(t.TempDir(), "bstate"), t.TempDir()
		if code, _, er := singleCLI(def, "run", "--state-dir", bState, "--workspace", bWs, "--run-id", "r-bnd",
			"--harness", "claude"); code != 0 {
			t.Fatalf("boundary setup run failed (%d): %s", code, er)
		}
		mustSingle(t, def, "wf", "stop", "--state-dir", bState, "--reason", "test-boundary")

		for _, badSpec := range []string{"codex.strong=gpt-5.9-bogus", "@research.harness=codex,@research=gpt-5.9-bogus"} {
			code, _, er := singleCLI(def, "wf", "resume", "--state-dir", bState, "--operator", "op", "--reason", "r",
				"--model-map", badSpec)
			if code != 2 || !strings.Contains(er, "refused:") || !strings.Contains(er, "gpt-5.9-bogus") || !strings.Contains(er, "fix: run codex debug models") {
				t.Fatalf("resume(%s) = (%d, %q), want exit 2 discovery refusal", badSpec, code, er)
			}

			multiCfg := wf.MainConfig{Defs: []wf.Registration{{Def: def}}}
			code, _, er = cliCall(multiCfg, "dev", "rewind", "r-bnd", "--to", "died", "--state-dir", bState,
				"--model-map", badSpec)
			if code != 2 || !strings.Contains(er, "refused:") || !strings.Contains(er, "gpt-5.9-bogus") || !strings.Contains(er, "fix: run codex debug models") {
				t.Fatalf("rewind(%s) = (%d, %q), want exit 2 discovery refusal", badSpec, code, er)
			}

			code, _, er = cliCall(multiCfg, "dev", "fanout", "r-bnd", "--state-dir", bState,
				"--out", t.TempDir(), "--coordinator-cmd", `["true"]`, "--model-map", badSpec)
			if code != 2 || !strings.Contains(er, "refused:") || !strings.Contains(er, "gpt-5.9-bogus") || !strings.Contains(er, "fix: run codex debug models") {
				t.Fatalf("fanout(%s) = (%d, %q), want exit 2 discovery refusal", badSpec, code, er)
			}
		}
	})
}

type (
	lrtComboDesign      struct{}
	lrtComboDesignRoast struct{}
	lrtComboCode        struct{}
	lrtComboCodeRoast   struct{}
	lrtComboScout       struct{}
	lrtComboJudge       struct{}
	lrtComboCritique    struct{}
)

func buildTagComboDef(name string) *wf.Def {
	makeRoastSub := func(subName, modeTag string) *wf.Def {
		sub := wf.New(subName).Labels("roast", modeTag)
		scout := wf.NewAgent[lrtComboScout, lrtOut](sub).Labels("scout")
		judge := wf.NewAgent[lrtComboJudge, lrtOut](sub).Labels("judge")
		ok := wf.NewTerminal[lrtDone](sub, wf.Success)
		stop := wf.NewTerminal[lrtStopped](sub, wf.Stopped)
		sub.OnFailure(wf.Blocked, stop)
		sub.OnFailure(wf.Unavailable, stop)

		scout.Spec(wf.PromptText("scout"), wf.Retry[lrtComboScout](wf.Const(1), scout.To(stop, "stop")))
		scout.Dispatch(wf.ModelTier(wf.TierTop))
		scout.Then(scout.To(judge, "to-judge"))

		judge.Spec(wf.PromptText("judge"), wf.Retry[lrtComboJudge](wf.Const(1), judge.To(stop, "stop")))
		judge.Dispatch(wf.ModelTier(wf.TierStrong))
		judge.Then(judge.To(ok, "ok"))

		wf.Yield(ok, func(wf.Ctx) lrtOut { return lrtOut{OK: true} })
		wf.Yield(stop, func(wf.Ctx) lrtOut { return lrtOut{} })
		return sub
	}

	d := wf.New(name)
	design := wf.NewAgent[lrtComboDesign, lrtOut](d).Labels("design")
	designRoast := wf.NewSub[lrtComboDesignRoast](d, wf.Typed[string, lrtOut](makeRoastSub("design-roast-sub", "design")), func(wf.Ctx) string { return "in" })
	code := wf.NewAgent[lrtComboCode, lrtOut](d).Labels("code")
	codeRoast := wf.NewSub[lrtComboCodeRoast](d, wf.Typed[string, lrtOut](makeRoastSub("code-roast-sub", "code")), func(wf.Ctx) string { return "in" })
	critique := wf.NewAgent[lrtComboCritique, lrtOut](d).Labels("critique")

	done := wf.NewTerminal[lrtDone](d, wf.Success)
	stop := wf.NewTerminal[lrtStopped](d, wf.Stopped)
	d.OnFailure(wf.Blocked, stop)
	d.OnFailure(wf.Unavailable, stop)

	design.Spec(wf.PromptText("design"), wf.Retry[lrtComboDesign](wf.Const(1), design.To(stop, "stop")))
	design.Dispatch(wf.ModelTier(wf.TierTop))
	design.Then(design.To(designRoast, "to-design-roast"))

	designRoast.Exits(
		wf.OnExit[lrtDone](designRoast.To(code, "to-code")),
		wf.OnExit[lrtStopped](designRoast.To(stop, "stop")),
	)

	code.Spec(wf.PromptText("code"), wf.Retry[lrtComboCode](wf.Const(1), code.To(stop, "stop")))
	code.Dispatch(wf.ModelTier(wf.TierStrong))
	code.Then(code.To(codeRoast, "to-code-roast"))

	codeRoast.Exits(
		wf.OnExit[lrtDone](codeRoast.To(critique, "to-critique")),
		wf.OnExit[lrtStopped](codeRoast.To(stop, "stop")),
	)

	critique.Spec(wf.PromptText("critique"), wf.Retry[lrtComboCritique](wf.Const(1), critique.To(stop, "stop")))
	critique.Dispatch(wf.ModelTier(wf.TierTop))
	critique.Then(critique.To(done, "done"))

	return d
}

type observedStepDispatch struct {
	state   string
	harness string
	model   string
	effort  string
}

func driveTagComboRun(t *testing.T, def *wf.Def, coord string, specs ...string) []observedStepDispatch {
	t.Helper()
	mm, rules, err := wf.ParseModelMapSpec(specs...)
	if err != nil {
		t.Fatalf("ParseModelMapSpec(%v): %v", specs, err)
	}
	h := newHarnessOpts(t, def, nil, wf.EngineOptions{
		Harness:    coord,
		ModelMap:   mm,
		LabelRules: rules,
		HeadlessCheck: func(_, _ string, _ *wf.HeadlessConfig, _ string) wf.HarnessCheckedData {
			return wf.HarnessCheckedData{Available: true}
		},
	})
	run := h.run(def, nil)
	e := h.e.(*wf.Engine)
	var out []observedStepDispatch
	for step := 0; step < 16; step++ {
		ins, err := e.HandOutAs(run, 1, wf.Coordinator{Harness: coord, Session: "coord-1"})
		if err != nil || len(ins) != 1 {
			t.Fatalf("step %d HandOutAs = %+v, %v", step, ins, err)
		}
		if ins[0].Kind == wf.InstructionEnded {
			return out
		}
		u := ins[0]
		childH := lastHandOutHarness(t, h.records(run))
		effH := childH
		if effH == "" {
			effH = coord
		}
		out = append(out, observedStepDispatch{
			state:   u.State,
			harness: effH,
			model:   u.Dispatch.Model,
			effort:  u.Dispatch.Effort,
		})
		if _, err := e.PromptFetchAs(run, u.Name, claimToken(t, u), segChild(effH, "coord-1", u.Name)); err != nil {
			t.Fatalf("step %d PromptFetchAs(%s): %v", step, u.State, err)
		}
		if _, err := e.Done(run, u.Name, wf.Submission{Output: json.RawMessage(`{"ok":true}`)}); err != nil {
			t.Fatalf("step %d Done(%s): %v", step, u.State, err)
		}
	}
	t.Fatal("tag combo run did not terminate within 16 steps")
	return nil
}

func TestTagCombinationMatchingSpecificityAndBarrier(t *testing.T) {
	def := buildTagComboDef("lr-tag-combo")

	t.Run("specificity_beats_list_order_and_3tag_model_refines_2tag_harness", func(t *testing.T) {
		// Deliberately place 1-tag rules BEFORE 2-tag rules and 2-tag rules BEFORE 3-tag rules.
		// Also test order-insensitive tag spelling (@roast+design+scout vs @design+roast).
		got := driveTagComboRun(t, def, "agy",
			"@design.harness=agy,@design=Gemini Neon (High),@design.effort=medium",
			"@code.harness=agy,@code=Gemini Carbon (High)",
			"@roast+design.harness=claude,@design+roast=opus,@roast+design.effort=high",
			"@roast+code.harness=codex",
			"@scout+roast+design=sonnet,@roast+design+scout.effort=low",
			"@critique.harness=codex",
		)
		want := []observedStepDispatch{
			// 1. pure design ({design}): 1-tag @design rules apply.
			{state: "lrtComboDesign", harness: "agy", model: "Gemini Neon (Medium)", effort: "medium"},
			// 2. design-roast scout ({design, roast, scout}): 2-tag harness=claude, 3-tag model=sonnet & effort=low!
			{state: "design-roast-sub/lrtComboScout", harness: "claude", model: "sonnet", effort: "low"},
			// 3. design-roast judge ({design, judge, roast}): 2-tag harness=claude, 2-tag model=opus & effort=high!
			{state: "design-roast-sub/lrtComboJudge", harness: "claude", model: "opus", effort: "high"},
			// 4. pure code ({code}): 1-tag @code rules apply.
			{state: "lrtComboCode", harness: "agy", model: "Gemini Carbon (High)", effort: "high"},
			// 5. code-roast scout ({code, roast, scout}): 2-tag @code+roast.harness=codex beats 1-tag @code.harness=agy,
			//    and barrier blocks 1-tag @code=Gemini Carbon (High) from leaking onto codex!
			{state: "code-roast-sub/lrtComboScout", harness: "codex", model: "gpt-6.2-astra", effort: "high"},
			// 6. code-roast judge ({code, judge, roast}): 2-tag @code+roast.harness=codex, codex TierStrong default!
			{state: "code-roast-sub/lrtComboJudge", harness: "codex", model: "gpt-6.2-sol", effort: "high"},
			// 7. critique ({critique}): 1-tag @critique.harness=codex.
			{state: "lrtComboCritique", harness: "codex", model: "gpt-6.2-astra", effort: "high"},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("observed dispatches:\ngot:  %+v\nwant: %+v", got, want)
		}
	})

	t.Run("equal_specificity_breaks_ties_by_list_order", func(t *testing.T) {
		// On design-roast scout ({design, roast, scout}), both @design+roast and @design+scout have 2 tags.
		gotA := driveTagComboRun(t, def, "claude", "@design+scout=haiku,@design+roast=sonnet")
		if gotA[1].model != "haiku" || gotA[2].model != "sonnet" {
			t.Fatalf("order A: scout=%q (want haiku), judge=%q (want sonnet)", gotA[1].model, gotA[2].model)
		}

		gotB := driveTagComboRun(t, def, "claude", "@design+roast=sonnet,@design+scout=haiku")
		if gotB[1].model != "sonnet" || gotB[2].model != "sonnet" {
			t.Fatalf("order B: scout=%q (want sonnet), judge=%q (want sonnet)", gotB[1].model, gotB[2].model)
		}
	})

	t.Run("1tag_cli_model_pin_never_leaks_across_2tag_harness_route", func(t *testing.T) {
		// Simulates CLI `--model-map @design=opus` prepended ahead of profile `@roast+design.harness=codex`.
		// Even though @design=opus is at index 0, its specificity (1) is strictly below @roast+design.harness=codex (2),
		// so @design=opus applies to pure Design (claude) and is blocked from leaking onto DesignRoast (codex)!
		got := driveTagComboRun(t, def, "claude",
			"@design=opus",
			"@roast+design.harness=codex",
		)
		if got[0].harness != "claude" || got[0].model != "opus" {
			t.Fatalf("pure design = %+v, want claude/opus", got[0])
		}
		if got[1].harness != "codex" || got[1].model != "gpt-6.2-astra" {
			t.Fatalf("design-roast scout = %+v, want codex/gpt-6.2-astra (1-tag claude pin must not leak)", got[1])
		}
		if got[2].harness != "codex" || got[2].model != "gpt-6.2-sol" {
			t.Fatalf("design-roast judge = %+v, want codex/gpt-6.2-sol", got[2])
		}
	})
}

func TestTagCombinationValidationAndJSONCompatibility(t *testing.T) {
	for _, k := range []string{"CLAUDE_CODE_SESSION_ID", "CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CODEX_THREAD_ID", "CODEX_SESSION_ID", "HERMES_SESSION_ID"} {
		t.Setenv(k, "")
	}
	def := buildTagComboDef("lr-combo-val")
	state, ws := filepath.Join(t.TempDir(), "state"), t.TempDir()

	// 1. Unknown tag inside a combination names the offending tag and valid labels.
	code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-typo",
		"--harness", "claude", "--model-map", "@roast+desgin+scout=opus")
	if code != 2 || !strings.Contains(er, `unknown label "@desgin"`) {
		t.Fatalf("typo in combo = (%d, %q), want unknown label @desgin", code, er)
	}

	// 2. Unmatched combination of individually valid tags is refused!
	for _, dead := range []string{"@critique+scout=opus", "@code+design.harness=codex", "@judge+scout.effort=low"} {
		code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-dead",
			"--harness", "claude", "--model-map", dead)
		if code != 2 || !strings.Contains(er, "matches no agent state in lr-combo-val") {
			t.Fatalf("dead combo %q = (%d, %q), want unmatched combination refusal", dead, code, er)
		}
	}

	// 3. Cross-specificity model validation:
	//    - @roast+design.harness=claude + @roast+design+scout=Gemini Neon (High) fails fast at run preflight
	//      because DesignRoast/Scout resolves to headless claude (which rejects AGY display names)!
	//    - @roast+design.harness=codex + @roast+design+scout=opus fails fast against the Codex catalog!
	code, _, er = singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-bad-cross-cl",
		"--harness", "agy", "--model-map", "@roast+design.harness=claude,@roast+design+scout=Gemini Neon (High)")
	if code != 2 || !strings.Contains(er, "@design+roast+scout=Gemini Neon (High)") {
		t.Fatalf("cross-specificity bad claude model = (%d, %q), want refusal on @design+roast+scout", code, er)
	}
	useCodexCatalog(t, `{"models":[{"slug":"gpt-6.2-sol","visibility":"list"},{"slug":"gpt-6.2-astra","visibility":"list"}]}`)
	code, _, er = singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-bad-cross-cx",
		"--harness", "claude", "--model-map", "@roast+design.harness=codex,@roast+design+scout=opus")
	if code != 2 || !strings.Contains(er, "@design+roast+scout=opus") {
		t.Fatalf("cross-specificity bad codex model = (%d, %q), want refusal on @design+roast+scout", code, er)
	}

	// 4. Programmatic LabelRule struct validation: both Label & Labels set, duplicate tags in Labels, empty rule.
	badStructs := []struct {
		name string
		rule wf.LabelRule
		want string
	}{
		{
			name: "both Label and Labels",
			rule: wf.LabelRule{Label: "design", Labels: []string{"design", "roast"}, Attr: wf.LabelRuleModel, Value: "opus"},
			want: "cannot set both Label",
		},
		{
			name: "duplicate tag in Labels",
			rule: wf.LabelRule{Labels: []string{"roast", "design", "roast"}, Attr: wf.LabelRuleModel, Value: "opus"},
			want: `duplicate label "@roast"`,
		},
		{
			name: "empty Label and Labels",
			rule: wf.LabelRule{Attr: wf.LabelRuleModel, Value: "opus"},
			want: `invalid label "@"`,
		},
		{
			name: "duplicate canonical rule across programmatic slice",
			rule: wf.LabelRule{Labels: []string{"roast", "design"}, Attr: wf.LabelRuleModel, Value: "sonnet"},
			want: `maps "@design+roast" twice`,
		},
	}
	for _, tc := range badStructs {
		t.Run(tc.name, func(t *testing.T) {
			rules := []wf.LabelRule{tc.rule}
			if tc.name == "duplicate canonical rule across programmatic slice" {
				rules = []wf.LabelRule{
					{Labels: []string{"design", "roast"}, Attr: wf.LabelRuleModel, Value: "opus"},
					tc.rule,
				}
			}
			e := wf.NewEngine(wf.MemJournal(), wf.NewAdapters(), wf.EngineOptions{
				Defs:       []*wf.Def{def},
				Harness:    "claude",
				LabelRules: rules,
			})
			if _, err := e.Run(def, nil, nil); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Run(%s) = %v, want substring %q", tc.name, err, tc.want)
			}
		})
	}

	// 5. JSON round-trip & backwards compatibility + live re-attach equivalence across tag order.
	_, parsed, err := wf.ParseModelMapSpec("@design=opus,@scout+roast+design=sonnet")
	if err != nil || len(parsed) != 2 {
		t.Fatalf("ParseModelMapSpec = (%+v, %v)", parsed, err)
	}
	if parsed[0].Label != "design" || parsed[0].Labels != nil {
		t.Fatalf("1-tag LabelRule = %+v, want Label=\"design\" Labels=nil", parsed[0])
	}
	if parsed[1].Label != "" || !slices.Equal(parsed[1].Labels, []string{"design", "roast", "scout"}) {
		t.Fatalf("3-tag LabelRule = %+v, want Label=\"\" Labels=[design roast scout]", parsed[1])
	}
	raw0, err := json.Marshal(parsed[0])
	if err != nil || string(raw0) != `{"label":"design","attr":"model","value":"opus"}` {
		t.Fatalf("1-tag JSON = %s (%v)", raw0, err)
	}
	raw1, err := json.Marshal(parsed[1])
	if err != nil || string(raw1) != `{"labels":["design","roast","scout"],"attr":"model","value":"sonnet"}` {
		t.Fatalf("3-tag JSON = %s (%v)", raw1, err)
	}

	// Start a live run with @roast+design=opus and re-attach with @design+roast=opus -> succeeds!
	if code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-attach-combo",
		"--harness", "claude", "--model-map", "@roast+design=opus"); code != 0 {
		t.Fatalf("start combo run = (%d, %s)", code, er)
	}
	if code, _, er := singleCLI(def, "run", "--state-dir", state, "--workspace", ws, "--run-id", "r-attach-combo",
		"--harness", "claude", "--model-map", "@design+roast=opus"); code != 0 {
		t.Fatalf("live re-attach with reversed tag order failed (%d): %s", code, er)
	}
}
