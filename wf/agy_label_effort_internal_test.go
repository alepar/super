package wf

import (
	"slices"
	"testing"

	"github.com/alepar/super/harness"
)

func TestHeadlessAgyInheritLabelKeepsOnlyExplicitEffort(t *testing.T) {
	type inheritStep struct{}
	for _, tc := range []struct {
		name       string
		mapSpecs   []string
		stepEffort string
		wantEffort string
	}{
		{name: "inherit harness effort"},
		{name: "explicit label effort", mapSpecs: []string{"@review.effort=medium"}, wantEffort: "medium"},
		{name: "explicit target tier effort", mapSpecs: []string{"agy.strong.effort=medium"}, wantEffort: "medium"},
		{name: "explicit harness default", mapSpecs: []string{"agy.strong.effort=harness default"}},
		{name: "explicit step effort", stepEffort: "low", wantEffort: "low"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def := New("agy-inherit-label")
			agent := NewAgent[inheritStep, string](def).Labels("review").Dispatch(ModelTier(TierStrong))
			if tc.stepEffort != "" {
				agent.Dispatch(Effort(tc.stepEffort))
			}
			modelMap, labels, err := ParseModelMapSpec(append([]string{"@review=inherit"}, tc.mapSpecs...)...)
			if err != nil {
				t.Fatal(err)
			}
			cfg := &HeadlessConfig{All: "agy"}
			child, err := childTablesWith(def, "claude", modelMap, cfg, modelCheckOpts{skipDiscovery: true}, labels)
			if err != nil {
				t.Fatal(err)
			}
			sm := SegmentModels{Harness: "claude", ModelMap: modelMap, LabelRules: labels, Children: child}
			in := &instance{def: def, Cur: agent.node().name}
			c := &cycle{e: &Engine{}, st: &runState{def: def, started: &RunStartedData{Headless: cfg},
				segments: []harnessSegment{{Harness: "claude", models: &sm}}}}
			initial, err := c.resolveDispatch(in, hintsOf(agent.node().kind.(*agentKind).dispatch), "claude", sm)
			if err != nil {
				t.Fatal(err)
			}
			in.Unit = &unit{PendingResume: &headlessResumePending{
				Session: "session", Prior: HeadlessStartedData{Harness: "agy", Model: "gemini-4-carbon", Effort: "high"},
			}}
			resumed := c.callerDispatch(in)
			for _, got := range []struct {
				when string
				d    DispatchHints
			}{{"initial dispatch", initial}, {"pending resume", resumed}} {
				if got.d.Model != "inherit" || got.d.Effort != tc.wantEffort {
					t.Errorf("%s = (%q, %q), want (inherit, %q)", got.when, got.d.Model, got.d.Effort, tc.wantEffort)
				}
				plan, err := harness.HeadlessFor("agy").BuildLaunch(harness.LaunchContext{}, harness.HeadlessSpawn{Model: got.d.Model, Effort: got.d.Effort})
				if err != nil {
					t.Fatal(err)
				}
				if slices.Contains(plan.Argv, "--model") || slices.Contains(plan.Argv, "--effort") != (tc.wantEffort != "") {
					t.Errorf("%s passes unexpected model or effort flags: %v", got.when, plan.Argv)
				}
			}
		})
	}
}
