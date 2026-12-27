package form_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
)

func TestParseAndFormatModelMapSpec(t *testing.T) {
	got, err := form.ParseModelMapSpec(
		"@research=Gemini Carbon (High),@design=Gemini Neon (High)",
		"@scout.effort=low,@code.harness=codex,all=Gemini Carbon (High),strong.effort=harness default",
	)
	if err != nil {
		t.Fatalf("ParseModelMapSpec: %v", err)
	}
	wantMap := map[string]string{
		"all":           "Gemini Carbon (High)",
		"strong.effort": "harness default",
	}
	wantRules := []form.ParsedLabelRule{
		{Label: "research", Attr: form.LabelAttrModel, Value: "Gemini Carbon (High)"},
		{Label: "design", Attr: form.LabelAttrModel, Value: "Gemini Neon (High)"},
		{Label: "scout", Attr: form.LabelAttrEffort, Value: "low"},
		{Label: "code", Attr: form.LabelAttrHarness, Value: "codex"},
	}
	if !reflect.DeepEqual(got.Map, wantMap) {
		t.Fatalf("Map = %#v, want %#v", got.Map, wantMap)
	}
	if !reflect.DeepEqual(got.LabelRules, wantRules) {
		t.Fatalf("LabelRules = %#v, want %#v", got.LabelRules, wantRules)
	}

	formatted := form.FormatModelMapSpec(got.Map, got.LabelRules)
	wantFormatted := "all=Gemini Carbon (High),strong.effort=harness default,@research=Gemini Carbon (High),@design=Gemini Neon (High),@scout.effort=low,@code.harness=codex"
	if formatted != wantFormatted {
		t.Fatalf("FormatModelMapSpec = %q, want %q", formatted, wantFormatted)
	}

	roundTrip, err := form.ParseModelMapSpec(formatted)
	if err != nil {
		t.Fatalf("round-trip ParseModelMapSpec: %v", err)
	}
	if !reflect.DeepEqual(roundTrip, got) {
		t.Fatalf("round-trip = %#v, want %#v", roundTrip, got)
	}

	wantRoutes := `@research="Gemini Carbon (High)", @design="Gemini Neon (High)", @scout.effort=low, @code.harness=codex`
	if routes := form.FormatLabelRoutes(got.LabelRules); routes != wantRoutes {
		t.Fatalf("FormatLabelRoutes = %q, want %q", routes, wantRoutes)
	}
}

func TestParseModelMapSpecEmpty(t *testing.T) {
	got, err := form.ParseModelMapSpec("", "")
	if err != nil {
		t.Fatalf("ParseModelMapSpec empty: %v", err)
	}
	if got.Map != nil || got.LabelRules != nil {
		t.Fatalf("empty ParseModelMapSpec = %#v, want nil fields", got)
	}
	if s := form.FormatModelMapSpec(nil, nil); s != "" {
		t.Fatalf("FormatModelMapSpec(nil, nil) = %q, want empty", s)
	}
}

func TestParseModelMapSpecRefusals(t *testing.T) {
	cases := []struct {
		name  string
		specs []string
		want  string
	}{
		{"missing equals", []string{"strong"}, "is not key=model"},
		{"empty key", []string{"=opus"}, "is not key=model"},
		{"empty val", []string{"strong="}, "is not key=model"},
		{"trailing comma", []string{"strong=opus,"}, "is not key=model"},
		{"duplicate map key single", []string{"strong=opus,strong=sonnet"}, `maps "strong" twice`},
		{"duplicate map key across flags", []string{"strong=opus", "strong=sonnet"}, `maps "strong" twice`},
		{"duplicate label model", []string{"@design=opus", "@design=sonnet"}, `maps "@design" twice`},
		{"duplicate label effort", []string{"@design.effort=low,@design.effort=high"}, `maps "@design.effort" twice`},
		{"duplicate label harness", []string{"@code.harness=codex,@code.harness=claude"}, `maps "@code.harness" twice`},
		{"empty at label", []string{"@=opus"}, "empty label"},
		{"uppercase label", []string{"@Bad=opus"}, "invalid label"},
		{"nested dot attr", []string{"@a.b=opus"}, "unknown label attribute"},
		{"unknown label attr", []string{"@design.unknown=opus"}, "unknown label attribute"},
		{"leading space in value", []string{"@design= Gemini Neon (High)"}, "leading or trailing space"},
		{"trailing space in value", []string{"@design=Gemini Neon (High) "}, "leading or trailing space"},
		{"tab in value", []string{"@design=Gemini\tNeon"}, "invalid character"},
		{"space in key", []string{"strong tier=opus"}, "invalid key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := form.ParseModelMapSpec(tc.specs...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ParseModelMapSpec(%v) = %v, want substring %q", tc.specs, err, tc.want)
			}
		})
	}
}

func TestModelMapKeyHelpers(t *testing.T) {
	isH := func(s string) bool { return s == "codex" || s == "claude" }
	if h, rest := form.ParseQualifiedHarnessKey("codex.strong.effort", isH); h != "codex" || rest != "strong.effort" {
		t.Fatalf("ParseQualifiedHarnessKey = (%q, %q)", h, rest)
	}
	if h, rest := form.ParseQualifiedHarnessKey("strong.effort", isH); h != "" || rest != "strong.effort" {
		t.Fatalf("ParseQualifiedHarnessKey unqualified = (%q, %q)", h, rest)
	}
	if base, ok := form.CutEffortSuffix("strong.effort"); !ok || base != "strong" {
		t.Fatalf("CutEffortSuffix = (%q, %v)", base, ok)
	}
	if base, ok := form.CutEffortSuffix("strong"); ok || base != "strong" {
		t.Fatalf("CutEffortSuffix non-effort = (%q, %v)", base, ok)
	}
	if !form.HasAtPrefix("@design") || form.HasAtPrefix("design") {
		t.Fatal("HasAtPrefix mismatch")
	}
}

func TestParseModelDiscoveryOutputsAndPreview(t *testing.T) {
	agyRaw := "Fetching available models...\n" +
		"gemini-4-neon-high\tGemini Neon (High)\n" +
		"gemini-4-carbon-high\tGemini Carbon (High)\n" +
		"\n"
	gotAgy := form.ParseAgyModelsOutput(agyRaw)
	wantAgy := []form.AgyModelEntry{
		{Slug: "gemini-4-neon-high", DisplayName: "Gemini Neon (High)"},
		{Slug: "gemini-4-carbon-high", DisplayName: "Gemini Carbon (High)"},
	}
	if !reflect.DeepEqual(gotAgy, wantAgy) {
		t.Fatalf("ParseAgyModelsOutput = %+v, want %+v", gotAgy, wantAgy)
	}

	if got := form.ParsePiModelsOutput("Warning: No models available. Use /login\n  /docs/models.md\n"); got != nil {
		t.Fatalf("ParsePiModelsOutput(unauth) = %v, want nil", got)
	}
	piRaw := "provider    model                     context  max-out  thinking  images\n" +
		"openrouter  ~anthropic/claude-opus    1M       128K     yes       yes\n" +
		"openrouter  z-ai/glm-5.3-flash        1.0M     943.7K   yes       yes\n"
	gotPi := form.ParsePiModelsOutput(piRaw)
	for _, want := range []string{
		"openrouter/~anthropic/claude-opus",
		"~anthropic/claude-opus",
		"openrouter/anthropic/claude-opus",
		"openrouter/z-ai/glm-5.3-flash",
		"z-ai/glm-5.3-flash",
	} {
		found := false
		for _, m := range gotPi {
			if m == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("ParsePiModelsOutput(%v) missing %q", gotPi, want)
		}
	}

	preview := form.FormatModelPreview([]string{"inherit", "Gemini Neon (High)", "Gemini Carbon (High)", "extra"}, 3)
	wantPreview := `inherit, "Gemini Neon (High)", "Gemini Carbon (High)" (+1 more)`
	if preview != wantPreview {
		t.Fatalf("FormatModelPreview = %q, want %q", preview, wantPreview)
	}
}

func TestSplitAgyModelEffort(t *testing.T) {
	cases := []struct {
		slug       string
		wantBase   string
		wantEffort string
		wantOK     bool
	}{
		{"gemini-4-carbon-high", "gemini-4-carbon", "high", true},
		{"gemini-4-carbon-low", "gemini-4-carbon", "low", true},
		{"gemini-4-neon-medium", "gemini-4-neon", "medium", true},
		{"gemini-4-neon-xhigh", "gemini-4-neon", "xhigh", true},
		{"gemini-4-neon-none", "gemini-4-neon", "none", true},
		{"gemini-4-neon-max", "gemini-4-neon", "max", true},
		{"claude-opus-5-5-low", "claude-opus-5-5", "low", true},
		{"gemini-4-carbon", "gemini-4-carbon", "", false},
		{"gemini-pro-orchestrator-neon", "gemini-pro-orchestrator-neon", "", false},
		{"gemini-pro-orchestrator", "gemini-pro-orchestrator", "", false},
		{"inherit", "inherit", "", false},
		{"-high", "-high", "", false},
		{"high", "high", "", false},
		{"", "", "", false},
	}
	for _, tc := range cases {
		base, eff, ok := form.SplitAgyModelEffort(tc.slug)
		if base != tc.wantBase || eff != tc.wantEffort || ok != tc.wantOK {
			t.Errorf("SplitAgyModelEffort(%q) = (%q, %q, %v), want (%q, %q, %v)",
				tc.slug, base, eff, ok, tc.wantBase, tc.wantEffort, tc.wantOK)
		}
	}
}
