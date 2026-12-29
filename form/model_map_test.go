package form_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/alepar/super/form"
)

func TestParseAndFormatModelMapSpec(t *testing.T) {
	got, err := form.ParseModelMapSpec(
		"@research=Gemini Carbon (High),@design=Gemini Neon (High),@roast+design.harness=claude",
		"@scout+roast+design=fable,@scout.effort=low,@code.harness=codex,all=Gemini Carbon (High),strong.effort=harness default",
	)
	if err != nil {
		t.Fatalf("ParseModelMapSpec: %v", err)
	}
	wantMap := map[string]string{
		"all":           "Gemini Carbon (High)",
		"strong.effort": "harness default",
	}
	wantRules := []form.ParsedLabelRule{
		{Labels: []string{"research"}, Attr: form.LabelAttrModel, Value: "Gemini Carbon (High)"},
		{Labels: []string{"design"}, Attr: form.LabelAttrModel, Value: "Gemini Neon (High)"},
		{Labels: []string{"design", "roast"}, Attr: form.LabelAttrHarness, Value: "claude"},
		{Labels: []string{"design", "roast", "scout"}, Attr: form.LabelAttrModel, Value: "fable"},
		{Labels: []string{"scout"}, Attr: form.LabelAttrEffort, Value: "low"},
		{Labels: []string{"code"}, Attr: form.LabelAttrHarness, Value: "codex"},
	}
	if !reflect.DeepEqual(got.Map, wantMap) {
		t.Fatalf("Map = %#v, want %#v", got.Map, wantMap)
	}
	if !reflect.DeepEqual(got.LabelRules, wantRules) {
		t.Fatalf("LabelRules = %#v, want %#v", got.LabelRules, wantRules)
	}

	formatted := form.FormatModelMapSpec(got.Map, got.LabelRules)
	wantFormatted := "all=Gemini Carbon (High),strong.effort=harness default,@research=Gemini Carbon (High),@design=Gemini Neon (High),@design+roast.harness=claude,@design+roast+scout=fable,@scout.effort=low,@code.harness=codex"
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

	wantRoutes := `@research="Gemini Carbon (High)", @design="Gemini Neon (High)", @design+roast.harness=claude, @design+roast+scout=fable, @scout.effort=low, @code.harness=codex`
	if routes := form.FormatLabelRoutes(got.LabelRules); routes != wantRoutes {
		t.Fatalf("FormatLabelRoutes = %q, want %q", routes, wantRoutes)
	}
}

func TestLabelSelectorAndRoleSelectorHelpers(t *testing.T) {
	valid := []struct {
		raw  string
		want []string
		fmt  string
	}{
		{"design", []string{"design"}, "design"},
		{"roast+design", []string{"design", "roast"}, "design+roast"},
		{"scout+roast+design", []string{"design", "roast", "scout"}, "design+roast+scout"},
		{"phase_1+0+a-b", []string{"0", "a-b", "phase_1"}, "0+a-b+phase_1"},
	}
	for _, tc := range valid {
		got, err := form.ParseLabelSelector(tc.raw)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("ParseLabelSelector(%q) = (%v, %v), want (%v, nil)", tc.raw, got, err, tc.want)
		}
		if f := form.FormatLabelSelector(got); f != tc.fmt {
			t.Fatalf("FormatLabelSelector(%v) = %q, want %q", got, f, tc.fmt)
		}
		if p, err := form.Parse[form.LabelSelector](tc.raw); err != nil || p.String() != tc.raw {
			t.Fatalf("Parse[LabelSelector](%q) = (%q, %v)", tc.raw, p, err)
		}
	}
	if got := form.FormatLabelSelector([]string{"roast", "design", "roast"}); got != "design+roast" {
		t.Fatalf("FormatLabelSelector dedup/sort = %q, want design+roast", got)
	}
	if got := form.FormatLabelSelector(nil); got != "" {
		t.Fatalf("FormatLabelSelector(nil) = %q, want empty", got)
	}

	invalid := []string{
		"",
		"+",
		"+design",
		"design+",
		"design++roast",
		"roast+roast",
		"roast+design+roast",
		"roast+Bad",
		"roast+-bad",
		"roast+a/b",
		"roast+a b",
	}
	for _, bad := range invalid {
		if got, err := form.ParseLabelSelector(bad); err == nil {
			t.Errorf("ParseLabelSelector(%q) = %v, want error", bad, got)
		}
		if _, err := form.Parse[form.LabelSelector](bad); err == nil {
			t.Errorf("Parse[LabelSelector](%q) succeeded, want error", bad)
		}
	}

	// Non-'+' role selectors pass through unchanged (single labels and qualified state paths).
	for _, singleOrState := range []string{"code", "main/Design", "Sub/Child/Judge"} {
		labels, isMulti, err := form.ParseRoleLabelSelector(singleOrState)
		if err != nil || isMulti || labels != nil {
			t.Fatalf("ParseRoleLabelSelector(%q) = (%v, %v, %v), want (nil, false, nil)", singleOrState, labels, isMulti, err)
		}
		canon, err := form.CanonicalRoleSelector(singleOrState)
		if err != nil || canon != singleOrState {
			t.Fatalf("CanonicalRoleSelector(%q) = (%q, %v), want (%q, nil)", singleOrState, canon, err, singleOrState)
		}
	}

	// '+'-combined role selectors parse and canonicalize.
	rLabels, isMulti, err := form.ParseRoleLabelSelector("scout+roast+code")
	if err != nil || !isMulti || !reflect.DeepEqual(rLabels, []string{"code", "roast", "scout"}) {
		t.Fatalf("ParseRoleLabelSelector(scout+roast+code) = (%v, %v, %v)", rLabels, isMulti, err)
	}
	if canon, err := form.CanonicalRoleSelector("roast+code"); err != nil || canon != "code+roast" {
		t.Fatalf("CanonicalRoleSelector(roast+code) = (%q, %v), want (code+roast, nil)", canon, err)
	}
	for _, badRole := range []string{"+", "+code", "code+", "code++roast", "roast+roast", "roast+Bad", "main/Design+roast"} {
		if _, isMulti, err := form.ParseRoleLabelSelector(badRole); err == nil || !isMulti {
			t.Errorf("ParseRoleLabelSelector(%q) = (isMulti=%v, err=%v), want (true, error)", badRole, isMulti, err)
		}
		if _, err := form.CanonicalRoleSelector(badRole); err == nil {
			t.Errorf("CanonicalRoleSelector(%q) succeeded, want error", badRole)
		}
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
		{"duplicate combo label model reversed", []string{"@roast+design=opus,@design+roast=fable"}, `maps "@design+roast" twice`},
		{"duplicate combo label across flags", []string{"@scout+roast+design.effort=low", "@design+scout+roast.effort=high"}, `maps "@design+roast+scout.effort" twice`},
		{"duplicate combo label harness reversed", []string{"@roast+code.harness=codex,@code+roast.harness=claude"}, `maps "@code+roast.harness" twice`},
		{"duplicate label effort", []string{"@design.effort=low,@design.effort=high"}, `maps "@design.effort" twice`},
		{"duplicate label harness", []string{"@code.harness=codex,@code.harness=claude"}, `maps "@code.harness" twice`},
		{"empty at label", []string{"@=opus"}, "empty label"},
		{"leading plus in label", []string{"@+design=opus"}, "empty label segment"},
		{"trailing plus in label", []string{"@design+=opus"}, "empty label segment"},
		{"double plus in label", []string{"@design++roast=opus"}, "empty label segment"},
		{"repeated tag in selector", []string{"@roast+roast=opus"}, `duplicate label "roast"`},
		{"uppercase label", []string{"@Bad=opus"}, "invalid label"},
		{"uppercase in combo label", []string{"@roast+Bad=opus"}, "invalid label"},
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
