package harness

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestAgyCheckModel(t *testing.T) {
	check := For("agy").Models().Check
	if check == nil {
		t.Fatal("agy must supply Models().Check")
	}
	for _, m := range []string{
		"inherit", "flash_lite", "flash", "pro",
		"Gemini Neon (High)", "Gemini Carbon (High)", "Gemini Carbon (Medium)",
		"Gemini Helium (XHigh)", "Gemini Hydrogen (Low)",
		"Orchestrator (Neon)", "Orchestrator (Carbon)",
	} {
		if err := check(m); err != nil {
			t.Errorf("%s refused: %v", m, err)
		}
	}
	for _, m := range []string{
		"gemini-3.8-flash-high", "gemini-4-neon-medium",
		"", " ", "Flash", "pro ", " Gemini Neon (High)", "Gemini Neon (High) ",
		"Gemini  Neon (High)", "Gemini\tNeon", "Gemini\nNeon", "--flag", "opus", "gpt-6.2-astra",
	} {
		err := check(m)
		if err == nil || !strings.Contains(err.Error(), "inherit, flash_lite, flash, pro") {
			t.Errorf("%q: %v, want a refusal naming the four values", m, err)
		}
	}
	clCheck := For("claude").Models().Check
	if clCheck == nil {
		t.Fatal("claude must supply structural Models().Check")
	}
	if err := clCheck("claude-opus-4-6"); err != nil {
		t.Errorf("claude refused valid slug: %v", err)
	}
	if err := clCheck("Gemini Neon (High)"); err == nil {
		t.Error("claude accepted space-containing Antigravity display name")
	}
}

func TestAgyTierDefaultsMatchSelectableModels(t *testing.T) {
	const script = `#!/bin/sh
[ "$1" = models ] || exit 1
printf '%s\n' \
	'gemini-4-hydrogen-medium	Gemini Hydrogen (Medium)' \
	'gemini-helium-high	Gemini Helium (High)' \
	'gemini-4-carbon-high	Gemini Carbon (High)' \
	'gemini-4-neon-high	Gemini Neon (High)'
`
	bin := filepath.Join(t.TempDir(), "agy")
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	adapter := agy{}
	tiers := adapter.Tiers()
	if len(tiers) != 4 {
		t.Fatalf("Tiers = %v, want all four tiers", tiers)
	}
	for _, headless := range []bool{false, true} {
		models, err := DiscoverModels(context.Background(), adapter, nil, bin, headless)
		if err != nil {
			t.Fatal(err)
		}
		for tier, tm := range tiers {
			got := adapter.Models().ResolveTier(tier, tm, false, false, headless, TierCatalog{})
			if !slices.Contains(models, got.Model) || got.Effort != tm.Effort {
				t.Errorf("tier %s headless=%t resolved to %+v, catalog %v, want effort %s", tier, headless, got, models, tm.Effort)
			}
			if gotClass := LookupModelTarget(adapter, got.Model).Class; gotClass != tier {
				t.Errorf("model %q class = %q, want %q", got.Model, gotClass, tier)
			}
		}
	}
}

func TestAgyTierEffortOverrides(t *testing.T) {
	for _, tc := range []struct {
		name         string
		in, want     Tier
		modelPinned  bool
		effortPinned bool
		headless     bool
	}{
		{name: "interactive override selects display variant", in: Tier{Model: "Gemini Carbon (High)", Effort: "low"},
			want: Tier{Model: "Gemini Carbon (Low)", Effort: "low"}, effortPinned: true},
		{name: "interactive display pin overrides tier default effort", in: Tier{Model: "Gemini Carbon (Medium)", Effort: "high"},
			want: Tier{Model: "Gemini Carbon (Medium)", Effort: "medium"}, modelPinned: true},
		{name: "interactive unsupported effort retains selectable display", in: Tier{Model: "Gemini Carbon (High)", Effort: "xhigh"},
			want: Tier{Model: "Gemini Carbon (High)", Effort: "high"}, effortPinned: true},
		{name: "headless pinned slug embeds effort", in: Tier{Model: "gemini-4-carbon-low", Effort: "high"},
			want: Tier{Model: "gemini-4-carbon-low", Effort: "low"}, modelPinned: true, headless: true},
		{name: "headless conflict reaches validator", in: Tier{Model: "gemini-4-carbon-low", Effort: "high"},
			want: Tier{Model: "gemini-4-carbon-low", Effort: "high"}, modelPinned: true, effortPinned: true, headless: true},
		{name: "headless override on default model", in: Tier{Model: "Gemini Carbon (High)", Effort: "low"},
			want: Tier{Model: "gemini-4-carbon", Effort: "low"}, effortPinned: true, headless: true},
		{name: "headless inherit pin keeps harness effort", in: Tier{Model: "inherit", Effort: "high"},
			want: Tier{Model: "inherit"}, modelPinned: true, headless: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := (agy{}).Models().ResolveTier("strong", tc.in, tc.modelPinned, tc.effortPinned, tc.headless, TierCatalog{})
			if got != tc.want {
				t.Errorf("resolved tier = %+v, want %+v", got, tc.want)
			}
		})
	}
}
