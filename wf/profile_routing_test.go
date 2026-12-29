package wf_test

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alepar/super/wf"
)

type (
	profileRoutingCode struct{}
	profileRoutingDone struct{}
	profileRoutingHalt struct{}
)

func TestProfileStackLabelPinsStayOnTheirDeclaredHarness(t *testing.T) {
	home, path := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", path)
	const carbon = "gemini-4-carbon"
	const hydrogen = "gemini-4-hydrogen"
	const neon = "gemini-4-neon"
	for _, test := range []struct {
		name          string
		shared        []string
		sharedProject []string
		builtin       []string
		headless      *wf.ProfileHeadless
		wantModel     string
	}{
		{
			name:      "paired lower model on another harness",
			shared:    []string{"@code.harness=claude", "@code=opus"},
			builtin:   []string{"@code.harness=agy"},
			wantModel: carbon,
		},
		{
			name:      "same harness inherits the lower pin",
			shared:    []string{"@code.harness=agy", "@code=" + hydrogen},
			builtin:   []string{"@code.harness=agy"},
			wantModel: hydrogen,
		},
		{
			name:          "restoring a lower harness restores its pin",
			shared:        []string{"@code.harness=agy", "@code=" + hydrogen},
			sharedProject: []string{"@code.harness=claude"},
			builtin:       []string{"@code.harness=agy"},
			wantModel:     hydrogen,
		},
		{
			name:      "higher explicit pair wins",
			shared:    []string{"@code.harness=claude", "@code=opus"},
			builtin:   []string{"@code.harness=agy", "@code=" + neon},
			wantModel: neon,
		},
		{
			name:      "lower unbound model remains eligible",
			shared:    []string{"@code=" + hydrogen},
			builtin:   []string{"@code.harness=agy"},
			wantModel: hydrogen,
		},
		{
			name:          "unbound project model stays unbound across three layers",
			shared:        []string{"@code.harness=claude", "@code=opus"},
			sharedProject: []string{"@code=" + hydrogen},
			builtin:       []string{"@code.harness=agy"},
			wantModel:     hydrogen,
		},
		{
			name:      "different labels keep their routing barrier",
			shared:    []string{"@code.harness=claude", "@code=opus"},
			builtin:   []string{"@code-route.harness=agy"},
			wantModel: carbon,
		},
		{
			name:      "bare tier does not reach separately routed child",
			shared:    []string{"strong=opus"},
			builtin:   []string{"@code.harness=agy"},
			wantModel: carbon,
		},
		{
			name:      "bare tier reaches default headless harness",
			shared:    []string{"strong=opus"},
			builtin:   []string{"@code.harness=agy"},
			headless:  &wf.ProfileHeadless{Harness: "agy"},
			wantModel: "opus",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			workspace, stateDir, xdg := t.TempDir(), t.TempDir(), t.TempDir()
			env := map[string]string{"HOME": home, "PATH": path, "XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}
			def := wf.New("profile-routing")
			def.RunKey(def.Param("key"))
			code := wf.NewAgent[profileRoutingCode, clAnswer](def)
			code.Labels("code", "code-route")
			code.Dispatch(wf.ModelTier(wf.TierStrong))
			done := wf.NewTerminal[profileRoutingDone](def, wf.Success)
			halt := wf.NewTerminal[profileRoutingHalt](def, wf.Stopped)
			def.OnFailure(wf.Blocked, halt)
			def.OnFailure(wf.Unavailable, halt)
			code.Spec(wf.PromptText("Check routing."), wf.Retry[profileRoutingCode](wf.Const(1), code.To(halt, "stopped")))
			next := code.To(done, "done")
			code.Route(func(clAnswer, wf.Ctx) wf.Edge[profileRoutingCode] { return next }, next)
			cfg := wf.MainConfig{
				Defs: []wf.Registration{{Def: def}},
				BuiltinProfiles: &wf.ProfileFile{
					Default: "workflow",
					Profiles: map[string]wf.Profile{"workflow": {
						ModelMap: test.builtin,
						Headless: test.headless,
					}},
				},
			}
			shared, err := json.Marshal(test.shared)
			if err != nil {
				t.Fatal(err)
			}
			writeProfileTOML(t, filepath.Join(xdg, "super", "profiles.toml"), fmt.Sprintf(`
default = "shared"
[profiles.shared]
model_map = %s
`, shared))
			if len(test.sharedProject) > 0 {
				project, err := json.Marshal(test.sharedProject)
				if err != nil {
					t.Fatal(err)
				}
				writeProfileTOML(t, filepath.Join(workspace, wf.DefaultRepoProfilePath), fmt.Sprintf(`
[profiles.shared]
base = "shared"
model_map = %s
`, project))
			}
			args := []string{"run", def.Name(), "--workspace", workspace, "--state-dir", stateDir, "--param", "key=fixture"}
			exit, out, stderr := runProfileCLI(cfg, env, args...)
			if exit != 0 {
				t.Fatalf("run exited %d: %s", exit, stderr)
			}
			run := strings.TrimSpace(out)
			exit, out, stderr = runProfileCLI(cfg, env, "next", run, "1", "--state-dir", stateDir, "--json")
			if exit != 0 {
				t.Fatalf("next exited %d: %s", exit, stderr)
			}
			var instructions []wf.Instruction
			if err := json.Unmarshal([]byte(out), &instructions); err != nil || len(instructions) != 1 {
				t.Fatalf("next output %q: %v", out, err)
			}
			dispatch := instructions[0].Dispatch
			if dispatch.Family != "agy" || dispatch.Model != test.wantModel {
				t.Fatalf("dispatch family=%q model=%q, want agy/%s", dispatch.Family, dispatch.Model, test.wantModel)
			}
		})
	}
}

type (
	profileComboDesign    struct{}
	profileComboCode      struct{}
	profileComboCodeRoast struct{}
)

func buildProfileComboRoutingDef(name string) *wf.Def {
	d := wf.New(name)
	d.RunKey(d.Param("key"))

	design := wf.NewAgent[profileComboDesign, clAnswer](d).Labels("design", "roast")
	code := wf.NewAgent[profileComboCode, clAnswer](d).Labels("code")
	codeRoast := wf.NewAgent[profileComboCodeRoast, clAnswer](d).Labels("code", "roast")
	done := wf.NewTerminal[profileRoutingDone](d, wf.Success)
	halt := wf.NewTerminal[profileRoutingHalt](d, wf.Stopped)
	d.OnFailure(wf.Blocked, halt)
	d.OnFailure(wf.Unavailable, halt)

	design.Spec(wf.PromptText("design roast"), wf.Retry[profileComboDesign](wf.Const(1), design.To(halt, "stopped")))
	design.Dispatch(wf.ModelTier(wf.TierTop))
	design.Then(design.To(code, "to-code"))

	code.Spec(wf.PromptText("code"), wf.Retry[profileComboCode](wf.Const(1), code.To(halt, "stopped")))
	code.Dispatch(wf.ModelTier(wf.TierStrong))
	code.Then(code.To(codeRoast, "to-code-roast"))

	codeRoast.Spec(wf.PromptText("code roast"), wf.Retry[profileComboCodeRoast](wf.Const(1), codeRoast.To(halt, "stopped")))
	codeRoast.Dispatch(wf.ModelTier(wf.TierStrong))
	next := codeRoast.To(done, "done")
	codeRoast.Route(func(clAnswer, wf.Ctx) wf.Edge[profileComboCodeRoast] { return next }, next)

	return d
}

func TestProfileTagCombinationInheritanceDedupCompatibilityAndShow(t *testing.T) {
	home, path := t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", path)

	def := buildProfileComboRoutingDef("combo-app")
	builtins := wf.MustParseProfileFile("builtin.toml", []byte(`
default = "multi-frontier"

[profiles.multi-frontier.headless]
harness = "agy"

[profiles.multi-frontier.workflows.combo-app]
model_map = [
  "@design.harness=agy",
  "@roast+design.harness=claude",
  "@roast+design=opus",
  "@roast+code.harness=codex",
  "@code.harness=agy",
]

[profiles.claude-codex]
base = "multi-frontier"

[profiles.claude-codex.headless]
harness = "claude"

[profiles.claude-codex.workflows.combo-app]
model_map = [
  "@design.harness=claude",
  "@design+roast=sonnet",
  "@code.harness=claude",
]

[profiles.codex-design-roast]
base = "multi-frontier"

[profiles.codex-design-roast.workflows.combo-app]
model_map = [
  "@design+roast.harness=codex",
]
`))

	cfg := wf.MainConfig{
		Defs:                  []wf.Registration{{Def: def}},
		BuiltinProfiles:       builtins,
		BuiltinProfilesOrigin: "combo-app",
	}
	if err := wf.ValidateBuiltinProfiles(cfg); err != nil {
		t.Fatalf("ValidateBuiltinProfiles: %v", err)
	}

	ws, stateDir, xdg := t.TempDir(), t.TempDir(), t.TempDir()
	env := map[string]string{"HOME": home, "PATH": path, "XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}

	// 1. Derived profile `claude-codex` over `multi-frontier`:
	//    - `@design+roast=sonnet` deduplicates against base `@roast+design=opus` (reversed tag order!).
	//    - Child overrides `@code.harness=claude` (1 tag), while base keeps `@roast+code.harness=codex` (2 tags):
	//      pure `code` runs on claude, and `code+roast` STAYS on codex!
	rpDerived, err := wf.ResolveProfile("claude-codex", def.Name(), wf.ProfileLookupOptions{
		Workspace:             ws,
		Env:                   func(k string) string { return env[k] },
		BuiltinProfiles:       builtins,
		BuiltinProfilesOrigin: "combo-app",
	})
	if err != nil {
		t.Fatalf("ResolveProfile(claude-codex): %v", err)
	}
	var designRoastModels []string
	for _, r := range rpDerived.LabelRules {
		if r.Attr == wf.LabelRuleModel && fmt.Sprint(r.Selector()) == "[design roast]" {
			designRoastModels = append(designRoastModels, r.Value)
		}
	}
	if len(designRoastModels) != 1 || designRoastModels[0] != "sonnet" {
		t.Fatalf("reversed-order layer dedup failed: design+roast model rules = %v (all=%+v)", designRoastModels, rpDerived.LabelRules)
	}

	exit, out, stderr := runProfileCLI(cfg, env, "run", def.Name(), "--workspace", ws, "--state-dir", stateDir,
		"--profile", "claude-codex", "--param", "key=derived")
	if exit != 0 {
		t.Fatalf("run claude-codex exited %d: %s", exit, stderr)
	}
	runID := strings.TrimSpace(out)

	// Step 1: design+roast -> claude / sonnet
	_, next1, next1Err := runProfileCLI(cfg, env, "next", runID, "1", "--state-dir", stateDir, "--json")
	var ins1 []wf.Instruction
	if err := json.Unmarshal([]byte(next1), &ins1); err != nil || len(ins1) != 1 {
		t.Fatalf("step 1 next: %v out=%q err=%s", err, next1, next1Err)
	}
	if ins1[0].Dispatch.Family != "claude" || ins1[0].Dispatch.Model != "sonnet" {
		t.Fatalf("step 1 (design+roast) = %+v, want claude/sonnet", ins1[0].Dispatch)
	}
	childEnv := map[string]string{"HOME": home, "PATH": path, "XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1", "CLAUDE_CODE_SESSION_ID": "kid-1"}
	if c, _, e := runProfileCLI(cfg, childEnv, "prompt", runID, "--claim", ins1[0].Claim, "--state-dir", stateDir); c != 0 {
		t.Fatalf("step 1 prompt: %d %s", c, e)
	}
	if c, _, e := runProfileCLI(cfg, childEnv, "done", runID, "--claim", ins1[0].Claim, "--state-dir", stateDir,
		"--output", writeAllocated(t, ins1[0].Output, `{"V":"ok"}`)); c != 0 {
		t.Fatalf("step 1 done: %d %s", c, e)
	}

	// Step 2: pure code -> claude / opus
	_, next2, _ := runProfileCLI(cfg, env, "next", runID, "1", "--state-dir", stateDir, "--json")
	var ins2 []wf.Instruction
	if err := json.Unmarshal([]byte(next2), &ins2); err != nil || len(ins2) != 1 {
		t.Fatalf("step 2 next: %v %s", err, next2)
	}
	if ins2[0].Dispatch.Family != "claude" || ins2[0].Dispatch.Model != "opus" {
		t.Fatalf("step 2 (pure code) = %+v, want claude/opus", ins2[0].Dispatch)
	}
	childEnv2 := map[string]string{"HOME": home, "PATH": path, "XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1", "CLAUDE_CODE_SESSION_ID": "kid-2"}
	if c, _, e := runProfileCLI(cfg, childEnv2, "prompt", runID, "--claim", ins2[0].Claim, "--state-dir", stateDir); c != 0 {
		t.Fatalf("step 2 prompt: %d %s", c, e)
	}
	if c, _, e := runProfileCLI(cfg, childEnv2, "done", runID, "--claim", ins2[0].Claim, "--state-dir", stateDir,
		"--output", writeAllocated(t, ins2[0].Output, `{"V":"ok"}`)); c != 0 {
		t.Fatalf("step 2 done: %d %s", c, e)
	}

	// Step 3: code+roast -> codex / gpt-6.2-sol (2-tag @code+roast.harness=codex in base beats 1-tag @code.harness=claude in child!)
	_, next3, _ := runProfileCLI(cfg, env, "next", runID, "1", "--state-dir", stateDir, "--json")
	var ins3 []wf.Instruction
	if err := json.Unmarshal([]byte(next3), &ins3); err != nil || len(ins3) != 1 {
		t.Fatalf("step 3 next: %v %s", err, next3)
	}
	if ins3[0].Dispatch.Family != "codex" || ins3[0].Dispatch.Model != "gpt-6.2-sol" {
		t.Fatalf("step 3 (code+roast) = %+v, want codex/gpt-6.2-sol", ins3[0].Dispatch)
	}

	// 2. `profileLabelTargets.compatible` drops lower-layer multi-tag model pin (`@roast+design=opus` paired
	//    with `@roast+design.harness=claude`) when higher layer reassigns `@design+roast.harness=codex`.
	rpReassigned, err := wf.ResolveProfile("codex-design-roast", def.Name(), wf.ProfileLookupOptions{
		Workspace:             ws,
		Env:                   func(k string) string { return env[k] },
		BuiltinProfiles:       builtins,
		BuiltinProfilesOrigin: "combo-app",
	})
	if err != nil {
		t.Fatalf("ResolveProfile(codex-design-roast): %v", err)
	}
	for _, r := range rpReassigned.LabelRules {
		if r.Attr == wf.LabelRuleModel && fmt.Sprint(r.Selector()) == "[design roast]" {
			t.Fatalf("compatible failed to drop lower-layer @design+roast=opus after harness switch to codex: %+v", rpReassigned.LabelRules)
		}
	}

	// 3. `profiles --show` provenance tracks canonical multi-tag selector `design+roast`.
	showCode, showOut, showErr := runProfileCLI(cfg, env, "profiles", "--show", "claude-codex", "--workflow", def.Name(), "--workspace", ws, "--json")
	if showCode != 0 {
		t.Fatalf("profiles --show exited %d: %s", showCode, showErr)
	}
	var shown struct {
		Fields []struct {
			Field     []string           `json:"field"`
			Source    wf.ProfileLayerRef `json:"source"`
			Overrides []wf.ProfileLayerRef
		} `json:"fields"`
	}
	if err := json.Unmarshal([]byte(showOut), &shown); err != nil {
		t.Fatalf("profiles --show decode: %v\n%s", err, showOut)
	}
	var foundModelField bool
	for _, f := range shown.Fields {
		if len(f.Field) == 3 && f.Field[0] == "label_rules" && f.Field[1] == "design+roast" && f.Field[2] == "model" {
			foundModelField = true
			if f.Source.Name != "claude-codex" || len(f.Overrides) != 1 || f.Overrides[0].Name != "multi-frontier" {
				t.Fatalf("design+roast model provenance = %+v", f)
			}
		}
	}
	if !foundModelField {
		t.Fatalf("profiles --show missing label_rules.design+roast.model provenance: %+v", shown.Fields)
	}
}
