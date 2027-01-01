package wf_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/alepar/super/form"
	hn "github.com/alepar/super/harness"
	"github.com/alepar/super/wf"
)

type (
	profCompState struct{}
	profAskState  struct{}
	profDoneState struct{}
	profStopState struct{}
)

type profDepth string
type profRetries int

type profOptions struct {
	Depth   profDepth   `json:"depth,omitempty"`
	Fast    bool        `json:"fast,omitempty"`
	Retries profRetries `json:"retries,omitempty"`
}

type profComputed struct {
	Line string `json:"line"`
}

type profOutput struct {
	Summary string `json:"summary"`
}

func buildProfileConfigDef(name string) *wf.Def {
	d := wf.New(name)
	wf.NewEnum(d, "prof-depth", profDepth(""), profDepth("reg-depth"), profDepth("base-depth"), profDepth("cli-depth"))
	wf.NewEnum(d, "prof-retries", profRetries(0), profRetries(1), profRetries(3))
	optsRef := wf.Options[profOptions](d)
	modeParam := d.Param("roast-mode").Alias("old-roast-mode")
	keyParam := d.Param("key")
	d.RunKey(keyParam)

	comp := wf.NewCompute[profCompState, profComputed](d, func(c wf.Ctx) (profComputed, error) {
		opts := wf.OptionsOf(c, optsRef)
		return profComputed{
			Line: fmt.Sprintf("mode=%s depth=%s fast=%v retries=%d",
				c.Param(modeParam), opts.Depth, opts.Fast, opts.Retries),
		}, nil
	})
	ask := wf.NewAgent[profAskState, profOutput](d)
	ask.Labels("design")
	done := wf.NewTerminal[profDoneState](d, wf.Success)
	stop := wf.NewTerminal[profStopState](d, wf.Stopped)
	d.OnFailure(wf.Blocked, stop)

	comp.Then(comp.To(ask, "computed"))
	ask.Spec(
		wf.PromptText("config: {cfg.line}", wf.As("cfg", wf.Out(comp))),
		wf.Retry[profAskState](wf.Const(1), ask.To(stop, "stopped")),
	)
	ask.Dispatch(wf.ModelTier(wf.TierStrong))
	next := ask.To(done, "ok")
	ask.Route(func(profOutput, wf.Ctx) wf.Edge[profAskState] { return next }, next)
	return d
}

func writeProfileTOML(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func runProfileCLI(cfg wf.MainConfig, env map[string]string, args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	envFn := func(k string) string { return env[k] }
	code := wf.CLIWithEnv(cfg, args, &out, &errb, envFn)
	return code, out.String(), errb.String()
}

func TestProfileXDGConfigIsolation(t *testing.T) {
	xdg := os.Getenv("XDG_CONFIG_HOME")
	if xdg == "" {
		t.Fatal("TestMain did not set XDG_CONFIG_HOME")
	}
	if home := os.Getenv("HOME"); home != "" && strings.HasPrefix(xdg, filepath.Join(home, ".config")) {
		t.Fatalf("XDG_CONFIG_HOME = %q points inside real HOME %q", xdg, home)
	}

	// Even if HOME/.config/super/profiles.toml contains invalid TOML,
	// an isolated XDG_CONFIG_HOME in CLIWithEnv prevents reading HOME/.config.
	fakeHome := t.TempDir()
	isolatedXDG := t.TempDir()
	writeProfileTOML(t, filepath.Join(fakeHome, ".config", "super", "profiles.toml"), "not valid toml ===\n")

	def := buildProfileConfigDef("iso-wf")
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: def}}}
	ws, state := t.TempDir(), t.TempDir()
	code, _, errOut := runProfileCLI(cfg, map[string]string{
		"HOME":            fakeHome,
		"XDG_CONFIG_HOME": isolatedXDG,
		"CLAUDECODE":      "1",
	}, "run", "iso-wf", "--workspace", ws, "--state-dir", state, "--param", "key=k1", "--param", "roast-mode=quick")
	if code != 0 {
		t.Fatalf("isolated XDG_CONFIG_HOME run failed (%d): %s", code, errOut)
	}

	// When XDG_CONFIG_HOME is unset, HOME/.config/super/profiles.toml IS consulted and fails fast on invalid TOML.
	code2, _, errOut2 := runProfileCLI(cfg, map[string]string{
		"HOME":       fakeHome,
		"CLAUDECODE": "1",
	}, "run", "iso-wf", "--workspace", ws, "--state-dir", state, "--param", "key=k2", "--param", "roast-mode=quick")
	if code2 != 2 || !strings.Contains(errOut2, filepath.Join(fakeHome, ".config", "super", "profiles.toml")) {
		t.Fatalf("expected invalid HOME profiles.toml refusal (exit 2), got %d: %s", code2, errOut2)
	}
}

func TestProfileLookupOrderShadowsAndSubcommand(t *testing.T) {
	ws := t.TempDir()
	xdg := t.TempDir()
	userFile := filepath.Join(xdg, "super", "profiles.toml")
	repoFile := filepath.Join(ws, ".super", "profiles.toml")

	writeProfileTOML(t, userFile, `
default = "shared"

[profiles.shared]
description = "user version"
model_map = ["strong=opus"]
params = { roast-mode = "user-deep", extra-user-param = "must-not-bleed" }

[profiles.user-only]
description = "only in user config"
model_map = ["strong=sonnet"]
`)
	writeProfileTOML(t, repoFile, `
default = "shared"

[profiles.shared]
description = "repo version"
model_map = ["strong=haiku"]
params = { roast-mode = "repo-quick" }

[profiles.repo-only]
description = "only in repo config"
model_map = ["strong=haiku"]
params = { roast-mode = "repo-only-mode" }
`)

	def := buildProfileConfigDef("feat")
	cfg := wf.MainConfig{
		Binary:          "super",
		RepoProfilePath: wf.DefaultRepoProfilePath,
		Defs:            []wf.Registration{{Def: def}},
	}
	env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}

	// 1. The project profile shadows the same-name user profile without a base.
	resolved, err := wf.ResolveProfile("", "feat", wf.ProfileLookupOptions{
		Workspace:       ws,
		RepoProfilePath: cfg.RepoProfilePath,
		Env:             func(k string) string { return env[k] },
	})
	if err != nil || resolved == nil {
		t.Fatalf("ResolveProfile default: (%+v, %v)", resolved, err)
	}
	if resolved.Name != "shared" || resolved.Source != "shared-project" || resolved.ModelMap["strong"] != "haiku" {
		t.Fatalf("resolved = %+v, want project 'shared' with strong=haiku", resolved)
	}
	if _, bled := resolved.Params["extra-user-param"]; bled {
		t.Fatalf("user params bled into standalone project profile: %+v", resolved.Params)
	}

	// 2. A differently named project profile can be selected explicitly.
	repoResolved, err := wf.ResolveProfile("repo-only", "feat", wf.ProfileLookupOptions{
		Workspace:       ws,
		RepoProfilePath: cfg.RepoProfilePath,
		Env:             func(k string) string { return env[k] },
	})
	if err != nil || repoResolved == nil || repoResolved.Source != "shared-project" || repoResolved.ModelMap["strong"] != "haiku" {
		t.Fatalf("ResolveProfile(repo-only) = (%+v, %v)", repoResolved, err)
	}

	// 3. Built-in `profiles` subcommand works across all 3 spellings:
	// `workflow profiles`, `super profiles`, and `super wf profiles`.
	multiCfg := cfg
	multiCfg.Binary = ""
	for _, tc := range []struct {
		name string
		cfg  wf.MainConfig
		args []string
	}{
		{"workflow profiles", multiCfg, []string{"profiles", "--workspace", ws}},
		{"super profiles", cfg, []string{"profiles", "--workspace", ws}},
		{"super wf profiles", cfg, []string{"wf", "profiles", "--workspace", ws}},
	} {
		code, out, errOut := runProfileCLI(tc.cfg, env, tc.args...)
		if code != 0 {
			t.Fatalf("%s exited %d: %s", tc.name, code, errOut)
		}
		for _, want := range []string{
			userFile,
			repoFile,
			"shared-project",
			"shared-user",
			"shared",
			"shadows",
			"repo-only",
			"user-only",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("%s output missing %q:\n%s", tc.name, want, out)
			}
		}

		jArgs := append(slices.Clone(tc.args), "--json")
		jCode, jOut, jErr := runProfileCLI(tc.cfg, env, jArgs...)
		if jCode != 0 {
			t.Fatalf("%s --json exited %d: %s", tc.name, jCode, jErr)
		}
		var cat wf.ProfileCatalog
		if err := json.Unmarshal([]byte(jOut), &cat); err != nil {
			t.Fatalf("%s --json decode: %v\n%s", tc.name, err, jOut)
		}
		if cat.Default != "shared" || cat.DefaultSource != "shared-project" {
			t.Fatalf("%s catalog = %+v", tc.name, cat)
		}
		var sawShadow bool
		for _, p := range cat.Profiles {
			if p.Name == "shared" && p.Shadows == userFile && p.ShadowsSource == "shared-user" && p.ActiveDefault {
				sawShadow = true
			}
		}
		if !sawShadow {
			t.Errorf("%s catalog did not report shadow on 'shared': %+v", tc.name, cat.Profiles)
		}
	}

	// 4. Explicit --profile-file loads ONLY that file and errors if missing.
	explicitFile := filepath.Join(t.TempDir(), "custom.toml")
	writeProfileTOML(t, explicitFile, `
default = "custom"
[profiles.custom]
model_map = ["strong=sonnet"]
`)
	code, jOut, errOut := runProfileCLI(multiCfg, env, "profiles", "--profile-file", explicitFile, "--workspace", ws, "--json")
	if code != 0 {
		t.Fatalf("profiles --profile-file exited %d: %s", code, errOut)
	}
	var flagCat wf.ProfileCatalog
	if err := json.Unmarshal([]byte(jOut), &flagCat); err != nil {
		t.Fatal(err)
	}
	if flagCat.Default != "custom" || flagCat.DefaultSource != "flag" {
		t.Fatalf("--profile-file default: %+v", flagCat)
	}
	for _, source := range flagCat.Searched {
		if source.Path != "" && source.Path != explicitFile {
			t.Fatalf("--profile-file leaked a discovered file: %+v", source)
		}
	}

	missingCode, _, missingErr := runProfileCLI(multiCfg, env, "profiles", "--profile-file", filepath.Join(t.TempDir(), "missing.toml"))
	if missingCode != 2 || !strings.Contains(missingErr, "missing.toml") {
		t.Fatalf("missing --profile-file expected exit 2, got %d: %s", missingCode, missingErr)
	}
}

func TestProfileDefaultOptOutsAndFlagExclusions(t *testing.T) {
	ws := t.TempDir()
	xdg := t.TempDir()
	userFile := filepath.Join(xdg, "super", "profiles.toml")
	repoFile := filepath.Join(ws, ".super", "profiles.toml")

	// Project sets default = "none", suppressing the user default.
	writeProfileTOML(t, userFile, `default = "repo-prof"
[profiles.repo-prof]
model_map = ["strong=sonnet"]
`)
	writeProfileTOML(t, repoFile, `
default = "none"
[profiles.repo-prof]
model_map = ["strong=haiku"]
params = { roast-mode = "from-repo" }
`)

	def := buildProfileConfigDef("optout-wf")
	cfg := wf.MainConfig{Defs: []wf.Registration{{
		Def: def,
		Params: []wf.ParamSpec{
			{Name: "key", Required: true, Value: "<id>"},
			{Name: "roast-mode", Value: "reg-default"},
		},
	}}}
	env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}

	catCode, catText, _ := runProfileCLI(cfg, env, "profiles", "--workspace", ws)
	if catCode != 0 || !strings.Contains(catText, "none") || !strings.Contains(catText, "shared-project") {
		t.Fatalf("profiles output did not show disabled default:\n%s", catText)
	}

	state := t.TempDir()
	code, out, errOut := runProfileCLI(cfg, env, "run", "optout-wf", "--workspace", ws, "--state-dir", state, "--param", "key=r1")
	if code != 0 {
		t.Fatalf("run with project default=none failed (%d): %s", code, errOut)
	}
	if strings.Contains(errOut, "using profile") {
		t.Errorf("expected no profile applied when project default=\"none\", stderr:\n%s", errOut)
	}
	runID := strings.TrimSpace(out)
	_, statusJSON, _ := runProfileCLI(cfg, env, "status", runID, "--state-dir", state, "--json")
	var st wf.RunStatus
	if err := json.Unmarshal([]byte(statusJSON), &st); err != nil {
		t.Fatal(err)
	}
	if st.Profile != "" || st.Models.Models["strong"] != "opus" {
		t.Fatalf("project default=\"none\" did not suppress user default: Profile=%q Models=%+v", st.Profile, st.Models)
	}

	// Explicit --profile repo-prof still works even when project default = "none".
	code2, out2, errOut2 := runProfileCLI(cfg, env, "run", "optout-wf", "--workspace", ws, "--state-dir", state, "--param", "key=r2", "--profile", "repo-prof")
	if code2 != 0 || !strings.Contains(errOut2, `note: using profile "repo-prof" (shared-project: `+repoFile) {
		t.Fatalf("explicit --profile repo-prof failed (%d): %s", code2, errOut2)
	}
	_, statusJSON2, _ := runProfileCLI(cfg, env, "status", strings.TrimSpace(out2), "--state-dir", state, "--json")
	var st2 wf.RunStatus
	if err := json.Unmarshal([]byte(statusJSON2), &st2); err != nil {
		t.Fatal(err)
	}
	if st2.Profile != "repo-prof" || st2.Models.Models["strong"] != "haiku" {
		t.Fatalf("explicit --profile repo-prof status: Profile=%q Models=%+v", st2.Profile, st2.Models)
	}

	// --no-profile and --profile none bypass a malformed project file.
	writeProfileTOML(t, repoFile, "invalid = [\n")
	for i, optOutArgs := range [][]string{{"--no-profile"}, {"--profile", "none"}} {
		args := append([]string{"run", "optout-wf", "--workspace", ws, "--state-dir", state, "--param", fmt.Sprintf("key=opt-%d", i)}, optOutArgs...)
		c, o, e := runProfileCLI(cfg, env, args...)
		if c != 0 || strings.Contains(e, "using profile") {
			t.Fatalf("opt-out %v failed (%d): %s", optOutArgs, c, e)
		}
		_, sj, _ := runProfileCLI(cfg, env, "status", strings.TrimSpace(o), "--state-dir", state, "--json")
		var s wf.RunStatus
		if err := json.Unmarshal([]byte(sj), &s); err != nil {
			t.Fatal(err)
		}
		if s.Profile != "" || s.Models.Models["strong"] != "opus" {
			t.Errorf("opt-out %v applied repo profile: Profile=%q Models=%+v", optOutArgs, s.Profile, s.Models)
		}
	}

	writeProfileTOML(t, repoFile, "[profiles.repo-prof]\n")
	// Mutual-exclusion & missing-default refusals (all exit 2).
	noDefaultFile := filepath.Join(t.TempDir(), "nodef.toml")
	writeProfileTOML(t, noDefaultFile, "[profiles.p]\nmodel_map = [\"strong=sonnet\"]\n")
	badFlagCases := []struct {
		name string
		args []string
		want string
	}{
		{"no-profile + profile", []string{"--no-profile", "--profile", "repo-prof"}, "exclusive"},
		{"no-profile + profile-file", []string{"--no-profile", "--profile-file", noDefaultFile}, "cannot be combined"},
		{"profile none + profile-file", []string{"--profile", "none", "--profile-file", noDefaultFile}, "cannot be combined"},
		{"profile-file without default or profile", []string{"--profile-file", noDefaultFile}, "sets no default profile"},
		{"unknown profile lists available", []string{"--profile", "does-not-exist"}, "repo-prof"},
	}
	for i, tc := range badFlagCases {
		args := append([]string{"run", "optout-wf", "--workspace", ws, "--state-dir", state, "--param", fmt.Sprintf("key=bad-%d", i)}, tc.args...)
		c, _, e := runProfileCLI(cfg, env, args...)
		if c != 2 || !strings.Contains(e, tc.want) {
			t.Errorf("%s: got exit %d stderr %q, want exit 2 containing %q", tc.name, c, e, tc.want)
		}
	}
}

func TestProfileStrictTOMLValidation(t *testing.T) {
	def := buildProfileConfigDef("strict-wf")
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: def}}}
	ws, state := t.TempDir(), t.TempDir()
	env := map[string]string{"XDG_CONFIG_HOME": t.TempDir(), "CLAUDECODE": "1"}

	cases := []struct {
		name string
		toml string
		want string
	}{
		{
			name: "unknown top-level key",
			toml: `bogus_top = 1`,
			want: "unrecognized key(s): bogus_top",
		},
		{
			name: "unknown profile key",
			toml: "[profiles.p]\nunknown_field = true\n",
			want: "profiles.p.unknown_field",
		},
		{
			name: "unknown headless key",
			toml: "[profiles.p.headless]\nmade_up_knob = \"x\"\n",
			want: "profiles.p.headless.made_up_knob",
		},
		{
			name: "unknown workflow key",
			toml: "[profiles.p.workflows.strict-wf]\nextra_key = 42\n",
			want: "profiles.p.workflows.strict-wf.extra_key",
		},
		{
			name: "reserved profile name none",
			toml: "[profiles.none]\ndescription = \"bad\"\n",
			want: "reserved for profile opt-out",
		},
		{
			name: "invalid profile name",
			toml: "[profiles.\"-bad\"]\ndescription = \"bad\"\n",
			want: "invalid profile name",
		},
		{
			name: "invalid sandbox mode",
			toml: "default = \"p\"\n[profiles.p.headless]\nsandbox = \"yolo\"\n",
			want: "unknown headless sandbox",
		},
		{
			name: "invalid role sandbox mode",
			toml: "default = \"p\"\n[profiles.p.headless.roles.critique]\nsandbox = \"yolo\"\n",
			want: "roles.critique: unknown headless sandbox",
		},
		{
			name: "agy family_homes refused with family_bins hint",
			toml: "default = \"p\"\n[profiles.p.headless]\nfamily_homes = { agy = \"/abs/agy-home\" }\n",
			want: "isolate agy accounts with --family-bin agy=<wrapper> (or family_bins.agy in profiles.toml)",
		},
		{
			name: "relative mcp path refused",
			toml: "default = \"p\"\n[profiles.p.headless]\nmcp = \"only:rel/mcp.json\"\n",
			want: "want default, none, only:<absolute-path>, or add:<absolute-path>",
		},
		{
			name: "duplicate keys inside one model_map slice",
			toml: "default = \"p\"\n[profiles.p]\nmodel_map = [\"@design=opus\", \"@design=sonnet\"]\n",
			want: "maps \"@design\" twice",
		},
		{
			name: "unknown field in typed options",
			toml: "default = \"p\"\n[profiles.p]\nmodel_map = [\"strong=sonnet\"]\n[profiles.p.options]\nno_such_option = true\n",
			want: "unknown field \"no_such_option\"",
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pf := filepath.Join(t.TempDir(), "bad.toml")
			writeProfileTOML(t, pf, tc.toml)
			code, _, errOut := runProfileCLI(cfg, env,
				"run", "strict-wf",
				"--workspace", ws,
				"--state-dir", state,
				"--profile-file", pf,
				"--profile", "p",
				"--param", fmt.Sprintf("key=k-%d", i),
			)
			if code != 2 || !strings.Contains(errOut, tc.want) || !strings.Contains(errOut, pf) {
				t.Fatalf("got exit %d stderr:\n%s\nwant exit 2 naming %q and %q", code, errOut, pf, tc.want)
			}
		})
	}
}

func TestProfileWorkflowScopedOverridesParamsOptionsAndCLILayering(t *testing.T) {
	defA := buildProfileConfigDef("wf-alpha")
	defB := buildProfileConfigDef("wf-beta")
	cfg := wf.MainConfig{
		Defs: []wf.Registration{
			{
				Def:            defA,
				DefaultOptions: profOptions{Depth: "reg-depth", Fast: false, Retries: 1},
				Params: []wf.ParamSpec{
					{Name: "key", Required: true, Value: "<id>"},
					{Name: "roast-mode", Value: "reg-mode"},
				},
			},
			{
				Def:            defB,
				DefaultOptions: profOptions{Depth: "reg-depth", Fast: false, Retries: 1},
				Params: []wf.ParamSpec{
					{Name: "key", Required: true, Value: "<id>"},
					{Name: "roast-mode", Value: "reg-mode"},
				},
			},
		},
	}

	ws, state, xdg := t.TempDir(), t.TempDir(), t.TempDir()
	userFile := filepath.Join(xdg, "super", "profiles.toml")
	writeProfileTOML(t, userFile, `
default = "team"

[profiles.team]
model_map = ["@design=sonnet", "strong=opus"]
params = { roast-mode = "base-mode" }

[profiles.team.options]
depth = "base-depth"
retries = 3

[profiles.team.headless]
subscription_only = true
mcp = "none"
sandbox = "workspace-write"

[profiles.team.headless.roles.design]
sandbox = "read-only"

[profiles.team.workflows.wf-alpha]
model_map = ["@design=haiku"]
params = { roast-mode = "alpha-mode" }

[profiles.team.workflows.wf-alpha.options]
fast = true

[profiles.team.workflows.wf-alpha.headless]
sandbox = "off"
`)

	env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}

	// 1. wf-alpha gets base + workflows.wf-alpha overrides merged cleanly.
	code, out, errOut := runProfileCLI(cfg, env, "run", "wf-alpha", "--workspace", ws, "--state-dir", state, "--param", "key=a1")
	if code != 0 {
		t.Fatalf("run wf-alpha failed (%d): %s", code, errOut)
	}
	runA1 := strings.TrimSpace(out)
	_, nextJSON, _ := runProfileCLI(cfg, env, "next", runA1, "1", "--state-dir", state, "--json")
	var ins []wf.Instruction
	if err := json.Unmarshal([]byte(nextJSON), &ins); err != nil || len(ins) != 1 {
		t.Fatalf("next wf-alpha: %v %s", err, nextJSON)
	}
	if ins[0].Dispatch.Model != "haiku" {
		t.Errorf("wf-alpha @design model = %q, want haiku", ins[0].Dispatch.Model)
	}
	_, promptOut, promptErr := runProfileCLI(cfg, map[string]string{
		"XDG_CONFIG_HOME":        xdg,
		"CLAUDECODE":             "1",
		"CLAUDE_CODE_SESSION_ID": "child-a1",
	}, "prompt", runA1, "--claim", ins[0].Claim, "--state-dir", state, "--json")
	if !strings.Contains(promptOut, "mode=alpha-mode depth=base-depth fast=true retries=3") {
		t.Fatalf("wf-alpha prompt did not reflect merged profile params/options:\n%s\nerr:%s", promptOut, promptErr)
	}

	// 2. wf-beta gets base profile without wf-alpha's scoped overrides.
	codeB, outB, errB := runProfileCLI(cfg, env, "run", "wf-beta", "--workspace", ws, "--state-dir", state, "--param", "key=b1")
	if codeB != 0 {
		t.Fatalf("run wf-beta failed (%d): %s", codeB, errB)
	}
	runB1 := strings.TrimSpace(outB)
	_, nextB, _ := runProfileCLI(cfg, env, "next", runB1, "1", "--state-dir", state, "--json")
	var insB []wf.Instruction
	if err := json.Unmarshal([]byte(nextB), &insB); err != nil || len(insB) != 1 {
		t.Fatalf("next wf-beta: %v %s", err, nextB)
	}
	if insB[0].Dispatch.Model != "sonnet" {
		t.Errorf("wf-beta @design model = %q, want sonnet", insB[0].Dispatch.Model)
	}
	_, promptB, _ := runProfileCLI(cfg, map[string]string{
		"XDG_CONFIG_HOME":        xdg,
		"CLAUDECODE":             "1",
		"CLAUDE_CODE_SESSION_ID": "child-b1",
	}, "prompt", runB1, "--claim", insB[0].Claim, "--state-dir", state, "--json")
	if !strings.Contains(promptB, "mode=base-mode depth=base-depth fast=false retries=3") {
		t.Fatalf("wf-beta prompt did not reflect base profile params/options:\n%s", promptB)
	}

	// 3. CLI flags override every layer: --param, --options, --model-map (dedup!),
	// --subscription-only=false, --headless-mcp default, --headless-role-sandbox.
	cliOptsFile := filepath.Join(t.TempDir(), "opts.json")
	if err := os.WriteFile(cliOptsFile, []byte(`{"depth":"cli-depth"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	codeC, outC, errC := runProfileCLI(cfg, env,
		"run", "wf-alpha",
		"--workspace", ws,
		"--state-dir", state,
		"--param", "key=a2",
		"--param", "roast-mode=cli-mode",
		"--options", cliOptsFile,
		"--model-map", "@design=opus,strong=sonnet",
		"--subscription-only=false",
		"--headless-mcp", "default",
		"--headless-role-sandbox", "design=inherit",
	)
	if codeC != 0 {
		t.Fatalf("run wf-alpha with CLI overrides failed (%d): %s", codeC, errC)
	}
	runA2 := strings.TrimSpace(outC)
	_, jText, _ := runProfileCLI(cfg, env, "journal", runA2, "--state-dir", state)
	var firstRec struct {
		Data wf.RunStartedData `json:"Data"`
	}
	firstLine, _, _ := strings.Cut(jText, "\n")
	if err := json.Unmarshal([]byte(firstLine), &firstRec); err != nil {
		t.Fatal(err)
	}
	if firstRec.Data.Profile != "team" {
		t.Errorf("RunStartedData.Profile = %q, want team", firstRec.Data.Profile)
	}
	if firstRec.Data.ModelMap["strong"] != "sonnet" {
		t.Errorf("CLI --model-map strong = %q, want sonnet", firstRec.Data.ModelMap["strong"])
	}
	if len(firstRec.Data.LabelRules) != 1 || firstRec.Data.LabelRules[0].Value != "opus" {
		t.Errorf("deduped LabelRules = %+v, want single @design=opus", firstRec.Data.LabelRules)
	}
	if firstRec.Data.Headless == nil || firstRec.Data.Headless.SubscriptionOnly || firstRec.Data.Headless.Tools.MCP.Mode != wf.MCPModeDefault {
		t.Errorf("CLI overrides failed: Headless = %+v", firstRec.Data.Headless)
	}
	if firstRec.Data.Headless.RoleSandbox["design"] != hn.SandboxInherit {
		t.Errorf("CLI --headless-role-sandbox override = %q, want inherit", firstRec.Data.Headless.RoleSandbox["design"])
	}

	_, nextC, _ := runProfileCLI(cfg, env, "next", runA2, "1", "--state-dir", state, "--json")
	var insC []wf.Instruction
	if err := json.Unmarshal([]byte(nextC), &insC); err != nil || len(insC) != 1 {
		t.Fatal(err)
	}
	_, promptC, _ := runProfileCLI(cfg, map[string]string{
		"XDG_CONFIG_HOME":        xdg,
		"CLAUDECODE":             "1",
		"CLAUDE_CODE_SESSION_ID": "child-a2",
	}, "prompt", runA2, "--claim", insC[0].Claim, "--state-dir", state, "--json")
	if !strings.Contains(promptC, "mode=cli-mode depth=cli-depth fast=true retries=3") {
		t.Fatalf("CLI override prompt mismatch:\n%s", promptC)
	}
}

func TestProfileCrossHarnessBarrierLiveAttachAndResumeSafety(t *testing.T) {
	type (
		roastState struct{}
		endState   struct{}
		haltState  struct{}
	)
	d := wf.New("roast-wf")
	key := d.Param("key")
	d.RunKey(key)
	a := wf.NewAgent[roastState, clAnswer](d)
	a.Labels("roast", "roast-design")
	done := wf.NewTerminal[endState](d, wf.Success)
	stop := wf.NewTerminal[haltState](d, wf.Stopped)
	d.OnFailure(wf.Blocked, stop)
	a.Spec(wf.PromptText("Review design."), wf.Retry[roastState](wf.Const(1), a.To(stop, "stop")))
	a.Dispatch(wf.ModelTier(wf.TierStrong))
	next := a.To(done, "ok")
	a.Route(func(clAnswer, wf.Ctx) wf.Edge[roastState] { return next }, next)

	const appPath = "my-app/profiles.toml"
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: d}}, UserProfilePath: appPath}
	ws, state, xdg := t.TempDir(), t.TempDir(), t.TempDir()

	// Seed CODEX_HOME models_cache.json with gpt-5.4 so live model discovery is exercised!
	codexHome := t.TempDir()
	if err := os.WriteFile(filepath.Join(codexHome, "models_cache.json"), []byte(`{"models":[{"slug":"gpt-5.4"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CODEX_HOME", codexHome)
	hn.ResetModelDiscoveryCache()

	userFile := filepath.Join(xdg, appPath)
	writeProfileTOML(t, userFile, `
default = "codex-roast"

[profiles.codex-roast]
model_map = ["@roast.harness=codex", "@roast=gpt-5.4"]

[profiles.claude-switch]
[profiles.claude-switch.workflows.roast-wf]
model_map = ["@roast-design.harness=claude", "@roast-design=sonnet"]

[profiles.bad-codex-model]
model_map = ["@roast.harness=codex", "@roast=gpt-nonexistent-99"]
`)
	env := map[string]string{"XDG_CONFIG_HOME": xdg, "CODEX_HOME": codexHome, "CLAUDECODE": "1"}

	// 1. Early live model discovery rejects bad-codex-model at `run` (exit 2).
	badCode, _, badErr := runProfileCLI(cfg, env, "run", "roast-wf", "--workspace", ws, "--state-dir", state, "--param", "key=bad", "--profile", "bad-codex-model")
	if badCode != 2 || !strings.Contains(badErr, "gpt-nonexistent-99") {
		t.Fatalf("expected live model discovery failure at run (exit 2), got %d: %s", badCode, badErr)
	}

	// 2. CLI overrides @roast-design.harness=claude WITHOUT specifying a model while
	// profile sets @roast.harness=codex,@roast=gpt-5.4 -> cross-harness barrier prevents
	// @roast=gpt-5.4 from bleeding onto claude, so claude uses its own TierStrong (opus)!
	code, out, errOut := runProfileCLI(cfg, env,
		"run", "roast-wf",
		"--workspace", ws,
		"--state-dir", state,
		"--param", "key=r1",
		"--model-map", "@roast-design.harness=claude",
	)
	if code != 0 {
		t.Fatalf("cross-harness CLI override failed (%d): %s", code, errOut)
	}
	runID := strings.TrimSpace(out)

	// 3. Re-attaching to live run `r1` WITHOUT explicit --profile or --model-map
	// succeeds even though implicit default profile ("codex-roast") has a different map!
	reCode, reOut, reErr := runProfileCLI(cfg, env, "run", "roast-wf", "--workspace", ws, "--state-dir", state, "--param", "key=r1")
	if reCode != 0 || strings.TrimSpace(reOut) != runID {
		t.Fatalf("implicit default broke live re-attach (%d): out=%q err=%s", reCode, reOut, reErr)
	}
	// Passing an explicit conflicting --profile on live re-attach DOES fail fast (exit 2).
	mismatchCode, _, mismatchErr := runProfileCLI(cfg, env, "run", "roast-wf", "--workspace", ws, "--state-dir", state, "--param", "key=r1", "--profile", "codex-roast")
	if mismatchCode != 2 || !strings.Contains(mismatchErr, "already running with --model-map") {
		t.Fatalf("explicit conflicting --profile on live attach expected exit 2, got %d: %s", mismatchCode, mismatchErr)
	}

	// 4. Stop run and verify `resume` without --profile does NOT auto-apply default ("codex-roast")!
	if c, _, e := runProfileCLI(cfg, env, "stop", runID, "--state-dir", state, "--reason", "pause"); c != 0 {
		t.Fatalf("stop: %d %s", c, e)
	}
	opEnv := map[string]string{"XDG_CONFIG_HOME": xdg, "CODEX_HOME": codexHome} // operator plain shell
	if c, _, e := runProfileCLI(cfg, opEnv, "resume", runID, "--state-dir", state, "--operator", "op", "--reason", "keep"); c != 0 {
		t.Fatalf("resume without --profile failed (%d): %s", c, e)
	}
	_, next1, _ := runProfileCLI(cfg, env, "next", runID, "1", "--state-dir", state, "--json")
	var ins1 []wf.Instruction
	if err := json.Unmarshal([]byte(next1), &ins1); err != nil || len(ins1) != 1 {
		t.Fatalf("next after plain resume: %v %s", err, next1)
	}
	if ins1[0].Dispatch.Model != "opus" || ins1[0].Dispatch.Family != "" {
		t.Fatalf("resume without --profile clobbered existing model map: %+v", ins1[0].Dispatch)
	}

	// 5. Stop again; verify `resume --profile bad-codex-model` fails live model check (exit 2),
	// `resume --profile none` fails (exit 2), and `resume --profile claude-switch` applies workflow-scoped rules!
	if c, _, e := runProfileCLI(cfg, env, "stop", runID, "--state-dir", state, "--reason", "pause2"); c != 0 {
		t.Fatalf("stop2: %d %s", c, e)
	}
	if c, _, _ := runProfileCLI(cfg, opEnv, "resume", runID, "--state-dir", state, "--operator", "op", "--reason", "bad", "--profile", "none"); c != 2 {
		t.Fatalf("resume --profile none exited %d, want 2", c)
	}
	if c, _, e := runProfileCLI(cfg, opEnv, "resume", runID, "--state-dir", state, "--operator", "op", "--reason", "bad", "--profile", "bad-codex-model"); c != 2 || !strings.Contains(e, "gpt-nonexistent-99") {
		t.Fatalf("resume --profile bad-codex-model expected exit 2, got %d: %s", c, e)
	}
	if c, _, e := runProfileCLI(cfg, opEnv, "resume", runID, "--state-dir", state, "--operator", "op", "--reason", "switch", "--profile", "claude-switch"); c != 0 {
		t.Fatalf("resume --profile claude-switch failed (%d): %s", c, e)
	}
	_, stJSON, _ := runProfileCLI(cfg, env, "status", runID, "--state-dir", state, "--json")
	var st wf.RunStatus
	if err := json.Unmarshal([]byte(stJSON), &st); err != nil {
		t.Fatal(err)
	}
	if len(st.Models.LabelRules) != 2 || st.Models.LabelRules[1].Value != "sonnet" {
		t.Fatalf("resume --profile claude-switch did not apply workflow-scoped label rules: %+v", st.Models.LabelRules)
	}
}

// --- 3-Harness Headless End-to-End Integration Test (agy + claude + codex) ---

type (
	triDesignState      struct{}
	triCodeState        struct{}
	triRoastDesignState struct{}
	triRoastCodeState   struct{}
	triCritiqueState    struct{}
	triDoneState        struct{}
	triStopState        struct{}
)

func buildTriHarnessDef() *wf.Def {
	d := wf.New("tri-feature")
	goal := d.Param("goal")
	d.RunKey(goal)

	design := wf.NewAgent[triDesignState, clAnswer](d)
	design.Labels("design")

	code := wf.NewAgent[triCodeState, clAnswer](d)
	code.Labels("code")

	roastDesign := wf.NewAgent[triRoastDesignState, clAnswer](d)
	roastDesign.Labels("roast", "roast-design")

	roastCode := wf.NewAgent[triRoastCodeState, clAnswer](d)
	roastCode.Labels("roast", "roast-code")

	critique := wf.NewAgent[triCritiqueState, clAnswer](d)
	critique.Labels("critique")

	done := wf.NewTerminal[triDoneState](d, wf.Success)
	stop := wf.NewTerminal[triStopState](d, wf.Stopped)
	d.OnFailure(wf.Blocked, stop)
	d.OnFailure(wf.Unavailable, stop)

	design.Spec(wf.PromptText("Design {goal}."), wf.Retry[triDesignState](wf.Const(1), design.To(stop, "stop")))
	design.Dispatch(wf.ModelTier(wf.TierStrong))
	e1 := design.To(code, "designed")
	design.Route(func(clAnswer, wf.Ctx) wf.Edge[triDesignState] { return e1 }, e1)

	code.Spec(wf.PromptText("Implement {goal}."), wf.Retry[triCodeState](wf.Const(1), code.To(stop, "stop")))
	code.Dispatch(wf.ModelTier(wf.TierStrong), wf.Writable())
	e2 := code.To(roastDesign, "coded")
	code.Route(func(clAnswer, wf.Ctx) wf.Edge[triCodeState] { return e2 }, e2)

	roastDesign.Spec(wf.PromptText("Roast design."), wf.Retry[triRoastDesignState](wf.Const(1), roastDesign.To(stop, "stop")))
	roastDesign.Dispatch(wf.ModelTier(wf.TierStrong))
	e3 := roastDesign.To(roastCode, "roasted-design")
	roastDesign.Route(func(clAnswer, wf.Ctx) wf.Edge[triRoastDesignState] { return e3 }, e3)

	roastCode.Spec(wf.PromptText("Roast code."), wf.Retry[triRoastCodeState](wf.Const(1), roastCode.To(stop, "stop")))
	roastCode.Dispatch(wf.ModelTier(wf.TierStrong))
	e4 := roastCode.To(critique, "roasted-code")
	roastCode.Route(func(clAnswer, wf.Ctx) wf.Edge[triRoastCodeState] { return e4 }, e4)

	critique.Spec(wf.PromptText("Final critique."), wf.Retry[triCritiqueState](wf.Const(1), critique.To(stop, "stop")))
	critique.Dispatch(wf.ModelTier(wf.TierStrong))
	e5 := critique.To(done, "approved")
	critique.Route(func(clAnswer, wf.Ctx) wf.Edge[triCritiqueState] { return e5 }, e5)

	return d
}

func triHarnessMainConfig() wf.MainConfig {
	return wf.MainConfig{
		Defs: []wf.Registration{{Def: buildTriHarnessDef()}},
	}
}

type triChildLaunchRecord struct {
	Harness string   `json:"harness"`
	Argv    []string `json:"argv"`
	Env     []string `json:"env"`
	Cwd     string   `json:"cwd"`
}

func triHarnessTestMain() int {
	mode := os.Getenv("WF_TEST_TRI_HARNESS")
	if mode == "cli" {
		wf.TrustSessionlessCallers = true
		return fixtureCLI(triHarnessMainConfig(), os.Args[1:], os.Stdout, os.Stderr)
	}
	name := mode
	args := os.Args[1:]
	recDir := os.Getenv("WF_TEST_TRI_REC_DIR")
	joined := strings.Join(args, " ")

	switch {
	case joined == "--version":
		switch name {
		case "agy":
			fmt.Println("agy version 1.6.4")
		case "claude":
			fmt.Println("claude 2.1.0")
		case "codex":
			fmt.Println("codex 0.179.0")
		}
		return 0
	case name == "agy" && joined == "login --status":
		fmt.Println("Signed in as tri@example.com (Google OAuth).")
		return 0
	case name == "agy" && joined == "models":
		fmt.Printf("Fetching available models...\ngemini-4-neon-high\tGemini Neon (High)\ngemini-4-carbon-high\tGemini Carbon (High)\n")
		return 0
	case name == "agy" && joined == "acp --help":
		// Use direct print-mode transport so plain brief stdin and --settings/--sandbox argv assertions apply directly.
		return 1
	case name == "claude" && joined == "auth status":
		fmt.Println(`{"loggedIn":true,"authMethod":"claude.ai"}`)
		return 0
	case name == "claude" && joined == "--help":
		// Use direct one-shot pipe transport so plain brief stdin works without NDJSON stream-json handshake.
		return 1
	case name == "codex" && joined == "login status":
		fmt.Fprintln(os.Stderr, "Logged in using ChatGPT")
		return 0
	case name == "codex" && joined == "debug models":
		fmt.Println(`{"models":[{"slug":"gpt-5.4","visibility":"list"}]}`)
		return 0
	case name == "codex" && (joined == "exec fork --help" || joined == "exec resume --help"):
		fmt.Println("Usage: codex exec [fork|resume]")
		return 0
	case name == "codex" && joined == "app-server --help":
		// Use direct `codex exec --json` transport so `-s <sandbox>` and `-c mcp_servers.*` are directly observable in argv.
		return 1
	case name == "codex" && joined == "mcp list --json":
		fmt.Println(`[{"name":"ambient","enabled":true}]`)
		return 0
	}

	pid := os.Getpid()
	cwd, _ := os.Getwd()
	recBytes, _ := json.Marshal(triChildLaunchRecord{
		Harness: name,
		Argv:    args,
		Env:     os.Environ(),
		Cwd:     cwd,
	})
	if recDir != "" {
		_ = os.WriteFile(filepath.Join(recDir, fmt.Sprintf("launch-%d-%s.json", pid, name)), recBytes, 0o600)
	}

	switch name {
	case "agy":
		cid := fmt.Sprintf("agy-conv-%d", pid)
		os.Setenv("ANTIGRAVITY_CONVERSATION_ID", cid)
		os.Setenv("ANTIGRAVITY_APP_DATA_DIR", filepath.Join(recDir, "agy-data"))
		fmt.Printf("{\"event\":\"init\",\"conversation_id\":%q,\"init\":{\"conversation_id\":%q,\"model\":\"gemini-4-neon-high\"}}\n", cid, cid)
		fmt.Printf("{\"event\":\"step_update\",\"step_update\":{\"step_index\":0,\"state\":\"COMPLETE\",\"step_type\":\"agent_response\",\"text_delta\":\"ok\",\"usage\":{\"input_tokens\":120,\"output_tokens\":30,\"total_tokens\":150}}}\n")
		fmt.Printf("{\"event\":\"result\",\"result\":{\"status\":\"SUCCESS\",\"response\":\"ok\",\"num_turns\":1,\"usage\":{\"input_tokens\":120,\"output_tokens\":30,\"total_tokens\":150}}}\n")
	case "claude":
		os.Setenv("CLAUDECODE", "1")
		sid := fmt.Sprintf("claude-sess-%d", pid)
		if i := slices.Index(args, "--session-id"); i >= 0 && i+1 < len(args) {
			sid = args[i+1]
		}
		os.Setenv("CLAUDE_CODE_SESSION_ID", sid)
		fmt.Printf("{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":%q,\"mcp_servers\":[],\"tools\":[\"Bash\",\"Read\"]}\n", sid)
		fmt.Printf("{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"session_id\":%q,\"total_cost_usd\":0.05,\"usage\":{\"input_tokens\":200,\"output_tokens\":50}}\n", sid)
	case "codex":
		tid := fmt.Sprintf("codex-thread-%d", pid)
		os.Setenv("CODEX_THREAD_ID", tid)
		os.Setenv("CODEX_SESSION_ID", tid)
		fmt.Printf("{\"type\":\"thread.started\",\"thread_id\":%q}\n", tid)
		fmt.Printf("{\"type\":\"item.completed\",\"item\":{\"id\":\"m1\",\"type\":\"agent_message\",\"text\":\"ok\"}}\n")
		fmt.Printf("{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":300,\"cached_input_tokens\":100,\"output_tokens\":60}}\n")
	}

	promptBytes, _ := io.ReadAll(os.Stdin)
	promptText := string(promptBytes)

	runChildCLI := func(cliArgs []string, stdin io.Reader) error {
		bin, err := os.Executable()
		if err != nil {
			return err
		}
		cmd := exec.Command(bin, cliArgs...)
		cmd.Stdin = stdin
		cmd.Env = append(os.Environ(), "WF_TEST_TRI_HARNESS=cli")
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("%v: %s", err, out)
		}
		return nil
	}

	if m := regexp.MustCompile(`(?m)(\S+) (done \S+ --claim [0-9a-f]+ --stdin --state-dir \S+) <<'EOF'`).FindStringSubmatch(promptText); m != nil {
		if err := runChildCLI(strings.Fields(strings.Trim(m[2], "`'\".,")), strings.NewReader(`{"OK":true}`)); err != nil {
			fmt.Fprintln(os.Stderr, "tri fake done --stdin:", err)
			return 6
		}
		return 0
	}
	outPath := strings.Trim(regexp.MustCompile(`\S+/out/\S+`).FindString(promptText), "`'\".,")
	m := regexp.MustCompile(`(?m)(\S+) (done \S+ --claim [0-9a-f]+ --state-dir \S+)`).FindStringSubmatch(promptText)
	if outPath == "" || m == nil {
		fmt.Fprintln(os.Stderr, "tri fake could not locate output path or done command in prompt:\n", promptText)
		return 4
	}
	if err := os.WriteFile(outPath, []byte(`{"OK":true}`), 0o600); err != nil {
		fmt.Fprintln(os.Stderr, "tri fake write output:", err)
		return 5
	}
	if err := runChildCLI(strings.Fields(strings.Trim(m[2], "`'\".,")), nil); err != nil {
		fmt.Fprintln(os.Stderr, "tri fake done:", err)
		return 6
	}
	return 0
}

func TestTriHarnessProfileDrivenHeadlessRun(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("headless supervisor liveness reads /proc on linux")
	}

	root := t.TempDir()
	ws := filepath.Join(root, "ws")
	state := filepath.Join(root, "state")
	binDir := filepath.Join(root, "bin")
	recDir := filepath.Join(root, "records")
	xdgDir := filepath.Join(root, "xdg")
	codexHome := filepath.Join(root, "codex-home")
	claudeHome := filepath.Join(root, "claude-home")
	for _, dir := range []string{ws, state, binDir, recDir, xdgDir, codexHome, claudeHome} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	// Write scoped MCP config for @critique.
	critiqueMCP := filepath.Join(root, "critique-mcp.json")
	if err := os.WriteFile(critiqueMCP, []byte(`{"mcpServers":{"gamma":{"command":"echo","args":["hi"]}}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	selfBin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []string{"agy", "claude", "codex"} {
		script := fmt.Sprintf("#!/bin/sh\nWF_TEST_TRI_HARNESS=%s WF_TEST_TRI_REC_DIR=%q exec %q \"$@\"\n", h, recDir, selfBin)
		if err := os.WriteFile(filepath.Join(binDir, h), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("XDG_CONFIG_HOME", xdgDir)
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("CLAUDE_CONFIG_DIR", claudeHome)
	hn.ResetModelDiscoveryCache()
	hn.ResetCodexMCPListCache()
	hn.ResetCodexAppServerProbeCache()

	// Write user profiles.toml configuring the 3-harness run.
	profilePath := filepath.Join(xdgDir, "super", "profiles.toml")
	writeProfileTOML(t, profilePath, fmt.Sprintf(`
default = "tri-harness"

[profiles.tri-harness]
description = "agy for design/code, claude for roast-design, codex for roast-code/critique"
model_map = [
  "@design.harness=agy",
  "@design=gemini-4-neon-high",
  "@code.harness=agy",
  "@code=gemini-4-neon-high",
  "@roast-design.harness=claude",
  "@roast-design=opus",
  "@roast-code.harness=codex",
  "@roast-code=gpt-5.4",
  "@critique.harness=codex",
  "@critique=gpt-5.4",
]
params = { goal = "ship-profiles" }

[profiles.tri-harness.headless]
harness = "codex"
sandbox = "off"
subscription_only = true
family_homes = { claude = %q, codex = %q }
env_set = { WF_TEST_BASE_ONLY = "base", WF_TEST_WORKFLOW_LAYER = "base", HERDR_THREADS_CHILD = "profile" }

[profiles.tri-harness.workflows.tri-feature.headless]
env_set = { WF_TEST_WORKFLOW_LAYER = "workflow" }

[profiles.tri-harness.headless.roles.code]
mcp = "none"

[profiles.tri-harness.headless.roles.roast-code]
mcp = "none"

[profiles.tri-harness.headless.roles.critique]
mcp = "add:%s"
sandbox = "read-only"
`, claudeHome, codexHome, critiqueMCP))

	cfg := triHarnessMainConfig()
	env := map[string]string{
		"PATH":              os.Getenv("PATH"),
		"XDG_CONFIG_HOME":   xdgDir,
		"CODEX_HOME":        codexHome,
		"CLAUDE_CONFIG_DIR": claudeHome,
		"HOME":              root,
	}

	t.Setenv("HERDR_PANE_ID", "fixture-pane")
	t.Setenv("HERDR_THREADS_CHILD", "ambient")
	t.Setenv("HERDR_THREADS_CHILD_LABEL", "coordinator-label")
	t.Setenv("HERDR_THREADS_CONTINUITY_KEY", "fixture-key")
	t.Setenv("WF_TEST_EMPTY", "ambient")

	// The profile selects all three harnesses. Use the wrapper's placement
	// flags to override the profile and retain the pane locator.
	runCode, runOut, runErr := runProfileCLI(cfg, env, "run", "tri-feature", "--workspace", ws, "--state-dir", state,
		"--child-env-drop", "HERDR_THREADS_CONTINUITY_KEY",
		"--child-env-drop", "HERDR_THREADS_CHILD_LABEL",
		"--child-env-set", "HERDR_THREADS_CHILD=1",
		"--child-env-set", "WF_TEST_EMPTY=",
		"--child-env-set", "WF_TEST_LITERAL=x=y",
		"--child-handle-env", "HERDR_THREADS_CHILD_LABEL")
	if runCode != 0 {
		t.Fatalf("run tri-feature failed (%d):\n%s", runCode, runErr)
	}
	if !strings.Contains(runErr, `note: using profile "tri-harness" (shared-user: `) {
		t.Errorf("expected profile note on stderr, got:\n%s", runErr)
	}
	runID := strings.TrimSpace(runOut)

	// Resume and drive using just the stored configuration.
	if err := os.Remove(profilePath); err != nil {
		t.Fatal(err)
	}
	resumeCode, resumeOut, resumeErr := runProfileCLI(cfg, env, "run", "tri-feature", "--workspace", ws, "--state-dir", state, "--run-id", runID, "--param", "goal=ship-profiles")
	if resumeCode != 0 || strings.TrimSpace(resumeOut) != runID {
		t.Fatalf("reopen tri-feature failed (%d): %s\n%s", resumeCode, resumeOut, resumeErr)
	}

	// 2. Drive the 5-stage 3-harness run to completion via `drive`.
	driveCode, driveOut, driveErr := runProfileCLI(cfg, env, "drive", runID, "--workspace", ws, "--state-dir", state, "--poll", "50ms")
	if driveCode != 0 {
		t.Fatalf("drive tri-feature failed (%d):\nout:\n%s\nerr:\n%s", driveCode, driveOut, driveErr)
	}
	if !strings.Contains(driveOut, "ended: success at ") {
		t.Fatalf("drive did not end in success:\n%s", driveOut)
	}

	// 3. Inspect journal records: HarnessChecked for all 3 harnesses, per-unit HeadlessStarted argvs, and Degraded records.
	_, jText, _ := runProfileCLI(cfg, env, "journal", runID, "--state-dir", state)
	checkedHarnesses := map[string]bool{}
	type unitLaunch struct {
		state   string
		harness string
		model   string
		argv    string
	}
	var launches []unitLaunch
	wantExplicit := map[string]string{
		"WF_TEST_BASE_ONLY": "base", "WF_TEST_WORKFLOW_LAYER": "workflow",
		"HERDR_THREADS_CHILD": "1", "WF_TEST_EMPTY": "", "WF_TEST_LITERAL": "x=y",
	}
	handles := map[string]bool{}
	var degraded []wf.DegradedData

	for _, line := range strings.Split(strings.TrimSpace(jText), "\n") {
		if line == "" {
			continue
		}
		var rec struct {
			KindName string          `json:"KindName"`
			State    string          `json:"State"`
			Data     json.RawMessage `json:"Data"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("unmarshal journal line: %v", err)
		}
		switch rec.KindName {
		case "run_started":
			var started wf.RunStartedData
			if err := json.Unmarshal(rec.Data, &started); err != nil {
				t.Fatal(err)
			}
			if started.Headless == nil || !maps.Equal(started.Headless.EnvSet, wantExplicit) {
				t.Fatalf("stored headless settings = %+v, want env_set %v", started.Headless, wantExplicit)
			}
		case "harness_checked":
			var hc wf.HarnessCheckedData
			if err := json.Unmarshal(rec.Data, &hc); err != nil {
				t.Fatal(err)
			}
			if !hc.Available {
				t.Errorf("harness %s unavailable: %+v", hc.Harness, hc)
			}
			checkedHarnesses[hc.Harness] = true
		case "headless_started":
			var hs wf.HeadlessStartedData
			if err := json.Unmarshal(rec.Data, &hs); err != nil {
				t.Fatal(err)
			}
			handles[hs.Handle] = true
			if hs.Pid == 0 {
				continue // skip pre-launch single-shot reservation record
			}
			launches = append(launches, unitLaunch{
				state:   rec.State,
				harness: hs.Harness,
				model:   hs.Model,
				argv:    strings.Join(hs.Argv, " "),
			})
		case "degraded":
			var dg wf.DegradedData
			if err := json.Unmarshal(rec.Data, &dg); err != nil {
				t.Fatal(err)
			}
			degraded = append(degraded, dg)
		}
	}

	for _, wantH := range []string{"agy", "claude", "codex"} {
		if !checkedHarnesses[wantH] {
			t.Errorf("checkChildHarnesses did not preflight %s (checked: %v)", wantH, checkedHarnesses)
		}
	}
	if len(launches) != 5 {
		t.Fatalf("recorded %d started child processes, want 5: %+v", len(launches), launches)
	}

	byState := map[string]unitLaunch{}
	for _, l := range launches {
		byState[l.state] = l
	}

	// @design -> agy unsandboxed
	if l := byState["triDesignState"]; l.harness != "agy" || l.model != "gemini-4-neon-high" ||
		!strings.Contains(l.argv, "--mode auto --dangerously-skip-permissions") || strings.Contains(l.argv, "--sandbox") {
		t.Errorf("@design launch = %+v", l)
	}
	// @code -> agy unsandboxed (with role_no_mcp degraded cleanly)
	if l := byState["triCodeState"]; l.harness != "agy" || l.model != "gemini-4-neon-high" ||
		!strings.Contains(l.argv, "--mode auto --dangerously-skip-permissions") || strings.Contains(l.argv, "--sandbox") {
		t.Errorf("@code launch = %+v", l)
	}
	// @roast-design -> claude unsandboxed (--dangerously-skip-permissions, zero degraded sandbox warnings)
	if l := byState["triRoastDesignState"]; l.harness != "claude" || l.model != "opus" ||
		!strings.Contains(l.argv, "--dangerously-skip-permissions") || strings.Contains(l.argv, "--permission-mode") {
		t.Errorf("@roast-design launch = %+v", l)
	}
	// @roast-code -> codex unsandboxed (-s danger-full-access) + role_no_mcp
	if l := byState["triRoastCodeState"]; l.harness != "codex" || l.model != "gpt-5.4" ||
		!strings.Contains(l.argv, "-s danger-full-access") || !strings.Contains(l.argv, "mcp_servers.ambient.enabled=false") {
		t.Errorf("@roast-code launch = %+v", l)
	}
	// @critique -> codex with role_sandbox = "read-only" (-s read-only) + role_mcp_config (gamma)
	if l := byState["triCritiqueState"]; l.harness != "codex" || l.model != "gpt-5.4" ||
		!strings.Contains(l.argv, "-s read-only") || !strings.Contains(l.argv, "mcp_servers.gamma") {
		t.Errorf("@critique launch = %+v", l)
	}

	// Verify zero degraded sandbox warnings (especially on Claude!), and clean no-mcp degradation on agy @code.
	var sawAgyNoMCP bool
	for _, dg := range degraded {
		if dg.Kind == wf.DegradedHarnessCapability && strings.Contains(dg.Cause, "sandbox") {
			t.Errorf("unexpected sandbox DegradedHarnessCapability warning: %+v", dg)
		}
		if dg.Kind == wf.DegradedHarnessCapability && strings.Contains(dg.Cause, "no-mcp") {
			sawAgyNoMCP = true
		}
	}
	if !sawAgyNoMCP {
		t.Errorf("expected agy no-mcp DegradedHarnessCapability on @code, got: %+v", degraded)
	}

	// Each actual launch received the stored overrides and its own minted label.
	entries, err := os.ReadDir(recDir)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	handlePattern := regexp.MustCompile(`^wf-[0-9a-f]{16}$`)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(recDir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		var launch triChildLaunchRecord
		if err := json.Unmarshal(data, &launch); err != nil {
			t.Fatal(err)
		}
		launchEnv := map[string]string{}
		for _, entry := range launch.Env {
			if key, value, ok := form.ParseParamKV(entry); ok {
				launchEnv[key] = value
			}
		}
		label := launchEnv["HERDR_THREADS_CHILD_LABEL"]
		if label == "" {
			continue // resource discovery can also start the fixture
		}
		if !handlePattern.MatchString(label) || !handles[label] || seen[label] {
			t.Fatalf("unexpected %s launch label %q, recorded handles %v", launch.Harness, label, handles)
		}
		seen[label] = true
		for name, value := range wantExplicit {
			if got, ok := launchEnv[name]; !ok || got != value {
				t.Errorf("%s launch %s missing stored setting %s", launch.Harness, label, name)
			}
		}
		if _, leaked := launchEnv["HERDR_THREADS_CONTINUITY_KEY"]; launchEnv["HERDR_PANE_ID"] != "fixture-pane" || leaked {
			t.Errorf("%s launch %s has incorrect Herdr locator or continuity key", launch.Harness, label)
		}
	}
	if len(seen) != len(launches) {
		t.Errorf("observed %d labeled launches, want %d", len(seen), len(launches))
	}

	// 4. Verify `usage --json` aggregates tokens across all 3 harnesses.
	uCode, uOut, uErr := runProfileCLI(cfg, env, "usage", runID, "--state-dir", state, "--json")
	if uCode != 0 {
		t.Fatalf("usage --json failed (%d): %s", uCode, uErr)
	}
	for _, want := range []string{`"agy"`, `"claude"`, `"codex"`} {
		if !strings.Contains(uOut, want) {
			t.Errorf("usage --json missing harness %s:\n%s", want, uOut)
		}
	}
}

type triCaptureProc struct {
	onStart func(argv []string)
	nextPid int
}

func (p *triCaptureProc) Start(argv, _ []string, _, _, _, _, _ string) (int, uint64, error) {
	if p.onStart != nil {
		p.onStart(argv)
	}
	p.nextPid++
	return 1000 + p.nextPid, 1, nil
}

func (p *triCaptureProc) State(wf.HeadlessStartedData) wf.HeadlessState { return wf.HeadlessRunning }
func (p *triCaptureProc) Stop(wf.HeadlessStartedData) error             { return nil }
func (p *triCaptureProc) Sandboxed() string                             { return "" }
func (p *triCaptureProc) CanMessage(wf.HeadlessStartedData) bool        { return false }
func (p *triCaptureProc) SendMessage(context.Context, wf.HeadlessStartedData, hn.DriveMessage) (hn.DriveMessageAck, error) {
	return hn.DriveMessageAck{OK: false, Code: "unsupported"}, nil
}

func TestRoleSandboxQualifiedStatePrecedenceOverLabel(t *testing.T) {
	type (
		subState  struct{}
		leafState struct{}
		subDone   struct{}
		subStop   struct{}
		rootDone  struct{}
		rootStop  struct{}
	)
	sub := wf.New("review-sub")
	sub.Labels("critique")
	subTyped := wf.Typed[struct{}, struct{}](sub)
	leaf := wf.NewAgent[leafState, clAnswer](sub)
	sDone := wf.NewTerminal[subDone](sub, wf.Success)
	sStop := wf.NewTerminal[subStop](sub, wf.Stopped)
	sub.OnFailure(wf.Blocked, sStop)
	leaf.Spec(wf.PromptText("Inspect."), wf.Retry[leafState](wf.Const(1), leaf.To(sStop, "stop")))
	leaf.Dispatch(wf.ModelTier(wf.TierStrong), wf.OnFamily(wf.FamilyNamed("codex")))
	se := leaf.To(sDone, "ok")
	leaf.Route(func(clAnswer, wf.Ctx) wf.Edge[leafState] { return se }, se)

	root := wf.New("qual-sandbox-wf")
	st := wf.NewSub[subState](root, subTyped, func(wf.Ctx) struct{} { return struct{}{} })
	rDone := wf.NewTerminal[rootDone](root, wf.Success)
	rStop := wf.NewTerminal[rootStop](root, wf.Stopped)
	root.OnFailure(wf.Blocked, rStop)
	st.Exits(
		wf.OnExit[subDone](st.To(rDone, "done")),
		wf.OnExit[subStop](st.To(rStop, "stopped")),
	)

	var argvs [][]string
	proc := &triCaptureProc{
		onStart: func(argv []string) {
			argvs = append(argvs, slices.Clone(argv))
		},
	}

	stateRoot := t.TempDir()
	e := wf.NewEngine(wf.MemJournal(), wf.NewAdapters(), wf.EngineOptions{
		Defs:            []*wf.Def{root},
		RunID:           "r-qual-sb",
		Workspace:       t.TempDir(),
		StateRoot:       stateRoot,
		RunDir:          func(id wf.RunID) string { return filepath.Join(stateRoot, "runs", string(id)) },
		Harness:         "claude",
		HeadlessProcess: proc,
		Headless: &wf.HeadlessConfig{
			Sandbox: hn.SandboxOff,
			RoleSandbox: map[string]hn.HeadlessSandbox{
				"critique":             hn.SandboxWorkspaceWrite,
				"review-sub/leafState": hn.SandboxReadOnly,
			},
		},
	}).(*wf.Engine)

	id, err := e.Run(root, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := wf.Coordinator{Harness: "claude", Session: "coord-1"}
	ins, err := e.HandOutAs(id, 1, co)
	if err != nil || len(ins) != 1 {
		t.Fatalf("HandOutAs: %v %+v", err, ins)
	}
	if _, err := e.SpawnWith(id, ins[0].Claim, co, nil, wf.SpawnOptions{SingleShot: true}); err != nil {
		t.Fatal(err)
	}
	if len(argvs) != 1 {
		t.Fatalf("started %d processes, want 1", len(argvs))
	}
	got := strings.Join(argvs[0], " ")
	if !strings.Contains(got, "-s read-only") {
		t.Fatalf("qualified state RoleSandbox did not override label RoleSandbox:\n%s", got)
	}
}

func TestCoordinatorProfileSourceAndParamPrecedence(t *testing.T) {
	t.Run("active stacks validate malformed files even if a lower profile supplies the default", func(t *testing.T) {
		ws, xdg, state := t.TempDir(), t.TempDir(), t.TempDir()
		writeProfileTOML(t, filepath.Join(xdg, "super", "profiles.toml"),
			"default = \"personal\"\n[profiles.personal]\n")
		badRepo := filepath.Join(ws, ".super", "profiles.toml")
		writeProfileTOML(t, badRepo, "invalid = [\n")
		env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}
		opts := wf.ProfileLookupOptions{Workspace: ws, Env: func(k string) string { return env[k] }}
		for _, name := range []string{"", "personal", "repo-only"} {
			if rp, err := wf.ResolveProfile(name, "feat", opts); rp != nil || err == nil || !strings.Contains(err.Error(), badRepo) {
				t.Fatalf("ResolveProfile(%q) = (%+v, %v), want error naming %s", name, rp, err, badRepo)
			}
		}

		cfg := wf.MainConfig{Defs: []wf.Registration{{Def: buildProfileConfigDef("feat")}}}
		code, _, errOut := runProfileCLI(cfg, env, "run", "feat", "--workspace", ws, "--state-dir", state, "--param", "key=lazy-default")
		if code != 2 || !strings.Contains(errOut, badRepo) {
			t.Fatalf("run exit=%d stderr=%q, want exit 2 naming %s", code, errOut, badRepo)
		}
		if _, err := wf.LoadProfileCatalog(opts); err == nil || !strings.Contains(err.Error(), badRepo) {
			t.Fatalf("LoadProfileCatalog error = %v, want error naming %s", err, badRepo)
		}
		pCode, _, pErr := runProfileCLI(cfg, env, "profiles", "--workspace", ws)
		if pCode != 2 || !strings.Contains(pErr, badRepo) {
			t.Fatalf("profiles exit=%d stderr=%q, want exit 2 naming %s", pCode, pErr, badRepo)
		}
	})

	t.Run("explicit CLI alias overrides canonical profile param and per-layer alias normalization", func(t *testing.T) {
		ws, xdg, state := t.TempDir(), t.TempDir(), t.TempDir()
		modeFile := filepath.Join(ws, "mode.txt")
		if err := os.WriteFile(modeFile, []byte("file-alias-value"), 0o644); err != nil {
			t.Fatal(err)
		}
		cfg := wf.MainConfig{
			Defs: []wf.Registration{{
				Def: buildProfileConfigDef("feat"),
				Params: []wf.ParamSpec{
					{Name: "key", Required: true, Value: "<id>"},
					{Name: "roast-mode", Value: "reg-default", File: true},
				},
			}},
		}
		env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}

		readMode := func(runOut string) string {
			t.Helper()
			recs, err := wf.ReadJournal(state, wf.RunID(strings.TrimSpace(runOut)))
			if err != nil {
				t.Fatal(err)
			}
			var start wf.RunStartedData
			if err := json.Unmarshal(recs[0].Data, &start); err != nil {
				t.Fatal(err)
			}
			return start.Params["roast-mode"]
		}

		// 1. CLI alias overrides canonical profile param.
		writeProfileTOML(t, filepath.Join(xdg, "super", "profiles.toml"), `
default = "personal"
[profiles.personal]
params = { roast-mode = "profile-value" }
`)
		code, out, errOut := runProfileCLI(cfg, env, "run", "feat", "--workspace", ws, "--state-dir", state, "--param", "key=p1", "--param", "old-roast-mode=cli-value")
		if code != 0 {
			t.Fatalf("run exit %d: %s", code, errOut)
		}
		if got := readMode(out); got != "cli-value" {
			t.Fatalf("canonical roast-mode = %q, want explicit CLI alias value \"cli-value\"", got)
		}

		// 2. CLI file param via alias (@file) overrides canonical profile param and expands file.
		codeF, outF, errF := runProfileCLI(cfg, env, "run", "feat", "--workspace", ws, "--state-dir", state, "--param", "key=p2", "--param", "old-roast-mode=@mode.txt")
		if codeF != 0 {
			t.Fatalf("run file alias exit %d: %s", codeF, errF)
		}
		if got := readMode(outF); got != "file-alias-value" {
			t.Fatalf("file alias roast-mode = %q, want \"file-alias-value\"", got)
		}

		// 3. Workflow-scoped alias overrides base profile canonical param.
		writeProfileTOML(t, filepath.Join(xdg, "super", "profiles.toml"), `
default = "personal"
[profiles.personal]
params = { roast-mode = "base-canon" }
[profiles.personal.workflows.feat]
params = { old-roast-mode = "wf-alias" }
`)
		codeW, outW, errW := runProfileCLI(cfg, env, "run", "feat", "--workspace", ws, "--state-dir", state, "--param", "key=p3")
		if codeW != 0 {
			t.Fatalf("run wf alias exit %d: %s", codeW, errW)
		}
		if got := readMode(outW); got != "wf-alias" {
			t.Fatalf("workflow-scoped alias roast-mode = %q, want \"wf-alias\"", got)
		}

		// 4. Within a single layer (base, workflow, or CLI in either flag order), canonical beats alias.
		writeProfileTOML(t, filepath.Join(xdg, "super", "profiles.toml"), `
default = "personal"
[profiles.personal]
params = { roast-mode = "base-canon", old-roast-mode = "base-alias" }
`)
		codeB, outB, errB := runProfileCLI(cfg, env, "run", "feat", "--workspace", ws, "--state-dir", state, "--param", "key=p4")
		if codeB != 0 {
			t.Fatalf("run same-layer base exit %d: %s", codeB, errB)
		}
		if got := readMode(outB); got != "base-canon" {
			t.Fatalf("same-layer base roast-mode = %q, want \"base-canon\"", got)
		}

		codeC1, outC1, errC1 := runProfileCLI(cfg, env, "run", "feat", "--workspace", ws, "--state-dir", state,
			"--param", "key=p5", "--param", "roast-mode=cli-canon", "--param", "old-roast-mode=cli-alias")
		if codeC1 != 0 {
			t.Fatalf("run same-layer CLI exit %d: %s", codeC1, errC1)
		}
		if got := readMode(outC1); got != "cli-canon" {
			t.Fatalf("same-layer CLI roast-mode = %q, want \"cli-canon\"", got)
		}
	})
}

func TestProfileHeadlessTmpDirAndSeedSandboxPrecedence(t *testing.T) {
	ws, xdg, state := t.TempDir(), t.TempDir(), t.TempDir()
	def := buildProfileConfigDef("feat")
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: def}}}
	env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}

	// 1. Base profile + workflow override resolution in ResolveProfile.
	writeProfileTOML(t, filepath.Join(xdg, "super", "profiles.toml"), `
default = "ops"

[profiles.ops.headless]
sandbox = "off"
seed_sandbox = "inherit"
tmp_dir = "/tmp/base-wf"

[profiles.ops.workflows.feat.headless]
tmp_dir = "inherit"
`)

	rp, err := wf.ResolveProfile("", "feat", wf.ProfileLookupOptions{
		Workspace: ws,
		Env:       func(k string) string { return env[k] },
	})
	if err != nil || rp == nil || rp.Headless == nil {
		t.Fatalf("ResolveProfile(feat): (%+v, %v)", rp, err)
	}
	if rp.Headless.Sandbox != hn.SandboxOff || rp.Headless.SeedSandbox != hn.SandboxInherit || rp.Headless.TmpDir != wf.HeadlessTmpDirInherit {
		t.Fatalf("resolved feat headless = %+v, want Sandbox=off SeedSandbox=inherit TmpDir=inherit", rp.Headless)
	}

	rpOther, err := wf.ResolveProfile("", "other-def", wf.ProfileLookupOptions{
		Workspace: ws,
		Env:       func(k string) string { return env[k] },
	})
	if err != nil || rpOther == nil || rpOther.Headless == nil || rpOther.Headless.TmpDir != "/tmp/base-wf" {
		t.Fatalf("ResolveProfile(other-def) = (%+v, %v), want base TmpDir=/tmp/base-wf", rpOther, err)
	}

	// 2. CLI --headless-seed-sandbox and --headless-tmp-dir override profiles.toml in journaled RunStartedData.
	code, out, errOut := runProfileCLI(cfg, env, "run", "feat", "--workspace", ws, "--state-dir", state,
		"--param", "key=k-cli", "--param", "roast-mode=quick",
		"--headless-seed-sandbox", "read-only",
		"--headless-tmp-dir", "/tmp/cli-override")
	if code != 0 {
		t.Fatalf("CLI override run failed (%d): %s", code, errOut)
	}
	recs, err := wf.ReadJournal(state, wf.RunID(strings.TrimSpace(out)))
	if err != nil {
		t.Fatal(err)
	}
	var started wf.RunStartedData
	if err := json.Unmarshal(recs[0].Data, &started); err != nil || started.Headless == nil {
		t.Fatalf("unmarshal run_started: %v %+v", err, started)
	}
	if started.Headless.SeedSandbox != hn.SandboxReadOnly || started.Headless.TmpDir != "/tmp/cli-override" {
		t.Fatalf("journaled Headless = %+v, want SeedSandbox=read-only TmpDir=/tmp/cli-override", started.Headless)
	}

	// 3. Invalid seed_sandbox or relative tmp_dir in profiles.toml fails fast with exit 2.
	for _, tc := range []struct {
		name string
		toml string
		want string
	}{
		{
			name: "invalid seed_sandbox off",
			toml: "default = \"bad\"\n[profiles.bad.headless]\nseed_sandbox = \"off\"\n",
			want: "seed_sandbox",
		},
		{
			name: "invalid relative tmp_dir",
			toml: "default = \"bad\"\n[profiles.bad.headless]\ntmp_dir = \"relative/tmp\"\n",
			want: "tmp_dir",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badXDG := t.TempDir()
			writeProfileTOML(t, filepath.Join(badXDG, "super", "profiles.toml"), tc.toml)
			badCode, _, badErr := runProfileCLI(cfg, map[string]string{"XDG_CONFIG_HOME": badXDG, "CLAUDECODE": "1"},
				"run", "feat", "--workspace", ws, "--state-dir", state, "--param", "key=bad-"+tc.want, "--param", "roast-mode=quick")
			if badCode != 2 || !strings.Contains(badErr, tc.want) {
				t.Fatalf("expected exit 2 mentioning %q, got %d: %s", tc.want, badCode, badErr)
			}
		})
	}
}

func TestProfileHeadlessForkConcurrencyAndShardSizePrecedence(t *testing.T) {
	ws, xdg, state := t.TempDir(), t.TempDir(), t.TempDir()
	def := buildProfileConfigDef("feat")
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: def}}}
	env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}

	// 1. Base profile + workflow override resolution in ResolveProfile.
	writeProfileTOML(t, filepath.Join(xdg, "super", "profiles.toml"), `
default = "ops"

[profiles.ops.headless]
max_concurrent_forks = 4
fork_shard_size = 5

[profiles.ops.workflows.feat.headless]
max_concurrent_forks = 3
`)

	rp, err := wf.ResolveProfile("", "feat", wf.ProfileLookupOptions{
		Workspace: ws,
		Env:       func(k string) string { return env[k] },
	})
	if err != nil || rp == nil || rp.Headless == nil {
		t.Fatalf("ResolveProfile(feat): (%+v, %v)", rp, err)
	}
	if rp.Headless.MaxConcurrentForks != 3 || rp.Headless.ForkShardSize != 5 {
		t.Fatalf("resolved feat headless = %+v, want MaxConcurrentForks=3 ForkShardSize=5", rp.Headless)
	}

	// 2. CLI --headless-max-concurrent-forks and --headless-fork-shard-size override profiles.toml
	// (including 0 clearing a profile cap).
	code, out, errOut := runProfileCLI(cfg, env, "run", "feat", "--workspace", ws, "--state-dir", state,
		"--param", "key=k-fork-cli", "--param", "roast-mode=quick",
		"--headless-max-concurrent-forks", "0",
		"--headless-fork-shard-size", "2")
	if code != 0 {
		t.Fatalf("CLI override run failed (%d): %s", code, errOut)
	}
	recs, err := wf.ReadJournal(state, wf.RunID(strings.TrimSpace(out)))
	if err != nil {
		t.Fatal(err)
	}
	var started wf.RunStartedData
	if err := json.Unmarshal(recs[0].Data, &started); err != nil || started.Headless == nil {
		t.Fatalf("unmarshal run_started: %v %+v", err, started)
	}
	if started.Headless.MaxConcurrentForks != 0 || started.Headless.ForkShardSize != 2 {
		t.Fatalf("journaled Headless = %+v, want MaxConcurrentForks=0 ForkShardSize=2", started.Headless)
	}

	// 3. Runtime minPos(stateVal, runVal) precedence: strictest positive cap wins.
	type (
		mpScout struct{}
		mpChild struct{}
		mpMap   struct{}
		mpDone  struct{}
		mpStop  struct{}
	)
	cd := wf.New("mp-c")
	ca := wf.NewAgent[mpChild, string](cd)
	cok := wf.NewTerminal[mpDone](cd, wf.Success)
	cst := wf.NewTerminal[mpStop](cd, wf.Stopped)
	cd.OnFailure(wf.Blocked, cst)
	cd.OnFailure(wf.Unavailable, cst)
	ca.Spec(wf.PromptText("c"), wf.Retry[mpChild](wf.Const(1), ca.To(cst, "x")))
	ca.Then(ca.To(cok, "ok"))
	wf.Yield(cok, func(wf.Ctx) string { return "ok" })
	wf.Yield(cst, func(wf.Ctx) string { return "" })

	fanDef := wf.New("mp-def")
	sc := wf.NewAgent[mpScout, string](fanDef)
	mp := wf.NewMap[mpMap](fanDef, wf.FromValues("1", "2", "3", "4"), func(s string) string { return s }, wf.Typed[string, string](cd))
	fdn := wf.NewTerminal[mpDone](fanDef, wf.Success)
	fst := wf.NewTerminal[mpStop](fanDef, wf.Stopped)
	fanDef.OnFailure(wf.Blocked, fst)
	fanDef.OnFailure(wf.Unavailable, fst)
	sc.Spec(wf.PromptText("s"), wf.Retry[mpScout](wf.Const(1), sc.To(fst, "x")))
	sc.Then(sc.To(mp, "fan"))
	// State declares MaxConcurrentForks(3), while run HeadlessConfig sets MaxConcurrentForks=2 -> minPos(3, 2) = 2!
	mp.Dispatch(wf.ForkFrom(sc), wf.MaxConcurrentForks(3))
	mp.Join(wf.AllSettled(), mp.To(fdn, "done"), mp.To(fst, "partial"))

	eng := wf.NewEngine(wf.FileJournal(t.TempDir()), wf.NewAdapters(), wf.EngineOptions{
		Defs:     []*wf.Def{fanDef},
		RunID:    "r-minpos",
		Harness:  "claude",
		Headless: &wf.HeadlessConfig{MaxConcurrentForks: 2},
	}).(*wf.Engine)
	rID, err := eng.Run(fanDef, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := wf.Coordinator{Harness: "claude", Session: "co-mp"}
	insSc, err := eng.HandOutAs(rID, 1, co)
	if err != nil || len(insSc) != 1 {
		t.Fatal(err)
	}
	if _, err := eng.PromptClaim(rID, insSc[0].Name, insSc[0].Claim); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Done(rID, insSc[0].Name, wf.Submission{Output: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	insFan, err := eng.HandOutAs(rID, -1, co)
	if err != nil || len(insFan) != 2 {
		t.Fatalf("minPos(state=3, run=2) HandOutAs offered %d units, want 2 (%v)", len(insFan), err)
	}

	// 4. Negative values in profiles.toml fail fast with exit 2.
	for _, tc := range []struct {
		name string
		toml string
		want string
	}{
		{
			name: "negative max_concurrent_forks",
			toml: "default = \"bad\"\n[profiles.bad.headless]\nmax_concurrent_forks = -1\n",
			want: "max_concurrent_forks",
		},
		{
			name: "negative fork_shard_size",
			toml: "default = \"bad\"\n[profiles.bad.headless]\nfork_shard_size = -2\n",
			want: "fork_shard_size",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badXDG := t.TempDir()
			writeProfileTOML(t, filepath.Join(badXDG, "super", "profiles.toml"), tc.toml)
			badCode, _, badErr := runProfileCLI(cfg, map[string]string{"XDG_CONFIG_HOME": badXDG, "CLAUDECODE": "1"},
				"run", "feat", "--workspace", ws, "--state-dir", state, "--param", "key=bad-"+tc.want, "--param", "roast-mode=quick")
			if badCode != 2 || !strings.Contains(badErr, tc.want) {
				t.Fatalf("expected exit 2 mentioning %q, got %d: %s", tc.want, badCode, badErr)
			}
		})
	}
}

func TestProfileLegacyPathsAreIgnored(t *testing.T) {
	if wf.DefaultRepoProfilePath != ".super/profiles.toml" {
		t.Fatalf("DefaultRepoProfilePath = %q", wf.DefaultRepoProfilePath)
	}
	for _, userRoot := range []string{"XDG_CONFIG_HOME", "HOME"} {
		t.Run(userRoot, func(t *testing.T) {
			ws, home := t.TempDir(), t.TempDir()
			config := home
			if userRoot == "HOME" {
				config = filepath.Join(home, ".config")
			}
			legacyUser := filepath.Join(config, "super-workflow", "profiles.toml")
			legacyRepo := filepath.Join(ws, ".super-workflow", "profiles.toml")
			userFile := filepath.Join(config, "super", "profiles.toml")
			repoFile := filepath.Join(ws, ".super", "profiles.toml")
			writeProfileTOML(t, legacyUser, "default = \"legacy-user\"\n[profiles.legacy-user]\n")
			writeProfileTOML(t, legacyRepo, "default = \"legacy-project\"\n[profiles.legacy-project]\n")
			env := map[string]string{userRoot: home, "CLAUDECODE": "1"}
			opts := wf.ProfileLookupOptions{Workspace: ws, Env: func(k string) string { return env[k] }}

			if rp, err := wf.ResolveProfile("", "legacy-wf", opts); err != nil || rp != nil {
				t.Fatalf("legacy default loaded: (%+v, %v)", rp, err)
			}
			for _, name := range []string{"legacy-user", "legacy-project"} {
				if rp, err := wf.ResolveProfile(name, "legacy-wf", opts); err == nil || rp != nil || !strings.Contains(err.Error(), "unknown profile") {
					t.Fatalf("ResolveProfile(%q) = (%+v, %v), want unknown profile", name, rp, err)
				}
			}
			cat, err := wf.LoadProfileCatalog(opts)
			if err != nil {
				t.Fatal(err)
			}
			for _, source := range []wf.ProfileSource{
				{Kind: "shared-user", Path: userFile},
				{Kind: "shared-project", Path: repoFile},
			} {
				if !slices.Contains(cat.Searched, source) {
					t.Errorf("catalog missing canonical source %+v: %+v", source, cat.Searched)
				}
			}

			writeProfileTOML(t, legacyUser, "invalid = [\n")
			writeProfileTOML(t, legacyRepo, "invalid = [\n")
			writeProfileTOML(t, userFile, "default = \"current-user\"\n[profiles.current-user]\n")
			writeProfileTOML(t, repoFile, "default = \"current-project\"\n[profiles.current-project]\n")
			cfg := wf.MainConfig{Defs: []wf.Registration{{Def: buildProfileConfigDef("legacy-wf")}}}
			code, _, errOut := runProfileCLI(cfg, env, "run", "legacy-wf", "--workspace", ws, "--state-dir", t.TempDir(), "--param", "key=k")
			if code != 0 || !strings.Contains(errOut, `using profile "current-project" (shared-project: `+repoFile) {
				t.Fatalf("canonical profile run exit=%d stderr=%q", code, errOut)
			}
		})
	}
}

func TestAppUserProfileCLI(t *testing.T) {
	const appPath = "my-app/profiles.toml"
	const workflow = "app-profile-wf"
	ws, xdg := t.TempDir(), t.TempDir()
	app := filepath.Join(xdg, appPath)
	explicit := filepath.Join(xdg, "explicit.toml")
	writeProfileTOML(t, app, "default = \"app\"\n[profiles.app]\nparams = { roast-mode = \"from-app\" }\n")
	writeProfileTOML(t, filepath.Join(xdg, "super", "profiles.toml"), "default = \"canonical\"\n[profiles.canonical]\n")
	writeProfileTOML(t, explicit, "default = \"explicit\"\n[profiles.explicit]\n")

	cfg := wf.MainConfig{
		Defs:            []wf.Registration{{Def: buildProfileConfigDef(workflow)}},
		UserProfilePath: appPath,
	}
	env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}
	checkCatalog := func(wantFile string, extra ...string) {
		t.Helper()
		args := append([]string{"profiles", "--workspace", ws}, extra...)
		code, out, errOut := runProfileCLI(cfg, env, args...)
		if code != 0 || !strings.Contains(out, wantFile+" (loaded)") {
			t.Fatalf("profiles %v exited %d, want %s loaded:\n%s\n%s", extra, code, wantFile, out, errOut)
		}
	}
	run := func(extra ...string) (int, string) {
		t.Helper()
		args := append([]string{"run", workflow, "--workspace", ws, "--state-dir", t.TempDir(), "--param", "key=one"}, extra...)
		code, _, errOut := runProfileCLI(cfg, env, args...)
		return code, errOut
	}

	code, _, help := runProfileCLI(cfg, env, "profiles", "--help")
	if code != 0 || !strings.Contains(help, appPath) {
		t.Fatalf("profiles --help exited %d, want %s in usage:\n%s", code, appPath, help)
	}
	checkCatalog(app)
	if code, errOut := run(); code != 0 || !strings.Contains(errOut, `using profile "app" (workflow-user: `+app) {
		t.Fatalf("run exited %d, want app profile: %s", code, errOut)
	}

	// A malformed app file fails discovery even when the canonical file is usable.
	// An explicit file and run opt-outs still bypass discovery.
	writeProfileTOML(t, app, "not valid toml ===\n")
	code, _, errOut := runProfileCLI(cfg, env, "profiles", "--workspace", ws)
	if code != 2 || !strings.Contains(errOut, app) {
		t.Fatalf("profiles exited %d, want configuration error from %s: %s", code, app, errOut)
	}
	if code, errOut := run(); code != 2 || !strings.Contains(errOut, app) {
		t.Fatalf("run exited %d, want configuration error from %s: %s", code, app, errOut)
	}
	checkCatalog(explicit, "--profile-file", explicit)
	if code, errOut := run("--profile-file", explicit, "--param", "roast-mode=quick"); code != 0 ||
		!strings.Contains(errOut, `using profile "explicit" (flag: `+explicit) {
		t.Fatalf("run with explicit file exited %d: %s", code, errOut)
	}
	for _, flags := range [][]string{{"--no-profile"}, {"--profile", "none"}} {
		if code, errOut := run(append(flags, "--param", "roast-mode=quick")...); code != 0 || strings.Contains(errOut, "using profile") {
			t.Errorf("run with %v exited %d: %s", flags, code, errOut)
		}
	}
}

type nestedModeLimits struct {
	MaxRounds  int `json:"max_rounds,omitempty"`
	MaxQueries int `json:"max_queries,omitempty"`
	MaxSources int `json:"max_sources,omitempty"`
}

type nestedModesOptions struct {
	Quick nestedModeLimits `json:"quick,omitempty"`
	Deep  nestedModeLimits `json:"deep,omitempty"`
}

type nestedProfileOptions struct {
	Modes nestedModesOptions          `json:"modes,omitempty"`
	Lanes map[string]nestedModeLimits `json:"lanes,omitempty"`
}

func buildNestedProfileOptionsDef(name string) *wf.Def {
	d := wf.New(name)
	optsRef := wf.Options[nestedProfileOptions](d)
	keyParam := d.Param("key")
	d.RunKey(keyParam)

	comp := wf.NewCompute[profCompState, nestedProfileOptions](d, func(c wf.Ctx) (nestedProfileOptions, error) {
		return wf.OptionsOf(c, optsRef), nil
	})
	ask := wf.NewAgent[profAskState, profOutput](d)
	ask.Labels("design")
	done := wf.NewTerminal[profDoneState](d, wf.Success)
	stop := wf.NewTerminal[profStopState](d, wf.Stopped)
	d.OnFailure(wf.Blocked, stop)

	comp.Then(comp.To(ask, "computed"))
	ask.Spec(
		wf.PromptText("inspect nested options", wf.As("cfg", wf.Out(comp))),
		wf.Retry[profAskState](wf.Const(1), ask.To(stop, "stopped")),
	)
	ask.Dispatch(wf.ModelTier(wf.TierStrong))
	next := ask.To(done, "ok")
	ask.Route(func(profOutput, wf.Ctx) wf.Edge[profAskState] { return next }, next)
	return d
}

func readJournalRunOptions(t *testing.T, cfg wf.MainConfig, env map[string]string, state, runID string) nestedProfileOptions {
	t.Helper()
	code, jText, errOut := runProfileCLI(cfg, env, "journal", runID, "--state-dir", state)
	if code != 0 {
		t.Fatalf("journal %s failed (%d): %s", runID, code, errOut)
	}
	var firstRec struct {
		Data wf.RunStartedData `json:"Data"`
	}
	if err := json.NewDecoder(strings.NewReader(jText)).Decode(&firstRec); err != nil {
		t.Fatalf("decode journal record: %v\n%s", err, jText)
	}
	var got nestedProfileOptions
	if err := json.Unmarshal(firstRec.Data.Options, &got); err != nil {
		t.Fatalf("decode RunStartedData.Options %s: %v", string(firstRec.Data.Options), err)
	}
	return got
}

func readFirstUnitPrompt(t *testing.T, cfg wf.MainConfig, env map[string]string, state, runID, sessionID string) string {
	t.Helper()
	code, nextJSON, nextErr := runProfileCLI(cfg, env, "next", runID, "1", "--state-dir", state, "--json")
	if code != 0 {
		t.Fatalf("next %s failed (%d): %s", runID, code, nextErr)
	}
	var ins []wf.Instruction
	if err := json.Unmarshal([]byte(nextJSON), &ins); err != nil || len(ins) != 1 {
		t.Fatalf("decode next %s: %v\n%s", runID, err, nextJSON)
	}
	childEnv := maps.Clone(env)
	childEnv["CLAUDE_CODE_SESSION_ID"] = sessionID
	code, promptOut, promptErr := runProfileCLI(cfg, childEnv, "prompt", runID, "--claim", ins[0].Claim, "--state-dir", state, "--json")
	if code != 0 {
		t.Fatalf("prompt %s failed (%d): %s", runID, code, promptErr)
	}
	return promptOut
}

func TestProfileNestedOptionsTOMLParsingValidationAndQuotedBoundaries(t *testing.T) {
	researchDef := buildNestedProfileOptionsDef("super-research")
	dottedDef := buildNestedProfileOptionsDef("research.v2")

	// Exact super-research nested mode-limit regression plus table, inline,
	// dotted, and quoted keys across profile-wide and workflow-scoped options.
	validTOML := `
default = "default"

[profiles.default.options]
modes.quick.max_rounds = 1

[profiles.default.options.lanes."deep.v2"]
max_rounds = 4

[profiles.default.workflows.super-research.options.modes.deep]
max_rounds = 3

[profiles.default.workflows."research.v2".options]
modes = { deep = { max_rounds = 5, max_queries = 9 } }
`
	parsed, err := wf.ParseProfileFile("builtin-profiles.toml", []byte(validTOML))
	if err != nil {
		t.Fatalf("ParseProfileFile rejected valid nested options: %v", err)
	}
	validCfg := wf.MainConfig{
		Defs:                  []wf.Registration{{Def: researchDef}, {Def: dottedDef}},
		BuiltinProfiles:       parsed,
		BuiltinProfilesOrigin: "builtin-profiles.toml",
	}
	if err := wf.ValidateBuiltinProfiles(validCfg); err != nil {
		t.Fatalf("ValidateBuiltinProfiles rejected valid nested options: %v", err)
	}

	ws, state := t.TempDir(), t.TempDir()
	env := map[string]string{"XDG_CONFIG_HOME": t.TempDir(), "CLAUDECODE": "1"}
	cliCfg := wf.MainConfig{Defs: []wf.Registration{{Def: researchDef}, {Def: dottedDef}}}

	// Quoted-key boundary rejections and unknown keys outside options maps still fail.
	unrecognizedCases := []struct {
		name string
		toml string
		want string
	}{
		{
			name: "quoted profile key spoofing options prefix",
			toml: "default = \"p\"\n[profiles.p.\"options.modes\".deep]\nmax_rounds = 3\n",
			want: `unrecognized key(s): profiles.p."options.modes".deep`,
		},
		{
			name: "quoted profile key spoofing workflows prefix",
			toml: "default = \"p\"\n[profiles.p.\"workflows.super-research\".options.modes.deep]\nmax_rounds = 3\n",
			want: `unrecognized key(s): profiles.p."workflows.super-research".options.modes.deep`,
		},
		{
			name: "quoted workflow name containing .options with non-options child",
			toml: "default = \"p\"\n[profiles.p.workflows.\"super-research.options\".modes.deep]\nmax_rounds = 3\n",
			want: `unrecognized key(s): profiles.p.workflows."super-research.options".modes`,
		},
		{
			name: "unknown nested table under headless",
			toml: "default = \"p\"\n[profiles.p.headless.modes.deep]\nmax_rounds = 3\n",
			want: `unrecognized key(s): profiles.p.headless.modes`,
		},
		{
			name: "unknown nested table under workflow",
			toml: "default = \"p\"\n[profiles.p.workflows.super-research.extra.deep]\nmax_rounds = 3\n",
			want: `unrecognized key(s): profiles.p.workflows.super-research.extra`,
		},
	}
	for i, tc := range unrecognizedCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := wf.ParseProfileFile("test.toml", []byte(tc.toml)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ParseProfileFile err = %v, want %q", err, tc.want)
			}
			pf := filepath.Join(t.TempDir(), "bad-schema.toml")
			writeProfileTOML(t, pf, tc.toml)
			code, _, errOut := runProfileCLI(cliCfg, env,
				"run", "super-research",
				"--workspace", ws,
				"--state-dir", state,
				"--profile-file", pf,
				"--profile", "p",
				"--param", fmt.Sprintf("key=schema-%d", i),
			)
			if code != 2 || !strings.Contains(errOut, tc.want) || !strings.Contains(errOut, pf) {
				t.Fatalf("got exit %d stderr:\n%s\nwant exit 2 naming %q and %q", code, errOut, pf, tc.want)
			}
		})
	}

	// Typed option validation and layer attribution still reject unknown nested fields and wrong types.
	typedErrorCases := []struct {
		name string
		toml string
		want string
	}{
		{
			name: "unknown nested field in profile-wide options",
			toml: "default = \"p\"\n[profiles.p.options.modes.deep]\nno_such_limit = 3\n",
			want: `unknown field "no_such_limit"`,
		},
		{
			name: "unknown nested field in workflow-scoped options",
			toml: "default = \"p\"\n[profiles.p.workflows.super-research.options.modes.deep]\nno_such_limit = 3\n",
			want: `unknown field "no_such_limit"`,
		},
		{
			name: "wrong type in nested workflow-scoped option",
			toml: "default = \"p\"\n[profiles.p.workflows.super-research.options.modes.deep]\nmax_rounds = \"three\"\n",
			want: "cannot unmarshal string",
		},
	}
	for i, tc := range typedErrorCases {
		t.Run(tc.name, func(t *testing.T) {
			builtin, err := wf.ParseProfileFile("builtin.toml", []byte(tc.toml))
			if err != nil {
				t.Fatalf("ParseProfileFile failed before typed check: %v", err)
			}
			badBuiltinCfg := wf.MainConfig{
				Defs:                  []wf.Registration{{Def: researchDef}},
				BuiltinProfiles:       builtin,
				BuiltinProfilesOrigin: "builtin.toml",
			}
			if err := wf.ValidateBuiltinProfiles(badBuiltinCfg); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ValidateBuiltinProfiles err = %v, want %q", err, tc.want)
			}

			pf := filepath.Join(t.TempDir(), "bad-typed.toml")
			writeProfileTOML(t, pf, tc.toml)
			code, _, errOut := runProfileCLI(cliCfg, env,
				"run", "super-research",
				"--workspace", ws,
				"--state-dir", state,
				"--profile-file", pf,
				"--profile", "p",
				"--param", fmt.Sprintf("key=typed-%d", i),
			)
			if code != 2 || !strings.Contains(errOut, tc.want) || !strings.Contains(errOut, pf) {
				t.Fatalf("got exit %d stderr:\n%s\nwant exit 2 naming %q and %q", code, errOut, pf, tc.want)
			}
		})
	}
}

func TestProfileNestedOptionsTOMLJSONEquivalenceAndOverlayPrecedence(t *testing.T) {
	researchDef := buildNestedProfileOptionsDef("super-research")
	defaults := nestedProfileOptions{
		Modes: nestedModesOptions{
			Quick: nestedModeLimits{MaxRounds: 1, MaxQueries: 2, MaxSources: 4},
			Deep:  nestedModeLimits{MaxRounds: 2, MaxQueries: 6, MaxSources: 12},
		},
	}
	cfg := wf.MainConfig{
		Defs: []wf.Registration{{
			Def:            researchDef,
			DefaultOptions: defaults,
			Params:         []wf.ParamSpec{{Name: "key", Required: true, Value: "<id>"}},
		}},
	}

	// 1. Same nested data via TOML profile vs --options JSON produces identical run state and prompt.
	t.Run("toml vs json equivalence", func(t *testing.T) {
		ws, state, xdg := t.TempDir(), t.TempDir(), t.TempDir()
		env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}

		pf := filepath.Join(t.TempDir(), "equiv.toml")
		writeProfileTOML(t, pf, `
default = "default"

[profiles.default.options]
modes.quick.max_queries = 5

[profiles.default.workflows.super-research.options.modes.deep]
max_rounds = 3

[profiles.default.workflows.super-research.options.lanes."deep.v2"]
max_rounds = 4
max_sources = 16
`)
		jsonOpts := filepath.Join(t.TempDir(), "equiv.json")
		if err := os.WriteFile(jsonOpts, []byte(`{
  "modes": {
    "quick": {"max_queries": 5},
    "deep": {"max_rounds": 3}
  },
  "lanes": {
    "deep.v2": {"max_rounds": 4, "max_sources": 16}
  }
}`), 0o644); err != nil {
			t.Fatal(err)
		}

		codeTOML, outTOML, errTOML := runProfileCLI(cfg, env,
			"run", "super-research",
			"--workspace", ws,
			"--state-dir", state,
			"--profile-file", pf,
			"--param", "key=from-toml",
		)
		if codeTOML != 0 {
			t.Fatalf("TOML run failed (%d): %s", codeTOML, errTOML)
		}
		runTOML := strings.TrimSpace(outTOML)

		codeJSON, outJSON, errJSON := runProfileCLI(cfg, env,
			"run", "super-research",
			"--workspace", ws,
			"--state-dir", state,
			"--no-profile",
			"--options", jsonOpts,
			"--param", "key=from-json",
		)
		if codeJSON != 0 {
			t.Fatalf("JSON run failed (%d): %s", codeJSON, errJSON)
		}
		runJSON := strings.TrimSpace(outJSON)

		gotTOML := readJournalRunOptions(t, cfg, env, state, runTOML)
		gotJSON := readJournalRunOptions(t, cfg, env, state, runJSON)
		want := nestedProfileOptions{
			Modes: nestedModesOptions{
				Quick: nestedModeLimits{MaxRounds: 1, MaxQueries: 5, MaxSources: 4},
				Deep:  nestedModeLimits{MaxRounds: 3, MaxQueries: 6, MaxSources: 12},
			},
			Lanes: map[string]nestedModeLimits{
				"deep.v2": {MaxRounds: 4, MaxSources: 16},
			},
		}
		if gotTOML.Modes != want.Modes || !maps.Equal(gotTOML.Lanes, want.Lanes) {
			t.Fatalf("TOML options = %+v, want %+v", gotTOML, want)
		}
		if gotJSON.Modes != gotTOML.Modes || !maps.Equal(gotJSON.Lanes, gotTOML.Lanes) {
			t.Fatalf("JSON options %+v != TOML options %+v", gotJSON, gotTOML)
		}

		promptTOML := readFirstUnitPrompt(t, cfg, env, state, runTOML, "child-toml")
		promptJSON := readFirstUnitPrompt(t, cfg, env, state, runJSON, "child-json")
		wantBytes, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		var canonical map[string]any
		if err := json.Unmarshal(wantBytes, &canonical); err != nil {
			t.Fatal(err)
		}
		canonicalBytes, err := json.Marshal(canonical)
		if err != nil {
			t.Fatal(err)
		}
		wantMarker := string(canonicalBytes)
		var promptObjTOML, promptObjJSON struct {
			Prompt string `json:"prompt"`
		}
		if err := json.Unmarshal([]byte(promptTOML), &promptObjTOML); err != nil {
			t.Fatalf("decode TOML prompt JSON: %v", err)
		}
		if err := json.Unmarshal([]byte(promptJSON), &promptObjJSON); err != nil {
			t.Fatalf("decode JSON prompt JSON: %v", err)
		}
		if !strings.Contains(promptObjTOML.Prompt, wantMarker) || !strings.Contains(promptObjJSON.Prompt, wantMarker) {
			t.Fatalf("prompts missing %q:\ntoml=%s\njson=%s", wantMarker, promptObjTOML.Prompt, promptObjJSON.Prompt)
		}
	})

	// 2. Nested 4-layer overlay precedence: DefaultOptions < profile-wide < workflow-scoped < CLI --options.
	t.Run("nested overlay precedence", func(t *testing.T) {
		ws, state, xdg := t.TempDir(), t.TempDir(), t.TempDir()
		env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}

		userFile := filepath.Join(xdg, "super", "profiles.toml")
		writeProfileTOML(t, userFile, `
default = "team"

[profiles.team.options]
modes.quick.max_rounds = 2

[profiles.team.options.modes.deep]
max_rounds = 4
max_queries = 10
`)
		repoFile := filepath.Join(ws, wf.DefaultRepoProfilePath)
		writeProfileTOML(t, repoFile, `
[profiles.team]
base = "team"

[profiles.team.workflows.super-research.options.modes.deep]
max_rounds = 6
`)

		// Verify `profiles --show` reports merged nested options and leaf provenance.
		codeShow, showJSON, errShow := runProfileCLI(cfg, env,
			"profiles", "--show", "team", "--workflow", "super-research", "--workspace", ws, "--json",
		)
		if codeShow != 0 {
			t.Fatalf("profiles --show failed (%d): %s", codeShow, errShow)
		}
		var view struct {
			Options nestedProfileOptions `json:"options"`
			Fields  []struct {
				Field  []string `json:"field"`
				Source struct {
					Source string `json:"source"`
				} `json:"source"`
			} `json:"fields"`
		}
		if err := json.Unmarshal([]byte(showJSON), &view); err != nil {
			t.Fatalf("decode profiles --show: %v\n%s", err, showJSON)
		}
		if view.Options.Modes.Deep.MaxRounds != 6 || view.Options.Modes.Deep.MaxQueries != 10 || view.Options.Modes.Quick.MaxRounds != 2 {
			t.Fatalf("profiles --show merged options = %+v", view.Options)
		}
		var sawDeepRounds, sawDeepQueries bool
		for _, f := range view.Fields {
			if slices.Equal(f.Field, []string{"options", "modes", "deep", "max_rounds"}) && f.Source.Source == "shared-project" {
				sawDeepRounds = true
			}
			if slices.Equal(f.Field, []string{"options", "modes", "deep", "max_queries"}) && f.Source.Source == "shared-user" {
				sawDeepQueries = true
			}
		}
		if !sawDeepRounds || !sawDeepQueries {
			t.Fatalf("profiles --show missing nested field provenance: %+v", view.Fields)
		}

		// Run without --options: DefaultOptions sibling fields survive partial nested overrides.
		codeBase, outBase, errBase := runProfileCLI(cfg, env,
			"run", "super-research",
			"--workspace", ws,
			"--state-dir", state,
			"--param", "key=overlay-base",
		)
		if codeBase != 0 {
			t.Fatalf("run overlay-base failed (%d): %s", codeBase, errBase)
		}
		gotBase := readJournalRunOptions(t, cfg, env, state, strings.TrimSpace(outBase))
		wantBase := nestedProfileOptions{
			Modes: nestedModesOptions{
				Quick: nestedModeLimits{MaxRounds: 2, MaxQueries: 2, MaxSources: 4},
				Deep:  nestedModeLimits{MaxRounds: 6, MaxQueries: 10, MaxSources: 12},
			},
		}
		if gotBase.Modes != wantBase.Modes {
			t.Fatalf("merged profile options = %+v, want %+v", gotBase.Modes, wantBase.Modes)
		}

		// Run with CLI --options: partial nested JSON overrides win without clobbering sibling fields.
		cliOpts := filepath.Join(t.TempDir(), "cli.json")
		if err := os.WriteFile(cliOpts, []byte(`{"modes":{"quick":{"max_queries":5},"deep":{"max_sources":20}}}`), 0o644); err != nil {
			t.Fatal(err)
		}
		codeCLI, outCLI, errCLI := runProfileCLI(cfg, env,
			"run", "super-research",
			"--workspace", ws,
			"--state-dir", state,
			"--options", cliOpts,
			"--param", "key=overlay-cli",
		)
		if codeCLI != 0 {
			t.Fatalf("run overlay-cli failed (%d): %s", codeCLI, errCLI)
		}
		gotCLI := readJournalRunOptions(t, cfg, env, state, strings.TrimSpace(outCLI))
		wantCLI := nestedProfileOptions{
			Modes: nestedModesOptions{
				Quick: nestedModeLimits{MaxRounds: 2, MaxQueries: 5, MaxSources: 4},
				Deep:  nestedModeLimits{MaxRounds: 6, MaxQueries: 10, MaxSources: 20},
			},
		}
		if gotCLI.Modes != wantCLI.Modes {
			t.Fatalf("CLI overlaid options = %+v, want %+v", gotCLI.Modes, wantCLI.Modes)
		}
	})
}
