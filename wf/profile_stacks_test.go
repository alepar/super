package wf_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	hn "github.com/alepar/super/harness"
	"github.com/alepar/super/wf"
)

const (
	fixtureWorkflow    = "fixture-workflow"
	fixtureUserPath    = "super/fixture-app/profiles.toml"
	fixtureProjectPath = ".super/fixture-app/profiles.toml"
	fixtureBuiltins    = `
default = "primary"

[profiles.primary]
base = "codex"
description = "Application baseline"
params = { builtin-marker = "present", roast-mode = "built-in" }
model_map = ["strong.effort=medium"]

[profiles.primary.options]
depth = "base-depth"
fast = true
retries = 3

[profiles.primary.workflows.fixture-workflow]
model_map = ["@design.effort=medium"]

[profiles.review.headless]
sandbox = "read-only"

[profiles.private]
base = "none"
params = { private-marker = "present" }

[profiles.private-child]
base = "private"
`
)

type profileStackFixture struct {
	cfg  wf.MainConfig
	opts wf.ProfileLookupOptions
	env  map[string]string
}

func newProfileStackFixture(t *testing.T) profileStackFixture {
	t.Helper()
	ws, xdg := t.TempDir(), t.TempDir()
	env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}
	builtin := wf.MustParseProfileFile("fixture-app.toml", []byte(fixtureBuiltins))
	cfg := wf.MainConfig{
		Binary:          "fixture-app",
		Defs:            []wf.Registration{{Def: buildProfileConfigDef(fixtureWorkflow)}},
		UserProfilePath: fixtureUserPath,
		RepoProfilePath: fixtureProjectPath,
		BuiltinProfiles: builtin,
	}
	opts := wf.ProfileLookupOptions{
		Workspace:             ws,
		Env:                   func(k string) string { return env[k] },
		UserProfilePath:       cfg.UserProfilePath,
		RepoProfilePath:       cfg.RepoProfilePath,
		BuiltinProfiles:       builtin,
		BuiltinProfilesOrigin: cfg.Binary,
	}
	return profileStackFixture{cfg: cfg, opts: opts, env: env}
}

func (f profileStackFixture) write(t *testing.T, source, body string) {
	t.Helper()
	var path string
	switch source {
	case "shared-user":
		path = filepath.Join(f.env["XDG_CONFIG_HOME"], "super", "profiles.toml")
	case "shared-project":
		path = filepath.Join(f.opts.Workspace, wf.DefaultRepoProfilePath)
	case "workflow-user":
		path = filepath.Join(f.env["XDG_CONFIG_HOME"], fixtureUserPath)
	case "workflow-project":
		path = filepath.Join(f.opts.Workspace, fixtureProjectPath)
	default:
		t.Fatalf("unknown fixture source %q", source)
	}
	writeProfileTOML(t, path, body)
}

func (f profileStackFixture) resolve(t *testing.T, name string) *wf.ResolvedProfile {
	t.Helper()
	rp, err := wf.ResolveProfile(name, fixtureWorkflow, f.opts)
	if err != nil || rp == nil {
		t.Fatalf("ResolveProfile(%q) = (%+v, %v)", name, rp, err)
	}
	return rp
}

func checkProfileChain(t *testing.T, rp *wf.ResolvedProfile, want ...string) {
	t.Helper()
	var got []string
	for _, layer := range rp.Chain {
		got = append(got, layer.Source+":"+layer.Name)
		if layer.Source == "engine-builtin" || layer.Source == "workflow-builtin" {
			if layer.Origin == "" || layer.File != "" {
				t.Errorf("built-in layer provenance = %+v", layer)
			}
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("profile %q chain = %v, want %v", rp.Name, got, want)
	}
}

func TestProfileStacksPrecedenceAndPresence(t *testing.T) {
	f := newProfileStackFixture(t)
	f.write(t, "shared-user", `
default = "personal"

[profiles.personal]
base = "codex"
params = { shared-marker = "present" }
model_map = ["light.effort=low", "strong.effort=low"]

[profiles.personal.headless]
harness = "claude"
sandbox = "off"
skills = "none"
subscription_only = true
skip_mcp_check = true
persist_leaf_forks = true
max_concurrent_forks = 6
fork_shard_size = 6
mcp_tool_timeout = "30s"
mcp_startup_timeout = "25s"
mcp_tool_timeouts = { codex = "10s" }
env_set = { PROFILE_TEST_SECRET = "fixture-lower-value" }
`)
	f.write(t, "shared-project", `
[profiles.personal]
base = "personal"
model_map = ["light.effort=medium"]

[profiles.personal.headless]
sandbox = "workspace-write"

[profiles.primary]
description = "Shared collision"
params = { collision = "must-not-bleed" }
`)
	f.write(t, "workflow-user", `
[profiles.primary]
base = "primary"
description = ""
model_map = ["strong.effort=high"]

[profiles.primary.headless]
sandbox = "read-only"
subscription_only = false
skip_mcp_check = false
max_concurrent_forks = 0
mcp_tool_timeout = "0s"
`)
	f.write(t, "workflow-project", `
[profiles.primary]
base = "primary"
model_map = []
params = { old-roast-mode = "project" }
options = { fast = false, retries = 0 }

[profiles.primary.headless]
harness = "none"
sandbox = "inherit"
skills = []
persist_leaf_forks = false
fork_shard_size = 0
mcp_startup_timeout = "0s"
mcp_tool_timeouts = { codex = "0s" }
env_set = { PROFILE_TEST_SECRET = "fixture-upper-value" }
`)

	rp := f.resolve(t, "")
	checkProfileChain(t, rp, "engine-builtin:codex", "shared-user:personal", "shared-project:personal",
		"workflow-builtin:primary", "workflow-user:primary", "workflow-project:primary")
	if rp.Source != "workflow-project" || rp.Name != "primary" || rp.Description != "Application baseline" {
		t.Errorf("default profile = %+v", rp)
	}
	if rp.ModelMap["light.effort"] != "medium" || rp.ModelMap["strong.effort"] != "high" ||
		rp.Params["shared-marker"] != "present" || rp.Params["builtin-marker"] != "present" ||
		rp.Params["collision"] != "" || len(rp.LabelRules) != 1 || rp.LabelRules[0].Label != "design" {
		t.Errorf("merged profile = %+v", rp)
	}
	hc := rp.Headless
	if hc == nil || hc.Sandbox != hn.SandboxInherit || hc.All != "" || hc.SubscriptionOnly ||
		hc.Tools.Skills.Mode != hn.SkillsNone || hc.SkipMCPCheck || hc.PersistLeafForks || hc.MaxConcurrentForks != 0 || hc.ForkShardSize != 0 ||
		hc.MCPToolTimeout != 0 || hc.MCPStartupTimeout != 0 || hc.EnvSet["PROFILE_TEST_SECRET"] != "fixture-upper-value" {
		t.Fatalf("presence-preserving headless merge = %+v", hc)
	}
	if timeout, ok := hc.HarnessMCPToolTimeouts["codex"]; !ok || timeout != 0 {
		t.Errorf("explicit per-harness timeout = %s, present=%v", timeout, ok)
	}

	// The real run entry point exercises CLI overrides and the project path
	// alongside embedded built-ins and the shared project file.
	opts := filepath.Join(t.TempDir(), "options.json")
	if err := os.WriteFile(opts, []byte(`{"depth":"cli-depth"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	code, out, stderr := runProfileCLI(f.cfg, f.env, "run", fixtureWorkflow,
		"--state-dir", state, "--workspace", f.opts.Workspace, "--param", "key=matrix",
		"--model-map", "strong.effort=low", "--options", opts,
		"--headless-sandbox", "off", "--headless-max-concurrent-forks", "2")
	if code != 0 {
		t.Fatalf("fixture app run exit=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stderr, "using profile") || !strings.Contains(stderr, fixtureProjectPath) ||
		!strings.Contains(stderr, "engine-builtin") || strings.Contains(stderr, "fixture-upper-value") {
		t.Errorf("run profile provenance = %s", stderr)
	}
	recs, err := wf.ReadJournal(state, wf.RunID(strings.TrimSpace(out)))
	if err != nil || len(recs) == 0 {
		t.Fatalf("ReadJournal = (%v, %v)", recs, err)
	}
	var started wf.RunStartedData
	if err := json.Unmarshal(recs[0].Data, &started); err != nil {
		t.Fatal(err)
	}
	if started.Headless == nil || started.Headless.All != "" || started.Headless.Sandbox != hn.SandboxOff ||
		started.Headless.MaxConcurrentForks != 2 || started.ModelMap["strong.effort"] != "low" ||
		started.Params["roast-mode"] != "project" || !slices.Equal(started.ProfileChain, rp.Chain) {
		t.Errorf("journaled CLI merge = %+v", started)
	}
	var options profOptions
	if err := json.Unmarshal(started.Options, &options); err != nil || options != (profOptions{Depth: "cli-depth"}) {
		t.Errorf("journaled options = %s, decode err=%v", started.Options, err)
	}
}

func TestEngineProfilesFollowRegisteredHeadlessAdapters(t *testing.T) {
	opts := wf.ProfileLookupOptions{Env: func(string) string { return "" }}
	if rp, err := wf.ResolveProfile("", "", opts); rp != nil || err != nil {
		t.Fatalf("engine presets supplied a default: (%+v, %v)", rp, err)
	}
	cat, err := wf.LoadProfileCatalog(opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range hn.Names() {
		if hn.HeadlessFor(name) == nil {
			continue
		}
		rp, err := wf.ResolveProfile(name, "", opts)
		if err != nil || rp == nil || rp.Origin != "super" || rp.Headless == nil || rp.Headless.All != name ||
			rp.Headless.Sandbox != "" || len(rp.ModelMap) != 0 || len(rp.Params) != 0 {
			t.Errorf("engine profile %q = (%+v, %v)", name, rp, err)
		}
		i := slices.IndexFunc(cat.Profiles, func(summary wf.ProfileSummary) bool { return summary.Name == name })
		if i < 0 || cat.Profiles[i].Source != "engine-builtin" || cat.Profiles[i].File != "" ||
			cat.Profiles[i].Origin != "super" || cat.Profiles[i].ActiveDefault {
			t.Errorf("engine profile %q catalog entry missing or incorrect: %+v", name, cat.Profiles)
		}
	}
}

func TestProfileStacksSelection(t *testing.T) {
	f := newProfileStackFixture(t)
	f.write(t, "shared-user", `
default = "personal"

[profiles.personal]
base = "codex"
params = { personal-marker = "present" }

[profiles.personal.headless]
harness = "claude"
sandbox = "off"

[profiles.cheap]
params = { cheap-marker = "present" }

[profiles.isolated]
base = "none"
params = { isolated-marker = "present" }

[profiles.primary]
params = { collision = "must-not-bleed" }
`)
	f.write(t, "workflow-user", `
[profiles.primary]
base = "primary"
params = { user-marker = "present" }

[profiles.cross]
base = "cheap"
params = { cross-marker = "present" }
`)
	f.write(t, "shared-project", `
[profiles.primary]
params = { collision = "must-not-bleed" }
`)

	base := f.resolve(t, "")
	if base.Headless == nil || base.Headless.All != "claude" || base.Headless.Sandbox != hn.SandboxOff {
		t.Fatalf("engine ancestor replayed above shared user: %+v", base.Headless)
	}
	checkProfileChain(t, base, "engine-builtin:codex", "shared-user:personal", "workflow-builtin:primary", "workflow-user:primary")
	if got := f.resolve(t, "primary"); !slices.EqualFunc(got.Chain, base.Chain, func(a, b wf.ProfileLayerRef) bool {
		return a.Name == b.Name && a.Source == b.Source
	}) {
		t.Errorf("explicit workflow default chain = %+v, want %+v", got.Chain, base.Chain)
	}

	selectedShared := f.resolve(t, "cheap")
	checkProfileChain(t, selectedShared, "engine-builtin:codex", "shared-user:cheap", "workflow-builtin:primary", "workflow-user:primary")
	if selectedShared.Params["cheap-marker"] != "present" || selectedShared.Params["user-marker"] != "present" ||
		selectedShared.Params["personal-marker"] != "" || selectedShared.Params["collision"] != "" {
		t.Errorf("shared selection merged params = %+v", selectedShared.Params)
	}
	selectedWorkflow := f.resolve(t, "review")
	checkProfileChain(t, selectedWorkflow, "engine-builtin:codex", "shared-user:personal", "workflow-builtin:review")
	if selectedWorkflow.Headless == nil || selectedWorkflow.Headless.Sandbox != hn.SandboxReadOnly ||
		selectedWorkflow.Headless.All != "claude" || selectedWorkflow.Params["personal-marker"] != "present" {
		t.Errorf("workflow selection resolved = %+v", selectedWorkflow)
	}

	cross := f.resolve(t, "cross")
	checkProfileChain(t, cross, "shared-user:cheap", "workflow-user:cross")
	if cross.Params["cheap-marker"] != "present" || cross.Params["personal-marker"] != "" {
		t.Errorf("cross-stack explicit base = %+v", cross.Params)
	}
	checkProfileChain(t, f.resolve(t, "private-child"), "workflow-builtin:private", "workflow-builtin:private-child")
	checkProfileChain(t, f.resolve(t, "isolated"), "shared-user:isolated")

	engine := f.resolve(t, "codex")
	checkProfileChain(t, engine, "engine-builtin:codex", "workflow-builtin:primary", "workflow-user:primary")
	if engine.Headless == nil || engine.Headless.All != "codex" || engine.Headless.Sandbox != "" ||
		engine.Params["personal-marker"] != "" || engine.Params["builtin-marker"] != "present" {
		t.Errorf("direct engine preset = %+v", engine)
	}

	f.write(t, "shared-user", `
[profiles.codex]
base = "codex"

[profiles.codex.headless]
harness = "claude"
`)
	shadow := f.resolve(t, "codex")
	checkProfileChain(t, shadow, "engine-builtin:codex", "shared-user:codex", "workflow-builtin:primary", "workflow-user:primary")
	if shadow.Headless == nil || shadow.Headless.All != "claude" {
		t.Errorf("shadowed engine preset = %+v", shadow.Headless)
	}

	state := t.TempDir()
	code, out, stderr := runProfileCLI(f.cfg, f.env, "run", fixtureWorkflow, "--state-dir", state,
		"--workspace", f.opts.Workspace, "--param", "key=headless", "--profile", "codex",
		"--headless", "codex", "--halt-before-launch")
	if code != 0 {
		t.Fatalf("CLI harness override exited %d: %s", code, stderr)
	}
	recs, err := wf.ReadJournal(state, wf.RunID(strings.TrimSpace(out)))
	if err != nil || len(recs) == 0 {
		t.Fatalf("ReadJournal = (%v, %v)", recs, err)
	}
	var started wf.RunStartedData
	if err := json.Unmarshal(recs[0].Data, &started); err != nil || started.Headless == nil || started.Headless.All != "codex" {
		t.Errorf("journaled CLI harness override = %+v, decode err=%v", started.Headless, err)
	}
}

func TestExplicitSharedHermeticProfileOverridesWorkflowDefaultBase(t *testing.T) {
	f := newProfileStackFixture(t)
	f.write(t, "shared-user", `
[profiles.base-shared]
params = { shared = "active" }

[profiles.isolated]
base = "none"

[profiles.shared-private]
base = "isolated"
params = { shared = "isolated" }
`)
	f.write(t, "workflow-user", `
default = "work"
[profiles.work]
base = "base-shared"
params = { workflow = "active" }
`)
	checkProfileChain(t, f.resolve(t, ""), "shared-user:base-shared", "workflow-user:work")
	isolated := f.resolve(t, "shared-private")
	checkProfileChain(t, isolated, "shared-user:isolated", "shared-user:shared-private")
	if isolated.Params["shared"] != "isolated" || isolated.Params["workflow"] != "" {
		t.Errorf("explicit shared hermetic profile = %+v", isolated.Params)
	}
}

func TestProfileStackDefaultSelectionPrecedence(t *testing.T) {
	f := newProfileStackFixture(t)
	f.write(t, "shared-user", `
default = "personal"
[profiles.personal]
params = { shared = "user" }
`)
	f.write(t, "shared-project", `
[profiles.team]
params = { shared = "project" }
`)
	f.write(t, "workflow-user", `
[profiles.work-user]
params = { workflow = "user" }
`)
	f.write(t, "workflow-project", `
[profiles.work-project]
params = { workflow = "project" }
`)
	if rp := f.resolve(t, ""); rp.Name != "primary" || rp.Params["shared"] != "user" {
		t.Errorf("built-in workflow + shared user default = %+v", rp)
	}

	f.write(t, "workflow-user", `
default = "work-user"
[profiles.work-user]
params = { workflow = "user" }
`)
	if rp := f.resolve(t, ""); rp.Name != "work-user" || rp.Params["shared"] != "user" || rp.Params["workflow"] != "user" {
		t.Errorf("workflow user default = %+v", rp)
	}

	f.write(t, "shared-project", `
default = "team"
[profiles.team]
params = { shared = "project" }
`)
	f.write(t, "workflow-project", `
default = "work-project"
[profiles.work-project]
params = { workflow = "project" }
`)
	if rp := f.resolve(t, ""); rp.Name != "work-project" || rp.Params["shared"] != "project" || rp.Params["workflow"] != "project" {
		t.Errorf("project defaults = %+v", rp)
	}
	code, out, stderr := runProfileCLI(f.cfg, f.env, "profiles", "--workspace", f.opts.Workspace, "--json")
	var catalog wf.ProfileCatalog
	if err := json.Unmarshal([]byte(out), &catalog); code != 0 || err != nil {
		t.Fatalf("profiles --json exit=%d decode=%v stderr=%s", code, err, stderr)
	}
	if catalog.Default != "work-project" || catalog.WorkflowDefault != "work-project" || catalog.SharedDefault != "team" ||
		catalog.WorkflowDefaultSource != "workflow-project" || catalog.SharedDefaultSource != "shared-project" {
		t.Errorf("reported defaults = %+v", catalog)
	}
	for _, name := range []string{"work-project", "team"} {
		i := slices.IndexFunc(catalog.Profiles, func(p wf.ProfileSummary) bool { return p.Name == name })
		if i < 0 || !catalog.Profiles[i].ActiveDefault {
			t.Errorf("catalog failed to identify %q as active: %+v", name, catalog.Profiles)
		}
	}

	f.write(t, "shared-project", `default = "none"`)
	if rp := f.resolve(t, ""); rp.Name != "work-project" || rp.Params["shared"] != "" {
		t.Errorf("shared project default none = %+v", rp)
	}
}

func TestProfileStackHermeticDiscovery(t *testing.T) {
	f := newProfileStackFixture(t)
	f.write(t, "shared-user", "invalid = [\n")
	f.write(t, "shared-project", "invalid = [\n")
	f.write(t, "workflow-project", `default = "none"`)
	if rp, err := wf.ResolveProfile("", fixtureWorkflow, f.opts); rp != nil || err != nil {
		t.Fatalf("workflow default none read shared files: (%+v, %v)", rp, err)
	}
	checkProfileChain(t, f.resolve(t, "private-child"), "workflow-builtin:private", "workflow-builtin:private-child")
	if _, err := wf.LoadProfileCatalog(f.opts); err == nil {
		t.Fatal("eager catalog missed malformed shared files")
	}

	f.write(t, "workflow-user", "invalid = [\n")
	if rp, err := wf.ResolveProfile("none", fixtureWorkflow, f.opts); rp != nil || err != nil {
		t.Fatalf("profile none read malformed files: (%+v, %v)", rp, err)
	}
	if _, err := wf.ResolveProfile("", fixtureWorkflow, f.opts); err == nil || !strings.Contains(err.Error(), fixtureUserPath) {
		t.Fatalf("workflow project default none masked malformed workflow user file: %v", err)
	}

	f.opts.ProfileFile = filepath.Join(t.TempDir(), "explicit.toml")
	writeProfileTOML(t, f.opts.ProfileFile, `
default = "isolated"

[profiles.isolated]
base = "primary"
`)
	checkProfileChain(t, f.resolve(t, ""), "engine-builtin:codex", "workflow-builtin:primary", "flag:isolated")
	catalog, err := wf.LoadProfileCatalog(f.opts)
	if err != nil || catalog.Default != "isolated" || catalog.DefaultSource != "flag" || len(catalog.Profiles) != 1 {
		t.Fatalf("explicit file catalog = (%+v, %v)", catalog, err)
	}
	entry := catalog.Profiles[0]
	if entry.Name != "isolated" || entry.Source != "flag" || entry.ResolveError != "" {
		t.Errorf("explicit file catalog profile = %+v", entry)
	}
	checkProfileChain(t, &wf.ResolvedProfile{Name: entry.Name, Chain: entry.Chain},
		"engine-builtin:codex", "workflow-builtin:primary", "flag:isolated")
	writeProfileTOML(t, f.opts.ProfileFile, `[profiles.isolated]`)
	if _, err := wf.ResolveProfile("", fixtureWorkflow, f.opts); err == nil || !strings.Contains(err.Error(), "no default") {
		t.Fatalf("explicit file without default fell through to built-in default: %v", err)
	}
	if _, err := wf.ResolveProfile("primary", fixtureWorkflow, f.opts); err == nil {
		t.Fatal("explicit file looked up a built-in as a direct profile")
	}
}

func TestProfileCatalogReportsDefaultScopeError(t *testing.T) {
	f := newProfileStackFixture(t)
	f.write(t, "workflow-project", `default = "shared-only"`)
	f.write(t, "shared-project", `[profiles.shared-only]`)

	if rp, err := wf.ResolveProfile("", fixtureWorkflow, f.opts); rp != nil || err == nil {
		t.Fatalf("workflow default bound to shared profile: (%+v, %v)", rp, err)
	}
	catalog, err := wf.LoadProfileCatalog(f.opts)
	if err != nil {
		t.Fatal(err)
	}
	if catalog.Default != "shared-only" || catalog.DefaultSource != "workflow-project" ||
		!strings.Contains(catalog.DefaultResolveError, "shared-only") ||
		!strings.Contains(catalog.DefaultResolveError, "workflow-project") {
		t.Fatalf("catalog missed invalid workflow default: %+v", catalog)
	}
	if !strings.Contains(wf.RenderProfilesCatalog(catalog), catalog.DefaultResolveError) {
		t.Errorf("human catalog omitted default resolution error: %v", catalog.DefaultResolveError)
	}
}

func TestProfileStackBaseDiagnostics(t *testing.T) {
	cases := []struct {
		name string
		toml string
		want []string
	}{
		{"missing base", `[profiles.broken]
base = "absent"
`, []string{"broken", "absent", "workflow-project", "workflow-builtin", "engine-builtin", "codex"}},
		{"self patch without lower profile", `[profiles.broken]
base = "broken"
`, []string{"base", "broken", "workflow-user"}},
		{"same layer cycle", `[profiles.broken]
base = "next"
[profiles.next]
base = "broken"
`, []string{"cycle", "broken", "next", "workflow-project"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newProfileStackFixture(t)
			f.write(t, "workflow-project", tc.toml)
			_, err := wf.ResolveProfile("broken", fixtureWorkflow, f.opts)
			if err == nil {
				t.Fatal("broken base chain resolved")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error = %v, missing %q", err, want)
				}
			}
			cat, err := wf.LoadProfileCatalog(f.opts)
			if err != nil {
				t.Fatalf("catalog should describe unresolvable entries: %v", err)
			}
			i := slices.IndexFunc(cat.Profiles, func(p wf.ProfileSummary) bool { return p.Name == "broken" })
			if i == -1 || cat.Profiles[i].ResolveError == "" {
				t.Errorf("catalog missing resolution error: %+v", cat.Profiles)
			}
		})
	}
}

func TestBuiltinProfileValidationForDownstreamApplication(t *testing.T) {
	f := newProfileStackFixture(t)
	if err := wf.ValidateBuiltinProfiles(f.cfg); err != nil {
		t.Fatalf("valid application profiles: %v", err)
	}
	for _, tc := range []struct {
		name string
		toml string
		want string
	}{
		{"missing base", `[profiles.unselected]
base = "absent"
`, "absent"},
		{"cycle", `[profiles.unselected]
base = "second"
[profiles.second]
base = "unselected"
`, "cycle"},
		{"unknown option in unselected profile", `[profiles.unselected.options]
unknown_option = true
`, "unknown_option"},
		{"unknown label in workflow override", `[profiles.unselected.workflows.fixture-workflow]
model_map = ["@unknown-label.effort=medium"]
`, "unknown-label"},
		{"invalid model for explicitly labeled harness", `[profiles.unselected.workflows.fixture-workflow]
model_map = ["@design.harness=agy", "@design=fixture bogus model"]
`, "fixture bogus model"},
		{"headless conflict through inheritance", `[profiles.unselected]
base = "second"
[profiles.unselected.headless]
env_set = { PROFILE_TEST_VAR = "fixture" }
[profiles.second.headless]
env_drop = ["PROFILE_TEST_VAR"]
`, "PROFILE_TEST_VAR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := f.cfg
			cfg.BuiltinProfilesOrigin = "fixture-validation"
			cfg.BuiltinProfiles = wf.MustParseProfileFile("fixture-validation", []byte(tc.toml))
			err := wf.ValidateBuiltinProfiles(cfg)
			if err == nil || !strings.Contains(err.Error(), "fixture-validation") ||
				!strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ValidateBuiltinProfiles = %v, want origin and %q", err, tc.want)
			}
		})
	}

	t.Run("parse validates schema before resolving chains", func(t *testing.T) {
		for _, input := range []string{
			`[profiles.test]
base = ["codex"]
`,
			`[profiles.test]
base = "-invalid"
`,
			`[profiles.test.workflows.fixture-workflow]
base = "codex"
`,
		} {
			got, err := wf.ParseProfileFile("embedded-invalid.toml", []byte(input))
			if got != nil || err == nil || !strings.Contains(err.Error(), "embedded-invalid.toml") {
				t.Errorf("ParseProfileFile(%q) = (%+v, %v)", input, got, err)
			}
		}
	})
}

func TestProfileShowRedactsEveryLayer(t *testing.T) {
	f := newProfileStackFixture(t)
	f.write(t, "shared-user", `
default = "personal"
[profiles.personal.headless]
harness = "none"
sandbox = "off"
subscription_only = true
env_set = { PROFILE_TEST_SECRET = "fixture-show-lower", PROFILE_TEST_INHERITED = "fixture-show-inherited" }
`)
	f.write(t, "workflow-project", `
[profiles.primary]
base = "primary"
params = { old-roast-mode = "show-project" }
options = { fast = false, retries = 0 }

[profiles.primary.headless]
harness = "claude"
sandbox = "read-only"
subscription_only = false
env_set = { PROFILE_TEST_SECRET = "fixture-show-upper" }
`)
	for _, jsonOutput := range []bool{false, true} {
		args := []string{"profiles", "--show", "primary", "--workflow", fixtureWorkflow, "--workspace", f.opts.Workspace}
		if jsonOutput {
			args = append(args, "--json")
		}
		code, out, stderr := runProfileCLI(f.cfg, f.env, args...)
		if code != 0 {
			t.Fatalf("profiles --show (json=%v) exited %d: %s", jsonOutput, code, stderr)
		}
		for _, secret := range []string{"fixture-show-lower", "fixture-show-inherited", "fixture-show-upper"} {
			if strings.Contains(out, secret) || strings.Contains(stderr, secret) {
				t.Errorf("profiles --show (json=%v) leaked fixture value %q", jsonOutput, secret)
			}
		}
		for _, want := range []string{"PROFILE_TEST_SECRET", "PROFILE_TEST_INHERITED", "redacted",
			"read-only", "show-project", "design", "workflow-project", "workflow-builtin", "shared-user"} {
			if !strings.Contains(out, want) {
				t.Errorf("profiles --show (json=%v) missing %q:\n%s", jsonOutput, want, out)
			}
		}
		if jsonOutput {
			type fieldProvenance struct {
				Field     []string             `json:"field"`
				Source    wf.ProfileLayerRef   `json:"source"`
				Overrides []wf.ProfileLayerRef `json:"overrides"`
			}
			var shown struct {
				wf.ResolvedProfile
				Options map[string]json.RawMessage `json:"options"`
				Fields  []fieldProvenance          `json:"fields"`
			}
			if err := json.Unmarshal([]byte(out), &shown); err != nil {
				t.Fatal(err)
			}
			if string(shown.Options["fast"]) != "false" || string(shown.Options["retries"]) != "0" ||
				string(shown.Options["depth"]) != `"base-depth"` {
				t.Errorf("shown effective options = %+v", shown.Options)
			}
			if shown.Headless == nil || shown.Headless.All != "claude" || shown.Headless.SubscriptionOnly ||
				shown.Headless.EnvSet["PROFILE_TEST_SECRET"] != "<redacted>" ||
				shown.Headless.EnvSet["PROFILE_TEST_INHERITED"] != "<redacted>" {
				t.Errorf("shown effective headless = %+v", shown.Headless)
			}
			field := slices.IndexFunc(shown.Fields, func(entry fieldProvenance) bool {
				return slices.Equal(entry.Field, []string{"headless", "env_set", "PROFILE_TEST_SECRET"})
			})
			if field < 0 {
				t.Errorf("show omitted env_set key provenance: %+v", shown.Fields)
			} else if entry := shown.Fields[field]; entry.Source.Source != "workflow-project" ||
				len(entry.Overrides) != 1 || entry.Overrides[0].Source != "shared-user" {
				t.Errorf("env_set key provenance = %+v", entry)
			}
			checkProfileChain(t, &shown.ResolvedProfile, "engine-builtin:codex", "shared-user:personal",
				"workflow-builtin:primary", "workflow-project:primary")
		}
	}
	if resolved := f.resolve(t, "primary"); resolved.Headless.EnvSet["PROFILE_TEST_SECRET"] != "fixture-show-upper" {
		t.Errorf("redaction changed runtime profile: %+v", resolved.Headless.EnvSet)
	}
}
