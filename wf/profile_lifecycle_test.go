package wf_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/alepar/super/wf"
)

func profileRecords(t *testing.T, state, run string) []wf.JournalRecord {
	t.Helper()
	j := wf.FileJournal(state)
	unlock, err := j.Lock(wf.RunID(run))
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	records, err := j.Records(wf.RunID(run))
	if err != nil {
		t.Fatal(err)
	}
	return records
}

func TestTwoStackProfileRunLifecycle(t *testing.T) {
	d := buildProfileConfigDef("profile-life")
	ws, state, xdg := t.TempDir(), t.TempDir(), t.TempDir()
	shared := filepath.Join(xdg, "super", "profiles.toml")
	const appPath = "super/test-app/profiles.toml"
	app := filepath.Join(xdg, appPath)
	env := map[string]string{"XDG_CONFIG_HOME": xdg, "CLAUDECODE": "1"}
	cfg := wf.MainConfig{
		Defs: []wf.Registration{{
			Def:    d,
			Params: []wf.ParamSpec{{Name: "payload", Required: true}},
		}},
		UserProfilePath: appPath,
		BuiltinProfiles: wf.MustParseProfileFile("test-app", []byte(`
default = "starter"
[profiles.starter]
model_map = ["@design=sonnet"]
params = { payload = "required payload" }
[profiles.starter.options]
fast = true
[profiles.refresh]
model_map = ["@design=haiku"]
params = { roast-mode = "refresh-mode" }
[profiles.refresh.options]
fast = false
[profiles.refresh.headless]
sandbox = "off"
[profiles.clean]
base = "none"
`)),
	}
	writeProfileTOML(t, shared, `
default = "personal"
[profiles.personal]
model_map = ["strong=sonnet"]
params = { unrelated = "allowed", old-roast-mode = "personal-mode" }
[profiles.personal.headless]
sandbox = "read-only"
`)
	writeProfileTOML(t, app, `
[profiles.starter]
base = "starter"
params = { old-roast-mode = "" }
`)
	invoke := func(env map[string]string, args ...string) string {
		t.Helper()
		args = append(args, "--state-dir", state, "--workspace", ws)
		code, out, errOut := runProfileCLI(cfg, env, args...)
		if code != 0 {
			t.Fatalf("%v exited %d: %s", args, code, errOut)
		}
		return strings.TrimSpace(out)
	}
	startArgs := []string{"run", "profile-life", "--param", "key=lifecycle"}
	run := invoke(env, startArgs...)
	started := stampedStart(t, profileRecords(t, state, run))
	wantSources := []string{"shared-user", "workflow-builtin", "workflow-user"}
	var sources []string
	for _, ref := range started.ProfileChain {
		sources = append(sources, ref.Source)
	}
	if !slices.Equal(sources, wantSources) || started.Profile != "starter" || started.Params["unrelated"] != "allowed" ||
		started.Params["roast-mode"] != "" || !slices.Contains(started.Given, "roast-mode") ||
		started.Headless == nil || started.Headless.Sandbox != "read-only" {
		t.Fatalf("run_started did not record merged profile: %+v", started)
	}
	var options profOptions
	if err := json.Unmarshal(started.Options, &options); err != nil || !options.Fast {
		t.Fatalf("recorded options = %s, error %v", started.Options, err)
	}

	writeProfileTOML(t, app, `[bad`)
	writeProfileTOML(t, shared, `[also-bad`)
	if got := invoke(env, startArgs...); got != run {
		t.Fatalf("live attach returned %s, want %s", got, run)
	}
	stop := func() {
		invoke(env, "stop", run, "--reason", "pause")
	}
	plain := map[string]string{"XDG_CONFIG_HOME": xdg}
	stop()
	invoke(plain, "resume", run, "--operator", "owner", "--reason", "keep")
	readStatus := func() wf.RunStatus {
		t.Helper()
		var status wf.RunStatus
		if err := json.Unmarshal([]byte(invoke(env, "status", run, "--json")), &status); err != nil {
			t.Fatal(err)
		}
		return status
	}
	if got := readStatus().Models.ModelMap["strong"]; got != "sonnet" {
		t.Fatalf("plain resume map strong = %s, want sonnet", got)
	}

	writeProfileTOML(t, app, "")
	writeProfileTOML(t, shared, `
default = "personal"
[profiles.personal]
model_map = ["strong=haiku"]
`)
	stop()
	invoke(plain, "resume", run, "--operator", "owner", "--reason", "refresh", "--profile", "refresh")
	status := readStatus()
	var resumedOptions profOptions
	if err := json.Unmarshal(status.Options, &resumedOptions); err != nil {
		t.Fatal(err)
	}
	if status.Models.ModelMap["strong"] != "haiku" ||
		len(status.Models.LabelRules) != 1 || status.Models.LabelRules[0].Value != "haiku" ||
		status.Profile != "starter" || resumedOptions != options {
		t.Fatalf("resume --profile did not apply only the effective routing: %+v", status)
	}
	stop()
	invoke(plain, "resume", run, "--operator", "owner", "--reason", "clear", "--profile", "clean")
	status = readStatus()
	if len(status.Models.ModelMap) != 0 || len(status.Models.LabelRules) != 0 {
		t.Fatalf("empty explicit profile retained old routing: %+v", status.Models)
	}
	records := profileRecords(t, state, run)
	var last wf.ResumedData
	for _, r := range records {
		if r.Kind == wf.JournalResumed {
			last = wf.ResumedData{}
			if err := json.Unmarshal(r.Data, &last); err != nil {
				t.Fatal(err)
			}
		}
	}
	if last.ModelMap == nil || len(last.ModelMap) != 0 || len(last.LabelRules) != 0 {
		t.Fatalf("explicit empty model map was not journaled: %+v", last)
	}
}

type profileSuccessorEnd struct{}

func TestTwoStackProfileSuccessorAndDriveUseJournal(t *testing.T) {
	d := wf.New("profile-successor")
	d.RunKey(d.Param("key"))
	d.Param("derived")
	wf.NewTerminal[profileSuccessorEnd](d, wf.Success)
	ws, state, xdg := t.TempDir(), t.TempDir(), t.TempDir()
	env := map[string]string{"XDG_CONFIG_HOME": xdg}
	derived := "first"
	cfg := wf.MainConfig{
		Defs: []wf.Registration{{
			Def: d,
			Params: []wf.ParamSpec{
				{Name: "key", Value: "successor"},
				{Name: "derived", Derive: func(wf.RunContext) (string, error) { return derived, nil }},
			},
		}},
		BuiltinProfiles: wf.MustParseProfileFile("test-app", []byte(`
default = "starter"
[profiles.starter]
model_map = ["strong.effort=medium"]
`)),
	}
	shared := filepath.Join(xdg, "super", "profiles.toml")
	writeProfileTOML(t, shared, `
default = "personal"
[profiles.personal.headless]
sandbox = "read-only"
`)
	invoke := func(args ...string) string {
		t.Helper()
		code, out, errOut := runProfileCLI(cfg, env, append(args, "--workspace", ws, "--state-dir", state)...)
		if code != 0 {
			t.Fatalf("%v exited %d: %s", args, code, errOut)
		}
		return strings.TrimSpace(out)
	}
	args := []string{"run", d.Name()}
	first := invoke(args...)
	before := stampedStart(t, profileRecords(t, state, first))
	writeProfileTOML(t, shared, `[bad`)
	cfg.BuiltinProfiles = &wf.ProfileFile{Default: "missing"}
	invoke("drive", first, "--once")
	derived = "second"
	second := invoke(args...)
	after := stampedStart(t, profileRecords(t, state, second))
	if first == second || after.Predecessor != wf.RunID(first) ||
		!slices.Equal(after.ProfileChain, before.ProfileChain) || after.Profile != before.Profile ||
		after.ModelMap["strong.effort"] != "medium" || after.Headless == nil || after.Headless.Sandbox != "read-only" ||
		after.Params["derived"] != "second" {
		t.Fatalf("successor did not carry recorded profile: %+v", after)
	}
}

func TestTwoStackProfileSuccessorRecoversRecordedInputs(t *testing.T) {
	d := wf.New("profile-inputs")
	d.RunKey(d.Param("key"))
	d.Param("payload")
	d.Param("topic").Alias("old-topic")
	d.Param("location").Path(wf.WorkspaceRelative)
	wf.NewTerminal[profileSuccessorEnd](d, wf.Success)
	cfg := wf.MainConfig{Defs: []wf.Registration{{
		Def: d,
		Params: []wf.ParamSpec{
			{Name: "key", Required: true},
			{Name: "payload", File: true, Required: true},
		},
	}}}
	ws, state, xdg := t.TempDir(), t.TempDir(), t.TempDir()
	env := map[string]string{"XDG_CONFIG_HOME": xdg}
	for file, body := range map[string]string{"original.txt": "@recorded contents", "changed.txt": "new contents"} {
		if err := os.WriteFile(filepath.Join(ws, file), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	shared := filepath.Join(xdg, "super", "profiles.toml")
	writeProfileTOML(t, shared, `
default = "personal"
[profiles.personal]
params = { key = "stable", payload = "@original.txt", topic = "original", location = "docs/original.md" }
`)
	invoke := func(args ...string) string {
		t.Helper()
		base := []string{"run", d.Name(), "--workspace", ws, "--state-dir", state}
		code, out, errOut := runProfileCLI(cfg, env, append(base, args...)...)
		if code != 0 {
			t.Fatalf("%v exited %d: %s", args, code, errOut)
		}
		return strings.TrimSpace(out)
	}
	finish := func(run string) {
		t.Helper()
		if code, _, errOut := runProfileCLI(cfg, env, "drive", run, "--once", "--state-dir", state); code != 0 {
			t.Fatalf("drive %s exited %d: %s", run, code, errOut)
		}
	}
	first := invoke()
	finish(first)
	writeProfileTOML(t, shared, `
default = "personal"
[profiles.personal]
params = { key = "stable", payload = "@changed.txt", topic = "changed", location = "docs/changed.md" }
`)
	second := invoke("--param", "old-topic=operator")
	secondStart := stampedStart(t, profileRecords(t, state, second))
	if secondStart.Predecessor != wf.RunID(first) || secondStart.Params["payload"] != "@recorded contents" ||
		secondStart.Params["topic"] != "operator" || secondStart.Params["location"] != "docs/original.md" ||
		secondStart.ParamPaths["location"] != wf.WorkspaceRelative {
		t.Fatalf("profile-assisted successor lost recorded inputs: %+v", secondStart)
	}

	finish(second)
	writeProfileTOML(t, shared, `[malformed`)
	third := invoke("--continue", second, "--param", "payload=@changed.txt")
	thirdStart := stampedStart(t, profileRecords(t, state, third))
	if thirdStart.Predecessor != wf.RunID(second) || thirdStart.Params["key"] != "stable" ||
		thirdStart.Params["payload"] != "new contents" || thirdStart.Params["topic"] != "operator" ||
		thirdStart.Params["location"] != "docs/original.md" ||
		thirdStart.ParamPaths["location"] != wf.WorkspaceRelative {
		t.Fatalf("continuation lost recorded inputs or CLI overrides: %+v", thirdStart)
	}
}

func TestTwoStackProfileSharedValidationIsAttributed(t *testing.T) {
	d := buildProfileConfigDef("strict-profile")
	ws, state, xdg := t.TempDir(), t.TempDir(), t.TempDir()
	shared := filepath.Join(xdg, "super", "profiles.toml")
	env := map[string]string{"XDG_CONFIG_HOME": xdg}
	cfg := wf.MainConfig{
		Defs: []wf.Registration{{Def: d}},
		BuiltinProfiles: wf.MustParseProfileFile("test-app", []byte(`
default = "starter"
[profiles.starter]
`)),
	}
	for _, tc := range []struct{ name, body, detail string }{
		{"label", `model_map = ["@other=sonnet"]`, `unknown label "@other"`},
		{"options", `options = { unknown = false }`, `unknown field "unknown"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeProfileTOML(t, shared, "default = \"personal\"\n[profiles.personal]\n"+tc.body+"\n")
			code, _, errOut := runProfileCLI(cfg, env, "run", d.Name(), "--workspace", ws, "--state-dir", state, "--param", "key=strict")
			if code != 2 || !strings.Contains(errOut, shared) || !strings.Contains(errOut, "personal") ||
				!strings.Contains(errOut, tc.detail) {
				t.Fatalf("expected attributed usage error, got %d: %s", code, errOut)
			}
		})
	}
}
