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
