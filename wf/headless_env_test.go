package wf_test

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/alepar/super/wf"
)

func TestChildEnvSetCapability(t *testing.T) {
	for _, row := range wf.Subcommands {
		if row.Name == "run" && slices.Contains(row.Flags, "--child-env-set NAME=VALUE") {
			t.Log(`wf.Subcommands run Flags contains "--child-env-set NAME=VALUE"`)
			return
		}
	}
	t.Fatal("run lacks the exact --child-env-set capability entry")
}

func TestChildEnvSetRejectsInvalidAssignmentsWithoutValues(t *testing.T) {
	const value = "synthetic-value"
	for _, tc := range []struct {
		name   string
		args   []string
		reason string
	}{
		{"missing equals", []string{"--child-env-set", value}, "want NAME=VALUE"},
		{"invalid name", []string{"--child-env-set=1Bad=" + value}, "want NAME=VALUE"},
		{"zero byte", []string{"--child-env-set", "VALID=" + value + "\x00"}, "without NUL"},
		{"duplicate", []string{"--child-env-set", "VALID=", "--child-env-set", "VALID=" + value}, "duplicate"},
		{"identity", []string{"--child-env-set", "CODEX_THREAD_ID=" + value}, "owns"},
		{"billing", []string{"--child-env-set", "ANTHROPIC_API_KEY=" + value}, "owns"},
		{"native scrub", []string{"--child-env-set", "GIT_DIR=" + value}, "owns"},
		{"exact drop", []string{"--child-env-drop", "VALID", "--child-env-set", "VALID=" + value}, "drop rule"},
		{"prefix drop", []string{"--child-env-set", "VALID=" + value, "--child-env-drop", "VAL*"}, "drop rule"},
		{"handle", []string{"--child-handle-env", "VALID", "--child-env-set", "VALID=" + value}, "handle variable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, out, errOut := runProfileCLI(wf.MainConfig{}, nil, append([]string{"run", "unused"}, tc.args...)...)
			if code != 2 || !strings.Contains(errOut, "--child-env-set") || !strings.Contains(errOut, tc.reason) ||
				strings.Contains(out+errOut, value) {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errOut)
			}
		})
	}
}

func TestChildEnvSetRejectsProfileAndCLIConflicts(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "profiles.toml")
	writeProfileTOML(t, profile, `
default = "ops"
[profiles.ops.headless]
env_set = { WF_CHILD_FIXTURE = "synthetic-value" }
`)
	def := hhDef(t, "env-conflict", "codex")
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: def}}}
	code, _, errOut := runProfileCLI(cfg, nil,
		"run", "env-conflict", "--run-id", "r1", "--workspace", t.TempDir(), "--state-dir", t.TempDir(),
		"--profile-file", profile, "--child-env-drop", "WF_CHILD_*")
	if code != 2 || !strings.Contains(errOut, "drop rule") || strings.Contains(errOut, "synthetic-value") {
		t.Fatalf("exit %d, stderr %q", code, errOut)
	}
}

func TestChildEnvSetRejectsReservedProgrammaticConfig(t *testing.T) {
	def := hhDef(t, "env-reserved", "claude")
	engine := wf.NewEngine(wf.MemJournal(), wf.NewAdapters(), wf.EngineOptions{
		Defs: []*wf.Def{def}, RunID: "r1", StateRoot: t.TempDir(), Harness: "codex",
		Headless: &wf.HeadlessConfig{EnvSet: map[string]string{"GIT_WORK_TREE": "synthetic-value"}},
	})
	if _, err := engine.Run(def, nil, nil); !errors.Is(err, wf.ErrRejected) {
		t.Fatalf("Run = %v, want ErrRejected", err)
	}
}

func TestHeadlessChildEnvWithoutSetPreservesAmbientMarker(t *testing.T) {
	def := hhDef(t, "env-default", "claude")
	r := newDrRig(t, def, "codex", drTurnEnded, wf.EngineOptions{})
	r.d.Environ = []string{"HERDR_THREADS_CHILD=ambient", "CODEX_THREAD_ID=parent"}
	r.step(wf.DriveGoing)
	if !slices.Contains(r.p.env, "HERDR_THREADS_CHILD=ambient") || slices.Contains(r.p.env, "CODEX_THREAD_ID=parent") {
		t.Fatalf("default child environment = %q", r.p.env)
	}
}
