package wf_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alepar/super/wf"
	"github.com/alepar/super/wftest"
)

func cliAssetPromptDef(name, embeddedPrompt string) *wf.Def {
	d := wf.New(name)
	var assets wf.AssetSet
	if embeddedPrompt != "" {
		assets = wftest.MemAssets(d, map[string]string{"prompt.md": embeddedPrompt})
	} else {
		assets = wftest.MemAssets(d, map[string]string{})
	}
	a := wf.NewAgent[pfA, string](d)
	end := wf.NewTerminal[pfEnd](d, wf.Success)
	d.OnFailure(wf.Blocked, end)
	edge := a.To(end, "done")
	a.Spec(wf.PromptFile(assets.File("prompt.md")), wf.Retry(wf.Const(1), edge))
	a.Then(edge)
	return d
}

func cliInlinePromptDef(body string) *wf.Def {
	d := wf.New("recording")
	a := wf.NewAgent[pfA, string](d)
	end := wf.NewTerminal[pfEnd](d, wf.Success)
	d.OnFailure(wf.Blocked, end)
	edge := a.To(end, "done")
	a.Spec(wftest.PromptText(body), wf.Retry(wf.Const(1), edge))
	a.Then(edge)
	return d
}

func TestCLIExplicitAssetsReplaceMissingDefault(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "prompt.md", "chosen")
	d := cliAssetPromptDef("asset-cli", "")
	cfg := wf.MainConfig{Binary: "asset-cli", Defs: []wf.Registration{{Def: d}}}
	state := filepath.Join(t.TempDir(), "state")
	callWithAssets := func(args ...string) (string, string) {
		t.Helper()
		var out, errout bytes.Buffer
		args = append(args, "--state-dir", state, "--assets", root)
		if code := wf.CLI(cfg, args, &out, &errout); code != 0 {
			t.Fatalf("%v: %d %s", args, code, &errout)
		}
		return out.String(), errout.String()
	}
	callChild := func(args ...string) string {
		t.Helper()
		var out, errout bytes.Buffer
		args = append(args, "--state-dir", state)
		if code := wf.CLI(cfg, args, &out, &errout); code != 0 {
			t.Fatalf("%v: %d %s", args, code, &errout)
		}
		return out.String()
	}
	_, warnErr := callWithAssets("run", d.Name(), "--run-id", "asset-run")
	if !strings.Contains(warnErr, "warning: using external disk assets") {
		t.Fatalf("expected warning on --assets run, got: %s", warnErr)
	}
	callWithAssets("wf", "next", "--assets", root, "0", "--json", "--run-id", "asset-run")
	callWithAssets("next", "--assets", root, "--run-id", "asset-run")
	nextOut, _ := callWithAssets("wf", "next", "1", "--json", "--run-id", "asset-run")
	var ins []wf.Instruction
	if err := json.Unmarshal([]byte(nextOut), &ins); err != nil || len(ins) != 1 {
		t.Fatalf("next: %+v (%v)", ins, err)
	}
	if strings.Contains(ins[0].Brief, "--assets") {
		t.Fatalf("emitted brief should omit --assets: %s", ins[0].Brief)
	}
	out := callChild("wf", "prompt", "pfA#1", "--json", "--run-id", "asset-run")
	var fetched wf.PromptFetch
	if err := json.Unmarshal([]byte(out), &fetched); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(fetched.Prompt, "chosen") {
		t.Fatalf("prompt missing asset content: %s", fetched.Prompt)
	}
	if strings.Contains(fetched.Prompt, "--assets") {
		t.Fatalf("child commands should omit --assets: %s", fetched.Prompt)
	}
	outFile := writeAllocated(t, ins[0].Output, `"done"`)
	callChild("wf", "validate", "pfA#1", "--run-id", "asset-run")
	callChild("wf", "done", "pfA#1", "--output", outFile, "--run-id", "asset-run")
}

func TestRunContextCarriesEffectiveAssets(t *testing.T) {
	selected := t.TempDir()
	d := cliInlinePromptDef("answer")
	wftest.MemAssets(d, map[string]string{"prompt.md": "embedded"})
	d.Param("metadata")
	seen := "unset"
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: d, Params: []wf.ParamSpec{{Name: "metadata", Derive: func(c wf.RunContext) (string, error) {
		b, _ := json.Marshal(c)
		var fields struct{ Assets string }
		_ = json.Unmarshal(b, &fields)
		seen = fields.Assets
		return "version", nil
	}}}}}}
	for _, root := range []string{selected, ""} {
		seen = "unset"
		args := []string{"run", d.Name(), "--state-dir", filepath.Join(t.TempDir(), "state"), "--run-id", "asset-test"}
		if root != "" {
			args = append(args, "--assets", root)
		}
		var out, errout bytes.Buffer
		if code := wf.CLI(cfg, args, &out, &errout); code != 0 {
			t.Fatalf("run: %d %s", code, &errout)
		}
		if seen != root {
			t.Fatalf("derived metadata used %q, want %q", seen, root)
		}
	}
}

func TestCLIAdoptReportsHashesAndCarriedInstances(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state")
	old, newDef := cliInlinePromptDef("old"), cliInlinePromptDef("new")
	call := func(d *wf.Def, args ...string) string {
		var out, errout bytes.Buffer
		args = append(args, "--state-dir", state)
		if code := wf.CLI(wf.MainConfig{Defs: []wf.Registration{{Def: d}}}, args, &out, &errout); code != 0 {
			t.Fatalf("%v: %d %s", args, code, &errout)
		}
		return errout.String()
	}
	call(old, "run", old.Name(), "--run-id", "adoption-report")
	call(old, "next", "adoption-report", "0", "--json")
	report := call(newDef, "resume", "adoption-report", "--adopt")
	for _, want := range []string{old.Hash(), newDef.Hash(), "carried root: pfA"} {
		if !strings.Contains(report, want) {
			t.Fatalf("adoption report missing %q: %s", want, report)
		}
	}
}

func TestCLIRemembersAssetRootAcrossCalls(t *testing.T) {
	root, other := t.TempDir(), t.TempDir()
	writeFile(t, root, "prompt.md", "chosen-root")
	writeFile(t, other, "prompt.md", "chosen-other")
	d := cliAssetPromptDef("remember-assets", "")
	cfg := wf.MainConfig{Binary: "asset-cli", Defs: []wf.Registration{{Def: d}}}
	state := filepath.Join(t.TempDir(), "state")
	call := func(want int, args ...string) string {
		t.Helper()
		var out, errout bytes.Buffer
		args = append(args, "--state-dir", state)
		if code := wf.CLI(cfg, args, &out, &errout); code != want {
			t.Fatalf("%v: code %d want %d: %s", args, code, want, &errout)
		}
		return out.String()
	}
	call(0, "run", d.Name(), "--run-id", "remember", "--assets", root)
	call(0, "run", d.Name(), "--run-id", "remember")
	call(2, "run", d.Name(), "--run-id", "remember", "--workspace", t.TempDir())
	call(0, "wf", "status", "--json")
	var instructions []wf.Instruction
	if err := json.Unmarshal([]byte(call(0, "wf", "next", "1", "--json")), &instructions); err != nil {
		t.Fatal(err)
	}
	out := call(0, "wf", "prompt", "pfA#1", "--json")
	if !strings.Contains(out, "chosen-root") {
		t.Fatalf("wrong prompt: %s", out)
	}
	// Adopting onto another external root updates the persisted override so root can be removed.
	call(0, "wf", "resume", "--adopt", "--assets", other)
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	call(0, "wf", "status", "--json")
	outAfter := call(0, "wf", "prompt", "pfA#1", "--json")
	if !strings.Contains(outAfter, "chosen-other") {
		t.Fatalf("prompt after adopt onto other: %s", outAfter)
	}
	output := writeAllocated(t, instructions[0].Output, `"done"`)
	call(0, "wf", "done", "pfA#1", "--output", output)
}

func TestCLIOmittedAssetsUsesEmbeddedIgnoringRepoAndHomeSkills(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	ws := t.TempDir()
	for dir, text := range map[string]string{
		filepath.Join(home, ".agents", "skills"): "home-agents",
		filepath.Join(home, ".claude", "skills"): "home-claude",
		filepath.Join(ws, ".agents", "skills"):   "repo-agents",
		filepath.Join(ws, ".claude", "skills"):   "repo-claude",
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeFile(t, dir, "prompt.md", text)
	}

	d := cliAssetPromptDef("embedded-default", "embedded-canonical")
	cfg := wf.MainConfig{Binary: "super", Defs: []wf.Registration{{Def: d}}}
	state := filepath.Join(t.TempDir(), "state")
	call := func(args ...string) string {
		t.Helper()
		var out, er bytes.Buffer
		if code := wf.CLI(cfg, append(args, "--state-dir", state), &out, &er); code != 0 {
			t.Fatalf("%v: exit %d: %s", args, code, &er)
		}
		return out.String()
	}

	resolved, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", state, "--workspace", ws})
	if err != nil || !resolved.Embedded || resolved.Root != "" {
		t.Fatalf("ResolveAssets = %+v (%v), want Embedded=true Root=\"\"", resolved, err)
	}
	call("run", d.Name(), "--workspace", ws, "--run-id", "emb1")
	var ins []wf.Instruction
	if err := json.Unmarshal([]byte(call("wf", "next", "1", "--json")), &ins); err != nil || len(ins) != 1 {
		t.Fatalf("next: %+v (%v)", ins, err)
	}
	var fetched wf.PromptFetch
	if err := json.Unmarshal([]byte(call("wf", "prompt", ins[0].Name, "--json")), &fetched); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(fetched.Prompt, "embedded-canonical") {
		t.Fatalf("prompt did not serve embedded assets:\n%s", fetched.Prompt)
	}
	for _, unintended := range []string{"home-agents", "home-claude", "repo-agents", "repo-claude"} {
		if strings.Contains(fetched.Prompt, unintended) {
			t.Fatalf("prompt leaked ambient skills directory text %q:\n%s", unintended, fetched.Prompt)
		}
	}
	var st wf.RunStatus
	if err := json.Unmarshal([]byte(call("wf", "status", "--json")), &st); err != nil {
		t.Fatal(err)
	}
	if st.AssetSource != wf.AssetSourceEmbedded || st.Assets != "" {
		t.Fatalf("status asset source = (%q, %q), want (embedded, \"\")", st.AssetSource, st.Assets)
	}
}

func TestEmittedChildCommandsOmitRecordedAssetsAndWorkInSandbox(t *testing.T) {
	ws := t.TempDir()
	repoDir := filepath.Join(ws, "custom-assets")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, repoDir, "prompt.md", "repo-local")

	makeDef := func(embedded string) *wf.Def {
		return cliAssetPromptDef("child-assets", embedded)
	}

	coordCfg := wf.MainConfig{Binary: "super", Defs: []wf.Registration{{Def: makeDef("embedded-coord")}}}
	state := filepath.Join(t.TempDir(), "state")
	callAs := func(c wf.MainConfig, args ...string) string {
		t.Helper()
		var out, er bytes.Buffer
		if code := fixtureCLI(c, append(args, "--state-dir", state), &out, &er); code != 0 {
			t.Fatalf("%v: exit %d: %s", args, code, &er)
		}
		return out.String()
	}

	callAs(coordCfg, "run", "child-assets", "--workspace", ws, "--run-id", "ca1", "--assets", repoDir)
	var ins []wf.Instruction
	if err := json.Unmarshal([]byte(callAs(coordCfg, "wf", "next", "1", "--json", "--workspace", ws)), &ins); err != nil || len(ins) != 1 {
		t.Fatalf("next: %+v (%v)", ins, err)
	}
	for _, flag := range []string{"--assets", "--workspace"} {
		if strings.Contains(ins[0].Brief, flag) {
			t.Fatalf("emitted brief unexpectedly contains %s:\n%s", flag, ins[0].Brief)
		}
	}

	sandboxHome := t.TempDir()
	t.Setenv("HOME", sandboxHome)
	sandboxCfg := wf.MainConfig{Binary: "super", Defs: []wf.Registration{{Def: makeDef("sandbox-embedded")}}}

	tok := claimToken(t, ins[0])
	out := callAs(sandboxCfg, "wf", "prompt", "--claim", tok, "--json")
	var fetched wf.PromptFetch
	if err := json.Unmarshal([]byte(out), &fetched); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(fetched.Prompt, "repo-local") || strings.Contains(fetched.Prompt, "sandbox-embedded") {
		t.Fatalf("prompt did not render recorded external assets:\n%s", fetched.Prompt)
	}
	for _, verb := range []string{"wf done ", "wf failed "} {
		idx := strings.Index(fetched.Prompt, verb)
		if idx < 0 {
			t.Fatalf("prompt lacks %q:\n%s", verb, fetched.Prompt)
		}
		line, _, _ := strings.Cut(fetched.Prompt[idx:], "\n")
		for _, flag := range []string{"--assets", "--workspace"} {
			if strings.Contains(line, flag) {
				t.Fatalf("%q line unexpectedly contains %s:\n%s", verb, flag, line)
			}
		}
		if verb == "wf done " && !strings.Contains(line, "--stdin") {
			t.Fatalf("%q line lacks --stdin:\n%s", verb, line)
		}
	}

	aliasDir := filepath.Join(t.TempDir(), "repo-skills-alias")
	if err := os.Symlink(repoDir, aliasDir); err != nil {
		t.Fatal(err)
	}
	callAs(sandboxCfg, "wf", "prompt", "--claim", tok, "--assets", repoDir, "--json")
	callAs(sandboxCfg, "wf", "prompt", "--claim", tok, "--assets", aliasDir, "--json")

	outFile := writeAllocated(t, ins[0].Output, `"done"`)
	callAs(sandboxCfg, "wf", "validate", "--claim", tok)
	callAs(sandboxCfg, "wf", "validate", "--claim", tok, "--assets", aliasDir)
	callAs(sandboxCfg, "wf", "done", "--claim", tok, "--output", outFile)
}

func TestCLIAssetsExtractAndWarningModeOverride(t *testing.T) {
	d := wf.New("extract-wf")
	assets := wftest.MemAssets(d, map[string]string{
		"prompt.md":       "embedded prompt v1",
		"scripts/tool.sh": "#!/bin/sh\necho ok\n",
	})
	a := wf.NewAgent[pfA, string](d)
	end := wf.NewTerminal[pfEnd](d, wf.Success)
	d.OnFailure(wf.Blocked, end)
	edge := a.To(end, "done")
	a.Spec(wf.PromptFile(assets.File("prompt.md"), wf.Bound("TOOL", assets.File("scripts/tool.sh").Ref())), wf.Retry(wf.Const(1), edge))
	a.Then(edge)

	cfg := wf.MainConfig{Binary: "super", Defs: []wf.Registration{{Def: d}}}
	dest := filepath.Join(t.TempDir(), "extracted")
	var out, er bytes.Buffer
	if code := wf.CLI(cfg, []string{"wf", "assets", "extract", "--out", dest}, &out, &er); code != 0 {
		t.Fatalf("assets extract failed (%d): %s", code, &er)
	}
	fi, err := os.Stat(filepath.Join(dest, "scripts/tool.sh"))
	if err != nil || fi.Mode().Perm()&0o111 == 0 {
		t.Fatalf("shebang script not executable: %v %v", fi, err)
	}

	// Extracting again into a non-empty directory without --force is refused.
	out.Reset()
	er.Reset()
	if code := wf.CLI(cfg, []string{"wf", "assets", "extract", "--out", dest}, &out, &er); code == 0 {
		t.Fatal("assets extract into non-empty dir without --force succeeded")
	}
	// --force overwrites cleanly.
	out.Reset()
	er.Reset()
	if code := wf.CLI(cfg, []string{"wf", "assets", "extract", "--out", dest, "--force"}, &out, &er); code != 0 {
		t.Fatalf("assets extract --force failed (%d): %s", code, &er)
	}

	// Edit extracted prompt and run with --assets <dest> in warning mode.
	writeFile(t, dest, "prompt.md", "edited extracted prompt v2")
	state := filepath.Join(t.TempDir(), "state")
	ws := t.TempDir()
	out.Reset()
	er.Reset()
	if code := wf.CLI(cfg, []string{"run", d.Name(), "--workspace", ws, "--state-dir", state, "--run-id", "ex1", "--assets", dest}, &out, &er); code != 0 {
		t.Fatalf("run --assets failed (%d): %s", code, &er)
	}
	if !strings.Contains(er.String(), "warning: using external disk assets") {
		t.Fatalf("missing warning on --assets run: %s", &er)
	}
	out.Reset()
	er.Reset()
	if code := wf.CLI(cfg, []string{"wf", "next", "1", "--json", "--state-dir", state}, &out, &er); code != 0 {
		t.Fatalf("next failed (%d): %s", code, &er)
	}
	var ins []wf.Instruction
	if err := json.Unmarshal(out.Bytes(), &ins); err != nil || len(ins) != 1 {
		t.Fatalf("next instructions: %+v (%v)", ins, err)
	}
	out.Reset()
	er.Reset()
	if code := wf.CLI(cfg, []string{"wf", "prompt", ins[0].Name, "--json", "--state-dir", state}, &out, &er); code != 0 {
		t.Fatalf("prompt failed (%d): %s", code, &er)
	}
	var fetched wf.PromptFetch
	if err := json.Unmarshal(out.Bytes(), &fetched); err != nil || !strings.Contains(fetched.Prompt, "edited extracted prompt v2") {
		t.Fatalf("fetched prompt = %q (%v), want edited extracted prompt", fetched.Prompt, err)
	}
}

func TestWarningModeAssetsOverrideDoesNotTriggerDefChanged(t *testing.T) {
	dirA, dirB := t.TempDir(), t.TempDir()
	writeFile(t, dirA, "prompt.md", "prompt from dirA")
	writeFile(t, dirB, "prompt.md", "prompt from dirB")

	d := cliAssetPromptDef("warn-override", "embedded prompt")
	cfg := wf.MainConfig{Binary: "super", Defs: []wf.Registration{{Def: d}}}
	state := filepath.Join(t.TempDir(), "state")
	ws := t.TempDir()

	var out, er bytes.Buffer
	if code := wf.CLI(cfg, []string{"run", d.Name(), "--workspace", ws, "--run-id", "w1", "--assets", dirA, "--state-dir", state}, &out, &er); code != 0 {
		t.Fatalf("run: %d %s", code, &er)
	}
	for _, argv := range [][]string{
		{"wf", "status", "--assets", dirB, "--state-dir", state},
		{"wf", "next", "1", "--json", "--assets", dirB, "--state-dir", state},
	} {
		out.Reset()
		er.Reset()
		if code := wf.CLI(cfg, argv, &out, &er); code != 0 {
			t.Fatalf("%v: exit %d, want 0 (warning mode): %s", argv, code, &er)
		}
		if !strings.Contains(er.String(), "warning: using external disk assets") {
			t.Fatalf("%v: expected external assets warning on stderr:\n%s", argv, &er)
		}
	}
}

func TestRelocatedRunChildCommandsKeepWorkspace(t *testing.T) {
	base := t.TempDir()
	oldRoot := filepath.Join(base, "old")
	newRoot := filepath.Join(base, "moved")
	oldWS := filepath.Join(oldRoot, "workspace")
	oldAssets := filepath.Join(oldWS, "assets")
	if err := os.MkdirAll(oldAssets, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, oldAssets, "prompt.md", "work in {{workspace}}")

	d := cliAssetPromptDef("relocated-child-ws", "")
	cfg := wf.MainConfig{Binary: "move-cli", Defs: []wf.Registration{{Def: d}}}

	call := func(root string, args ...string) string {
		t.Helper()
		var out, er bytes.Buffer
		args = append(args, "--state-dir", filepath.Join(root, "state"), "--workspace", filepath.Join(root, "workspace"))
		if code := wf.CLI(cfg, args, &out, &er); code != 0 {
			t.Fatalf("%v: exit %d: %s", args, code, &er)
		}
		return out.String()
	}

	call(oldRoot, "run", d.Name(), "--run-id", "reloc1", "--assets", oldAssets)
	if err := os.Rename(oldRoot, newRoot); err != nil {
		t.Fatal(err)
	}

	newState := filepath.Join(newRoot, "state")
	newWS := filepath.Join(newRoot, "workspace")
	var ins []wf.Instruction
	if err := json.Unmarshal([]byte(call(newRoot, "wf", "next", "1", "--json")), &ins); err != nil || len(ins) != 1 {
		t.Fatalf("next after relocation: %+v (%v)", ins, err)
	}
	if !strings.Contains(ins[0].Brief, "--workspace "+newWS) {
		t.Fatalf("relocated brief dropped --workspace %s:\n%s", newWS, ins[0].Brief)
	}
	if strings.Contains(ins[0].Brief, "--assets") || strings.Contains(ins[0].Brief, oldRoot) {
		t.Fatalf("relocated brief carried --assets or oldRoot:\n%s", ins[0].Brief)
	}

	tok := claimToken(t, ins[0])
	var fetched wf.PromptFetch
	if err := json.Unmarshal([]byte(call(newRoot, "wf", "prompt", "--claim", tok, "--json")), &fetched); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(fetched.Prompt, "work in "+newWS) || strings.Contains(fetched.Prompt, oldRoot) {
		t.Fatalf("relocated prompt wrong:\n%s", fetched.Prompt)
	}
	for _, verb := range []string{"wf done ", "wf failed "} {
		idx := strings.Index(fetched.Prompt, verb)
		if idx < 0 {
			t.Fatalf("prompt lacks %q:\n%s", verb, fetched.Prompt)
		}
		line, _, _ := strings.Cut(fetched.Prompt[idx:], "\n")
		if !strings.Contains(line, "--workspace "+newWS) {
			t.Fatalf("relocated %q line dropped --workspace %s:\n%s", verb, newWS, line)
		}
		if strings.Contains(line, "--assets") {
			t.Fatalf("relocated %q line carried --assets:\n%s", verb, line)
		}
	}

	code, _, stderr := runCLIWithStdin(t, cfg, []string{"wf", "done", "--claim", tok, "--stdin", "--state-dir", newState, "--workspace", newWS}, `"done"`)
	if code != 0 {
		t.Fatalf("relocated done --stdin without --assets failed (%d): %s", code, stderr)
	}
	if _, err := os.Stat(oldRoot); !os.IsNotExist(err) {
		t.Fatalf("original root recreated: %v", err)
	}
}

func TestAssetReadErrorOnENOENT(t *testing.T) {
	root := t.TempDir()
	promptPath := filepath.Join(root, "prompt.md")
	writeFile(t, root, "prompt.md", "live prompt")

	d := cliAssetPromptDef("enoent-assets", "embedded prompt")
	cfg := wf.MainConfig{Binary: "super", Defs: []wf.Registration{{Def: d}}}

	assertAssetENOENT := func(err error, label string) {
		t.Helper()
		var are *wf.AssetReadError
		if !errors.As(err, &are) {
			t.Fatalf("%s: err = %T (%v), want *wf.AssetReadError", label, err, err)
		}
		if !errors.Is(err, fs.ErrNotExist) || errors.Is(err, wf.ErrDefChanged) {
			t.Fatalf("%s: err = %v; want ErrNotExist=true, ErrDefChanged=false", label, err)
		}
		for _, want := range []string{"asset read failed:", "fix:", "--assets"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("%s: message missing %q:\n%s", label, want, err.Error())
			}
		}
	}

	// 1. CLI run with missing --assets directory fails lint (exit 2) without memoizing.
	missingDir := filepath.Join(t.TempDir(), "missing-root")
	state0 := filepath.Join(t.TempDir(), "state0")
	var out, er bytes.Buffer
	if code := wf.CLI(cfg, []string{"run", d.Name(), "--run-id", "m0", "--state-dir", state0, "--workspace", t.TempDir(), "--assets", missingDir}, &out, &er); code != 2 {
		t.Fatalf("CLI run on missing --assets exited %d, want 2: %s", code, &er)
	}
	if err := os.MkdirAll(missingDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, missingDir, "prompt.md", "restored")
	out.Reset()
	er.Reset()
	if code := wf.CLI(cfg, []string{"run", d.Name(), "--run-id", "m0", "--state-dir", state0, "--workspace", t.TempDir(), "--assets", missingDir}, &out, &er); code != 0 {
		t.Fatalf("CLI run after restoring missing --assets failed (%d): %s", code, &er)
	}

	// 2. Start a valid external --assets run, then remove prompt.md ->
	// Assets.Read returns *AssetReadError (never ErrDefChanged), AdoptOnly onto
	// the incomplete external directory is refused, and restoring recovers.
	state := t.TempDir()
	ws := t.TempDir()
	e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
		Defs: []*wf.Def{d}, Workspace: ws, StateRoot: state, Assets: root,
		RunDir: func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
	}).(*wf.Engine)
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	resolved, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", state, "--run-id", string(run)})
	if err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(promptPath); err != nil {
		t.Fatal(err)
	}

	_, err = resolved.Read("prompt.md")
	assertAssetENOENT(err, "Assets.Read missing asset")

	dV2 := cliAssetPromptDef("enoent-assets", "embedded prompt").Version(2)
	eAdopt := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
		Defs: []*wf.Def{dV2}, Workspace: ws, StateRoot: state, Assets: root, Adopt: true,
	}).(*wf.Engine)
	if _, _, err := eAdopt.AdoptOnly(run); err == nil || !strings.Contains(err.Error(), "prompt.md") {
		t.Fatalf("AdoptOnly with missing external asset = %v, want refusal naming prompt.md", err)
	}

	// Restore prompt.md and confirm recovery in the same process.
	writeFile(t, root, "prompt.md", "live prompt")
	if b, err := resolved.Read("prompt.md"); err != nil || string(b) != "live prompt" {
		t.Fatalf("Assets.Read after restore = %q, %v", b, err)
	}
	if ins, err := e.HandOut(run, 1); err != nil || len(ins) != 1 {
		t.Fatalf("HandOut after restoring asset failed: %v, %v", ins, err)
	}
}

func TestAssetReadErrorOnEPERM(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0000 does not trigger EPERM as root")
	}
	root := t.TempDir()
	t.Cleanup(func() { _ = os.Chmod(root, 0o755) })
	writeFile(t, root, "prompt.tmpl.md", "Hello.\n")

	d := wf.New("eperm-cli")
	assets := wftest.MemAssets(d, map[string]string{"prompt.tmpl.md": "Embedded hello.\n"})
	a := wf.NewAgent[pfA, string](d)
	end := wf.NewTerminal[pfEnd](d, wf.Success)
	edge := a.To(end, "done")
	d.OnFailure(wf.Blocked, end)
	a.Spec(wf.PromptTemplate(assets.File("prompt.tmpl.md")), wf.Retry(wf.Const(1), edge))
	a.Then(edge)

	state := t.TempDir()
	ws := t.TempDir()
	e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{
		Defs: []*wf.Def{d}, Workspace: ws, StateRoot: state, Assets: root,
		RunDir: func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) },
	}).(*wf.Engine)
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := wf.MainConfig{Binary: "super", Defs: []wf.Registration{{Def: d}}}
	resolved, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", state, "--run-id", string(run)})
	if err != nil {
		t.Fatal(err)
	}

	if err := os.Chmod(root, 0o000); err != nil {
		t.Fatal(err)
	}

	assertPerm := func(err error, label string) {
		t.Helper()
		var are *wf.AssetReadError
		if !errors.As(err, &are) {
			t.Fatalf("%s: err = %T (%v), want *wf.AssetReadError", label, err, err)
		}
		if !errors.Is(err, fs.ErrPermission) || errors.Is(err, wf.ErrDefChanged) {
			t.Fatalf("%s: err = %v; want ErrPermission=true, ErrDefChanged=false", label, err)
		}
		for _, want := range []string{"asset read failed:", "fix:", "--assets"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("%s: message missing %q:\n%s", label, want, err.Error())
			}
		}
	}

	_, err = resolved.Read("prompt.tmpl.md")
	assertPerm(err, "Assets.Read EPERM")

	// Status does not read disk assets (Def.Hash() is structural), so it succeeds even while root is 0000.
	var out, er bytes.Buffer
	if code := wf.CLI(cfg, []string{"wf", "status", "--state-dir", state, "--run-id", string(run)}, &out, &er); code != 0 {
		t.Fatalf("CLI status on structural hash exited %d: %s", code, &er)
	}

	// Restore permissions and confirm non-memoization in the same process.
	if err := os.Chmod(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if ins, err := e.HandOut(run, 1); err != nil || len(ins) != 1 {
		t.Fatalf("HandOut after chmod 0755 failed: %v, %v", ins, err)
	}
}
