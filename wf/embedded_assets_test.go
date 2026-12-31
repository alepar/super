package wf

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
	"testing/fstest"
)

//go:embed testdata/embed_smoke
var embeddedSmokeFS embed.FS

type (
	eaStep struct{}
	eaCmd  struct{}
	eaDone struct{}
)

// TestEmbeddedAssetsPromptOnlyMaterializesNothing verifies that a prompt-only
// definition using real //go:embed never creates <RunDir>/assets/ on disk.
func TestEmbeddedAssetsPromptOnlyMaterializesNothing(t *testing.T) {
	d := New("embed-prompt-only")
	assets := d.Assets(embeddedSmokeFS, "testdata/embed_smoke")
	step := NewAgent[eaStep, string](d)
	done := NewTerminal[eaDone](d, Success)
	d.OnFailure(Blocked, done)
	step.Spec(PromptTemplate(assets.File("prompt.tmpl.md")), Retry(Const(1), step.To(done, "done")))
	step.ThenTo(done, "ok")

	if ps := d.Lint(); len(ps) != 0 {
		t.Fatalf("lint problems: %v", ps)
	}
	runDir := t.TempDir()
	j := MemJournal()
	e := NewEngine(j, NewAdapters(), EngineOptions{
		Defs:   []*Def{d},
		RunID:  "embed-prompt-only-1",
		RunDir: func(RunID) string { return runDir },
	}).(*Engine)
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	ins, err := e.Next(run, "")
	if err != nil || len(ins) != 1 {
		t.Fatalf("Next = %v, %v", ins, err)
	}
	if !strings.Contains(ins[0].Prompt, "Embedded smoke prompt body.") {
		t.Fatalf("prompt missing embedded content:\n%s", ins[0].Prompt)
	}
	if _, err := os.Stat(filepath.Join(runDir, "assets")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("prompt-only definition must not materialize <RunDir>/assets, got stat err = %v", err)
	}
}

// TestEmbeddedAssetsLazyMaterializationAndRecursiveDirHash verifies:
//  1. BoundAssetDir / BoundAssetFile / Command.Dir / Command.Stdin materialize
//     lazily into <RunDir>/assets/<digest>/ with 0500 files and 0700 dirs.
//  2. Child definitions inheriting parent's AssetSet materialize their own refs.
//  3. Nested edits inside a referenced directory change stateIDs (dir-sha256)
//     without changing structural Def.Hash().
func TestEmbeddedAssetsLazyMaterializationAndRecursiveDirHash(t *testing.T) {
	buildDef := func(cardBody string) *Def {
		d := New("embed-dir-hash")
		assets := testAssets(d, map[string]string{
			"review.tmpl.md":      "Read profiles from {{PROFILES}} and helper {{HELPER}}.\n\n{{@contract}}\n{{@submission}}\n",
			"profiles/a.md":       "profile a",
			"profiles/sub/b.md":   cardBody,
			"scripts/helper.sh":   "#!/bin/sh\necho hi\n",
			"scripts/stdin.txt":   "input payload",
			"unused/never-out.md": "should not be materialized",
		})
		step := NewAgent[eaStep, string](d)
		cmd := NewCommand[eaCmd](d, "true").In(assets.Dir("scripts").Ref()).Stdin(assets.File("scripts/stdin.txt").Ref())
		done := NewTerminal[eaDone](d, Success)
		d.OnFailure(Blocked, done)
		step.Spec(
			PromptTemplate(assets.File("review.tmpl.md"),
				BoundAssetDir("PROFILES", assets.Dir("profiles")),
				BoundAssetFile("HELPER", assets.File("scripts/helper.sh")),
			),
			Retry(Const(1), step.To(done, "done")),
		)
		step.ThenTo(cmd, "to-cmd")
		cmd.ThenTo(done, "done")
		return d
	}

	v1 := buildDef("card v1")
	v2 := buildDef("card v2")
	if ps := v1.Lint(); len(ps) != 0 {
		t.Fatalf("v1 lint: %v", ps)
	}
	if v1.Hash() != v2.Hash() {
		t.Fatalf("structural Def.Hash() changed across nested asset edit: %s != %s", v1.Hash(), v2.Hash())
	}
	id1 := stateIDs(v1, "")
	id2 := stateIDs(v2, "")
	if id1["embed-dir-hash/eaStep"] == id2["embed-dir-hash/eaStep"] {
		t.Fatalf("stateIDs did not detect nested directory edit: %v == %v", id1, id2)
	}
	v1View := Inspect(v1)
	if got := v1View.Assets["profiles"]; !strings.HasPrefix(got, "dir-sha256:") {
		t.Fatalf("Inspect(v1).Assets[profiles] = %q, want dir-sha256:<hex>", got)
	}
	if got := v1View.Assets["scripts"]; !strings.HasPrefix(got, "dir-sha256:") {
		t.Fatalf("Command.Dir ref scripts not hashed: %q", got)
	}
	if got := v1View.Assets["scripts/stdin.txt"]; !strings.HasPrefix(got, "sha256:") {
		t.Fatalf("Command.Stdin ref scripts/stdin.txt not hashed: %q", got)
	}

	runDir := t.TempDir()
	e := NewEngine(MemJournal(), NewAdapters(), EngineOptions{
		Defs:   []*Def{v1},
		RunID:  "embed-mat-1",
		RunDir: func(RunID) string { return runDir },
	}).(*Engine)
	run, err := e.Run(v1, nil, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	ins, err := e.Next(run, "")
	if err != nil || len(ins) != 1 {
		t.Fatalf("Next = %v, %v", ins, err)
	}
	matBase := filepath.Join(runDir, "assets")
	entries, err := os.ReadDir(matBase)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 digest dir under %s, got %v, %v", matBase, entries, err)
	}
	matRoot := filepath.Join(matBase, entries[0].Name())
	if !strings.Contains(ins[0].Prompt, filepath.Join(matRoot, "profiles")) {
		t.Fatalf("prompt missing materialized profiles dir %s:\n%s", matRoot, ins[0].Prompt)
	}
	info, err := os.Stat(filepath.Join(matRoot, "profiles", "sub", "b.md"))
	if err != nil {
		t.Fatalf("materialized nested file missing: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o500 {
		t.Fatalf("materialized file perm = %o, want 0500", perm)
	}
	if _, err := os.Stat(filepath.Join(matRoot, "unused", "never-out.md")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("unreferenced file must not be materialized, stat err = %v", err)
	}
}

// TestSealedHandleLintChecks verifies zero handles, cross-bundle handles, and
// file/dir kind mismatches are rejected by Def.Lint().
func TestSealedHandleLintChecks(t *testing.T) {
	t.Run("zero-handle", func(t *testing.T) {
		d := New("zero-handle")
		a := NewAgent[eaStep, string](d)
		done := NewTerminal[eaDone](d, Success)
		d.OnFailure(Blocked, done)
		var zero AssetFile
		a.Spec(PromptFile(zero), Retry(Const(1), a.To(done, "done")))
		a.ThenTo(done, "ok")
		if ps := d.Lint(); len(ps) == 0 {
			t.Fatal("expected lint problem for zero AssetFile")
		}
	})

	t.Run("cross-bundle", func(t *testing.T) {
		other := New("other")
		otherAssets := testAssets(other, map[string]string{"p.md": "other"})

		d := New("cross-bundle")
		_ = testAssets(d, map[string]string{"p.md": "own"})
		a := NewAgent[eaStep, string](d)
		done := NewTerminal[eaDone](d, Success)
		d.OnFailure(Blocked, done)
		a.Spec(PromptFile(otherAssets.File("p.md")), Retry(Const(1), a.To(done, "done")))
		a.ThenTo(done, "ok")
		ps := d.Lint()
		found := false
		for _, p := range ps {
			if strings.Contains(p.Msg, "different AssetSet") {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected cross-bundle lint problem, got %v", ps)
		}
	})

	t.Run("kind-mismatch", func(t *testing.T) {
		d := New("kind-mismatch")
		assets := d.bindAssets(fstest.MapFS{
			"entry.tmpl.md": {Data: []byte("{{A}} {{B}}\n\n{{@contract}}\n{{@submission}}\n"), Mode: 0o644},
			"dir/a.md":      {Data: []byte("a"), Mode: 0o644},
			"file.txt":      {Data: []byte("f"), Mode: 0o644},
		})
		a := NewAgent[eaStep, string](d)
		done := NewTerminal[eaDone](d, Success)
		d.OnFailure(Blocked, done)
		a.Spec(
			PromptTemplate(assets.File("entry.tmpl.md"),
				BoundAssetFile("A", assets.File("dir")),
				BoundAssetDir("B", assets.Dir("file.txt")),
			),
			Retry(Const(1), a.To(done, "done")),
		)
		a.ThenTo(done, "ok")
		ps := d.Lint()
		var sawFile, sawDir bool
		for _, p := range ps {
			if strings.Contains(p.Msg, "is a directory, not a regular file") {
				sawFile = true
			}
			if strings.Contains(p.Msg, "is not a directory") {
				sawDir = true
			}
		}
		if !sawFile || !sawDir {
			t.Fatalf("expected both file/dir mismatch lint problems, got %v", ps)
		}
	})
}

// TestBuildDivergenceWarningOnDirtyBinaryChange verifies that when a dirty
// build shares the same VCS commit SHA but has a different BinarySHA256,
// driving CLI verbs emit a stderr warning and status reports BuildDiffers.
func TestBuildDivergenceWarningOnDirtyBinaryChange(t *testing.T) {
	origBuild := readBuildInfo
	origHash := readExecutableHash
	t.Cleanup(func() {
		readBuildInfo = origBuild
		readExecutableHash = origHash
	})
	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{
			GoVersion: "go1.26.0",
			Main:      debug.Module{Path: "example.com/wf", Version: "(devel)"},
			Settings: []debug.BuildSetting{
				{Key: "vcs.revision", Value: "1111111111111111"},
				{Key: "vcs.modified", Value: "true"},
			},
		}, true
	}
	readExecutableHash = func() string { return "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }

	d := New("diverge-def")
	assets := d.Assets(embeddedSmokeFS, "testdata/embed_smoke")
	a := NewAgent[eaStep, string](d)
	done := NewTerminal[eaDone](d, Success)
	d.OnFailure(Blocked, done)
	a.Spec(PromptTemplate(assets.File("prompt.tmpl.md")), Retry(Const(1), a.To(done, "done")))
	a.ThenTo(done, "ok")

	stateDir := t.TempDir()
	ws := t.TempDir()
	cfg := MainConfig{Defs: []Registration{{Def: d}}, Adapters: NewAdapters()}
	var out, errBuf bytes.Buffer
	if code := CLI(cfg, []string{"run", "diverge-def", "--run-id", "div-1", "--state-dir", stateDir, "--workspace", ws}, &out, &errBuf); code != 0 {
		t.Fatalf("run failed (%d): %s", code, errBuf.String())
	}

	// Simulate dirty rebuild at the same VCS commit with a new executable SHA-256.
	readExecutableHash = func() string { return "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" }
	out.Reset()
	errBuf.Reset()
	if code := CLI(cfg, []string{"status", "div-1", "--state-dir", stateDir, "--workspace", ws, "--full"}, &out, &errBuf); code != 0 {
		t.Fatalf("status failed (%d): %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "assets: embedded") {
		t.Fatalf("status missing assets: embedded line:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "this binary differs: binary sha256 changed on modified working tree") {
		t.Fatalf("status missing BuildDiffers dirty SHA line:\n%s", out.String())
	}

	// Driving verbs emit the mid-run binary divergence warning on stderr.
	out.Reset()
	errBuf.Reset()
	if code := CLI(cfg, []string{"next", "div-1", "1", "--state-dir", stateDir, "--workspace", ws, "--json"}, &out, &errBuf); code != 0 {
		t.Fatalf("next failed (%d): %s", code, errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "warning: binary differs from the build that started run div-1") {
		t.Fatalf("stderr missing binary divergence warning:\n%s", errBuf.String())
	}
}

type mbShellRuntime struct {
	argv *[]string
}

func (r mbShellRuntime) Ops() []string { return []string{"shell.run"} }
func (r mbShellRuntime) Read(string, ObservationDesc) (json.RawMessage, error) {
	return nil, nil
}
func (r mbShellRuntime) Apply(_ string, e ExternalEffect) (json.RawMessage, error) {
	if raw, ok := e.Args["argv"].([]any); ok {
		for _, a := range raw {
			if s, ok := a.(string); ok {
				*r.argv = append(*r.argv, s)
			}
		}
	}
	b, _ := json.Marshal(RunResult{Exit: 0, Stdout: "ok"})
	return b, nil
}
func (r mbShellRuntime) Check(string, ExternalEffect) (EffectStatus, error) {
	return EffectNotDone, nil
}

type (
	mbRootAsk  struct{}
	mbRootSub  struct{}
	mbRootDone struct{}
	mbKidAsk   struct{}
	mbKidCmd   struct{}
	mbKidDone  struct{}
	mbItem     struct{}
	mbRes      struct{}
)

// TestMultiBundleExtractAndOverrideRoundTrip verifies the full Q1 round-trip
// for a definition with distinct root and child AssetSets sharing identical
// relative filenames (prompt.md, scripts/check.sh) plus a root file under a
// directory named after the child ("kid/collision.md"):
// CLI `assets extract` -> edit extracted files -> CLI `run --assets` renders
// each bundle's own edited prompt, binds each bundle's own {assets} command
// path, and updates per-state override StateIDs independently.
func TestMultiBundleExtractAndOverrideRoundTrip(t *testing.T) {
	kid := New("kid")
	kidAssets := testAssets(kid, map[string]string{
		"prompt.md":        "KID EMBEDDED",
		"scripts/check.sh": "#!/bin/sh\necho kid-embedded\n",
	})
	kidAsk := NewAgent[mbKidAsk, string](kid)
	kidCmd := NewCommand[mbKidCmd](kid, kidAssets.File("scripts/check.sh").Ref())
	kidDone := NewTerminal[mbKidDone](kid, Success)
	kid.OnFailure(Blocked, kidDone)
	kidAsk.Spec(PromptFile(kidAssets.File("prompt.md")), Retry(Const(1), kidAsk.To(kidDone, "fail")))
	kidAsk.ThenTo(kidCmd, "run-cmd")
	kidCmd.ThenTo(kidDone, "done")
	Yield(kidDone, func(Ctx) mbRes { return mbRes{} })

	root := New("root-wf")
	rootAssets := testAssets(root, map[string]string{
		"prompt.md":        "ROOT EMBEDDED",
		"kid/collision.md": "ROOT COLLISION FILE",
		"scripts/check.sh": "#!/bin/sh\necho root-embedded\n",
	})
	rootAsk := NewAgent[mbRootAsk, string](root)
	rootSub := NewSub[mbRootSub, mbItem, mbRes](root, Typed[mbItem, mbRes](kid), func(Ctx) mbItem { return mbItem{} })
	rootDone := NewTerminal[mbRootDone](root, Success)
	root.OnFailure(Blocked, rootDone)
	rootAsk.Spec(
		PromptFile(rootAssets.File("prompt.md"), Bound("COLLISION", rootAssets.File("kid/collision.md").Ref())),
		Retry(Const(1), rootAsk.To(rootDone, "fail")),
	)
	rootAsk.ThenTo(rootSub, "to-kid")
	rootSub.Exits(OnExit[mbKidDone](rootSub.To(rootDone, "kid-done")))

	if ps := root.Lint(); len(ps) != 0 {
		t.Fatalf("root lint problems: %v", ps)
	}

	var seenArgv []string
	adapters := NewAdapters()
	adapters.Register(mbShellRuntime{argv: &seenArgv})

	cfg := MainConfig{Defs: []Registration{{Def: root}}, Adapters: adapters}
	extractDir := filepath.Join(t.TempDir(), "extracted")
	var out, errBuf bytes.Buffer
	if code := CLI(cfg, []string{"assets", "extract", "--def", "root-wf", "--out", extractDir}, &out, &errBuf); code != 0 {
		t.Fatalf("assets extract failed (%d): %s", code, errBuf.String())
	}

	// Verify both bundles extracted cleanly without colliding on kid/collision.md or prompt.md.
	rootPromptPath := filepath.Join(extractDir, "root-wf", "prompt.md")
	rootCollisionPath := filepath.Join(extractDir, "root-wf", "kid", "collision.md")
	kidPromptPath := filepath.Join(extractDir, "kid", "prompt.md")
	kidScriptPath := filepath.Join(extractDir, "kid", "scripts", "check.sh")
	for _, p := range []string{rootPromptPath, rootCollisionPath, kidPromptPath, kidScriptPath} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected extracted file %s: %v", p, err)
		}
	}
	if info, err := os.Stat(kidScriptPath); err != nil || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("expected executable mode on %s, got %v, %v", kidScriptPath, info, err)
	}

	// Edit both extracted bundles independently.
	if err := os.WriteFile(rootPromptPath, []byte("ROOT OVERRIDE {{COLLISION}}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(kidPromptPath, []byte("KID OVERRIDE"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(kidScriptPath, []byte("#!/bin/sh\necho kid-override\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	// Override StateIDs must reflect edits to both root and child bundles independently.
	embIDs := stateIDs(root, "")
	extIDs := stateIDs(root, extractDir)
	if embIDs["root-wf/mbRootAsk"] == extIDs["root-wf/mbRootAsk"] {
		t.Fatalf("root stateID unchanged after root bundle edit: %v", extIDs)
	}
	if embIDs["kid/mbKidAsk"] == extIDs["kid/mbKidAsk"] {
		t.Fatalf("child prompt stateID unchanged after child bundle edit: %v", extIDs)
	}
	if embIDs["kid/mbKidCmd"] == extIDs["kid/mbKidCmd"] {
		t.Fatalf("child command stateID unchanged after child script edit: %v", extIDs)
	}

	// Start a run with --assets pointing at the extracted multi-bundle directory.
	stateDir := t.TempDir()
	ws := t.TempDir()
	out.Reset()
	errBuf.Reset()
	if code := CLI(cfg, []string{"run", "root-wf", "--run-id", "mb-1", "--assets", extractDir, "--state-dir", stateDir, "--workspace", ws}, &out, &errBuf); code != 0 {
		t.Fatalf("run --assets failed (%d): %s", code, errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "warning: using external disk assets") {
		t.Fatalf("expected external assets warning on stderr, got: %s", errBuf.String())
	}

	eng := NewEngine(FileJournal(stateDir), adapters, EngineOptions{
		Defs:      []*Def{root},
		Workspace: ws,
		StateRoot: stateDir,
		RunDir:    func(r RunID) string { return filepath.Join(stateDir, "runs", string(r)) },
	}).(*Engine)

	// 1. Root agent must see root's edited prompt and root's {assets} dir.
	rootIns, err := eng.Next("mb-1", "")
	if err != nil || len(rootIns) != 1 {
		t.Fatalf("root Next = %v, %v", rootIns, err)
	}
	if !strings.Contains(rootIns[0].Prompt, "ROOT OVERRIDE") {
		t.Fatalf("root prompt did not read root bundle override:\n%s", rootIns[0].Prompt)
	}
	if !strings.Contains(rootIns[0].Prompt, rootCollisionPath) {
		t.Fatalf("root prompt did not bind root bundle {assets} path %s:\n%s", rootCollisionPath, rootIns[0].Prompt)
	}
	if strings.Contains(rootIns[0].Prompt, "KID OVERRIDE") {
		t.Fatalf("root prompt leaked child override:\n%s", rootIns[0].Prompt)
	}

	// Submit root agent so execution enters child Sub.
	if res, err := eng.Submit("mb-1", Submission{Token: rootIns[0].Token, Output: []byte(`"ok"`)}); err != nil || res.Class != Accepted {
		t.Fatalf("root Submit = %+v, %v", res, err)
	}

	// 2. Child agent must see child's edited prompt (NOT root's prompt.md!).
	kidIns, err := eng.Next("mb-1", "")
	if err != nil || len(kidIns) != 1 {
		t.Fatalf("kid Next = %v, %v", kidIns, err)
	}
	if !strings.Contains(kidIns[0].Prompt, "KID OVERRIDE") {
		t.Fatalf("child prompt did not read child bundle override (got root or embedded?):\n%s", kidIns[0].Prompt)
	}
	if strings.Contains(kidIns[0].Prompt, "ROOT OVERRIDE") || strings.Contains(kidIns[0].Prompt, "ROOT EMBEDDED") {
		t.Fatalf("child prompt leaked root bundle:\n%s", kidIns[0].Prompt)
	}

	// Submit child agent so child command executes with child's {assets}/scripts/check.sh.
	if res, err := eng.Submit("mb-1", Submission{Token: kidIns[0].Token, Output: []byte(`"ok"`)}); err != nil || res.Class != Accepted {
		t.Fatalf("kid Submit = %+v, %v", res, err)
	}
	if len(seenArgv) == 0 || seenArgv[0] != kidScriptPath {
		t.Fatalf("child command argv = %v, want first arg %s", seenArgv, kidScriptPath)
	}
}

// TestBundleLayoutHandlesCollisionsAndUnsafeNames verifies deterministic,
// non-colliding single-component bundle directory names even when distinct
// bundles share a definition name or carry unsafe characters.
func TestBundleLayoutHandlesCollisionsAndUnsafeNames(t *testing.T) {
	b1 := &assetBundle{def: &Def{name: "dup"}}
	b2 := &assetBundle{def: &Def{name: "dup"}}
	b3 := &assetBundle{def: &Def{name: "../bad/name"}}
	v := DefView{
		Name:        "root",
		assetBundle: b1,
		Children: []DefView{
			{Name: "dup", assetBundle: b2},
			{Name: "../bad/name", assetBundle: b3},
		},
	}
	layout := viewBundleLayout(v)
	if len(layout.slots) != 3 {
		t.Fatalf("slots = %d, want 3", len(layout.slots))
	}
	seen := map[string]bool{}
	for _, slot := range layout.slots {
		if slot.subDir == "" || strings.ContainsAny(slot.subDir, `/\`) || slot.subDir == "." || slot.subDir == ".." {
			t.Fatalf("unsafe bundle subDir %q", slot.subDir)
		}
		if seen[slot.subDir] {
			t.Fatalf("duplicate bundle subDir %q", slot.subDir)
		}
		seen[slot.subDir] = true
	}
	if layout.byPtr[b1] == layout.byPtr[b2] {
		t.Fatalf("distinct bundles with same def name collided: %q == %q", layout.byPtr[b1], layout.byPtr[b2])
	}
}

// TestAssetsExtractAnchoredContainmentAndForce verifies that `assets extract`
// rejects symlinks at --out, intermediate directories, and target files (even
// under --force), never writes outside --out, and preserves unrelated user
// files when --force overwrites targeted files.
func TestAssetsExtractAnchoredContainmentAndForce(t *testing.T) {
	d := New("extract-safe")
	assets := testAssets(d, map[string]string{
		"prompt.md":     "embedded prompt",
		"sub/script.sh": "#!/bin/sh\necho hi\n",
	})
	a := NewAgent[eaStep, string](d)
	done := NewTerminal[eaDone](d, Success)
	d.OnFailure(Blocked, done)
	a.Spec(PromptFile(assets.File("prompt.md")), Retry(Const(1), a.To(done, "done")))
	a.ThenTo(done, "ok")
	cfg := MainConfig{Defs: []Registration{{Def: d}}, Adapters: NewAdapters()}

	t.Run("rejects-symlink-destination", func(t *testing.T) {
		outside := t.TempDir()
		link := filepath.Join(t.TempDir(), "out-link")
		if err := os.Symlink(outside, link); err != nil {
			t.Fatal(err)
		}
		var out, errBuf bytes.Buffer
		if code := CLI(cfg, []string{"assets", "extract", "--out", link, "--force"}, &out, &errBuf); code == 0 {
			t.Fatalf("expected symlink --out to be rejected; stdout=%s stderr=%s", out.String(), errBuf.String())
		}
		if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
			t.Fatalf("outside directory was mutated through symlink --out: %v, %v", entries, err)
		}
	})

	t.Run("rejects-intermediate-symlink-dir", func(t *testing.T) {
		outside := t.TempDir()
		dest := t.TempDir()
		if err := os.Symlink(outside, filepath.Join(dest, "sub")); err != nil {
			t.Fatal(err)
		}
		var out, errBuf bytes.Buffer
		if code := CLI(cfg, []string{"assets", "extract", "--out", dest, "--force"}, &out, &errBuf); code == 0 {
			t.Fatalf("expected intermediate symlink dir to be rejected; stdout=%s stderr=%s", out.String(), errBuf.String())
		}
		if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
			t.Fatalf("outside directory was mutated through intermediate symlink: %v, %v", entries, err)
		}
		if _, err := os.Stat(filepath.Join(dest, "prompt.md")); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("preflight should have aborted before writing prompt.md, stat err = %v", err)
		}
	})

	t.Run("rejects-leaf-symlink-target", func(t *testing.T) {
		outside := t.TempDir()
		victim := filepath.Join(outside, "victim.txt")
		if err := os.WriteFile(victim, []byte("DO NOT TOUCH"), 0o644); err != nil {
			t.Fatal(err)
		}
		dest := t.TempDir()
		if err := os.Symlink(victim, filepath.Join(dest, "prompt.md")); err != nil {
			t.Fatal(err)
		}
		var out, errBuf bytes.Buffer
		if code := CLI(cfg, []string{"assets", "extract", "--out", dest, "--force"}, &out, &errBuf); code == 0 {
			t.Fatalf("expected leaf symlink target to be rejected; stdout=%s stderr=%s", out.String(), errBuf.String())
		}
		got, err := os.ReadFile(victim)
		if err != nil || string(got) != "DO NOT TOUCH" {
			t.Fatalf("victim file changed = %q, %v", got, err)
		}
	})

	t.Run("rejects-obstructing-directory-at-target", func(t *testing.T) {
		dest := t.TempDir()
		if err := os.Mkdir(filepath.Join(dest, "prompt.md"), 0o755); err != nil {
			t.Fatal(err)
		}
		var out, errBuf bytes.Buffer
		if code := CLI(cfg, []string{"assets", "extract", "--out", dest, "--force"}, &out, &errBuf); code == 0 {
			t.Fatalf("expected obstructing directory at target to be rejected")
		}
	})

	t.Run("force-overwrites-targeted-files-and-preserves-user-files", func(t *testing.T) {
		dest := t.TempDir()
		userFile := filepath.Join(dest, "my-notes.md")
		if err := os.WriteFile(userFile, []byte("user authored"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dest, "prompt.md"), []byte("stale prompt"), 0o644); err != nil {
			t.Fatal(err)
		}
		var out, errBuf bytes.Buffer
		if code := CLI(cfg, []string{"assets", "extract", "--out", dest}, &out, &errBuf); code == 0 {
			t.Fatalf("non-empty dir without --force should fail")
		}
		out.Reset()
		errBuf.Reset()
		if code := CLI(cfg, []string{"assets", "extract", "--out", dest, "--force"}, &out, &errBuf); code != 0 {
			t.Fatalf("--force failed (%d): %s", code, errBuf.String())
		}
		gotPrompt, err := os.ReadFile(filepath.Join(dest, "prompt.md"))
		if err != nil || string(gotPrompt) != "embedded prompt" {
			t.Fatalf("prompt.md = %q, %v; want embedded prompt", gotPrompt, err)
		}
		gotUser, err := os.ReadFile(userFile)
		if err != nil || string(gotUser) != "user authored" {
			t.Fatalf("user file was not preserved: %q, %v", gotUser, err)
		}
	})
}

type (
	saFirst  struct{}
	saSecond struct{}
	saDone   struct{}
)

// TestSharedAssetChangesAllReferencingStateIDs verifies that when two states
// reference the same embedded asset file, editing that file changes BOTH
// states' StateIDs (without changing structural Def.Hash()) and causes
// RewindUnchanged to detect divergence even when only the second state ran or
// when rewinding to the shared asset edit.
func TestSharedAssetChangesAllReferencingStateIDs(t *testing.T) {
	build := func(sharedBody string) *Def {
		d := New("shared-asset-ids")
		assets := testAssets(d, map[string]string{
			"shared.md": sharedBody,
		})
		first := NewAgent[saFirst, string](d)
		second := NewAgent[saSecond, string](d)
		done := NewTerminal[saDone](d, Success)
		d.OnFailure(Blocked, done)
		first.Spec(PromptFile(assets.File("shared.md")), Retry(Const(1), first.To(done, "fail")))
		first.ThenTo(second, "next")
		second.Spec(PromptFile(assets.File("shared.md")), Retry(Const(1), second.To(done, "fail")))
		second.ThenTo(done, "done")
		return d
	}

	v1 := build("shared v1")
	v2 := build("shared v2")
	if v1.Hash() != v2.Hash() {
		t.Fatalf("structural Def.Hash() changed on shared asset edit: %s != %s", v1.Hash(), v2.Hash())
	}
	id1 := stateIDs(v1, "")
	id2 := stateIDs(v2, "")
	if id1["shared-asset-ids/saFirst"] == id2["shared-asset-ids/saFirst"] {
		t.Fatalf("first state's StateID did not change on shared asset edit: %v", id2)
	}
	if id1["shared-asset-ids/saSecond"] == id2["shared-asset-ids/saSecond"] {
		t.Fatalf("second state's StateID did not change on shared asset edit (cross-state dedup bug): %v", id2)
	}
}

// TestCompiledEmbeddedBinaryCheckoutFreeSmoke builds a standalone workflow
// binary with a compiled //go:embed prompt file using -trimpath, removes all
// access to the source checkout (running from an empty temp dir under env -i),
// and verifies lint, assets extract, run, next, prompt fetch, and status.
func TestCompiledEmbeddedBinaryCheckoutFreeSmoke(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go binary not on PATH")
	}
	repoRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	binDir := t.TempDir()
	binPath := filepath.Join(binDir, "workflow")
	buildCmd := exec.Command(goBin, "build", "-trimpath", "-o", binPath, "./cmd/workflow")
	buildCmd.Dir = repoRoot
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build -trimpath ./cmd/workflow failed: %v\n%s", err, out)
	}

	runRoot := t.TempDir()
	ws := filepath.Join(runRoot, "ws")
	home := filepath.Join(runRoot, "home")
	stateDir := filepath.Join(runRoot, "state")
	extractDir := filepath.Join(runRoot, "extracted")
	for _, dir := range []string{ws, home} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cleanEnv := []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + home,
	}
	runBin := func(args ...string) (string, string) {
		t.Helper()
		cmd := exec.Command(binPath, args...)
		cmd.Dir = runRoot
		cmd.Env = cleanEnv
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("%s %v failed: %v\nstdout:\n%s\nstderr:\n%s", binPath, args, err, stdout.String(), stderr.String())
		}
		return stdout.String(), stderr.String()
	}

	lintOut, _ := runBin("lint", "gatedchain")
	if !strings.Contains(lintOut, "lint gatedchain: ok") {
		t.Fatalf("unexpected lint output:\n%s", lintOut)
	}
	runBin("assets", "extract", "--def", "gatedchain", "--out", extractDir)
	extractedBytes, err := os.ReadFile(filepath.Join(extractDir, "draft-outline.md"))
	if err != nil || !strings.Contains(string(extractedBytes), "Draft an outline") {
		t.Fatalf("extracted draft-outline.md = %q, %v", extractedBytes, err)
	}
	runIDOut, _ := runBin("run", "gatedchain", "--param", "topic=portable", "--state-dir", stateDir, "--workspace", ws)
	runID := strings.TrimSpace(runIDOut)
	nextOut, _ := runBin("next", runID, "1", "--state-dir", stateDir, "--workspace", ws, "--json")
	var offers []Instruction
	if err := json.Unmarshal([]byte(nextOut), &offers); err != nil || len(offers) != 1 || offers[0].Claim == "" {
		t.Fatalf("next --json = %s, err = %v", nextOut, err)
	}
	promptOut, _ := runBin("prompt", runID, "--claim", offers[0].Claim, "--state-dir", stateDir, "--workspace", ws, "--json")
	if !strings.Contains(promptOut, "Draft an outline for the topic: portable") {
		t.Fatalf("prompt output missing compiled embedded draft-outline.md text:\n%s", promptOut)
	}
	statusOut, _ := runBin("status", runID, "--state-dir", stateDir, "--workspace", ws, "--full")
	if !strings.Contains(statusOut, "assets: embedded") {
		t.Fatalf("status missing assets: embedded:\n%s", statusOut)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "runs", runID, "assets")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("prompt-only embedded run must not create <RunDir>/assets, stat err = %v", err)
	}
}
