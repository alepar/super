package wf_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alepar/super/wf"
	"github.com/alepar/super/wftest"
)

type (
	raA    struct{}
	raDone struct{}
)

// assetRoot is an external asset root holding the script a verb runs.
func assetRoot(t *testing.T, script string) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "scripts"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"scripts/tool": script, "scripts/extra": "echo extra"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// assetsDef embeds scripts/tool and binds its {assets} reference into a prompt.
func assetsDef(embeddedScript string) *wf.Def {
	d := wf.New("assets-verb")
	assets := wftest.MemAssets(d, map[string]string{"scripts/tool": embeddedScript})
	a := wf.NewAgent[raA, string](d)
	done := wf.NewTerminal[raDone](d, wf.Success)
	a.Spec(wf.PromptText("run it", wf.Bound("SCRIPT", assets.File("scripts/tool").Ref())), wf.Retry[raA](wf.Const(1), a.To(done, "stop")))
	fin := a.To(done, "done")
	a.Route(func(string, wf.Ctx) wf.Edge[raA] { return fin }, fin)
	return d
}

// startRun starts d in state with the given --assets choice (empty: embedded)
// and returns its id.
func startRun(t *testing.T, d *wf.Def, state, assets string) wf.RunID {
	t.Helper()
	e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{Defs: []*wf.Def{d}, Workspace: t.TempDir(), StateRoot: state, Assets: assets,
		RunDir: func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) }})
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return run
}

// With no run, a verb resolves from the definition's embedded AssetSet, or from
// --assets; the verb's own arguments are left for it.
func TestResolveAssetsWithoutARun(t *testing.T) {
	explicit := assetRoot(t, "echo explicit")
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: assetsDef("echo embedded")}}, Binary: "super"}
	a, rest, err := wf.ResolveAssets(cfg, []string{"root-epic", "--state-dir", t.TempDir()})
	if err != nil || !a.Embedded || a.Root != "" || strings.Join(rest, " ") != "root-epic" {
		t.Fatalf("embedded: %+v %v %v", a, rest, err)
	}
	if b, err := a.Read("scripts/tool"); err != nil || string(b) != "echo embedded" {
		t.Fatalf("read %q %v", b, err)
	}
	a, _, err = wf.ResolveAssets(cfg, []string{"--assets", explicit, "--state-dir", t.TempDir(), "root-epic"})
	if err != nil || a.Root != explicit || a.Embedded {
		t.Fatalf("--assets: %+v %v", a, err)
	}
	if b, err := a.Read("scripts/tool"); err != nil || string(b) != "echo explicit" {
		t.Fatalf("explicit read %q %v", b, err)
	}
}

// With a run, a verb resolves embedded assets by default, or the run's
// recorded external --assets override when started in warning mode. Nothing
// escapes the root, and Materialize writes a private copy unaffected by later
// edits.
func TestResolveAssetsOfARunIsItsPin(t *testing.T) {
	external := assetRoot(t, "echo external")
	stateExt := t.TempDir()
	runExt := startRun(t, assetsDef("echo embedded"), stateExt, external)
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: assetsDef("echo embedded")}}, Binary: "super"}
	a, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", stateExt, "--run-id", string(runExt)})
	if err != nil || a.Root != external || a.Embedded || a.Run != runExt {
		t.Fatalf("resolve external: %+v %v", a, err)
	}
	if b, err := a.Read("scripts/tool"); err != nil || string(b) != "echo external" {
		t.Fatalf("external read %q %v", b, err)
	}
	// Materialize hands a path-only verb a private copy (mode 0500) outside the
	// external directory: a later edit to the external file never reaches p.
	p, err := a.Materialize("scripts/tool")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(p)
	if strings.HasPrefix(p, external) {
		t.Fatalf("materialized in the asset root: %s", p)
	}
	if fi, err := os.Stat(p); err != nil || fi.Mode().Perm() != 0o500 {
		t.Fatalf("materialized %s: %v %v", p, fi.Mode(), err)
	}
	for _, rel := range []string{"../escape", "/etc/passwd", "scripts/missing"} {
		if _, err := a.Read(rel); err == nil {
			t.Fatalf("%s was served", rel)
		}
	}
	if err := os.WriteFile(filepath.Join(external, "scripts/tool"), []byte("echo changed"), 0o755); err != nil {
		t.Fatal(err)
	}
	if b, err := a.Read("scripts/tool"); err != nil || string(b) != "echo changed" {
		t.Fatalf("warning-mode external read after edit: %q %v", b, err)
	}
	if b, err := os.ReadFile(p); err != nil || string(b) != "echo external" {
		t.Fatalf("the materialized copy changed: %q %v", b, err)
	}

	// An embedded run resolves to the binary's embedded AssetSet.
	stateEmb := t.TempDir()
	runEmb := startRun(t, assetsDef("echo embedded"), stateEmb, "")
	aEmb, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", stateEmb, "--run-id", string(runEmb)})
	if err != nil || !aEmb.Embedded || aEmb.Root != "" || aEmb.Run != runEmb {
		t.Fatalf("resolve embedded: %+v %v", aEmb, err)
	}
	if b, err := aEmb.Read("scripts/tool"); err != nil || string(b) != "echo embedded" {
		t.Fatalf("embedded read %q %v", b, err)
	}
}

// The run is found as the driving verbs find it: <state-dir>/run-id, else
// the only run; the journal is read without its lock.
func TestResolveAssetsFindsTheOnlyRun(t *testing.T) {
	external := assetRoot(t, "echo external")
	state := t.TempDir()
	run := startRun(t, assetsDef("echo embedded"), state, external)
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: assetsDef("echo other")}}, Binary: "super", DefaultStateDir: state}
	a, _, err := wf.ResolveAssets(cfg, nil)
	if err != nil || a.Run != run || a.Root != external || a.Embedded {
		t.Fatalf("resolve: %+v %v", a, err)
	}
}

// No embedded AssetSet and no --assets is an error naming --assets.
func TestResolveAssetsWithNoRoot(t *testing.T) {
	d := wf.New("no-assets")
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: d}}, Binary: "super"}
	if _, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", t.TempDir()}); err == nil || !strings.Contains(err.Error(), "--assets") {
		t.Fatalf("no root: %v", err)
	}
}

// A run named with --run-id that has no journal is an error, never a quiet
// fall back to embedded assets.
func TestResolveAssetsOfAMissingNamedRun(t *testing.T) {
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: assetsDef("echo")}}, Binary: "super"}
	if _, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", t.TempDir(), "--run-id", "nosuch"}); err == nil || !strings.Contains(err.Error(), "nosuch") {
		t.Fatalf("a missing named run: %v", err)
	}
}

// A link inside an external --assets root whose target lies outside it is
// never followed.
func TestResolveAssetsRefusesALinkOutOfTheRoot(t *testing.T) {
	root := assetRoot(t, "echo in root")
	outside := filepath.Join(t.TempDir(), "tool")
	if err := os.WriteFile(outside, []byte("echo outside"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "scripts/tool")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "scripts/tool")); err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	run := startRun(t, assetsDef("echo embedded"), state, root)
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: assetsDef("echo embedded")}}, Binary: "super"}
	for name, args := range map[string][]string{
		"recorded": {"--state-dir", state, "--run-id", string(run)},
		"explicit": {"--assets", root, "--state-dir", t.TempDir()},
	} {
		a, _, err := wf.ResolveAssets(cfg, args)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if b, err := a.Read("scripts/tool"); err == nil {
			t.Fatalf("%s: read through the link: %q", name, b)
		}
	}
}

// Run selection is the driving verbs': several runs and no pointer, or a
// pointer to a run with no journal, is an error naming --run-id, never a
// quiet fall back to embedded assets.
func TestResolveAssetsRefusesAnAmbiguousOrStaleRun(t *testing.T) {
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: assetsDef("echo")}}, Binary: "super"}
	state := t.TempDir()
	startRun(t, assetsDef("echo"), state, "")
	e := wf.NewEngine(wf.FileJournal(state), wf.NewAdapters(), wf.EngineOptions{Defs: []*wf.Def{assetsDef("echo")}, Workspace: t.TempDir(), StateRoot: state, RunID: "second",
		RunDir: func(r wf.RunID) string { return filepath.Join(state, "runs", string(r)) }})
	if _, err := e.Run(assetsDef("echo"), nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", state}); err == nil || !strings.Contains(err.Error(), "--run-id") {
		t.Fatalf("two runs: %v", err)
	}
	stale := t.TempDir()
	if err := os.WriteFile(filepath.Join(stale, "run-id"), []byte("gone\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", stale}); err == nil || !strings.Contains(err.Error(), "gone") {
		t.Fatalf("a stale pointer: %v", err)
	}
}

// --assets wins before any run lookup: a missing --run-id beside it is not
// consulted.
func TestResolveAssetsExplicitRootWinsFirst(t *testing.T) {
	root := assetRoot(t, "echo explicit")
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: assetsDef("echo embedded")}}, Binary: "super"}
	a, _, err := wf.ResolveAssets(cfg, []string{"--assets", root, "--state-dir", t.TempDir(), "--run-id", "nosuch"})
	if err != nil || a.Root != root || a.Embedded {
		t.Fatalf("explicit root: %+v %v", a, err)
	}
}

// Only a missing pointer or runs directory is absence; any other discovery
// error is an error, never a quiet fall back to embedded assets.
func TestResolveAssetsReportsDiscoveryErrors(t *testing.T) {
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: assetsDef("echo")}}, Binary: "super"}
	state := t.TempDir()
	if err := os.WriteFile(filepath.Join(state, "runs"), []byte("not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}
	if a, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", state}); err == nil {
		t.Fatalf("runs is a file: resolved %+v", a)
	}
	pointer := t.TempDir()
	if err := os.Mkdir(filepath.Join(pointer, "run-id"), 0o755); err != nil {
		t.Fatal(err)
	}
	if a, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", pointer}); err == nil {
		t.Fatalf("an unreadable pointer: resolved %+v", a)
	}
}
