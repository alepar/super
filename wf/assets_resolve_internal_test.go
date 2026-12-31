package wf

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type (
	riA    struct{}
	riDone struct{}
)

func riDef() *Def {
	d := New("assets-internal")
	assets := testAssets(d, map[string]string{"scripts/tool": "echo-embedded"})
	a := NewAgent[riA, string](d)
	done := NewTerminal[riDone](d, Success)
	a.Spec(PromptText("run it", Bound("SCRIPT", assets.File("scripts/tool").Ref())), Retry[riA](Const(1), a.To(done, "stop")))
	fin := a.To(done, "done")
	a.Route(func(string, Ctx) Edge[riA] { return fin }, fin)
	return d
}

// A resolver's embedded or confined override read never reads through
// hostAssets: structural inspection does no host asset reads.
func TestResolveAssetsReadsNothingThroughTheHost(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "scripts"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "scripts/tool"), []byte("echo-external"), 0o755); err != nil {
		t.Fatal(err)
	}

	stateEmb := t.TempDir()
	dEmb := riDef()
	eEmb := NewEngine(FileJournal(stateEmb), NewAdapters(), EngineOptions{
		Defs: []*Def{dEmb}, Workspace: t.TempDir(), StateRoot: stateEmb,
		RunDir: func(r RunID) string { return filepath.Join(stateEmb, "runs", string(r)) },
	})
	runEmb, err := eEmb.Run(dEmb, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	stateExt := t.TempDir()
	dExt := riDef()
	eExt := NewEngine(FileJournal(stateExt), NewAdapters(), EngineOptions{
		Defs: []*Def{dExt}, Workspace: t.TempDir(), StateRoot: stateExt, Assets: root,
		RunDir: func(r RunID) string { return filepath.Join(stateExt, "runs", string(r)) },
	})
	runExt, err := eExt.Run(dExt, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	var hostReads []string
	hostAssetReadHook = func(p string) { hostReads = append(hostReads, p) }
	defer func() { hostAssetReadHook = nil }()

	cfg := MainConfig{Defs: []Registration{{Def: riDef()}}, Binary: "super"}
	for _, tc := range []struct {
		args []string
		want string
		emb  bool
	}{
		{[]string{"--state-dir", stateEmb, "--run-id", string(runEmb)}, "echo-embedded", true},
		{[]string{"--state-dir", stateExt, "--run-id", string(runExt)}, "echo-external", false},
		{[]string{"--assets", root, "--state-dir", t.TempDir()}, "echo-external", false},
	} {
		a, _, err := ResolveAssets(cfg, tc.args)
		if err != nil {
			t.Fatalf("ResolveAssets(%v): %v", tc.args, err)
		}
		if a.Embedded != tc.emb {
			t.Fatalf("ResolveAssets(%v) Embedded = %v, want %v", tc.args, a.Embedded, tc.emb)
		}
		got, err := a.Read("scripts/tool")
		if err != nil || string(got) != tc.want {
			t.Fatalf("Read(%v) = %q, %v; want %q", tc.args, got, err, tc.want)
		}
	}
	if len(hostReads) > 0 {
		t.Fatalf("the resolver read through the host: %v", hostReads)
	}
}

// Confined disk override distinguishes directories from regular files: ReadFile
// refuses a directory while assetContents hashes directories recursively as
// dir-sha256 and regular files as sha256.
func TestServedAssetStatIsTheCapturedFile(t *testing.T) {
	dir := t.TempDir()
	toolPath := filepath.Join(dir, "scripts/tool")
	if err := os.MkdirAll(toolPath, 0o755); err != nil {
		t.Fatal(err)
	}
	loader := diskOverrideLoader{dir: dir}
	if _, err := loader.ReadFile("scripts/tool"); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("ReadFile on directory = %v, want not a regular file", err)
	}
	states := inspectStructure(riDef()).States
	contents, problems := assetContentsIn(dir, states, loader)
	if len(problems) != 0 || !strings.HasPrefix(contents["scripts/tool"], "dir-sha256:") {
		t.Fatalf("directory contents = %v (problems=%v), want dir-sha256", contents, problems)
	}

	if err := os.Remove(toolPath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(toolPath, []byte("echo"), 0o755); err != nil {
		t.Fatal(err)
	}
	info, err := loader.Stat("scripts/tool")
	if err != nil || !info.Mode().IsRegular() || info.Size() != 4 {
		t.Fatalf("stat %v %v, want regular 4-byte file", info, err)
	}
	contents, problems = assetContentsIn(dir, states, loader)
	if len(problems) != 0 || !strings.HasPrefix(contents["scripts/tool"], "sha256:") {
		t.Fatalf("file contents = %v (problems=%v), want sha256", contents, problems)
	}
}
