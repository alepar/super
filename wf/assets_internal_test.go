package wf

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

func testAssets(d *Def, files map[string]string) AssetSet {
	m := fstest.MapFS{}
	for k, v := range files {
		m[k] = &fstest.MapFile{Data: []byte(v), Mode: 0o644}
	}
	return d.bindAssets(m)
}

func testPromptText(s string, inputs ...Input) Prompt {
	return Prompt{text: s, inputs: inputs}
}

func TestAssetsBindFromDefinitionNotRunInput(t *testing.T) {
	parentDef := New("parent")
	assets := testAssets(parentDef, map[string]string{"script.sh": "#!/bin/sh\necho hi\n"})
	childDef := New("child")
	NewCommand[pfAssetCommand](childDef, "bash", assets.File("script.sh").Ref())
	parentDef.children = []*Def{childDef}

	runDir := t.TempDir()
	parent := &instance{ID: "parent", def: parentDef}
	child := &instance{ID: "child", Parent: "parent", def: childDef}
	c := &cycle{
		e:  &Engine{opts: EngineOptions{RunDir: func(RunID) string { return runDir }}},
		st: &runState{started: &RunStartedData{Params: map[string]string{"assets": "/wrong"}}, insts: map[string]*instance{"parent": parent}},
	}
	got, err := c.scope(child).bindString("{assets}/script.sh")
	if err != nil {
		t.Fatalf("bindString: %v", err)
	}
	wantPrefix := filepath.Join(runDir, "assets") + string(filepath.Separator)
	if !strings.HasPrefix(got, wantPrefix) || filepath.Base(got) != "script.sh" {
		t.Fatalf("got %q, want materialized path under %q", got, wantPrefix)
	}
	data, err := os.ReadFile(got)
	if err != nil || string(data) != "#!/bin/sh\necho hi\n" {
		t.Fatalf("materialized script = %q, %v", data, err)
	}

	// Explicit --assets override also ignores any "assets" run parameter.
	override := t.TempDir()
	cOverride := &cycle{
		e:  &Engine{opts: EngineOptions{Assets: override}},
		st: &runState{started: &RunStartedData{Params: map[string]string{"assets": "/wrong"}}, insts: map[string]*instance{"parent": parent}},
	}
	gotOverride, err := cOverride.scope(child).bindString("{assets}/script.sh")
	if err != nil || gotOverride != filepath.Join(override, "script.sh") {
		t.Fatalf("override got %q, %v; want %q", gotOverride, err, filepath.Join(override, "script.sh"))
	}
}

func TestAssetsHashBoundInputsAndCommandArguments(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"rules.md", "script.sh"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("original"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	d := New("assets")
	assets := testAssets(d, map[string]string{
		"rules.md":  "original",
		"script.sh": "original",
	})
	a := NewAgent[pfAssetAgent, string](d)
	a.Spec(PromptText("read [RULES]", Bound("RULES", assets.File("rules.md").Ref())), RetryPolicy[pfAssetAgent]{})
	NewCommand[pfAssetCommand](d, "bash", assets.File("script.sh").Ref())

	view := Inspect(d)
	for _, name := range []string{"rules.md", "script.sh"} {
		if !strings.HasPrefix(view.Assets[name], "sha256:") {
			t.Fatalf("Inspect.Assets[%q] = %q, want sha256 digest", name, view.Assets[name])
		}
	}

	structHash := d.Hash()
	for _, tc := range []struct {
		file  string
		state string
	}{
		{"rules.md", "assets/pfAssetAgent"},
		{"script.sh", "assets/pfAssetCommand"},
	} {
		beforeIDs := stateIDs(d, root)
		if err := os.WriteFile(filepath.Join(root, tc.file), []byte("changed"), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := d.Hash(); got != structHash {
			t.Fatalf("structural Hash() changed on %s edit: got %s, want %s", tc.file, got, structHash)
		}
		afterIDs := stateIDs(d, root)
		if beforeIDs[tc.state] == afterIDs[tc.state] {
			t.Fatalf("%s content not tracked in stateIDs[%q]", tc.file, tc.state)
		}
	}
}

func TestAssetsLiteralHashAndFlagValuePaths(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"script":          "decoy",
		"script#v2.sh":    "before",
		"review":          "decoy",
		"review notes.md": "before",
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(root, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	d := New("argv-assets")
	testAssets(d, files)
	NewCommand[pfAssetCommand](d, "bash", "{assets}/script#v2.sh", "--config={assets}/review notes.md")

	inspected := Inspect(d).Assets
	if _, truncated := inspected["script"]; truncated {
		t.Fatalf("Inspect.Assets truncated script#v2.sh to script: %v", inspected)
	}
	if _, truncated := inspected["review"]; truncated {
		t.Fatalf("Inspect.Assets truncated 'review notes.md' to review: %v", inspected)
	}

	structHash := d.Hash()
	for _, name := range []string{"script#v2.sh", "review notes.md"} {
		before := stateIDs(d, root)["argv-assets/pfAssetCommand"]
		if err := os.WriteFile(filepath.Join(root, name), []byte("after"), 0o600); err != nil {
			t.Fatal(err)
		}
		if d.Hash() != structHash {
			t.Errorf("structural Hash() changed on %q edit", name)
		}
		if before == stateIDs(d, root)["argv-assets/pfAssetCommand"] {
			t.Errorf("argv filename %q was truncated in stateIDs", name)
		}
	}
}

type pfAssetAgent struct{}
type pfAssetCommand struct{}

func TestSavedAssetRootsKeepIndependentChildRoots(t *testing.T) {
	parent := New("parent-assets")
	pAssets := testAssets(parent, map[string]string{"script.sh": "parent-script"})
	NewCommand[pfAssetCommand](parent, "bash", pAssets.File("script.sh").Ref())

	child := New("child-assets")
	cAssets := testAssets(child, map[string]string{"script.sh": "child-script"})
	NewCommand[pfAssetCommand](child, "bash", cAssets.File("script.sh").Ref())
	parent.children = []*Def{child}

	runDir := t.TempDir()
	parentInst := &instance{ID: "parent", def: parent}
	childInst := &instance{ID: "child", Parent: "parent", def: child}
	c := &cycle{
		e: &Engine{opts: EngineOptions{RunDir: func(RunID) string { return runDir }}},
		st: &runState{
			started: &RunStartedData{},
			insts:   map[string]*instance{"parent": parentInst, "child": childInst},
		},
	}
	pPath, err := c.scope(parentInst).bindString("{assets}/script.sh")
	if err != nil {
		t.Fatalf("parent bindString: %v", err)
	}
	cPath, err := c.scope(childInst).bindString("{assets}/script.sh")
	if err != nil {
		t.Fatalf("child bindString: %v", err)
	}
	if pPath == cPath {
		t.Fatalf("parent and child materialized into the same path: %q", pPath)
	}
	if b, err := os.ReadFile(pPath); err != nil || string(b) != "parent-script" {
		t.Fatalf("parent asset = %q, %v", b, err)
	}
	if b, err := os.ReadFile(cPath); err != nil || string(b) != "child-script" {
		t.Fatalf("child asset = %q, %v", b, err)
	}
}

func TestSavedAssetRootsDistinguishSharedChildScopes(t *testing.T) {
	root, left, right, leaf := New("root"), New("left"), New("right"), New("leaf")
	testAssets(left, map[string]string{"prompt.md": "left-body"})
	testAssets(right, map[string]string{"prompt.md": "right-body"})
	NewCommand[pfAssetCommand](leaf, "cat", "{assets}/prompt.md")
	root.children = []*Def{left, right}
	left.children = []*Def{leaf}
	right.children = []*Def{leaf}

	for _, tc := range []struct {
		side *Def
		want string
	}{
		{left, "left-body"},
		{right, "right-body"},
	} {
		runDir := t.TempDir()
		parent := &instance{ID: tc.side.name, def: tc.side}
		child := &instance{ID: "leaf", Parent: tc.side.name, def: leaf}
		c := &cycle{
			e: &Engine{opts: EngineOptions{RunDir: func(RunID) string { return runDir }}},
			st: &runState{
				started: &RunStartedData{},
				insts:   map[string]*instance{"": {def: root}, tc.side.name: parent, "leaf": child},
			},
		}
		got, err := c.scope(child).bindString("{assets}/prompt.md")
		if err != nil {
			t.Fatalf("%s binding error: %v", tc.side.name, err)
		}
		data, err := os.ReadFile(got)
		if err != nil || string(data) != tc.want {
			t.Fatalf("%s materialized %q (%v), want %q", tc.side.name, data, err, tc.want)
		}
	}
}

func TestAssetReadErrorInjectedEPERMAndNonMemoization(t *testing.T) {
	for _, useTemplate := range []bool{false, true} {
		name := "file-ref"
		if useTemplate {
			name = "typed-template"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			rel := "prompt.md"
			if useTemplate {
				rel = "prompt.tmpl.md"
			}
			if err := os.WriteFile(filepath.Join(root, rel), []byte("readable body\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			d := New("eperm-" + name)
			assets := testAssets(d, map[string]string{rel: "embedded body\n"})
			a := NewAgent[pfAssetAgent, string](d)
			end := NewTerminal[riDone](d, Success)
			edge := a.To(end, "done")
			if useTemplate {
				a.Spec(PromptTemplate(assets.File(rel)), Retry(Const(1), edge))
			} else {
				a.Spec(PromptFile(assets.File(rel)), Retry(Const(1), edge))
			}
			a.Then(edge)
			d.freeze()

			permErr := &os.PathError{Op: "open", Path: filepath.Join(root, rel), Err: fs.ErrPermission}
			refs := assetRefs(inspectStructure(d).States)
			failed := readAssetRefs(root, refs, failedAssets{err: permErr}, true)
			if len(failed.readErrs) == 0 {
				t.Fatal("expected readAssetRefs to record readErrs on EPERM")
			}

			resolved := Assets{Root: root, Embedded: false, def: d, loader: failedLoader{err: permErr}}
			_, err := resolved.Read(rel)
			var are *AssetReadError
			if !errors.As(err, &are) {
				t.Fatalf("err = %T (%v), want *AssetReadError", err, err)
			}
			if !errors.Is(err, fs.ErrPermission) || errors.Is(err, ErrDefChanged) {
				t.Fatalf("err = %v: want ErrPermission=true, ErrDefChanged=false", err)
			}
			for _, want := range []string{"asset read failed:", "fix:", "--assets"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error message missing %q:\n%s", want, err.Error())
				}
			}

			// Verify failed read did NOT poison template/digest caches: a subsequent
			// read against the readable disk override succeeds.
			recovered := readAssetRefs(root, refs, diskOverrideLoader{dir: root}, true)
			if len(recovered.readErrs) != 0 || !strings.HasPrefix(recovered.contents[rel], "sha256:") {
				t.Fatalf("subsequent readable asset check failed: contents=%v errs=%v", recovered.contents, recovered.readErrs)
			}
		})
	}
}

func TestStoreMetaDefHashMatchesEventsWithAssetsFlag(t *testing.T) {
	override1, override2 := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(override1, "prompt.md"), []byte("override-v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(override2, "prompt.md"), []byte("override-v2"), 0o644); err != nil {
		t.Fatal(err)
	}

	makeDef := func() *Def {
		d := New("store-meta-assets")
		assets := testAssets(d, map[string]string{"prompt.md": "compile-time"})
		a := NewAgent[pfAssetAgent, string](d)
		end := NewTerminal[riDone](d, Success)
		edge := a.To(end, "done")
		d.OnFailure(Blocked, end)
		a.Spec(PromptFile(assets.File("prompt.md")), Retry(Const(1), edge))
		a.Then(edge)
		return d
	}

	d := makeDef()
	compileHash := d.Hash()

	state := filepath.Join(t.TempDir(), "state")
	ws := t.TempDir()
	cfg := MainConfig{Binary: "super", Defs: []Registration{{Def: d}}}
	var out, er bytes.Buffer
	if code := CLI(cfg, []string{"run", d.Name(), "--run-id", "sm1", "--workspace", ws, "--state-dir", state, "--assets", override1}, &out, &er); code != 0 {
		t.Fatalf("run exited %d: %s", code, &er)
	}
	if !strings.Contains(er.String(), "warning: using external disk assets") {
		t.Fatalf("expected external --assets warning on stderr, got: %s", &er)
	}

	dbPath := filepath.Join(state, "runs", "sm1", sqliteFile)
	checkSQLiteHashes := func(want string) {
		t.Helper()
		var metaHash string
		var eventHashes []string
		db, err := openSQLiteRun(dbPath, true)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if err := db.QueryRow(`SELECT def_hash FROM store_meta WHERE id = 1`).Scan(&metaHash); err != nil {
			t.Fatalf("query store_meta.def_hash: %v", err)
		}
		rows, err := db.Query(`SELECT DISTINCT def_hash FROM events ORDER BY seq ASC`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var h string
			if err := rows.Scan(&h); err != nil {
				t.Fatal(err)
			}
			eventHashes = append(eventHashes, h)
		}
		if metaHash != want {
			t.Fatalf("store_meta.def_hash = %s, want %s", metaHash, want)
		}
		if len(eventHashes) == 0 || eventHashes[len(eventHashes)-1] != want {
			t.Fatalf("events def_hash = %v, want latest %s", eventHashes, want)
		}
	}
	checkSQLiteHashes(compileHash)

	folded := 0
	prevHook := foldHistoryHook
	foldHistoryHook = func(n int) { folded += n }
	t.Cleanup(func() { foldHistoryHook = prevHook })

	freshEngine := func() *Engine {
		dFresh := makeDef()
		return NewEngine(rootedFileJournal(state, ws), NewAdapters(), EngineOptions{
			Defs:      []*Def{dFresh},
			Workspace: ws,
			StateRoot: state,
			RunDir:    func(r RunID) string { return filepath.Join(state, "runs", string(r)) },
		}).(*Engine)
	}
	e1 := freshEngine()
	if _, err := e1.Status("sm1"); err != nil {
		t.Fatalf("Status on fresh engine failed: %v", err)
	}
	if folded != 0 {
		t.Fatalf("Status refolded %d events instead of hitting SQLite cache", folded)
	}
	if ins, err := e1.HandOut("sm1", 1); err != nil || len(ins) != 1 {
		t.Fatalf("HandOut on fresh engine: %v, %v", ins, err)
	}
	if folded != 0 {
		t.Fatalf("HandOut refolded %d events instead of hitting SQLite cache", folded)
	}
	resolved1, _, err := ResolveAssets(cfg, []string{"--state-dir", state, "--run-id", "sm1"})
	if err != nil || resolved1.Embedded || resolved1.Root != override1 {
		t.Fatalf("ResolveAssets before adopt = %+v, %v; want external %s", resolved1, err, override1)
	}

	// Adopt onto override2 and verify store_meta.def_hash stays structural and cached.
	out.Reset()
	er.Reset()
	cfg2 := MainConfig{Binary: "super", Defs: []Registration{{Def: makeDef()}}}
	if code := CLI(cfg2, []string{"wf", "resume", "--adopt", "--assets", override2, "--workspace", ws, "--state-dir", state}, &out, &er); code != 0 {
		t.Fatalf("resume --adopt exited %d: %s", code, &er)
	}
	resolved2, _, err := ResolveAssets(cfg2, []string{"--state-dir", state, "--run-id", "sm1"})
	if err != nil || resolved2.Embedded || resolved2.Root != override2 {
		t.Fatalf("ResolveAssets after adopt = %+v, %v; want external %s", resolved2, err, override2)
	}

	folded = 0
	e2 := freshEngine()
	if _, err := e2.Status("sm1"); err != nil {
		t.Fatalf("Status after adopt failed: %v", err)
	}
	if folded != 0 {
		t.Fatalf("Status after adopt refolded %d events instead of hitting SQLite cache", folded)
	}
	if err := e2.Stop("sm1", "post-adopt"); err != nil {
		t.Fatalf("Stop after adopt: %v", err)
	}
	checkSQLiteHashes(compileHash)
}
