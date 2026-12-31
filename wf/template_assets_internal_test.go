package wf

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/alepar/super/prompttmpl"
)

func TestTemplateStateIDsRecordSharedIncludesPerState(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"first.tmpl.md":  "{{> shared}}\n",
		"second.tmpl.md": "{{> shared}}\n",
		"shared.tmpl.md": "Original.\n",
	}
	for name, text := range files {
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	d := New("template-state-ids")
	assets := testAssets(d, files)
	a := NewAgent[riA, string](d)
	b := NewAgent[riDone, string](d)
	a.Spec(PromptTemplate(assets.File("first.tmpl.md")), Retry(Const(1), a.To(b, "next")))
	b.Spec(PromptTemplate(assets.File("second.tmpl.md")), Retry(Const(1), b.To(a, "done")))

	structHash := d.Hash()
	before := stateIDs(d, root)
	if err := os.WriteFile(filepath.Join(root, "shared.tmpl.md"), []byte("Changed.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if d.Hash() != structHash {
		t.Fatal("structural Hash() changed when shared template include prose changed")
	}
	after := stateIDs(d, root)
	if len(before) != 2 || len(after) != 2 {
		t.Fatalf("state IDs = %v and %v, want two states each", before, after)
	}
	for state, old := range before {
		if !slices.Contains(changedParts(old, after[state]), "prompt") {
			t.Errorf("%s prompt identity missed the shared include", state)
		}
	}
}

func TestTemplateHashUsesTheSourcesCapturedForRender(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"entry.tmpl.md":    "{{> included}}\n",
		"included.tmpl.md": "Original.\n",
	}
	for name, text := range files {
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	d := New("template-capture")
	assetsSet := testAssets(d, files)
	a := NewAgent[riA, string](d)
	done := NewTerminal[riDone](d, Success)
	a.Spec(PromptTemplate(assetsSet.File("entry.tmpl.md")), Retry(Const(1), a.To(done, "done")))

	pinned := d.Hash()
	assets, closeRoot := templateAssetFiles(root, hostAssets(root))
	defer closeRoot()
	first, err := loadTemplate(a.n, assets)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "included.tmpl.md"), []byte("Changed.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := d.Hash(); got != pinned {
		t.Fatalf("structural hash changed after template edit: got %s, want %s", got, pinned)
	}
	second, err := loadTemplate(a.n, assets)
	if err != nil {
		t.Fatal(err)
	}
	if second.sources["included.tmpl.md"] != first.sources["included.tmpl.md"] || second.sources["included.tmpl.md"] != "Original.\n" {
		t.Fatalf("captured template assets re-read changed disk bytes: %q", second.sources["included.tmpl.md"])
	}
}

func templateAssetCycle(root string) (*cycle, *instance, *node) {
	d := New("template-cycle")
	assets := testAssets(d, map[string]string{
		"entry.tmpl.md":    "{{> included}}\n",
		"included.tmpl.md": "Embedded.\n",
	})
	a := NewAgent[riA, string](d)
	done := NewTerminal[riDone](d, Success)
	a.Spec(PromptTemplate(assets.File("entry.tmpl.md")), Retry(Const(1), a.To(done, "done")))
	c := &cycle{
		e:  &Engine{opts: EngineOptions{Assets: root}},
		st: &runState{def: d, hash: d.Hash(), started: &RunStartedData{AssetSource: AssetSourceExternal, Assets: root}},
	}
	return c, &instance{def: d}, a.n
}

func TestChangedTemplateLoadErrorReturnsDefinitionChange(t *testing.T) {
	for _, change := range []string{"valid edit", "missing include", "invalid source"} {
		t.Run(change, func(t *testing.T) {
			root := t.TempDir()
			entry := filepath.Join(root, "entry.tmpl.md")
			included := filepath.Join(root, "included.tmpl.md")
			if err := os.WriteFile(entry, []byte("{{> included}}\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(included, []byte("Original.\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			c, in, n := templateAssetCycle(root)
			switch change {
			case "valid edit":
				if err := os.WriteFile(included, []byte("Updated in warning mode.\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				tmpl, err := c.checkedTemplate(in, n)
				if err != nil {
					t.Fatalf("valid template edit under --assets returned error: %v", err)
				}
				if tmpl.sources["included.tmpl.md"] != "Updated in warning mode.\n" {
					t.Fatalf("sources = %v, want updated include", tmpl.sources)
				}
				return
			case "missing include":
				if err := os.Remove(included); err != nil {
					t.Fatal(err)
				}
			case "invalid source":
				if err := os.WriteFile(entry, []byte("{{unclosed"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			_, err := c.checkedTemplate(in, n)
			if err == nil {
				t.Fatalf("%s: expected error from checkedTemplate, got nil", change)
			}
			if errors.Is(err, ErrDefChanged) {
				t.Fatalf("%s: checkedTemplate returned ErrDefChanged (%v); --assets template errors must not report definition hash mismatch", change, err)
			}
			var diag prompttmpl.Diagnostic
			if !errors.As(err, &diag) {
				t.Fatalf("%s: error = %T (%v), want prompttmpl.Diagnostic", change, err, err)
			}
		})
	}
}

func TestTemplateForkChecksTheIncludeSymlinkTarget(t *testing.T) {
	root := t.TempDir()
	source, fork := filepath.Join(root, "source"), t.TempDir()
	if err := os.Mkdir(source, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "entry.tmpl.md"), []byte("{{> included}}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "source.tmpl.md"), []byte("Source.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("source", "source.tmpl.md"), filepath.Join(root, "included.tmpl.md")); err != nil {
		t.Fatal(err)
	}
	c, in, n := templateAssetCycle(root)
	c.forkRoots = &[]ForkSource{{Workspace: source}}
	c.st.started.Workspace = fork
	if _, err := c.checkedTemplate(in, n); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("fork include error = %v, want ErrUnavailable", err)
	}
}
