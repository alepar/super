package wf_test

import (
	"strings"
	"testing"

	"github.com/alepar/super/shell"
	"github.com/alepar/super/wf"
	"github.com/alepar/super/wftest"
)

func assetPromptForDef(files map[string]string, makeCands func(wf.AssetSet) []wf.AssetFile) *wf.Def {
	d := wf.New("pf")
	assets := wftest.MemAssets(d, files)
	cands := makeCands(assets)
	a := wf.NewAgent[pfA, string](d)
	end := wf.NewTerminal[pfEnd](d, wf.Success)
	d.OnFailure(wf.Blocked, end)
	done := a.To(end, "done")
	sel := func(i pfItem) wf.AssetFile {
		if i.Lane == "b" && len(cands) > 1 {
			return cands[1]
		}
		return cands[0]
	}
	a.Spec(wf.PromptFor(sel, cands, wf.ChildInput()), wf.Retry(wf.Const(1), done))
	a.Route(func(string, wf.Ctx) wf.Edge[pfA] { return done }, done)
	wf.Yield(end, func(wf.Ctx) pfRes { return pfRes{} })
	wf.Typed[pfItem, pfRes](d)
	return d
}

func assetDef(files map[string]string) *wf.Def {
	return assetPromptForDef(files, func(assets wf.AssetSet) []wf.AssetFile {
		return []wf.AssetFile{
			assets.File("a.md"),
			assets.File("b.json").JSONPointer("/prompt"),
		}
	})
}

// Structural Def.Hash() ignores raw asset bytes while Inspect(d).Assets hashes
// only referenced assets and ignores unreferenced files in the AssetSet.
func TestAssetsHashNamedContentsOnly(t *testing.T) {
	d1 := assetDef(map[string]string{
		"a.md":   "first",
		"b.json": `{"prompt":"second"}`,
	})
	dUnrelated := assetDef(map[string]string{
		"a.md":         "first",
		"b.json":       `{"prompt":"second"}`,
		"unrelated.md": "not declared",
	})
	if dUnrelated.Hash() != d1.Hash() {
		t.Fatal("unreferenced file changed definition structural identity")
	}
	if _, ok := wf.Inspect(dUnrelated).Assets["unrelated.md"]; ok {
		t.Fatalf("unreferenced file included in Inspect.Assets: %v", wf.Inspect(dUnrelated).Assets)
	}
	dChanged := assetDef(map[string]string{
		"a.md":   "first",
		"b.json": `{"prompt":"changed"}`,
	})
	if dChanged.Hash() != d1.Hash() {
		t.Fatal("prompt content edit changed structural Def.Hash()")
	}
	if wf.Inspect(dChanged).Assets["b.json"] == wf.Inspect(d1).Assets["b.json"] {
		t.Fatal("Inspect.Assets missed changed candidate contents")
	}
}

func TestAssetsHashIndependentOfRoot(t *testing.T) {
	a := assetDef(map[string]string{"a.md": "first", "b.json": `{"prompt":"second"}`})
	b := assetDef(map[string]string{"a.md": "first", "b.json": `{"prompt":"second"}`})
	if a.Hash() != b.Hash() {
		t.Fatal("identical asset definitions produced different hashes")
	}
	if wf.Inspect(a).Assets["a.md"] != wf.Inspect(b).Assets["a.md"] {
		t.Fatal("identical embedded assets produced different content digests")
	}
}

func TestAssetsHashFullDeclaredFilename(t *testing.T) {
	makeNamed := func(body string) *wf.Def {
		return assetPromptForDef(map[string]string{
			"review":                  "prefix must not be mistaken for the asset",
			"review notes,(final).md": body,
		}, func(assets wf.AssetSet) []wf.AssetFile {
			return []wf.AssetFile{assets.File("review notes,(final).md")}
		})
	}
	d1 := makeNamed("first")
	d2 := makeNamed("changed")
	v1, v2 := wf.Inspect(d1).Assets, wf.Inspect(d2).Assets
	if _, truncated := v1["review"]; truncated {
		t.Fatalf("asset name truncated at space/punctuation: %v", v1)
	}
	if !strings.HasPrefix(v1["review notes,(final).md"], "sha256:") || v1["review notes,(final).md"] == v2["review notes,(final).md"] {
		t.Fatalf("Inspect.Assets ignored the named file with spaces and punctuation: %v vs %v", v1, v2)
	}
}

func TestAssetsMissingOrEscapingFileIsLintError(t *testing.T) {
	missing := assetDef(map[string]string{"a.md": "first"})
	if len(missing.Lint()) == 0 {
		t.Fatal("missing candidate was not linted")
	}
	escaping := assetPromptForDef(map[string]string{"a.md": "first"}, func(assets wf.AssetSet) []wf.AssetFile {
		return []wf.AssetFile{assets.File("../a.md")}
	})
	if len(escaping.Lint()) == 0 {
		t.Fatal("asset traversal was not linted")
	}
}

func TestAssetsHashStructuredArguments(t *testing.T) {
	for _, kind := range []string{"effect", "observation"} {
		t.Run(kind, func(t *testing.T) {
			makeStructured := func(body string) *wf.Def {
				d := wf.New("assets")
				assets := wftest.MemAssets(d, map[string]string{
					"script":         "prefix",
					"script name.sh": body,
				})
				a := wf.NewAgent[pfA, string](d)
				end := wf.NewTerminal[pfEnd](d, wf.Success)
				d.OnFailure(wf.Blocked, end)
				edge := a.To(end, "done")
				invocation := shell.Run("bash", assets.File("script name.sh").Ref())
				if kind == "observation" {
					a.Observes(shell.Observe(invocation))
				} else {
					edge = edge.With(shell.Effect(wf.KeyOf("script"), invocation))
				}
				a.Spec(wf.PromptText("work"), wf.Retry(wf.Const(1), edge))
				a.Then(edge)
				return d
			}
			d1, d2 := makeStructured("first"), makeStructured("changed")
			v1, v2 := wf.Inspect(d1).Assets, wf.Inspect(d2).Assets
			if _, truncated := v1["script"]; truncated {
				t.Fatalf("structured asset filename was truncated: %v", v1)
			}
			if !strings.HasPrefix(v1["script name.sh"], "sha256:") || v1["script name.sh"] == v2["script name.sh"] {
				t.Fatalf("Inspect.Assets ignored full structured asset filename: %v vs %v", v1, v2)
			}
		})
	}
}
