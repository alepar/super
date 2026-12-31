package wf_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/alepar/super/prompttmpl"
	"github.com/alepar/super/wf"
	"github.com/alepar/super/wftest"
)

func TestTemplateGraphPinsOnlyReachableSources(t *testing.T) {
	makeGraphDef := func(nested, unrelated string) *wf.Def {
		return templatePreviewDef("template-graph", map[string]string{
			"entry.tmpl.md":     "{{#section chosen}}\n{{> included}}\n{{/section}}\n{{#section other}}\n{{> unrelated}}\n{{/section}}\n",
			"included.tmpl.md":  "{{> nested}}\n",
			"nested.tmpl.md":    nested,
			"unrelated.tmpl.md": unrelated,
		}, func(assets wf.AssetSet) wf.Prompt {
			return wf.PromptTemplate(assets.File("entry.tmpl.md")).Section("chosen")
		})
	}
	d1 := makeGraphDef("Nested body.\n", "Other body.\n")
	if ps := wf.CheckTemplates(d1); len(ps) != 0 {
		t.Fatal(ps)
	}
	beforeHash := d1.Hash()
	got1 := wf.Inspect(d1).Assets
	if len(got1) != 3 || got1["entry.tmpl.md"] == "" || got1["included.tmpl.md"] == "" || got1["nested.tmpl.md"] == "" {
		t.Fatalf("assets = %v, want the selected template and both of its includes", got1)
	}

	dUnrelated := makeGraphDef("Nested body.\n", "Changed unrelated body.\n")
	if dUnrelated.Hash() != beforeHash || !mapsEqual(wf.Inspect(dUnrelated).Assets, got1) {
		t.Fatal("unused section's include changed structural hash or reachable Inspect.Assets")
	}

	dNested := makeGraphDef("Changed nested body.\n", "Other body.\n")
	if dNested.Hash() != beforeHash {
		t.Fatal("template prose edit changed structural Def.Hash()")
	}
	if wf.Inspect(dNested).Assets["nested.tmpl.md"] == got1["nested.tmpl.md"] {
		t.Fatal("nested include content digest did not update in Inspect.Assets")
	}
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func TestTemplateLintDoesNotFollowEscapingLink(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	writeFile(t, root, "entry.tmpl.md", "{{> included}}\n")
	writeFile(t, outside, "outside.tmpl.md", "Outside data.\n")
	if err := os.Symlink(filepath.Join(outside, "outside.tmpl.md"), filepath.Join(root, "included.tmpl.md")); err != nil {
		t.Fatal(err)
	}
	d := templatePreviewDef("template-symlink", map[string]string{
		"entry.tmpl.md":    "{{> included}}\n",
		"included.tmpl.md": "Embedded safe.\n",
	}, func(assets wf.AssetSet) wf.Prompt {
		return wf.PromptTemplate(assets.File("entry.tmpl.md"))
	})
	cfg := wf.MainConfig{Binary: "example", Defs: []wf.Registration{{Def: d}}}
	code, out, stderr := cliCall(cfg, "wf", "prompt", "check", "--assets", root)
	if code == 0 || !strings.Contains(out+stderr, "included.tmpl.md") {
		t.Fatalf("prompt check --assets accepted out-of-root include (%d): %s%s", code, out, stderr)
	}
}

func TestTemplateLintChecksModelMatchesInAnInclude(t *testing.T) {
	dOK := templatePreviewDef("template-model", map[string]string{
		"entry.tmpl.md": "{{> child}}\n",
		"child.tmpl.md": "{{#match @model}}\n{{#when claude}}\nClaude\n{{#otherwise}}\nOther\n{{/match}}\n",
	}, func(assets wf.AssetSet) wf.Prompt {
		return wf.PromptTemplate(assets.File("entry.tmpl.md"))
	})
	if ps := wf.CheckTemplates(dOK); len(ps) != 0 {
		t.Fatalf("lint rejected a supported family in an included template: %v", ps)
	}
	dBad := templatePreviewDef("template-model", map[string]string{
		"entry.tmpl.md": "{{> child}}\n",
		"child.tmpl.md": "{{#match @class}}\n{{#when high}}\nHigh\n{{/match}}\n",
	}, func(assets wf.AssetSet) wf.Prompt {
		return wf.PromptTemplate(assets.File("entry.tmpl.md"))
	})
	ps := wf.CheckTemplates(dBad)
	if len(ps) != 2 {
		t.Fatalf("lint = %v, want invalid case and missing otherwise", ps)
	}
	for _, p := range ps {
		if p.TemplateDiagnostic == nil || p.TemplateDiagnostic.Code != prompttmpl.EnumCoverage || p.TemplateDiagnostic.Pos.File != "child.tmpl.md" {
			t.Fatalf("lint = %v, want model match error in the included template", p)
		}
	}
}

func TestTemplateForChecksCandidatesWithoutCallingSelector(t *testing.T) {
	candidates := []string{"first", "missing"}
	d := templatePreviewDef("template-for-lint", map[string]string{
		"entry.tmpl.md": "{{#section first}}\nFirst\n{{/section}}\n",
	}, func(assets wf.AssetSet) wf.Prompt {
		return wf.PromptTemplateFor(func(item pfItem) string {
			t.Fatal("a static walk invoked the selector")
			return item.Lane
		}, assets.File("entry.tmpl.md"), candidates)
	})
	wf.Typed[pfItem, pfRes](d)
	candidates[1] = "first"
	_ = d.Hash()
	ps := wf.CheckTemplates(d)
	if !slices.ContainsFunc(ps, func(p wf.Problem) bool {
		return p.Rule == wf.RulePromptTemplate && strings.Contains(p.Msg, "missing")
	}) {
		t.Fatalf("static check did not verify all declared sections: %v", ps)
	}
}

func TestTemplateIncludeIsAnAssetOfThePinnedRun(t *testing.T) {
	override := t.TempDir()
	writeFile(t, override, "main.tmpl.md", "{{> included}}\n")
	writeFile(t, override, "included.tmpl.md", "Override body.")

	d := templatePreviewDef("template-pin", map[string]string{
		"main.tmpl.md":     "{{> included}}\n",
		"included.tmpl.md": "Embedded body.",
	}, func(assets wf.AssetSet) wf.Prompt {
		return wf.PromptTemplate(assets.File("main.tmpl.md"))
	})
	cfg := wf.MainConfig{Defs: []wf.Registration{{Def: d}}}

	stateEmb := t.TempDir()
	runEmb := startRun(t, d, stateEmb, "")
	assetsEmb, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", stateEmb, "--run-id", string(runEmb)})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := assetsEmb.Read("included.tmpl.md"); err != nil || string(got) != "Embedded body." {
		t.Fatalf("read embedded included template = %q, %v", got, err)
	}

	stateExt := t.TempDir()
	runExt := startRun(t, d, stateExt, override)
	assetsExt, _, err := wf.ResolveAssets(cfg, []string{"--state-dir", stateExt, "--run-id", string(runExt)})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := assetsExt.Read("included.tmpl.md"); err != nil || string(got) != "Override body." {
		t.Fatalf("read external included template = %q, %v", got, err)
	}
}

func TestTemplateNilInputGetsDeclarationDiagnostic(t *testing.T) {
	d := templatePreviewDef("template-nil", map[string]string{
		"entry.tmpl.md": "Body.\n",
	}, func(assets wf.AssetSet) wf.Prompt {
		return wf.PromptTemplate(assets.File("entry.tmpl.md"), nil)
	})
	ps := wf.CheckTemplates(d)
	if !slices.ContainsFunc(ps, func(p wf.Problem) bool {
		return p.Rule == wf.RulePromptTemplate && strings.Contains(p.Msg, "input 1 is nil")
	}) {
		t.Fatalf("template check = %v, want a nil input diagnostic", ps)
	}
}

func TestReplayUsesTypedTemplateIncludesFromTheRecordedRoot(t *testing.T) {
	pinned := t.TempDir()
	writeFile(t, pinned, "main.tmpl.md", "{{> included}}\n")
	writeFile(t, pinned, "included.tmpl.md", "Pinned body.")
	d := templatePreviewDef("replay-template-pin", map[string]string{
		"main.tmpl.md":     "{{> included}}\n",
		"included.tmpl.md": "Declared body.",
	}, func(assets wf.AssetSet) wf.Prompt {
		return wf.PromptTemplate(assets.File("main.tmpl.md"))
	})
	state := t.TempDir()
	runDir := func(run wf.RunID) string { return filepath.Join(state, "runs", string(run)) }
	h := newHarnessOpts(t, d, nil, wf.EngineOptions{
		Workspace: t.TempDir(), StateRoot: state, Assets: pinned, RunDir: runDir,
	})
	run := h.run(d, nil)
	if st := h.drive(run, map[string][]string{"eA": {`{}`}}); st.Phase != wf.RunEnded {
		t.Fatalf("recorded run = %+v, want ended", st)
	}
	report, err := wf.Replay(h.records(run), d, runDir(run))
	if err != nil || report.Stop.Kind != "ended" || report.Then != report.Now || len(report.Differences) != 0 {
		t.Fatalf("replay of external override templates: %v\n%s", err, report)
	}
}

func TestTemplateBoundPathChangesHashUnderSamePresentation(t *testing.T) {
	makeDef := func(in wf.Input) *wf.Def {
		return templatePreviewDef("template-hash-bound-path", map[string]string{
			"entry.tmpl.md": "Read {{file}}.\n",
		}, func(assets wf.AssetSet) wf.Prompt {
			return wf.PromptTemplate(assets.File("entry.tmpl.md"), wf.Label("file", in))
		})
	}
	text := makeDef(wf.Bound("input", "{workspace}/report.md"))
	path := makeDef(wf.BoundPath("input", "{workspace}/report.md"))
	if text.Hash() == path.Hash() {
		t.Fatal("definition hash ignored the path semantics of the BoundPath source")
	}
}

func TestTemplateBoundRevisionKindsChangeHashUnderSamePresentation(t *testing.T) {
	hashes := map[string]bool{}
	for _, in := range []wf.Input{wf.Bound("input", "{revision}"), wf.BoundCommit("input", "{revision}"), wf.BoundBranch("input", "{revision}")} {
		d := templatePreviewDef("template-hash-bound-revision", map[string]string{
			"entry.tmpl.md": "Review {{revision}}.\n",
		}, func(assets wf.AssetSet) wf.Prompt {
			return wf.PromptTemplate(assets.File("entry.tmpl.md"), wf.Label("revision", in))
		})
		hash := d.Hash()
		if hashes[hash] {
			t.Fatal("definition hash ignored the source kind of a labelled input")
		}
		hashes[hash] = true
	}
}

var _ = wftest.MemAssets
