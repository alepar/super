package wf_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alepar/super/wf"
	"github.com/alepar/super/wftest"
)

type (
	apAsk  struct{}
	apOut  struct{ OK bool }
	apDone struct{}
)

// pinDef is one agent whose prompt is read from {assets}/p.md in an embedded
// AssetSet (empty embeddedText leaves p.md absent from the embedded AssetSet).
func pinDef(embeddedText string) *wf.Def {
	d := wf.New("asset-pin")
	var assets wf.AssetSet
	if embeddedText != "" {
		assets = wftest.MemAssets(d, map[string]string{"p.md": embeddedText})
	} else {
		assets = wftest.MemAssets(d, map[string]string{})
	}
	a := wf.NewAgent[apAsk, apOut](d)
	end := wf.NewTerminal[apDone](d, wf.Success)
	d.OnFailure(wf.Blocked, end)
	done := a.To(end, "done")
	a.Spec(wf.PromptFile(assets.File("p.md")), wf.Retry[apAsk](wf.Const(1), done))
	a.Route(func(apOut, wf.Ctx) wf.Edge[apAsk] { return done }, done)
	return d
}

func pinRoot(t *testing.T, text string) string {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "p.md"), []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	return root
}

func lastMigration(t *testing.T, h *harness, run wf.RunID) wf.MigratedData {
	t.Helper()
	recs := h.kind(run, wf.JournalMigrated)
	if len(recs) == 0 {
		t.Fatal("no migrated record")
	}
	var d wf.MigratedData
	if err := json.Unmarshal(recs[len(recs)-1].Data, &d); err != nil {
		t.Fatal(err)
	}
	return d
}

// An adoption onto a new definition takes that definition's embedded assets
// unless --assets overrides them; one whose AssetSet is missing a required
// asset is refused until --assets supplies it.
func TestAdoptionTakesTheNewDefinitionsPinnedAssets(t *testing.T) {
	oldRoot, newRoot := pinRoot(t, "OLD prompt"), pinRoot(t, "NEW disk prompt")
	v1 := pinDef("OLD embedded")
	h := newHarnessOpts(t, v1, nil, wf.EngineOptions{RunID: "pin-adopt", Assets: oldRoot})
	run := h.run(v1, nil)
	in := h.next(run)[0]

	v2 := pinDef("NEW embedded").Version(2)
	e := wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{v2}, Adopt: true}).(*wf.Engine)
	if _, _, err := e.AdoptOnly(run); err != nil {
		t.Fatal(err)
	}
	mig := lastMigration(t, h, run)
	if mig.AssetSource != wf.AssetSourceEmbedded || mig.Assets != "" {
		t.Errorf("adoption migration = %+v, want embedded asset source with empty Assets", mig)
	}
	f, err := e.PromptFetch(run, in.Name, "")
	if err != nil || !strings.Contains(f.Prompt, "NEW embedded") {
		t.Fatalf("adopted prompt = %q, %v; want NEW embedded", f.Prompt, err)
	}

	h2 := newHarnessOpts(t, pinDef("OLD embedded"), nil, wf.EngineOptions{RunID: "pin-none", Assets: oldRoot})
	run2 := h2.run(pinDef("OLD embedded"), nil)
	h2.next(run2)
	bare := wf.NewEngine(h2.j, h2.reg, wf.EngineOptions{Defs: []*wf.Def{pinDef("")}, Adopt: true}).(*wf.Engine)
	if _, _, err := bare.AdoptOnly(run2); err == nil || !strings.Contains(err.Error(), "p.md") {
		t.Fatalf("adoption missing embedded p.md = %v, want refusal naming p.md", err)
	}
	if n := len(h2.kind(run2, wf.JournalMigrated)); n != 0 {
		t.Fatalf("the refused adoption journaled %d migrations", n)
	}
	chosen := wf.NewEngine(h2.j, h2.reg, wf.EngineOptions{Defs: []*wf.Def{pinDef("")}, Adopt: true, Assets: newRoot}).(*wf.Engine)
	if _, _, err := chosen.AdoptOnly(run2); err != nil {
		t.Fatal(err)
	}
	mig2 := lastMigration(t, h2, run2)
	if mig2.AssetSource != wf.AssetSourceExternal || mig2.Assets != newRoot {
		t.Errorf("with --assets the adoption recorded %+v, want external %s", mig2, newRoot)
	}
}

// A fork (here a rewind) of a run, adopted onto the new definition without
// --assets, transitions onto that definition's embedded assets.
func TestForkAdoptionTakesTheNewDefinitionsPinnedAssets(t *testing.T) {
	oldRoot := pinRoot(t, "OLD prompt")
	v1 := pinDef("OLD embedded")
	h := newHarnessOpts(t, v1, nil, wf.EngineOptions{RunID: "pin-fork", Assets: oldRoot})
	run := h.run(v1, nil)
	in := h.next(run)[0]
	if _, err := h.e.Submit(run, wf.Submission{Token: in.Token, Output: json.RawMessage(`{"OK":true}`)}); err != nil {
		t.Fatal(err)
	}
	rep, err := h.e.(*wf.Engine).Rewind(run, "died")
	if err != nil {
		t.Fatal(err)
	}
	v2 := pinDef("NEW embedded").Version(2)
	e := wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{v2}, Adopt: true}).(*wf.Engine)
	if _, _, err := e.AdoptOnly(rep.Run); err != nil {
		t.Fatal(err)
	}
	mig := lastMigration(t, h, rep.Run)
	if mig.AssetSource != wf.AssetSourceEmbedded || mig.Assets != "" {
		t.Errorf("the fork's adoption recorded %+v, want embedded assets", mig)
	}
}

// An adoption with no --assets onto a definition with embedded assets clears
// a previous external --assets override so a fresh engine renders the new
// embedded prompt.
func TestAnImplicitAdoptionPersistsTheNewTopLevelRoot(t *testing.T) {
	oldRoot := pinRoot(t, "OLD prompt")
	v1 := pinDef("OLD prompt")
	h := newHarnessOpts(t, v1, nil, wf.EngineOptions{RunID: "pin-top", Assets: oldRoot})
	run := h.run(v1, nil)
	in := h.next(run)[0]

	v2 := pinDef("NEW prompt")
	e := wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{v2}, Adopt: true}).(*wf.Engine)
	if _, _, err := e.AdoptOnly(run); err != nil {
		t.Fatal(err)
	}
	fresh := wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{v2}}).(*wf.Engine)
	f, err := fresh.PromptFetch(run, in.Name, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.Prompt, "NEW prompt") {
		t.Errorf("after the adoption the prompt renders %q, want NEW prompt", f.Prompt)
	}
	m := lastMigration(t, h, run)
	if m.AssetSource != wf.AssetSourceEmbedded || m.Assets != "" {
		t.Errorf("the adoption journaled %+v, want AssetSourceEmbedded and empty Assets", m)
	}
}

// An adoption onto assets that lack a file a state needs is refused, and
// the journal is unchanged.
func TestAnAdoptionOntoRootsMissingAnAssetIsRefused(t *testing.T) {
	oldRoot := pinRoot(t, "OLD prompt")
	empty := t.TempDir()
	v1 := pinDef("OLD prompt")
	h := newHarnessOpts(t, v1, nil, wf.EngineOptions{RunID: "pin-missing", Assets: oldRoot})
	run := h.run(v1, nil)
	h.next(run)
	n := len(h.records(run))
	for _, opts := range []wf.EngineOptions{
		{Defs: []*wf.Def{pinDef("")}, Adopt: true},
		{Defs: []*wf.Def{pinDef("OLD prompt")}, Adopt: true, Assets: empty},
	} {
		e := wf.NewEngine(h.j, h.reg, opts).(*wf.Engine)
		if _, _, err := e.AdoptOnly(run); err == nil || !strings.Contains(err.Error(), "p.md") {
			t.Errorf("an adoption onto assets without p.md: %v, want a refusal naming it", err)
		}
		if got := len(h.records(run)); got != n {
			t.Errorf("the refused adoption changed the journal: %d records, was %d", got, n)
		}
	}
}

type (
	npAsk  struct{}
	npSub  struct{}
	npDone struct{}
	nkWork struct{}
	nkEnd  struct{}
)

// nestDef is a parent agent, then a Sub running a child definition.
func nestDef(parentBody, childBody string, parentFile bool) *wf.Def {
	kid := wf.New("asset-kid")
	w := wf.NewAgent[nkWork, apOut](kid)
	kend := wf.NewTerminal[nkEnd](kid, wf.Success)
	kid.OnFailure(wf.Blocked, kend)
	toK := w.To(kend, "done")
	w.Spec(wf.PromptText("kid"), wf.Retry[nkWork](wf.Const(1), toK))
	w.Route(func(apOut, wf.Ctx) wf.Edge[nkWork] { return toK }, toK)
	wf.Yield(kend, func(wf.Ctx) chRes { return chRes{} })
	if childBody != "" {
		wftest.MemAssets(kid, map[string]string{"p.md": childBody})
	}
	d := wf.New("asset-parent")
	a := wf.NewAgent[npAsk, apOut](d)
	end := wf.NewTerminal[npDone](d, wf.Success)
	d.OnFailure(wf.Blocked, end)
	s := wf.NewSub[npSub, chItem, chRes](d, wf.Typed[chItem, chRes](kid), func(wf.Ctx) chItem { return chItem{} })
	s.Exits(wf.OnExit[nkEnd](s.To(end, "child done")))
	toSub := a.To(s, "go")
	var parentAssets wf.AssetSet
	if parentBody != "" {
		parentAssets = wftest.MemAssets(d, map[string]string{"p.md": parentBody})
	} else if parentFile {
		parentAssets = wftest.MemAssets(d, map[string]string{})
	}
	prompt := wf.PromptText("parent")
	if parentFile {
		prompt = wf.PromptFile(parentAssets.File("p.md"))
	}
	a.Spec(prompt, wf.Retry[npAsk](wf.Const(1), a.To(end, "gave up")))
	a.Route(func(apOut, wf.Ctx) wf.Edge[npAsk] { return toSub }, toSub)
	return d
}

// Adopting from an external --assets run onto a definition without --assets
// switches to embedded mode, while passing --assets preserves external mode.
func TestAnImplicitAdoptionNeverDropsTheRecordedTopLevelRoot(t *testing.T) {
	parentRoot := pinRoot(t, "PARENT disk prompt")
	v1 := nestDef("PARENT embedded", "KID", true)
	h := newHarnessOpts(t, v1, nil, wf.EngineOptions{RunID: "pin-lose", Assets: parentRoot})
	run := h.run(v1, nil)
	h.next(run)

	chosen := wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{nestDef("", "KID", false)}, Adopt: true, Assets: parentRoot}).(*wf.Engine)
	if _, _, err := chosen.AdoptOnly(run); err != nil {
		t.Fatalf("with --assets: %v", err)
	}
	mig := lastMigration(t, h, run)
	if mig.AssetSource != wf.AssetSourceExternal || mig.Assets != parentRoot {
		t.Fatalf("migration with --assets = %+v, want external %s", mig, parentRoot)
	}

	implicit := wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{nestDef("", "KID", false)}, Adopt: true}).(*wf.Engine)
	if _, _, err := implicit.AdoptOnly(run); err != nil {
		t.Fatalf("implicit adopt onto embedded: %v", err)
	}
	mig2 := lastMigration(t, h, run)
	if mig2.AssetSource != wf.AssetSourceEmbedded || mig2.Assets != "" {
		t.Fatalf("implicit migration = %+v, want embedded", mig2)
	}
}

// Every definition's assets are checked: a parent that now reads {assets}/p.md
// while its AssetSet lacks p.md (even though its child has its own AssetSet)
// is refused before journaling.
func TestAnAdoptionChecksTheAssetsOfAnUnpinnedParent(t *testing.T) {
	v1 := nestDef("", "KID", false)
	h := newHarnessOpts(t, v1, nil, wf.EngineOptions{RunID: "pin-parent"})
	run := h.run(v1, nil)
	h.next(run)
	n := len(h.records(run))
	e := wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{nestDef("", "KID", true)}, Adopt: true}).(*wf.Engine)
	if _, _, err := e.AdoptOnly(run); err == nil || !strings.Contains(err.Error(), "p.md") {
		t.Fatalf("an adoption whose parent lacks p.md = %v, want a refusal naming p.md", err)
	}
	if got := len(h.records(run)); got != n {
		t.Fatalf("the refused adoption changed the journal: %d records, was %d", got, n)
	}
}

// Explicit EngineOptions.Assets acts as a warning-mode disk override without
// triggering ErrDefChanged.
func TestAssetsMismatchErrorNamesBothRoots(t *testing.T) {
	oldRoot, newRoot := pinRoot(t, "OLD"), pinRoot(t, "NEW")
	v1 := pinDef("EMBEDDED")
	h := newHarnessOpts(t, v1, nil, wf.EngineOptions{RunID: "pin-override", Assets: oldRoot})
	run := h.run(v1, nil)
	handed, err := h.e.HandOut(run, 1)
	if err != nil || len(handed) != 1 {
		t.Fatalf("HandOut = %v, %v", handed, err)
	}

	e := wf.NewEngine(h.j, h.reg, wf.EngineOptions{Defs: []*wf.Def{v1}, Assets: newRoot}).(*wf.Engine)
	if _, err := e.Next(run, ""); err != nil {
		t.Fatalf("Next with overridden --assets in warning mode failed: %v", err)
	}
	f, err := e.PromptFetch(run, handed[0].Name, "")
	if err != nil || !strings.Contains(f.Prompt, "NEW") {
		t.Fatalf("PromptFetch with warning-mode override = %q, %v; want NEW", f.Prompt, err)
	}
}
