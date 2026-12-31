package wf

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// countHashWork counts structure walks and hash computations of d for the
// rest of the test.
func countHashWork(t *testing.T, d *Def) (walks, hashes *atomic.Int64) {
	t.Helper()
	walks, hashes = new(atomic.Int64), new(atomic.Int64)
	prevWalk, prevHash := onStructureWalk, onHashCompute
	onStructureWalk = func(x *Def) {
		if x == d {
			walks.Add(1)
		}
	}
	onHashCompute = func(x *Def) {
		if x == d {
			hashes.Add(1)
		}
	}
	t.Cleanup(func() { onStructureWalk, onHashCompute = prevWalk, prevHash })
	return walks, hashes
}

func TestDefinitionHashWalksEachDefOnce(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "rules.md"), []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	d := New("memo")
	assets := testAssets(d, map[string]string{"rules.md": "original"})
	child := New("memo-child")
	NewCommand[pfAssetCommand](child, "bash", assets.File("rules.md").Ref())
	a := NewAgent[pfAssetAgent, string](d)
	a.Spec(PromptText("read [RULES]", Bound("RULES", assets.File("rules.md").Ref())), RetryPolicy[pfAssetAgent]{})
	d.children = []*Def{child}
	d.freeze()
	walks, hashes := countHashWork(t, d)

	first := d.Hash()
	for range 3 {
		if got := hashStructural(d); got != first {
			t.Fatalf("memoised hash %s differs from first %s", got, first)
		}
		if got := d.Hash(); got != first {
			t.Fatalf("Hash() %s differs from first %s", got, first)
		}
	}
	if got := hashView(inspectStructure(d)); got != first {
		t.Fatalf("memoised hash %s differs from structural view hash %s", first, got)
	}
	if walks.Load() != 1 || hashes.Load() != 1 {
		t.Fatalf("walks %d, hash computations %d; want 1 and 1", walks.Load(), hashes.Load())
	}

	// Per-state asset digests in stateIDs reuse the frozen structure and hashPlan
	// while observing override file edits without changing structural Def.Hash().
	beforeIDs := stateIDs(d, root)
	if err := os.WriteFile(filepath.Join(root, "rules.md"), []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := d.Hash(); got != first {
		t.Fatalf("structural hash changed after asset edit: %s != %s", got, first)
	}
	afterIDs := stateIDs(d, root)
	if afterIDs["memo/pfAssetAgent"] == beforeIDs["memo/pfAssetAgent"] || afterIDs["memo-child/pfAssetCommand"] == beforeIDs["memo-child/pfAssetCommand"] {
		t.Fatalf("asset change within the process not seen by stateIDs: before=%v after=%v", beforeIDs, afterIDs)
	}
	if walks.Load() != 1 || hashes.Load() != 1 {
		t.Fatalf("after asset change: walks %d, hash computations %d; want 1 and 1", walks.Load(), hashes.Load())
	}

	// Another override root with the original bytes produces the same stateIDs
	// without re-walking or re-hashing the definition structure.
	other := t.TempDir()
	if err := os.WriteFile(filepath.Join(other, "rules.md"), []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	otherIDs := stateIDs(d, other)
	if otherIDs["memo/pfAssetAgent"] != beforeIDs["memo/pfAssetAgent"] || otherIDs["memo-child/pfAssetCommand"] != beforeIDs["memo-child/pfAssetCommand"] {
		t.Fatalf("same bytes under another root stateIDs %v, want %v", otherIDs, beforeIDs)
	}
	if walks.Load() != 1 || hashes.Load() != 1 {
		t.Fatalf("other root: walks %d, hash computations %d; want 1 and 1", walks.Load(), hashes.Load())
	}
}

// The memoised structure is shared: a caller that fills in a view's assets
// must not change what the next caller sees.
func TestInspectStructureCallersDoNotShareMutations(t *testing.T) {
	child := New("share-child")
	NewCommand[pfAssetCommand](child, "true")
	d := New("share")
	NewCommand[pfAssetCommand](d, "true")
	d.children = []*Def{child}
	d.freeze()
	v := inspectStructure(d)
	v.Assets = map[string]string{"x": "y"}
	v.Children[0].Assets = map[string]string{"x": "y"}
	v.Children = append(v.Children, DefView{Name: "extra"})
	again := inspectStructure(d)
	if again.Assets != nil || again.Children[0].Assets != nil || len(again.Children) != 1 {
		t.Fatalf("a caller's mutation leaked into the memo: %+v", again)
	}
}

// One run's verbs, on one engine and on a second one over the same journal
// (as a later process would, but sharing this one), walk and hash the
// definition once.
func TestEngineVerbsHashTheDefinitionOnce(t *testing.T) {
	d := New("memo-run")
	ask := NewAgent[cniAsk, cniOut](d)
	done := NewTerminal[cniDone](d, Success)
	ask.Spec(PromptText("ask"), Retry[cniAsk](Const(1), ask.To(done, "gave up")))
	toDone := ask.To(done, "asked")
	ask.Route(func(cniOut, Ctx) Edge[cniAsk] { return toDone }, toDone)
	walks, hashes := countHashWork(t, d)

	j := MemJournal()
	opts := EngineOptions{} // Run hands the definition over

	e := NewEngine(j, NewAdapters(), opts).(*Engine)
	id, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, eng := range []*Engine{e, NewEngine(j, NewAdapters(), EngineOptions{Defs: []*Def{d}}).(*Engine)} {
		if _, err := eng.Next(id, ""); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.Status(id); err != nil {
			t.Fatal(err)
		}
	}
	if walks.Load() != 1 || hashes.Load() != 1 {
		t.Fatalf("walks %d, hash computations %d; want 1 and 1", walks.Load(), hashes.Load())
	}
}

// A definition not yet handed to an engine may still be under construction:
// it is walked afresh, so building after a hash changes the next hash.
func TestUnfrozenDefinitionIsNotMemoised(t *testing.T) {
	d := New("unfrozen")
	a := NewAgent[pfAssetAgent, string](d)
	a.Spec(PromptText("before"), RetryPolicy[pfAssetAgent]{})
	before := d.Hash()
	a.Spec(PromptText("after"), RetryPolicy[pfAssetAgent]{})
	after := d.Hash()
	if before == after || after != hashView(Inspect(d)) {
		t.Fatalf("hash before %s, after %s, fresh %s: a change before freezing was not seen", before, after, hashView(Inspect(d)))
	}
	NewEngine(MemJournal(), NewAdapters(), EngineOptions{Defs: []*Def{d}})
	if !d.frozen.Load() {
		t.Fatal("NewEngine did not freeze its definition")
	}
	if got := d.Hash(); got != after {
		t.Fatalf("frozen hash %s, want %s", got, after)
	}
}

// A frozen definition's own state views are walked once; an unfrozen one's
// afresh.
func TestOwnStatesWalkedOncePerFrozenDef(t *testing.T) {
	d := New("own-states")
	NewCommand[pfAssetCommand](d, "true")
	if a, b := ownStates(d), ownStates(d); &a[0] == &b[0] {
		t.Fatal("an unfrozen definition's states were kept")
	}
	d.freeze()
	a, b := ownStates(d), ownStates(d)
	if &a[0] != &b[0] {
		t.Fatal("a frozen definition's states were walked again")
	}
	if a[0].Path != "own-states/"+a[0].Name {
		t.Fatalf("path %q, want the definition's own name as prefix", a[0].Path)
	}
	if v := inspectStructure(d); &v.States[0] != &a[0] {
		t.Fatal("the structural view walked the root's states again")
	}
}
