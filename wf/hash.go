package wf

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sync"
)

// Hash returns the structural definition hash: "sha256:" and the first 16 hex
// characters of the SHA-256 of the canonical JSON of the definition's
// structure (encoding/json sorts map keys, so the encoding is canonical).
//
// Structural identity covers states, kinds, output types, template input and
// contract schemas, prompt references, edge targets, labels, effects (adapter,
// op, key and args), observations (adapter, op and args), predicates, budgets,
// case tables, route candidates, retry policies and options. Raw asset file
// contents are intentionally excluded so prompt wording or script edits (in
// embedded builds or --assets warning mode) do not trigger ErrDefChanged;
// per-state asset content digests remain tracked in StateIDs for
// dev rewind --to unchanged.
func (d *Def) Hash() string {
	return hashStructural(d)
}

func hashView(view DefView) string {
	b, err := json.Marshal(view)
	if err != nil {
		panic("wf: hashing definition view: " + err.Error()) // plain strings and ints cannot fail to marshal
	}
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])[:16]
}

// definitionHash returns the structural definition hash for d.
func (e *Engine) definitionHash(d *Def) string {
	return hashStructural(d)
}

func hashStructural(d *Def) string {
	v := inspectStructure(d)
	p := hashPlanOf(d, v)
	if p.hashes == nil {
		return hashView(v)
	}
	p.mu.Lock()
	h, ok := p.hashes[""]
	p.mu.Unlock()
	if ok {
		return h
	}
	if onHashCompute != nil {
		onHashCompute(d)
	}
	h = hashView(v)
	p.mu.Lock()
	p.hashes[""] = h
	p.mu.Unlock()
	return h
}

// hashPlan is what a definition's hash and stateIDs reuse across calls: each
// view's asset references, collected once, depth first in the order the walk
// visits the views, and the cached structural hash for frozen definitions.
type hashPlan struct {
	refs [][]stateAssetRefs

	mu     sync.Mutex
	hashes map[string]string
}

var hashPlans sync.Map // *Def to *hashPlan

// onHashCompute, when set (tests), sees each definition hash computed
// rather than reused.
var onHashCompute func(*Def)

// hashPlanOf is d's plan, made from v (inspectStructure(d)) when none is
// kept: kept for a frozen definition, made afresh with no hashes kept for
// one that may still be under construction.
func hashPlanOf(d *Def, v DefView) *hashPlan {
	frozen := d.frozen.Load()
	if p, ok := hashPlans.Load(d); ok && frozen {
		return p.(*hashPlan)
	}
	p := &hashPlan{}
	var walk func(DefView)
	walk = func(v DefView) {
		p.refs = append(p.refs, assetRefs(v.States))
		for _, c := range v.Children {
			walk(c)
		}
	}
	walk(v)
	if !frozen {
		return p
	}
	p.hashes = map[string]string{}
	actual, _ := hashPlans.LoadOrStore(d, p)
	return actual.(*hashPlan)
}
