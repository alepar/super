package wf

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const syntheticCodexCatalog = `{"models":[
  {"slug":"gpt-6.9-luna","visibility":"list"},
  {"slug":"gpt-6.10-luna","visibility":"list"},
  {"slug":"gpt-7-luna","visibility":"hide"},
  {"slug":"gpt-9-luna-preview","visibility":"list"},
  {"slug":"gpt-6.4-sol","visibility":"list"},
  {"slug":"gpt-6.1-sol","visibility":"list"},
  {"slug":"gpt-6.5-astra","visibility":"list"}
]}`

func writeTierFixture(t *testing.T, path, data string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), mode); err != nil {
		t.Fatal(err)
	}
}

func TestCodexTierCatalogResolution(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "target-codex")
	writeTierFixture(t, bin, `#!/bin/sh
[ "$1 $2" = 'debug models' ] || exit 1
if [ "$3" = '-c' ]; then
  [ "$4" = "model_catalog_json=\"$CODEX_HOME/profile-models.json\"" ] || exit 1
  exec /bin/cat "$CODEX_HOME/profile-models.json"
fi
exec /bin/cat "$CODEX_HOME/public-models.json"
`, 0o700)
	writeTierFixture(t, filepath.Join(dir, "public-models.json"), syntheticCodexCatalog, 0o600)
	// The private fallback disagrees with both the public catalog and profile.
	cachePath := filepath.Join(dir, "models_cache.json")
	writeTierFixture(t, cachePath, `{"models":[{"slug":"gpt-6.4-sol"},{"slug":"old-cache-only"}]}`, 0o600)
	writeTierFixture(t, filepath.Join(dir, "pinned.config.toml"), `model = "profile-pin"`, 0o600)
	writeTierFixture(t, filepath.Join(dir, "custom.config.toml"), `model_catalog_json = "profile-models.json"`, 0o600)
	writeTierFixture(t, filepath.Join(dir, "profile-models.json"), `{"models":[{"slug":"gpt-7-astra","visibility":"list"}]}`, 0o600)
	cfg := &HeadlessConfig{Homes: map[string]string{"codex": dir}, Bins: map[string]string{"codex": bin}}
	opts := modelCheckOpts{cfg: cfg, env: func(string) string { return "" }}
	resolve := func(pins map[string]string, headless bool) map[string]TierModel {
		t.Helper()
		m, unresolved, err := resolveTiersWith("codex", dispatchTiers, pins, headless, opts)
		if err != nil || len(unresolved) != 0 {
			t.Fatalf("resolveTiersWith = %v, %v, %v", m, unresolved, err)
		}
		return m
	}
	reject := func(model string) {
		t.Helper()
		_, _, err := resolveTiersWith("codex", dispatchTiers, map[string]string{"top": model}, true, opts)
		if !errors.Is(err, errBadModelMap) {
			t.Fatalf("pin %q = %v, want a model-map error", model, err)
		}
	}
	want := map[string]TierModel{
		"light": {"gpt-6.10-luna", "medium"}, "standard": {"gpt-6.1-terra", "high"},
		"strong": {"gpt-6.4-sol", "high"}, "top": {"gpt-6.5-astra", "high"},
	}
	if got := resolve(nil, true); !reflect.DeepEqual(got, want) {
		t.Fatalf("catalog tiers = %v, want %v", got, want)
	}
	keyPins := map[string]string{"gpt-6.2-sol": "gpt-6.1-sol", "strong.effort": "low"}
	if got := resolve(keyPins, true); got["standard"].Model != "gpt-6.1-sol" || got["strong"] != (TierModel{"gpt-6.1-sol", "low"}) {
		t.Fatalf("fallback and legacy model-map pins = %v", got)
	}
	if got := resolve(map[string]string{"light": "gpt-7-luna"}, true)["light"].Model; got != "gpt-7-luna" {
		t.Fatalf("explicit hidden legacy pin = %s, want gpt-7-luna", got)
	}
	reject("old-cache-only")
	cfg.Profile = "pinned"
	if got := resolve(map[string]string{"strong": "gpt-6.4-sol", "standard": "profile-pin"}, true); got["strong"].Model != "gpt-6.4-sol" || got["standard"].Model != "profile-pin" || got["top"].Model != "profile-pin" {
		t.Fatalf("explicit map and native profile pins = %v", got)
	}
	cfg.Profile = "custom"
	if got := resolve(nil, true)["top"].Model; got != "gpt-7-astra" {
		t.Fatalf("profile catalog top = %s, want gpt-7-astra", got)
	}
	if got := resolve(map[string]string{"top": "gpt-7-astra"}, true)["top"].Model; got != "gpt-7-astra" {
		t.Fatalf("explicit model from profile catalog = %s", got)
	}
	reject("gpt-6.4-sol")
	writeTierFixture(t, filepath.Join(dir, "profile-models.json"), `{"models":[]}`, 0o600)
	reject("gpt-6.4-sol")
	writeTierFixture(t, filepath.Join(dir, "profile-models.json"), `{"invalid":true}`, 0o600)
	if got := resolve(map[string]string{"top": "old-cache-only"}, true)["top"].Model; got != "old-cache-only" {
		t.Fatalf("pin with unavailable public catalog = %s, want cache fallback", got)
	}
	if err := os.Remove(cachePath); err != nil {
		t.Fatal(err)
	}
	cfg.Profile = ""
	reject("missing-without-cache")
	cfg.Bins["codex"] = filepath.Join(dir, "missing")
	if got := resolve(nil, true); got["light"].Model != "gpt-6-luna" || got["top"].Model != "gpt-6.2-astra" {
		t.Fatalf("offline tiers = %v", got)
	}
	if got := resolve(map[string]string{"top": "offline-pin"}, true)["top"].Model; got != "offline-pin" {
		t.Fatalf("pin without catalog or cache = %s, want structurally valid offline pin", got)
	}
}

func TestCodexTierPinOfflineUsesTargetCache(t *testing.T) {
	coord, child := t.TempDir(), t.TempDir()
	writeTierFixture(t, filepath.Join(coord, "models_cache.json"), `{"models":[{"slug":"coordinator-pin"}]}`, 0o600)
	writeTierFixture(t, filepath.Join(child, "models_cache.json"), `{"models":[{"slug":"child-pin"}]}`, 0o600)
	env := map[string]string{"CODEX_HOME": coord}
	opts := modelCheckOpts{
		cfg: &HeadlessConfig{Homes: map[string]string{"codex": child}},
		env: func(k string) string { return env[k] },
	}
	for _, tc := range []struct {
		headless bool
		want     string
		other    string
	}{{false, "coordinator-pin", "child-pin"}, {true, "child-pin", "coordinator-pin"}} {
		if err := validateTargetModel("top", tc.want, "codex", tc.headless, opts); err != nil {
			t.Fatalf("headless=%t, target pin %s refused: %v", tc.headless, tc.want, err)
		}
		if err := validateTargetModel("top", tc.other, "codex", tc.headless, opts); !errors.Is(err, errBadModelMap) {
			t.Fatalf("headless=%t, other target's pin %s = %v", tc.headless, tc.other, err)
		}
	}
}

func TestCodexCatalogDefaultsFreezeAtSegmentBinding(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "codex")
	writeTierFixture(t, bin, "#!/bin/sh\nexec /bin/cat \"$CODEX_HOME/public-models.json\"\n", 0o700)
	catalog := filepath.Join(dir, "public-models.json")
	writeTierFixture(t, catalog, syntheticCodexCatalog, 0o600)
	env := map[string]string{"CODEX_HOME": dir, "PATH": dir}
	type ask struct{}
	type done struct{}
	d := New("catalog-binding")
	a := NewAgent[ask, struct{}](d)
	tail := NewTerminal[done](d, Success)
	a.Spec(PromptText("test"), Retry[ask](Const(1), a.To(tail, "exhausted")))
	a.Dispatch(ModelTier(TierTop)).Then(a.To(tail, "done"))
	journal := MemJournal()
	opts := EngineOptions{Defs: []*Def{d}, Harness: "claude", RunID: "catalog-binding", env: func(k string) string { return env[k] }}
	e := NewEngine(journal, NewAdapters(), opts).(*Engine)
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	offer := func(h, session, model, effort string) {
		t.Helper()
		ins, err := e.HandOutAs(run, 1, Coordinator{Harness: h, Session: session})
		if err != nil || len(ins) != 1 || ins[0].Dispatch.Model != model || ins[0].Dispatch.Effort != effort {
			t.Fatalf("hand-out = %+v, %v, want %s at %s", ins, err, model, effort)
		}
	}
	nextSegment := func() {
		t.Helper()
		if err := e.Stop(run, "catalog fixture"); err != nil {
			t.Fatal(err)
		}
		if err := e.Resume(run); err != nil {
			t.Fatal(err)
		}
	}
	offer("claude", "c1", "fable", "high")
	nextSegment()
	offer("codex", "c2", "gpt-6.5-astra", "high")
	writeTierFixture(t, catalog, strings.ReplaceAll(syntheticCodexCatalog, "gpt-6.5-astra", "gpt-6.6-astra"), 0o600)
	nextSegment()
	offer("codex", "c3", "gpt-6.5-astra", "high")
	opts.BoundaryModelMap = map[string]string{"top.effort": "xhigh"}
	e = NewEngine(journal, NewAdapters(), opts).(*Engine)
	nextSegment()
	offer("codex", "c4", "gpt-6.6-astra", "xhigh")
	st, err := e.Status(run)
	if err != nil || len(st.Segments) != 4 || st.Segments[1].Models["top"] != "gpt-6.5-astra" || st.Segments[3].Models["top"] != "gpt-6.6-astra" {
		t.Fatalf("status = %+v, %v, want both catalog versions recorded", st, err)
	}
}

func TestAgyHeadlessTierTablePins(t *testing.T) {
	opts := modelCheckOpts{skipDiscovery: true}
	m, _, err := resolveTiersWith("agy", dispatchTiers, map[string]string{
		"light.effort": "high", "strong": "gemini-4-carbon-low",
	}, true, opts)
	want := map[string]TierModel{
		"light": {"gemini-4-hydrogen", "high"}, "standard": {"gemini-helium", "high"},
		"strong": {"gemini-4-carbon-low", "low"}, "top": {"gemini-4-neon", "high"},
	}
	if err != nil || !reflect.DeepEqual(m, want) {
		t.Fatalf("headless AGY tiers = %v, %v, want %v", m, err, want)
	}
	_, _, err = resolveTiersWith("agy", dispatchTiers, map[string]string{
		"strong": "gemini-4-carbon-low", "strong.effort": "high",
	}, true, opts)
	if err == nil {
		t.Fatal("accepted a conflicting effort for an explicit suffixed model")
	}
}
