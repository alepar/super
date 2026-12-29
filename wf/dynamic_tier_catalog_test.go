package wf

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSpawnGraphCatalogTierFrozenAtBinding(t *testing.T) {
	for _, tc := range []struct {
		name, coordinator, profile, want string
		family                           Family
	}{
		{name: "native", coordinator: "codex", want: "gpt-6.5-astra"},
		{name: "dynamic headless family", coordinator: "claude", family: FamilyNamed("codex"), want: "gpt-6.5-astra"},
		{name: "dynamic headless profile pin", coordinator: "claude", family: FamilyNamed("codex"), profile: "pinned", want: "gpt-6.1-sol"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			bin := filepath.Join(dir, "codex")
			catalog := filepath.Join(dir, "catalog.json")
			profile := filepath.Join(dir, "pinned.config.toml")
			probes := filepath.Join(dir, "probes")
			writeTierFixture(t, bin, "#!/bin/sh\nprintf '.' >> \"$CODEX_HOME/probes\"\nexec /bin/cat \"$CODEX_HOME/catalog.json\"\n", 0o700)
			writeTierFixture(t, catalog, syntheticCodexCatalog, 0o600)
			writeTierFixture(t, profile, `model = "gpt-6.1-sol"`, 0o600)
			d := dynamicCatalogGraph(tc.family)
			cfg := &HeadlessConfig{Bins: map[string]string{"codex": bin}, Homes: map[string]string{"codex": dir}, Profile: tc.profile}
			env := map[string]string{"CODEX_HOME": dir, "PATH": dir}
			journal := MemJournal()
			e := NewEngine(journal, NewAdapters(), EngineOptions{
				Defs: []*Def{d}, Harness: tc.coordinator, Headless: cfg, env: func(k string) string { return env[k] },
			}).(*Engine)
			run, err := e.Run(d, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			sm, err := e.ModelsFor(run, tc.coordinator)
			if err != nil {
				t.Fatal(err)
			}
			if tc.family != "" {
				child := sm.Children[string(tc.family)]
				sm = &child
			}
			if got := sm.Models["top"]; got != tc.want {
				t.Fatalf("journaled Top = %q, want %q", got, tc.want)
			}
			before, _ := os.ReadFile(probes)
			writeTierFixture(t, catalog, strings.ReplaceAll(syntheticCodexCatalog, "gpt-6.5-astra", "gpt-6.6-astra"), 0o600)
			writeTierFixture(t, profile, `model = "gpt-6.4-sol"`, 0o600)
			ins, err := e.HandOutAs(run, 1, Coordinator{Harness: tc.coordinator, Session: "coord"})
			if err != nil || len(ins) != 1 || ins[0].Dispatch.Model != tc.want || ins[0].Dispatch.Effort != "high" || ins[0].Dispatch.Family != tc.family {
				t.Fatalf("hand-out = %+v, %v, want %s at high on %s", ins, err, tc.want, tc.family)
			}
			unlock, err := journal.Lock(run)
			if err != nil {
				t.Fatal(err)
			}
			records, err := journal.Records(run)
			unlock()
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv("CODEX_HOME", dir)
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			var replayedModel string
			defer ObserveReplay(func(records []JournalRecord) {
				for _, record := range records {
					if record.Kind == JournalInstructionIssued {
						var issued InstructionIssuedData
						if err := json.Unmarshal(record.Data, &issued); err != nil {
							t.Fatal(err)
						}
						replayedModel = issued.Dispatch.Model
					}
				}
			})()
			if rep, err := Replay(records, d, ""); err != nil || rep.Stop.Kind != "unit" || len(rep.Differences) != 0 {
				t.Fatalf("replay = %+v, %v, want the recorded graph to reach the outstanding unit", rep, err)
			}
			if replayedModel != tc.want {
				t.Fatalf("replayed model = %q, want %q", replayedModel, tc.want)
			}
			if after, _ := os.ReadFile(probes); string(after) != string(before) {
				t.Fatalf("hand-out or replay reprobed the catalog: %q -> %q", before, after)
			}
		})
	}
}

func dynamicCatalogGraph(family Family) *Def {
	type graph struct{}
	type done struct{}
	type partial struct{}
	type ask struct{}
	type answer struct{}
	type ok struct{}
	type stopped struct{}
	tmpl := New("catalog-child")
	a := NewAgent[ask, answer](tmpl)
	yes := NewTerminal[ok](tmpl, Success)
	no := NewTerminal[stopped](tmpl, Stopped)
	tmpl.OnFailure(Blocked, no)
	a.Spec(PromptText("test"), Retry[ask](Const(1), a.To(no, "exhausted")))
	a.Then(a.To(yes, "ok"))
	Yield(yes, func(c Ctx) answer { return OutputOf(c, a) })
	Yield(no, func(Ctx) answer { return answer{} })
	d := New("catalog-graph")
	g := NewSpawnGraph[graph](d, func(Ctx) (GraphSpec, error) {
		return GraphSpec{Nodes: []NodeSpec{{ID: "dynamic", Template: "child", Input: struct{}{}, Family: family, Tier: TierTop}}}, nil
	})
	g.Template("child", Typed[struct{}, answer](tmpl).Def()).Bounds(GraphBounds{MaxNodes: 1, MaxDepth: 1})
	success := NewTerminal[done](d, Success)
	failure := NewTerminal[partial](d, Partial)
	g.Join(AllOK(), g.To(success, "met"), g.To(failure, "partial"))
	return d
}
