package wf

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alepar/super/harness"
)

type (
	dlGate struct{}
	dlAns  string
	dlWait struct{}
	dlObs  struct{ Up bool }
	dlDone struct{}
	dlStop struct{}
)

// dlCycle is a cycle over the folded records with the options the deadlines read.
func dlCycle(t *testing.T, recs []JournalRecord, d *Def) *cycle {
	t.Helper()
	st, err := foldRun(recs, d)
	if err != nil {
		t.Fatal(err)
	}
	e := &Engine{opts: EngineOptions{HandOutWindow: 2 * time.Minute, SpawnWindow: 3 * time.Minute, EffectPoll: 2 * time.Second, UnstartedGrace: 5 * time.Minute}}
	var firstRec JournalRecord
	var lastSeq int64
	if len(recs) > 0 {
		firstRec, lastSeq = recs[0], recs[len(recs)-1].Seq
	}
	return &cycle{e: e, st: st, loadedRecs: recs, firstRec: firstRec, lastSeq: lastSeq}
}

// dlStarted is the run_started record of d, journaled at unitT0.
func dlStarted(t *testing.T, d *Def) []JournalRecord {
	t.Helper()
	j := MemJournal()
	e := NewEngine(j, nil, EngineOptions{Defs: []*Def{d}, Clock: func() time.Time { return unitT0 }}).(*Engine)
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	unlock, _ := j.Lock(run)
	defer unlock()
	recs, err := j.Records(run)
	if err != nil {
		t.Fatal(err)
	}
	return recs
}

// wantDeadlines checks the kinds and due times, in order.
func wantDeadlines(t *testing.T, got []deadline, want ...deadline) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("deadlines = %+v, want %+v", got, want)
	}
	for i, w := range want {
		g := got[i]
		if g.Kind != w.Kind || !g.Due.Equal(w.Due) || g.Unit != w.Unit || g.Intent != w.Intent {
			t.Fatalf("deadline %d = %+v, want %+v", i, g, w)
		}
	}
}

func TestDeadlinesListUnitWindows(t *testing.T) {
	r := newIssuedRun(t)
	c := dlCycle(t, r.recs, r.def)
	wantDeadlines(t, c.deadlines(unitT0))

	name := r.handOut()
	handed := r.recs[len(r.recs)-1].At
	c = dlCycle(t, r.recs, r.def)
	// A unit handed to a named session is never lost before a claim (B1); its
	// coordinator is offered it again once UnstartedGrace passes.
	wantDeadlines(t, c.deadlines(unitT0), deadline{Kind: deadlineHandOut, Unit: name, Due: handed.Add(5 * time.Minute)})

	r.must(JournalAttemptStarted, AttemptStartedData{Name: name, Agent: "ag", Expires: unitT0.Add(45 * time.Minute)})
	started := r.recs[len(r.recs)-1].At
	c = dlCycle(t, r.recs, r.def)
	wantDeadlines(t, c.deadlines(unitT0),
		deadline{Kind: deadlineLease, Unit: name, Due: unitT0.Add(45 * time.Minute)},
		deadline{Kind: deadlineSpawn, Unit: name, Due: started.Add(3 * time.Minute)})

	// A prompt fetch is the spawn signal: the unit lives by its lease alone.
	r.must(JournalPromptFetched, PromptFetchedData{Name: name})
	c = dlCycle(t, r.recs, r.def)
	wantDeadlines(t, c.deadlines(unitT0),
		deadline{Kind: deadlineLease, Unit: name, Due: unitT0.Add(45 * time.Minute)})

	// Late attachment retains the first start and lease; replay begins watching
	// the transcript without extending either timestamp.
	trPath := t.TempDir() + "/child.jsonl"
	if err := os.WriteFile(trPath, []byte(`{"type":"user","message":{"role":"user","content":"go"}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	r.must(JournalAttemptStarted, AttemptStartedData{Name: name, Harness: "claude", Transcript: trPath, Expires: unitT0.Add(time.Hour)})
	restarted := r.recs[len(r.recs)-1].At
	c = dlCycle(t, r.recs, r.def)
	wantDeadlines(t, c.deadlines(unitT0),
		deadline{Kind: deadlineLease, Unit: name, Due: unitT0.Add(45 * time.Minute)},
		deadline{Kind: deadlineStall, Unit: name, Due: restarted.Add(c.stallThreshold(c.st.insts[""]))})
	u := c.st.insts[""].Unit
	if !u.StartedAt.Equal(started) || u.Claim.Agent != "ag" || u.Claim.Transcript != trPath {
		t.Fatalf("replayed attachment changed start or ownership: %+v", u)
	}
}

func TestDeadlinesWaveClaimWithoutTranscript(t *testing.T) {
	r := newIssuedRun(t)
	name := r.handOut()
	r.must(JournalAttemptStarted, AttemptStartedData{Name: name, Harness: "wave", Session: "wave", Agent: "wave"})
	r.must(JournalPromptFetched, PromptFetchedData{Name: name})
	c := dlCycle(t, r.recs, r.def)
	wantDeadlines(t, c.deadlines(unitT0.Add(time.Hour)))
}

func TestDeadlinesListOldLease(t *testing.T) {
	raw, err := os.ReadFile("testdata/journal_v1.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	var recs []JournalRecord
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var rec JournalRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		recs = append(recs, rec)
		if rec.Kind == JournalLeaseClaimed {
			break
		}
	}
	d, err := decodeData(recs[len(recs)-1])
	if err != nil {
		t.Fatal(err)
	}
	c := dlCycle(t, recs, journalV1Def())
	wantDeadlines(t, c.deadlines(recs[0].At), deadline{Kind: deadlineLease, Due: d.(*LeaseClaimedData).Expires})
	if got := c.deadlines(recs[0].At)[0].Instance; got != recs[len(recs)-1].Instance {
		t.Fatalf("lease instance = %q, want %q", got, recs[len(recs)-1].Instance)
	}
}

func TestDeadlinesListDetachedEffect(t *testing.T) {
	r := newIssuedRun(t)
	r.must(JournalEffectIntent, EffectIntentData{Effect: EffectData{Kind: "external", Adapter: "shell", Op: "run"}})
	seq := r.recs[len(r.recs)-1].Seq
	r.must(JournalEffectStarted, EffectStartedData{Intent: seq, Pid: 7, Pgid: 7, Start: unitT0, Max: 10 * time.Minute})
	c := dlCycle(t, r.recs, r.def)
	wantDeadlines(t, c.deadlines(unitT0.Add(5*time.Second)),
		deadline{Kind: deadlineEffectPoll, Intent: seq, Due: unitT0.Add(6 * time.Second)},
		deadline{Kind: deadlineEffectMax, Intent: seq, Due: unitT0.Add(10 * time.Minute)})

	r.must(JournalEffectResult, EffectResultData{Intent: seq, OK: true})
	c = dlCycle(t, r.recs, r.def)
	wantDeadlines(t, c.deadlines(unitT0.Add(5*time.Second)))
}

func TestDeadlinesGateWaitBackoff(t *testing.T) {
	// A timed gate.
	g := New("dl-gate")
	ans := NewEnum(g, "dl-answer", dlAns("go"))
	gate := NewGate[dlGate, dlAns](g, "Go?", ans, PolicyAnswerable)
	stop := NewTerminal[dlStop](g, Stopped)
	gate.Answers(On(dlAns("go"), gate.To(stop, "go"))).Timeout(5*time.Minute, gate.To(stop, "timeout"))
	c := dlCycle(t, dlStarted(t, g), g)
	wantDeadlines(t, c.deadlines(unitT0), deadline{Kind: deadlineGateTimeout, Due: unitT0.Add(5 * time.Minute)})

	// A timed wait with a poll: the poll is the next multiple after now.
	w := New("dl-wait")
	wt := NewWait[dlWait, dlObs](w, Observe[dlObs]("x", "up", nil), "up", func(o dlObs) bool { return o.Up })
	done := NewTerminal[dlDone](w, Success)
	wstop := NewTerminal[dlStop](w, Stopped)
	wt.Ready(wt.To(done, "up")).Poll(10*time.Second).Timeout(time.Minute, wt.To(wstop, "timeout"))
	c = dlCycle(t, dlStarted(t, w), w)
	wantDeadlines(t, c.deadlines(unitT0.Add(25*time.Second)),
		deadline{Kind: deadlineWaitTimeout, Due: unitT0.Add(time.Minute)},
		deadline{Kind: deadlineWaitPoll, Due: unitT0.Add(30 * time.Second)})
	wantDeadlines(t, c.deadlines(unitT0.Add(30 * time.Second))[1:], deadline{Kind: deadlineWaitPoll, Due: unitT0.Add(40 * time.Second)})
	if d, ok := c.dueFor(c.st.insts[""], deadlineGateTimeout, unitT0); ok {
		t.Fatalf("a wait has a gate timeout: %+v", d)
	}

	// A backoff.
	r := newIssuedRun(t)
	due := unitT0.Add(20 * time.Second)
	r.must(JournalBackoffScheduled, BackoffScheduledData{Class: Unavailable, Delay: 20 * time.Second, Due: due})
	c = dlCycle(t, r.recs, r.def)
	wantDeadlines(t, c.deadlines(unitT0), deadline{Kind: deadlineBackoff, Due: due})
}

func TestDeadlineKindNames(t *testing.T) {
	seen := map[string]deadlineKind{}
	for k := deadlineGateTimeout; k <= deadlineToolQuiet; k++ {
		s := k.String()
		if s == "" || s == deadlineKind(0).String() {
			t.Errorf("kind %d has no name", int(k))
		}
		if prev, dup := seen[s]; dup {
			t.Errorf("kinds %d and %d share the name %q", int(prev), int(k), s)
		}
		seen[s] = k
	}
}

func TestDeadlinesAlignPreRegistrationLaterFetchFence(t *testing.T) {
	kid := New("dl-kid")
	child := Typed[jvItem, jvRes](kid)
	work := NewAgent[jvWork, jvOut](kid)
	kdone := NewTerminal[jvKDon](kid, Success)
	work.Spec(PromptText("Work."), Retry(Const(1), work.To(kdone, "gave up")))
	edge := work.To(kdone, "done")
	work.Route(func(jvOut, Ctx) Edge[jvWork] { return edge }, edge)

	d := New("dl-later-fetch")
	m := NewMap[jvFan, jvItem, string, jvRes](d, FromValues(jvItem{ID: "1"}, jvItem{ID: "2"}), func(i jvItem) string { return i.ID }, child)
	done := NewTerminal[jvEnd](d, Success)
	m.Parallel(2).Join(AllSettled(), m.To(done, "done"), m.To(done, "partial"))

	j := MemJournal()
	now := unitT0
	e := NewEngine(j, nil, EngineOptions{Defs: []*Def{d}, Clock: func() time.Time { return now }}).(*Engine)
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := Coordinator{Harness: "claude", Session: "s1"}
	first, err := e.HandOutAs(run, 1, co)
	if err != nil || len(first) != 1 {
		t.Fatalf("first HandOutAs = %+v, %v", first, err)
	}
	now = unitT0.Add(3 * time.Second)
	second, err := e.HandOutAs(run, 1, co)
	if err != nil || len(second) != 1 {
		t.Fatalf("second HandOutAs = %+v, %v", second, err)
	}
	records := func() []JournalRecord {
		t.Helper()
		unlock, _ := j.Lock(run)
		defer unlock()
		recs, err := j.Records(run)
		if err != nil {
			t.Fatal(err)
		}
		return recs
	}

	// Before any later-call fetch, both unclaimed units schedule UnstartedGrace (5m).
	c := dlCycle(t, records(), d)
	wantDeadlines(t, c.deadlines(now),
		deadline{Kind: deadlineHandOut, Unit: first[0].Name, Due: unitT0.Add(5 * time.Minute)},
		deadline{Kind: deadlineHandOut, Unit: second[0].Name, Due: unitT0.Add(3*time.Second + 5*time.Minute)})

	// Once the second call's child fetches, the first call's pre-registration
	// offer wakes at its persisted HandExpires (2m), preventing oversleep to 5m.
	now = unitT0.Add(90 * time.Second)
	if _, err := e.PromptFetchWhole(run, second[0].Name, second[0].Claim, harness.Caller{Harness: "claude", Session: "s1", Agent: "a2", Is: harness.IsChild, FromEnv: true}); err != nil {
		t.Fatal(err)
	}
	recs := records()
	c = dlCycle(t, recs, d)
	if len(c.deadlines(now)) < 1 {
		t.Fatalf("deadlines = %+v", c.deadlines(now))
	}
	if got := c.deadlines(now)[0]; got.Kind != deadlineHandOut || got.Unit != first[0].Name || !got.Due.Equal(unitT0.Add(2*time.Minute)) {
		t.Fatalf("first unit deadline = %+v, want hand_out due %v", got, unitT0.Add(2*time.Minute))
	}

	// When UnstartedGrace is shorter than HandOutWindow, UnstartedGrace caps the due time.
	cShort := dlCycle(t, recs, d)
	cShort.e.opts.UnstartedGrace = 45 * time.Second
	if got := cShort.deadlines(now)[0]; !got.Due.Equal(unitT0.Add(45 * time.Second)) {
		t.Fatalf("short-grace deadline = %+v, want %v", got, unitT0.Add(45*time.Second))
	}

	// Legacy journal records without Expires fall back to HandedAt + HandOutWindow.
	legacy := make([]JournalRecord, len(recs))
	copy(legacy, recs)
	for i := range legacy {
		if legacy[i].Kind != JournalHandedOut {
			continue
		}
		var hd HandedOutData
		if err := json.Unmarshal(legacy[i].Data, &hd); err != nil {
			t.Fatal(err)
		}
		if hd.Name == first[0].Name {
			hd.Expires = time.Time{}
			raw, err := json.Marshal(hd)
			if err != nil {
				t.Fatal(err)
			}
			legacy[i].Data = raw
		}
	}
	cLegacy := dlCycle(t, legacy, d)
	cLegacy.e.opts.HandOutWindow = 95 * time.Second
	if got := cLegacy.deadlines(now)[0]; !got.Due.Equal(unitT0.Add(95 * time.Second)) {
		t.Fatalf("legacy zero-Expires deadline = %+v, want %v", got, unitT0.Add(95*time.Second))
	}

	// Once a supervisor is registered for the latest offer, the pre-registration
	// time gate does not apply, so deadlines keep the existing UnstartedGrace due.
	var firstHandRec JournalRecord
	for _, rec := range recs {
		if rec.Kind != JournalHandedOut {
			continue
		}
		var hd HandedOutData
		if err := json.Unmarshal(rec.Data, &hd); err == nil && hd.Name == first[0].Name {
			firstHandRec = rec
			break
		}
	}
	rawHS, err := json.Marshal(HeadlessStartedData{Name: first[0].Name, Claim: first[0].Claim, Harness: "codex", Pid: 99})
	if err != nil {
		t.Fatal(err)
	}
	withHS := append(append([]JournalRecord(nil), recs...), JournalRecord{
		Seq: recs[len(recs)-1].Seq + 1, Kind: JournalHeadlessStarted, Run: run,
		Instance: firstHandRec.Instance, State: firstHandRec.State, DefHash: recs[0].DefHash,
		At: now, Data: rawHS,
	})
	cReg := dlCycle(t, withHS, d)
	if got := cReg.deadlines(now)[0]; !got.Due.Equal(unitT0.Add(5 * time.Minute)) {
		t.Fatalf("registered-supervisor deadline = %+v, want UnstartedGrace %v", got, unitT0.Add(5*time.Minute))
	}
}
