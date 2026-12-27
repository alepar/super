package wf

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestProgressETARoundingAndFormatting(t *testing.T) {
	cases := []struct {
		in   time.Duration
		want time.Duration
		str  string
	}{
		{0, 10 * time.Second, "10s"},
		{4 * time.Second, 10 * time.Second, "10s"},
		{27 * time.Second, 30 * time.Second, "30s"},
		{4*time.Minute + 55*time.Second, 5 * time.Minute, "5m"},
		{8*time.Minute + 20*time.Second, 8 * time.Minute, "8m"},
		{47 * time.Minute, 45 * time.Minute, "45m"},
		{2*time.Hour + 14*time.Minute, 2*time.Hour + 10*time.Minute, "2h10m"},
	}
	for _, tc := range cases {
		if got := roundETABound(tc.in); got != tc.want {
			t.Errorf("roundETABound(%v) = %v, want %v", tc.in, got, tc.want)
		}
		if got := fmtCoarseDuration(tc.in); got != tc.str {
			t.Errorf("fmtCoarseDuration(%v) = %q, want %q", tc.in, got, tc.str)
		}
	}
	if got := fmtETARange(4*time.Minute, 9*time.Minute); got != "4m-9m" {
		t.Errorf("fmtETARange(4m, 9m) = %q, want %q", got, "4m-9m")
	}
	if got := fmtETARange(10*time.Minute, 10*time.Minute); got != "~10m" {
		t.Errorf("fmtETARange(10m, 10m) = %q, want %q", got, "~10m")
	}
	if got := fmtETARange(10*time.Minute, 4*time.Minute); got != "~10m" {
		t.Errorf("fmtETARange(10m, 4m) = %q, want %q", got, "~10m")
	}
}

func TestProgressETAEstimatorProperties(t *testing.T) {
	// Cold-start abstention: < 2 completed units or remaining <= 0 returns ok=false.
	if _, _, ok := estimateAutoProgressETA(nil, nil, 5, 2); ok {
		t.Fatal("expected abstention with 0 completed units")
	}
	if _, _, ok := estimateAutoProgressETA([]time.Duration{time.Minute}, nil, 5, 2); ok {
		t.Fatal("expected abstention with 1 completed unit")
	}
	if _, _, ok := estimateAutoProgressETA([]time.Duration{time.Minute, 2 * time.Minute}, nil, 0, 2); ok {
		t.Fatal("expected abstention when remaining == 0")
	}

	// Normal bounded estimate: positive, ordered range.
	completed := []time.Duration{60 * time.Second, 90 * time.Second, 180 * time.Second}
	active := []time.Duration{40 * time.Second, 50 * time.Second}
	lo, hi, ok := estimateAutoProgressETA(completed, active, 6, 2)
	if !ok || lo <= 0 || hi < lo {
		t.Fatalf("estimateAutoProgressETA = (%v, %v, %v), want valid positive range", lo, hi, ok)
	}

	// DFR safety: active unit running well past max(completed) never collapses to 0 and expands hi.
	loOver, hiOver, ok := estimateAutoProgressETA(
		[]time.Duration{60 * time.Second, 80 * time.Second},
		[]time.Duration{300 * time.Second},
		1,
		1,
	)
	if !ok || loOver < 60*time.Second || hiOver <= 300*time.Second {
		t.Fatalf("DFR active overrun = (%v, %v, %v), want lo>=60s and hi>300s", loOver, hiOver, ok)
	}

	// Counter estimator: abstention, scaling symmetry, and DFR safety.
	if _, _, ok := estimateCounterProgressETA([]progressSample{{Delta: 1, Duration: time.Minute}}, time.Minute, 0, 1, 4); ok {
		t.Fatal("expected counter abstention with 1 sample")
	}
	if _, _, ok := estimateCounterProgressETA([]progressSample{{Delta: 1, Duration: 0}, {Delta: 1, Duration: 0}}, 0, 0, 2, 4); ok {
		t.Fatal("expected counter abstention when activeElapsed == 0")
	}
	loFast, hiFast, ok1 := estimateCounterProgressETA(
		[]progressSample{
			{Delta: 1, Duration: 2 * time.Minute},
			{Delta: 1, Duration: 3 * time.Minute},
			{Delta: 1, Duration: 4 * time.Minute},
		},
		9*time.Minute,
		30*time.Second,
		3,
		6,
	)
	loSlow, hiSlow, ok2 := estimateCounterProgressETA(
		[]progressSample{
			{Delta: 1, Duration: 20 * time.Minute},
			{Delta: 1, Duration: 30 * time.Minute},
			{Delta: 1, Duration: 40 * time.Minute},
		},
		90*time.Minute,
		5*time.Minute,
		3,
		6,
	)
	if !ok1 || !ok2 {
		t.Fatalf("counter estimates failed: ok1=%v ok2=%v", ok1, ok2)
	}
	ratio := float64(hiSlow) / float64(hiFast)
	if ratio < 8.5 || ratio > 11.5 {
		t.Fatalf("scaling symmetry violated: fast=[%v,%v] slow=[%v,%v] ratio=%.2f", loFast, hiFast, loSlow, hiSlow, ratio)
	}
	loStall, hiStall, ok := estimateCounterProgressETA(
		[]progressSample{
			{Delta: 1, Duration: 2 * time.Minute},
			{Delta: 1, Duration: 2 * time.Minute},
		},
		4*time.Minute,
		10*time.Minute,
		2,
		2,
	)
	if !ok || loStall <= 0 || hiStall < 8*time.Minute {
		t.Fatalf("counter DFR overrun = (%v, %v, %v), want non-collapsing range", loStall, hiStall, ok)
	}
}

func TestProgressETAManualBaselineAndBoundedFoldStorage(t *testing.T) {
	t0 := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	st := &runState{}

	// Opening a bounded track with initial Done=25 establishes a baseline and
	// must not invent synthetic timings or emit an ETA.
	st.applyProgressEffect(ProgressEffectData{
		Track: "items", Op: progressOpSet, Total: 100, Done: 25, Bounded: true,
	}, t0)
	wt := st.workTracks["items"]
	if wt.BaselineDone != 25 || len(wt.Samples) != 0 {
		t.Fatalf("initial baseline track = %+v, want BaselineDone=25 and 0 samples", wt)
	}
	if lo, hi, ok := estimateCounterProgressETA(wt.Samples, st.activeDuration(wt.OpenedAt, wt.LastDoneAt), 0, wt.Done-wt.BaselineDone, wt.Total-wt.Done); ok {
		t.Fatalf("initial done=25 invented ETA %v-%v", lo, hi)
	}

	// A single large jump allocates O(1) sample storage and still abstains until a
	// second timed observation arrives.
	st.applyProgressEffect(ProgressEffectData{
		Track: "items", Op: progressOpAmend, Total: 1000000, Done: 500000, Bounded: true,
	}, t0.Add(5*time.Minute))
	if len(wt.Samples) != 1 || wt.Samples[0].Delta != 500000 || wt.Samples[0].Duration != 5*time.Minute {
		t.Fatalf("after large jump samples = %+v, want 1 O(1) sample", wt.Samples)
	}
	if _, _, ok := estimateCounterProgressETA(wt.Samples, st.activeDuration(wt.OpenedAt, wt.LastDoneAt), 0, wt.Done-wt.BaselineDone, wt.Total-wt.Done); ok {
		t.Fatal("expected abstention after only 1 timed observation")
	}

	// Second timed observation produces an ETA based strictly on observed
	// progress (excluding the initial baseline) with O(observations) storage.
	st.applyProgressEffect(ProgressEffectData{
		Track: "items", Op: progressOpAmend, Total: 0, Done: 250000, Bounded: true,
	}, t0.Add(10*time.Minute))
	if len(wt.Samples) != 2 {
		t.Fatalf("samples len = %d, want 2", len(wt.Samples))
	}
	lo, hi, ok := estimateCounterProgressETA(wt.Samples, st.activeDuration(wt.OpenedAt, wt.LastDoneAt), 0, wt.Done-wt.BaselineDone, wt.Total-wt.Done)
	if !ok || lo <= 0 || hi < lo {
		t.Fatalf("after 2 timed observations ETA = (%v, %v, %v), want valid range", lo, hi, ok)
	}

	// Counter reset establishes the new Done as a fresh baseline with 0 samples.
	st.applyProgressEffect(ProgressEffectData{
		Track: "items", Op: progressOpSet, Total: 100, Done: 10, Bounded: true,
	}, t0.Add(12*time.Minute))
	if wt.BaselineDone != 10 || len(wt.Samples) != 0 || !wt.LastDoneAt.IsZero() {
		t.Fatalf("after reset track = %+v, want BaselineDone=10 and 0 samples", wt)
	}

	// Two progress effects sharing the same timestamp coalesce into one
	// positive active-time observation so Done and pace stay accurate without
	// prematurely emitting an ETA.
	stSame := &runState{}
	stSame.applyProgressEffect(ProgressEffectData{
		Track: "items", Op: progressOpSet, Total: 100, Done: 25, Bounded: true,
	}, t0)
	// Same-tick increment at OpenedAt folds into baseline (0 active time).
	stSame.applyProgressEffect(ProgressEffectData{
		Track: "items", Op: progressOpAmend, Done: 2, Bounded: true,
	}, t0)
	wtSame := stSame.workTracks["items"]
	if wtSame.Done != 27 || wtSame.BaselineDone != 27 || len(wtSame.Samples) != 0 {
		t.Fatalf("same-tick-at-open track = %+v, want done=27 baseline=27 samples=0", wtSame)
	}
	// Two increments sharing t0+60s coalesce into one 60s observation with Delta=2.
	t1 := t0.Add(time.Minute)
	stSame.applyProgressEffect(ProgressEffectData{Track: "items", Op: progressOpAmend, Done: 1, Bounded: true}, t1)
	stSame.applyProgressEffect(ProgressEffectData{Track: "items", Op: progressOpAmend, Done: 1, Bounded: true}, t1)
	if wtSame.Done != 29 || len(wtSame.Samples) != 1 || wtSame.Samples[0].Delta != 2 || wtSame.Samples[0].Duration != time.Minute {
		t.Fatalf("same-tick coalesced track = %+v, want done=29 samples=[{Delta:2 Duration:1m}]", wtSame)
	}
	if lo, hi, ok := estimateCounterProgressETA(wtSame.Samples, stSame.activeDuration(wtSame.OpenedAt, wtSame.LastDoneAt), 0, wtSame.Done-wtSame.BaselineDone, wtSame.Total-wtSame.Done); ok {
		t.Fatalf("single coalesced interval unexpectedly produced ETA %v-%v", lo, hi)
	}
	// Second distinct positive interval produces an accurate ETA from 4 observed items in 2m (30s/item -> 71 left ~35m).
	t2 := t1.Add(time.Minute)
	stSame.applyProgressEffect(ProgressEffectData{Track: "items", Op: progressOpAmend, Done: 2, Bounded: true}, t2)
	lo2, hi2, ok := estimateCounterProgressETA(wtSame.Samples, stSame.activeDuration(wtSame.OpenedAt, wtSame.LastDoneAt), 0, wtSame.Done-wtSame.BaselineDone, wtSame.Total-wtSame.Done)
	if !ok || lo2 < 10*time.Minute || hi2 > 2*time.Hour {
		t.Fatalf("after 2nd positive interval ETA = (%v, %v, %v), want sensible range around ~35m", lo2, hi2, ok)
	}

	// End-to-end through Engine + FileJournal: initial Done=25 shows learning,
	// not an invented ETA, and survives SQLite cache reload under foldcheck.
	type initSt struct{}
	type workSt struct{}
	type doneSt struct{}
	type stopSt struct{}
	d := New("manual-baseline")
	round := d.Counter("round")
	init := NewCompute[initSt, bool](d, func(c Ctx) (bool, error) { return true, nil })
	work := NewAgent[workSt, string](d)
	done := NewTerminal[doneSt](d, Success)
	stop := NewTerminal[stopSt](d, Stopped)
	d.OnFailure(Blocked, stop)
	d.OnFailure(Unavailable, stop)
	init.Then(init.To(work, "open").With(SetProgress("items", 100, 25, true)))
	work.Spec(PromptText("batch"), Retry[workSt](Const(1), work.To(stop, "x")))
	eBatch := work.To(work, "batch").With(round.Inc(), AmendProgress("items", 0, 5, true))
	eEnd := work.To(done, "end").With(ClearProgress("items"))
	work.Route(func(out string, c Ctx) Edge[workSt] {
		if out == "batch" {
			return eBatch
		}
		return eEnd
	}, eBatch, eEnd)

	now := t0
	state := t.TempDir()
	ws := t.TempDir()
	mk := func() *Engine {
		return NewEngine(FileJournal(state), nil, EngineOptions{
			Defs:      []*Def{d},
			Workspace: ws,
			StateRoot: state,
			RunID:     "mb-base",
			Clock:     func() time.Time { return now },
		}).(*Engine)
	}
	e := mk()
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ins, err := e.Next(run, "")
	if err != nil || len(ins) != 1 {
		t.Fatalf("Next 1 = %d, %v", len(ins), err)
	}
	rs, err := mk().Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.ProgressTracks) != 1 || rs.ProgressTracks[0].Done != 25 || !rs.ProgressTracks[0].Learning || rs.ProgressTracks[0].ETAKnown {
		t.Fatalf("initial baseline status = %+v, want done=25 learning=true etaKnown=false", rs.ProgressTracks)
	}
	if got := RenderStatus(rs); !strings.Contains(got, "progress items: 25/100 (learning)") {
		t.Fatalf("RenderStatus missing learning baseline line:\n%s", got)
	}

	// 1st observed batch (+5 after 60s): still learning.
	now = now.Add(60 * time.Second)
	if _, err := e.Submit(run, Submission{Token: ins[0].Token, Output: json.RawMessage(`"batch"`)}); err != nil {
		t.Fatal(err)
	}
	ins, err = e.Next(run, "")
	if err != nil || len(ins) != 1 {
		t.Fatalf("Next 2 = %d, %v", len(ins), err)
	}
	rs, err = mk().Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if pt := rs.ProgressTracks[0]; pt.Done != 30 || !pt.Learning || pt.ETAKnown {
		t.Fatalf("after 1 batch status = %+v, want done=30 learning=true etaKnown=false", pt)
	}

	// 2nd observed batch (+5 after 60s): 10 observed items in 120s -> 12s/item -> 70 left ~14m (never polluted by baseline 25).
	now = now.Add(60 * time.Second)
	if _, err := e.Submit(run, Submission{Token: ins[0].Token, Output: json.RawMessage(`"batch"`)}); err != nil {
		t.Fatal(err)
	}
	rs, err = mk().Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if pt := rs.ProgressTracks[0]; pt.Done != 35 || pt.Learning || !pt.ETAKnown || pt.ETALow < 3*time.Minute {
		t.Fatalf("after 2 batches status = %+v, want done=35 bounded ETA grounded in observed pace", pt)
	}
}

func TestProgressETAActiveDurationPauses(t *testing.T) {
	t0 := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	st := &runState{}
	st.openPause(t0.Add(2 * time.Minute))
	st.openPause(t0.Add(3 * time.Minute)) // idempotent when already open
	st.closePause(t0.Add(7 * time.Minute))
	st.openPause(t0.Add(10 * time.Minute)) // still open

	if got := st.activeDuration(t0, t0.Add(15*time.Minute)); got != 5*time.Minute {
		t.Fatalf("activeDuration with closed+open pause = %v, want 5m", got)
	}
	if got := st.activeDuration(t0.Add(4*time.Minute), t0.Add(9*time.Minute)); got != 2*time.Minute {
		t.Fatalf("activeDuration partial overlap = %v, want 2m", got)
	}
	if got := st.activeDuration(time.Time{}, t0.Add(5*time.Minute)); got != 0 {
		t.Fatalf("activeDuration zero start = %v, want 0", got)
	}
}

func TestRenderProgressTrackFormats(t *testing.T) {
	cases := []struct {
		pt   ProgressTrackStatus
		want string
	}{
		{
			pt:   ProgressTrackStatus{Name: "tasks", Done: 1, Total: 5, Bounded: true, Learning: true},
			want: "progress tasks: 1/5 (learning)",
		},
		{
			pt:   ProgressTrackStatus{Name: "tasks", Done: 3, Total: 10, Bounded: true, ETAKnown: true, ETALow: 4 * time.Minute, ETAHigh: 9 * time.Minute},
			want: "progress tasks: 3/10 · phase eta 4m-9m",
		},
		{
			pt:   ProgressTrackStatus{Name: "wave", Done: 1, Total: 4, Bounded: false, AmendedDelta: 2, Learning: true},
			want: "progress wave: 1/≥4 (+2 added) (scope open, learning)",
		},
		{
			pt:   ProgressTrackStatus{Name: "wave", Done: 2, Total: 6, Bounded: false, AmendedDelta: 2, ETAKnown: true, ETALow: 4 * time.Minute, ETAHigh: 9 * time.Minute},
			want: "progress wave: 2/≥6 (+2 added) (scope open) · phase eta 4m-9m",
		},
		{
			pt:   ProgressTrackStatus{Name: "wave", Done: 2, Total: 6, Bounded: false, Paused: true},
			want: "progress wave: 2/≥6 (scope open) · paused",
		},
		{
			pt:   ProgressTrackStatus{Name: "wave", Done: 4, Total: 4, Bounded: false},
			want: "progress wave: 4/≥4 (scope open)",
		},
		{
			pt:   ProgressTrackStatus{Name: "review", Done: 2, Total: 4, Bounded: true, AmendedDelta: -1, ETAKnown: true, ETALow: 2 * time.Minute, ETAHigh: 4 * time.Minute},
			want: "progress review: 2/4 (-1 removed) · phase eta 2m-4m",
		},
		{
			pt:   ProgressTrackStatus{Name: "tasks", Done: 4, Total: 10, Bounded: true, Paused: true},
			want: "progress tasks: 4/10 · paused",
		},
		{
			pt:   ProgressTrackStatus{Name: "tasks", Done: 5, Total: 5, Bounded: true},
			want: "progress tasks: 5/5",
		},
	}
	for _, tc := range cases {
		if got := renderProgressTrack(tc.pt); got != tc.want {
			t.Errorf("renderProgressTrack(%+v) = %q, want %q", tc.pt, got, tc.want)
		}
	}
}

func TestProgressETAAutoMapBoundedAndRequery(t *testing.T) {
	type item struct{ ID string }
	type childAsk struct{}
	type childDone struct{}
	type childFail struct{}
	type mapSt struct{}
	type rootDone struct{}
	type rootStop struct{}

	makeDef := func(name string, requery bool) *Def {
		ch := New(name + "-child")
		ask := NewAgent[childAsk, string](ch)
		cd := NewTerminal[childDone](ch, Success)
		Yield(cd, func(c Ctx) string { return OutputOf(c, ask) })
		cf := NewTerminal[childFail](ch, Stopped)
		ch.OnFailure(Blocked, cf)
		ch.OnFailure(Unavailable, cf)
		ask.Spec(PromptText("do item"), Retry[childAsk](Const(1), ask.To(cf, "x")))
		ask.Then(ask.To(cd, "ok"))

		d := New(name)
		m := NewMap[mapSt, item, string, string](d, FromValues(item{ID: "a"}, item{ID: "b"}, item{ID: "c"}, item{ID: "d"}, item{ID: "e"}), func(x item) string { return x.ID }, Typed[item, string](ch)).
			Parallel(2).
			TrackProgress("tasks")
		if requery {
			m.Requery()
		}
		rd := NewTerminal[rootDone](d, Success)
		rs := NewTerminal[rootStop](d, Stopped)
		d.OnFailure(Blocked, rs)
		d.OnFailure(Unavailable, rs)
		m.Join(AllSettled(), m.To(rd, "met"), m.To(rs, "partial"))
		return d
	}

	// 1. Bounded Map: learning -> ETA -> paused -> resumed (excluding pause gap) -> cleared on end.
	t0 := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	now := t0
	state := t.TempDir()
	ws := t.TempDir()
	d := makeDef("map-bounded", false)
	e := NewEngine(FileJournal(state), nil, EngineOptions{
		Defs:      []*Def{d},
		Workspace: ws,
		StateRoot: state,
		RunID:     "mb1",
		Clock:     func() time.Time { return now },
	}).(*Engine)
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ins, err := e.Next(run, "")
	if err != nil || len(ins) != 2 {
		t.Fatalf("Next initial = %d, %v", len(ins), err)
	}

	// 0/5: learning, no ETA.
	st, err := e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.ProgressTracks) != 1 {
		t.Fatalf("ProgressTracks = %+v, want 1", st.ProgressTracks)
	}
	pt := st.ProgressTracks[0]
	if pt.Name != "tasks" || pt.Done != 0 || pt.Total != 5 || !pt.Bounded || !pt.Learning || pt.ETAKnown {
		t.Fatalf("0/5 track = %+v", pt)
	}
	if rendered := RenderStatus(st); !strings.Contains(rendered, "progress tasks: 0/5 (learning)") {
		t.Fatalf("RenderStatus missing learning line:\n%s", rendered)
	}

	// Complete item 1 after 60s -> still 1/5 (learning).
	now = now.Add(60 * time.Second)
	if _, err := e.Submit(run, Submission{Token: ins[0].Token, Output: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	st, err = e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if pt = st.ProgressTracks[0]; pt.Done != 1 || !pt.Learning || pt.ETAKnown {
		t.Fatalf("1/5 track = %+v, want learning", pt)
	}

	// Complete item 2 after 120s -> spawn item 3+4 -> 2/5, ETA known!
	now = now.Add(60 * time.Second)
	if _, err := e.Submit(run, Submission{Token: ins[1].Token, Output: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	ins2, err := e.Next(run, "")
	if err != nil || len(ins2) != 2 {
		t.Fatalf("Next wave 2 = %d, %v", len(ins2), err)
	}
	now = now.Add(30 * time.Second)
	st, err = e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if pt = st.ProgressTracks[0]; pt.Done != 2 || pt.Total != 5 || !pt.Bounded || pt.Learning || !pt.ETAKnown || pt.ETALow <= 0 || pt.ETAHigh < pt.ETALow {
		t.Fatalf("2/5 track = %+v, want bounded ETA range", pt)
	}
	if rendered := RenderStatus(st); !strings.Contains(rendered, "progress tasks: 2/5 · phase eta ") {
		t.Fatalf("RenderStatus missing ETA line:\n%s", rendered)
	}

	// Pause suppresses ETA and marks paused.
	if err := e.Stop(run, "lunch"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(20 * time.Minute)
	st, err = e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if pt = st.ProgressTracks[0]; !pt.Paused || pt.ETAKnown {
		t.Fatalf("paused track = %+v, want paused and no ETA", pt)
	}
	if rendered := RenderStatus(st); !strings.Contains(rendered, "progress tasks: 2/5 · paused") {
		t.Fatalf("RenderStatus missing paused line:\n%s", rendered)
	}

	// Resume after 20m pause and complete item 3 after 30s active -> item 3 active duration is ~60s, NOT 21m!
	if err := e.Resume(run); err != nil {
		t.Fatal(err)
	}
	now = now.Add(30 * time.Second)
	if _, err := e.Submit(run, Submission{Token: ins2[0].Token, Output: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	st, err = e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if pt = st.ProgressTracks[0]; pt.Paused || !pt.ETAKnown || pt.ETAHigh > 10*time.Minute {
		t.Fatalf("resumed track = %+v, want active ETA excluding 20m pause (hi<=10m)", pt)
	}

	// Finish remaining items -> run ends and ProgressTracks disappears.
	now = now.Add(60 * time.Second)
	if _, err := e.Submit(run, Submission{Token: ins2[1].Token, Output: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	ins3, err := e.Next(run, "")
	if err != nil || len(ins3) != 1 {
		t.Fatalf("Next wave 3 = %d, %v", len(ins3), err)
	}
	now = now.Add(60 * time.Second)
	if _, err := e.Submit(run, Submission{Token: ins3[0].Token, Output: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	st, err = e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if st.Phase != RunEnded || len(st.ProgressTracks) != 0 {
		t.Fatalf("ended status phase=%s tracks=%+v, want ended with no active tracks", st.Phase, st.ProgressTracks)
	}

	// 2. Requery Map: stays scope open, shows learning before 2 finish, then provisional ETA with (scope open).
	now = t0
	state2 := t.TempDir()
	dReq := makeDef("map-requery", true)
	e2 := NewEngine(FileJournal(state2), nil, EngineOptions{
		Defs:      []*Def{dReq},
		Workspace: t.TempDir(),
		StateRoot: state2,
		RunID:     "mr1",
		Clock:     func() time.Time { return now },
	})
	run2, err := e2.Run(dReq, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rins, err := e2.Next(run2, "")
	if err != nil || len(rins) != 2 {
		t.Fatalf("requery Next = %d, %v", len(rins), err)
	}
	// 0/≥5: open + learning, no ETA yet.
	st2Init, err := e2.Status(run2)
	if err != nil {
		t.Fatal(err)
	}
	if pt := st2Init.ProgressTracks[0]; pt.Bounded || !pt.Learning || pt.ETAKnown {
		t.Fatalf("requery initial track = %+v, want open+learning", pt)
	}
	if rendered := RenderStatus(st2Init); !strings.Contains(rendered, "progress tasks: 0/≥5 (scope open, learning)") {
		t.Fatalf("requery initial RenderStatus:\n%s", rendered)
	}
	now = now.Add(60 * time.Second)
	for _, in := range rins {
		if _, err := e2.Submit(run2, Submission{Token: in.Token, Output: json.RawMessage(`"ok"`)}); err != nil {
			t.Fatal(err)
		}
	}
	st2, err := e2.Status(run2)
	if err != nil {
		t.Fatal(err)
	}
	if len(st2.ProgressTracks) != 1 {
		t.Fatalf("requery tracks = %+v", st2.ProgressTracks)
	}
	if pt2 := st2.ProgressTracks[0]; pt2.Bounded || !pt2.ETAKnown || pt2.Learning || pt2.Done != 2 {
		t.Fatalf("requery track = %+v, want open + provisional ETA with Done=2", pt2)
	}
	if rendered := RenderStatus(st2); !strings.Contains(rendered, "progress tasks: 2/≥5 (scope open) · phase eta ") {
		t.Fatalf("requery RenderStatus missing open-scope ETA:\n%s", rendered)
	}
}

func TestProgressETAAutoSpawnGraphDynamic(t *testing.T) {
	type chAsk struct{}
	type chDone struct{}
	type chFail struct{}
	type sgSt struct{}
	type rootDone struct{}
	type rootStop struct{}

	ch := New("sg-worker")
	ask := NewAgent[chAsk, string](ch)
	cd := NewTerminal[chDone](ch, Success)
	Yield(cd, func(c Ctx) string { return OutputOf(c, ask) })
	cf := NewTerminal[chFail](ch, Stopped)
	Yield(cf, func(c Ctx) string { return "" })
	ch.OnFailure(Blocked, cf)
	ch.OnFailure(Unavailable, cf)
	ask.Spec(PromptText("run node"), Retry[chAsk](Const(1), ask.To(cf, "x")))
	ask.Then(ask.To(cd, "ok"))
	chTyped := Typed[string, string](ch).Def()

	d := New("sg-dynamic")
	sg := NewSpawnGraph[sgSt](d, func(c Ctx) (GraphSpec, error) {
		return GraphSpec{
			Nodes: []NodeSpec{
				{ID: "n1", Template: "worker", Input: "n1"},
				{ID: "n2", Template: "worker", Input: "n2"},
				{ID: "n3", Template: "worker", Input: "n3"},
			},
		}, nil
	}).
		Template("worker", chTyped).
		Bounds(GraphBounds{MaxNodes: 10, MaxDepth: 4, MaxExpandRounds: 1}).
		Parallel(3).
		TrackProgress("wave").
		OnNodeSettled(func(snap GraphSnapshot, settled SettledNode) (GraphDelta, error) {
			if settled.ID == "n1" {
				return GraphDelta{
					Nodes: []NodeSpec{
						{ID: "n4", Template: "worker", Input: "n4"},
						{ID: "n5", Template: "worker", Input: "n5"},
					},
				}, nil
			}
			return GraphDelta{}, nil
		})
	rd := NewTerminal[rootDone](d, Success)
	rs := NewTerminal[rootStop](d, Stopped)
	d.OnFailure(Blocked, rs)
	d.OnFailure(Unavailable, rs)
	sg.Join(AllSettled(), sg.To(rd, "met"), sg.To(rs, "partial"))

	now := time.Date(2026, 12, 27, 13, 0, 0, 0, time.UTC)
	state := t.TempDir()
	e := NewEngine(FileJournal(state), nil, EngineOptions{
		Defs:      []*Def{d},
		Workspace: t.TempDir(),
		StateRoot: state,
		RunID:     "sg1",
		Clock:     func() time.Time { return now },
	})
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ins, err := e.Next(run, "")
	if err != nil || len(ins) != 3 {
		t.Fatalf("sg initial Next = %d, %v", len(ins), err)
	}

	// Initially open + learning because 0 finished and n1/n2/n3 are expandable.
	st, err := e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.ProgressTracks) != 1 || st.ProgressTracks[0].Bounded || !st.ProgressTracks[0].Learning || st.ProgressTracks[0].ETAKnown {
		t.Fatalf("initial sg track = %+v, want open+learning", st.ProgressTracks)
	}

	// Settle n1 -> OnNodeSettled adds n4, n5 (ExpandRound 1); 1 done -> still open + learning with AmendedDelta=+2.
	toks := map[string]string{}
	for _, in := range ins {
		for _, id := range []string{"n1", "n2", "n3"} {
			if strings.HasSuffix(in.Child, ":"+id) || strings.Contains(in.Name, id) {
				toks[id] = in.Token
			}
		}
	}
	if toks["n1"] == "" || toks["n2"] == "" || toks["n3"] == "" {
		toks["n1"], toks["n2"], toks["n3"] = ins[0].Token, ins[1].Token, ins[2].Token
	}
	now = now.Add(60 * time.Second)
	if _, err := e.Submit(run, Submission{Token: toks["n1"], Output: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Next(run, ""); err != nil {
		t.Fatal(err)
	}
	st, err = e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.ProgressTracks) != 1 {
		t.Fatalf("after n1 tracks = %+v", st.ProgressTracks)
	}
	pt := st.ProgressTracks[0]
	if pt.Total != 5 || pt.Done != 1 || pt.Bounded || !pt.Learning || pt.ETAKnown || pt.AmendedDelta != 2 {
		t.Fatalf("after n1 expansion track = %+v, want done=1 total=5 open learning amended=+2", pt)
	}
	if rendered := RenderStatus(st); !strings.Contains(rendered, "progress wave: 1/≥5 (+2 added) (scope open, learning)") {
		t.Fatalf("RenderStatus after expansion:\n%s", rendered)
	}

	// Settle n2 -> 2 done while n3 is still expandable: scope stays open AND provisional ETA appears!
	now = now.Add(90 * time.Second)
	if _, err := e.Submit(run, Submission{Token: toks["n2"], Output: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Next(run, ""); err != nil {
		t.Fatal(err)
	}
	st, err = e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	pt = st.ProgressTracks[0]
	if pt.Done != 2 || pt.Total != 5 || pt.Bounded || pt.Learning || !pt.ETAKnown || pt.AmendedDelta != 0 {
		t.Fatalf("after n2 track = %+v, want done=2 total=5 open etaKnown=true amended=0", pt)
	}
	if rendered := RenderStatus(st); !strings.Contains(rendered, "progress wave: 2/≥5 (scope open) · phase eta ") {
		t.Fatalf("RenderStatus after n2 missing open-scope ETA:\n%s", rendered)
	}

	// Settle n3 -> no expandable nodes remain (n4, n5 are at ExpandRound 1 == MaxExpandRounds),
	// so track becomes bounded and ETA continues without (scope open).
	now = now.Add(60 * time.Second)
	if _, err := e.Submit(run, Submission{Token: toks["n3"], Output: json.RawMessage(`"ok"`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Next(run, ""); err != nil {
		t.Fatal(err)
	}
	st, err = e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	pt = st.ProgressTracks[0]
	if pt.Done != 3 || pt.Total != 5 || !pt.Bounded || !pt.ETAKnown || pt.AmendedDelta != 0 {
		t.Fatalf("after n3 track = %+v, want done=3 total=5 bounded etaKnown=true", pt)
	}
	if rendered := RenderStatus(st); !strings.Contains(rendered, "progress wave: 3/5 · phase eta ") {
		t.Fatalf("RenderStatus after n3:\n%s", rendered)
	}
}

func TestProgressETAManualSetAmendClearAndSQLiteReload(t *testing.T) {
	type initSt struct{}
	type stepSt struct{}
	type doneSt struct{}
	type stopSt struct{}

	d := New("manual-progress")
	round := d.Counter("round")
	init := NewCompute[initSt, bool](d, func(c Ctx) (bool, error) { return true, nil })
	step := NewAgent[stepSt, string](d)
	done := NewTerminal[doneSt](d, Success)
	stop := NewTerminal[stopSt](d, Stopped)
	d.OnFailure(Blocked, stop)
	d.OnFailure(Unavailable, stop)

	// Entry opens "review" track with total=4, done=0, open.
	init.Then(init.To(step, "start").With(SetProgress("review", 4, 0, false)))

	step.Spec(PromptText("do review batch"), Retry[stepSt](Const(1), step.To(stop, "x")))
	eGrow := step.To(step, "grow").With(round.Inc(), AmendProgress("review", 2, 1, false))
	eClose := step.To(step, "close").With(round.Inc(), AmendProgress("review", 0, 1, true))
	eTick := step.To(step, "tick").With(round.Inc(), AmendProgress("review", 0, 1, true))
	eDone := step.To(done, "done").With(ClearProgress("review"))
	step.Route(func(out string, c Ctx) Edge[stepSt] {
		switch out {
		case "grow":
			return eGrow
		case "close":
			return eClose
		case "tick":
			return eTick
		default:
			return eDone
		}
	}, eGrow, eClose, eTick, eDone)

	now := time.Date(2026, 12, 27, 14, 0, 0, 0, time.UTC)
	state := t.TempDir()
	ws := t.TempDir()
	mkEngine := func() *Engine {
		return NewEngine(FileJournal(state), nil, EngineOptions{
			Defs:      []*Def{d},
			Workspace: ws,
			StateRoot: state,
			RunID:     "man1",
			Clock:     func() time.Time { return now },
		}).(*Engine)
	}
	e := mkEngine()
	run, err := e.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ins, err := e.Next(run, "")
	if err != nil || len(ins) != 1 {
		t.Fatalf("Next 1 = %d, %v", len(ins), err)
	}

	// Open track: 0/≥4 (scope open).
	st, err := e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.ProgressTracks) != 1 {
		t.Fatalf("tracks = %+v", st.ProgressTracks)
	}
	if pt := st.ProgressTracks[0]; pt.Name != "review" || pt.Done != 0 || pt.Total != 4 || pt.Bounded || pt.ETAKnown {
		t.Fatalf("initial manual track = %+v", pt)
	}

	// Submit "grow" after 60s -> done=1, total=6, open, amended=+2.
	now = now.Add(60 * time.Second)
	if _, err := e.Submit(run, Submission{Token: ins[0].Token, Output: json.RawMessage(`"grow"`)}); err != nil {
		t.Fatal(err)
	}
	ins, err = e.Next(run, "")
	if err != nil || len(ins) != 1 {
		t.Fatalf("Next 2 = %d, %v", len(ins), err)
	}
	st, err = e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if pt := st.ProgressTracks[0]; pt.Done != 1 || pt.Total != 6 || pt.Bounded || pt.AmendedDelta != 2 || pt.ETAKnown {
		t.Fatalf("after grow track = %+v", pt)
	}

	// Submit "grow" again while still open -> done=2, total=8, open, provisional ETA known (excluding 30m pause)!
	if err := e.Stop(run, "pause"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(30 * time.Minute)
	if err := e.Resume(run); err != nil {
		t.Fatal(err)
	}
	now = now.Add(90 * time.Second)
	if _, err := e.Submit(run, Submission{Token: ins[0].Token, Output: json.RawMessage(`"grow"`)}); err != nil {
		t.Fatal(err)
	}
	ins, err = e.Next(run, "")
	if err != nil || len(ins) != 1 {
		t.Fatalf("Next 3 = %d, %v", len(ins), err)
	}
	stOpenETA, err := e.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if pt := stOpenETA.ProgressTracks[0]; pt.Done != 2 || pt.Total != 8 || pt.Bounded || pt.AmendedDelta != 2 || !pt.ETAKnown || pt.ETAHigh > 30*time.Minute {
		t.Fatalf("open track with 2 samples = %+v, want done=2 total=8 open amended=+2 etaKnown=true", pt)
	}
	if rendered := RenderStatus(stOpenETA); !strings.Contains(rendered, "progress review: 2/≥8 (+2 added) (scope open) · phase eta ") {
		t.Fatalf("open-scope ETA RenderStatus:\n%s", rendered)
	}

	// Submit "close" 60s later -> done=3, total=8, bounded, ETA known.
	now = now.Add(60 * time.Second)
	if _, err := e.Submit(run, Submission{Token: ins[0].Token, Output: json.RawMessage(`"close"`)}); err != nil {
		t.Fatal(err)
	}
	ins, err = e.Next(run, "")
	if err != nil || len(ins) != 1 {
		t.Fatalf("Next 4 = %d, %v", len(ins), err)
	}

	// Open a fresh Engine over the same SQLite run.db to exercise state_cache decode + foldcheck!
	eReload := mkEngine()
	stReload, err := eReload.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if len(stReload.ProgressTracks) != 1 {
		t.Fatalf("reloaded tracks = %+v", stReload.ProgressTracks)
	}
	pt := stReload.ProgressTracks[0]
	if pt.Done != 3 || pt.Total != 8 || !pt.Bounded || pt.AmendedDelta != 0 || !pt.ETAKnown || pt.ETAHigh > 20*time.Minute {
		t.Fatalf("reloaded manual track = %+v, want done=3 total=8 bounded eta<=20m", pt)
	}

	// Finish with ClearProgress -> track removed and run ended.
	now = now.Add(60 * time.Second)
	if _, err := eReload.Submit(run, Submission{Token: ins[0].Token, Output: json.RawMessage(`"done"`)}); err != nil {
		t.Fatal(err)
	}
	stDone, err := eReload.Status(run)
	if err != nil {
		t.Fatal(err)
	}
	if stDone.Phase != RunEnded || len(stDone.ProgressTracks) != 0 {
		t.Fatalf("final status phase=%s tracks=%+v", stDone.Phase, stDone.ProgressTracks)
	}
}

func TestProgressETALintAndHashStability(t *testing.T) {
	type item struct{ ID string }
	type chAsk struct{}
	type chDone struct{}
	type chFail struct{}
	type mapSt struct{}
	type doneSt struct{}
	type stopSt struct{}

	build := func(track string) *Def {
		ch := New("hash-ch")
		ask := NewAgent[chAsk, string](ch)
		cd := NewTerminal[chDone](ch, Success)
		Yield(cd, func(c Ctx) string { return OutputOf(c, ask) })
		cf := NewTerminal[chFail](ch, Stopped)
		Yield(cf, func(c Ctx) string { return "" })
		ch.OnFailure(Blocked, cf)
		ch.OnFailure(Unavailable, cf)
		ask.Spec(PromptText("go"), Retry[chAsk](Const(1), ask.To(cf, "x")))
		ask.Then(ask.To(cd, "ok"))

		d := New("hash-def")
		m := NewMap[mapSt, item, string, string](d, FromValues(item{ID: "1"}), func(x item) string { return x.ID }, Typed[item, string](ch))
		if track != "" {
			m.TrackProgress(track)
		}
		rd := NewTerminal[doneSt](d, Success)
		rs := NewTerminal[stopSt](d, Stopped)
		d.OnFailure(Blocked, rs)
		d.OnFailure(Unavailable, rs)
		m.Join(AllSettled(), m.To(rd, "met"), m.To(rs, "partial"))
		return d
	}

	dPlain := build("")
	dTracked := build("tasks")
	if dPlain.Hash() == dTracked.Hash() {
		t.Fatal("expected TrackProgress to affect Def.Hash()")
	}
	if ps := dTracked.Lint(); len(ps) != 0 {
		t.Fatalf("valid TrackProgress lint problems: %v", ps)
	}

	// Invalid track name on Map.TrackProgress fails RuleLabel.
	dBadMap := build("Bad Name!")
	ps := dBadMap.Lint()
	if !slices.ContainsFunc(ps, func(p Problem) bool { return p.Rule == RuleLabel }) {
		t.Fatalf("expected RuleLabel problem for bad Map track name, got %v", ps)
	}

	// Invalid track name on SetProgress / AmendProgress / ClearProgress fails RuleLabel.
	type aSt struct{}
	dBadEff := New("bad-eff")
	a := NewAgent[aSt, string](dBadEff)
	rd := NewTerminal[doneSt](dBadEff, Success)
	rs := NewTerminal[stopSt](dBadEff, Stopped)
	dBadEff.OnFailure(Blocked, rs)
	dBadEff.OnFailure(Unavailable, rs)
	a.Spec(PromptText("go"), Retry[aSt](Const(1), a.To(rs, "x")))
	a.Then(a.To(rd, "ok").With(SetProgress("INVALID", 3, 0, true), AmendProgress("", 1, 0, true), ClearProgress("bad space")))
	psEff := dBadEff.Lint()
	labelProblems := 0
	for _, p := range psEff {
		if p.Rule == RuleLabel {
			labelProblems++
		}
	}
	if labelProblems != 3 {
		t.Fatalf("expected 3 RuleLabel problems for invalid progress effects, got %d (%v)", labelProblems, psEff)
	}
}
