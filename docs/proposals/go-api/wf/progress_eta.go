package wf

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"time"
)

// progressETAMinSamples is the minimum completed units required in a progress
// track before emitting a phase ETA range (cold-start abstention).
const progressETAMinSamples = 2

// ProgressEffectData is the journaled payload of a workflow-declared progress
// track update (SetProgress, AmendProgress, or ClearProgress).
type ProgressEffectData struct {
	Track   string `json:"track"`
	Op      string `json:"op"` // "set", "amend", or "clear"
	Total   int    `json:"total,omitempty"`
	Done    int    `json:"done,omitempty"`
	Bounded bool   `json:"bounded,omitempty"`
}

const (
	progressOpSet   = "set"
	progressOpAmend = "amend"
	progressOpClear = "clear"
)

type workProgressEffect struct{ d ProgressEffectData }

func (w workProgressEffect) effect() string {
	switch w.d.Op {
	case progressOpClear:
		return "progress " + w.d.Track + " clear"
	case progressOpAmend:
		return fmt.Sprintf("progress %s amend total=%+d done=%+d bounded=%t", w.d.Track, w.d.Total, w.d.Done, w.d.Bounded)
	default:
		return fmt.Sprintf("progress %s set total=%d done=%d bounded=%t", w.d.Track, w.d.Total, w.d.Done, w.d.Bounded)
	}
}

// SetProgress sets a named phase progress track's Total, Done, and Bounded
// state when the edge is taken. Total and Done may be amended on any later
// transition. Setting bounded=false marks Total as a lower bound (>= Total)
// and labels the track "(scope open)" so readers see any shown ETA is computed
// from the currently known total assuming no further work is added.
func SetProgress(track string, total, done int, bounded bool) Effect {
	return workProgressEffect{d: ProgressEffectData{
		Track:   track,
		Op:      progressOpSet,
		Total:   max(0, total),
		Done:    max(0, done),
		Bounded: bounded,
	}}
}

// AmendProgress adjusts a named phase progress track's Total and Done by
// signed deltas and sets its Bounded state when the edge is taken.
func AmendProgress(track string, deltaTotal, deltaDone int, bounded bool) Effect {
	return workProgressEffect{d: ProgressEffectData{
		Track:   track,
		Op:      progressOpAmend,
		Total:   deltaTotal,
		Done:    deltaDone,
		Bounded: bounded,
	}}
}

// ClearProgress removes a named phase progress track when the phase ends so it
// no longer appears in status output.
func ClearProgress(track string) Effect {
	return workProgressEffect{d: ProgressEffectData{
		Track: track,
		Op:    progressOpClear,
	}}
}

// ProgressTrackStatus is one active workflow-declared phase progress track
// surfaced in RunStatus and RenderStatus.
type ProgressTrackStatus struct {
	Name         string        `json:"name"`
	Done         int           `json:"done"`
	Total        int           `json:"total"`
	Bounded      bool          `json:"bounded"`
	AmendedDelta int           `json:"amendedDelta,omitempty"`
	Paused       bool          `json:"paused,omitempty"`
	Learning     bool          `json:"learning,omitempty"`
	ETAKnown     bool          `json:"etaKnown,omitempty"`
	ETALow       time.Duration `json:"etaLow,omitempty"`
	ETAHigh      time.Duration `json:"etaHigh,omitempty"`
}

// timeSpan records one closed or open pause interval on the journal clock.
// End is zero while the pause is still open.
type timeSpan struct {
	Start time.Time
	End   time.Time `json:",omitzero"`
}

func (st *runState) openPause(at time.Time) {
	if at.IsZero() {
		return
	}
	if n := len(st.pauseSpans); n > 0 && st.pauseSpans[n-1].End.IsZero() {
		return
	}
	st.pauseSpans = append(st.pauseSpans, timeSpan{Start: at})
}

func (st *runState) closePause(at time.Time) {
	if at.IsZero() {
		return
	}
	if n := len(st.pauseSpans); n > 0 && st.pauseSpans[n-1].End.IsZero() {
		if at.Before(st.pauseSpans[n-1].Start) {
			st.pauseSpans[n-1].End = st.pauseSpans[n-1].Start
		} else {
			st.pauseSpans[n-1].End = at
		}
	}
}

// activeDuration returns the wall duration between from and to minus any
// overlapping run pause intervals recorded in st.pauseSpans.
func (st *runState) activeDuration(from, to time.Time) time.Duration {
	if from.IsZero() || to.IsZero() || !to.After(from) {
		return 0
	}
	total := to.Sub(from)
	for _, sp := range st.pauseSpans {
		if sp.Start.IsZero() || !sp.Start.Before(to) {
			continue
		}
		end := sp.End
		if end.IsZero() || end.After(to) {
			end = to
		}
		start := sp.Start
		if start.Before(from) {
			start = from
		}
		if end.After(start) {
			total -= end.Sub(start)
		}
	}
	return max(0, total)
}

// progressSample records one timed progress observation on a manual track
// (O(1) per transition regardless of count jump size).
type progressSample struct {
	Delta    int           `json:"delta"`
	Duration time.Duration `json:"dur"`
}

// workTrackState is the journal-folded state of one explicit manual progress
// track updated via SetProgress / AmendProgress / ClearProgress.
type workTrackState struct {
	Name         string
	OpenedAt     time.Time
	LastDoneAt   time.Time `json:",omitzero"`
	Total        int
	Done         int
	BaselineDone int `json:",omitempty"`
	Bounded      bool
	AmendedDelta int
	Samples      []progressSample `json:",omitempty"`
}

func (st *runState) applyProgressEffect(d ProgressEffectData, at time.Time) {
	if d.Track == "" {
		return
	}
	if d.Op == progressOpClear {
		if st.workTracks != nil {
			delete(st.workTracks, d.Track)
			if len(st.workTracks) == 0 {
				st.workTracks = nil
			}
		}
		st.workTrackOrder = slices.DeleteFunc(st.workTrackOrder, func(s string) bool { return s == d.Track })
		if len(st.workTrackOrder) == 0 {
			st.workTrackOrder = nil
		}
		return
	}
	if st.workTracks == nil {
		st.workTracks = map[string]*workTrackState{}
	}
	wt, exists := st.workTracks[d.Track]
	if !exists {
		wt = &workTrackState{Name: d.Track, OpenedAt: at}
		st.workTracks[d.Track] = wt
		st.workTrackOrder = append(st.workTrackOrder, d.Track)
	}
	prevTotal, prevDone := wt.Total, wt.Done
	switch d.Op {
	case progressOpSet:
		wt.Total = max(0, d.Total)
		wt.Done = max(0, d.Done)
		wt.Bounded = d.Bounded
	case progressOpAmend:
		wt.Total = max(0, wt.Total+d.Total)
		wt.Done = max(0, wt.Done+d.Done)
		wt.Bounded = d.Bounded
	default:
		return
	}
	if !exists {
		// Opening a track with an initial Done count establishes a baseline;
		// only subsequent observed progress feeds timing samples.
		wt.BaselineDone = wt.Done
		return
	}
	if wt.Done > prevDone {
		delta := wt.Done - prevDone
		ref := wt.LastDoneAt
		if ref.IsZero() {
			ref = wt.OpenedAt
		}
		dur := st.activeDuration(ref, at)
		switch {
		case dur > 0:
			wt.Samples = append(wt.Samples, progressSample{
				Delta:    delta,
				Duration: dur,
			})
			wt.LastDoneAt = at
		case len(wt.Samples) > 0:
			// Coalesce additional progress sharing the same active-time
			// interval (e.g. multiple effects on one transition) so Done and
			// pace stay accurate without inventing an extra observation.
			wt.Samples[len(wt.Samples)-1].Delta += delta
			wt.LastDoneAt = at
		default:
			// Zero active time elapsed before any timed observation: fold into
			// the initial baseline rather than fabricating a 0s sample.
			wt.BaselineDone += delta
		}
		wt.AmendedDelta = 0
	} else if wt.Done < prevDone {
		// Counter reset or rolled back: treat the new Done as a fresh baseline.
		wt.OpenedAt = at
		wt.LastDoneAt = time.Time{}
		wt.BaselineDone = wt.Done
		wt.Samples = nil
		wt.AmendedDelta = 0
	}
	if wt.Total != prevTotal {
		if wt.Done > prevDone {
			wt.AmendedDelta = wt.Total - prevTotal
		} else {
			wt.AmendedDelta += wt.Total - prevTotal
		}
	}
}

// ---------------------------------------------------------------- estimator math

func quantileSortedFloat(xs []float64, q float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	pos := q * float64(len(xs)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return xs[lo]
	}
	return xs[lo] + (pos-float64(lo))*(xs[hi]-xs[lo])
}

func logMeanStd(xs []float64) (mu, sd float64) {
	if len(xs) == 0 {
		return 0, 0.6
	}
	logs := make([]float64, len(xs))
	var sum float64
	for i, x := range xs {
		l := math.Log(math.Max(1e-6, x))
		logs[i] = l
		sum += l
	}
	mu = sum / float64(len(logs))
	if len(logs) < 2 {
		return mu, 0.6
	}
	var sq float64
	for _, l := range logs {
		d := l - mu
		sq += d * d
	}
	return mu, math.Sqrt(sq / float64(len(logs)-1))
}

// estimateAutoProgressETA computes a censoring-aware, DFR-safe [lo, hi] ETA
// range for a bounded auto-tracked Map or SpawnGraph wave.
//
// completedDurs holds active-clock durations of settled non-cancelled children;
// activeElapsed holds active-clock elapsed times of currently running children;
// remaining is total - done (including active and unstarted items);
// parallelCap is the declared concurrency cap (0 when unbounded).
func estimateAutoProgressETA(completedDurs, activeElapsed []time.Duration, remaining, parallelCap int) (lo, hi time.Duration, ok bool) {
	if remaining <= 0 || len(completedDurs) < progressETAMinSamples {
		return 0, 0, false
	}
	n := len(completedDurs)
	s := make([]float64, n)
	for i, d := range completedDurs {
		s[i] = math.Max(1.0, d.Seconds())
	}
	sort.Float64s(s)

	// Right-censored duration pool: impute each active unit via conditional
	// median among completed > e (or 1.4*e when elapsed exceeds all completed).
	pooled := make([]float64, 0, n+len(activeElapsed))
	pooled = append(pooled, s...)
	for _, ae := range activeElapsed {
		e := math.Max(0, ae.Seconds())
		var tail []float64
		for _, x := range s {
			if x > e {
				tail = append(tail, x)
			}
		}
		if len(tail) > 0 {
			pooled = append(pooled, quantileSortedFloat(tail, 0.50))
		} else {
			pooled = append(pooled, math.Max(e*1.4, s[len(s)-1]*1.1))
		}
	}
	sort.Float64s(pooled)

	mu, sd := logMeanStd(pooled)
	sdEff := math.Max(0.35, math.Min(1.10, sd))

	unstarted := max(0, remaining-len(activeElapsed))
	// Jensen-corrected lognormal expectation for the sum of unstarted units.
	jensen := 0.5 * sdEff * sdEff * (1.0 - 1.0/float64(max(1, unstarted)+1))
	zPred := 1.28 * math.Sqrt(1.0+2.0/float64(n))
	agg := math.Sqrt(0.35*0.35 + (1.0-0.35*0.35)/float64(max(1, unstarted)))

	unstartedLo := float64(unstarted) * math.Exp(mu+jensen-zPred*sdEff*agg)
	unstartedMid := float64(unstarted) * math.Exp(mu+jensen)
	unstartedHi := float64(unstarted) * math.Exp(mu+jensen+zPred*sdEff*agg)

	// DFR-safe conditional remaining time for each active unit.
	var sumActLo, sumActMid, sumActHi float64
	var critLo, critMid, critHi float64
	for _, ae := range activeElapsed {
		e := math.Max(0, ae.Seconds())
		var tail []float64
		for _, x := range s {
			if x > e {
				tail = append(tail, x-e)
			}
		}
		var aLo, aMid, aHi float64
		switch {
		case len(tail) >= 2:
			aLo = quantileSortedFloat(tail, 0.15)
			aMid = quantileSortedFloat(tail, 0.50)
			aHi = quantileSortedFloat(tail, 0.85)
		case len(tail) == 1:
			aLo = math.Max(10.0, tail[0]*0.4)
			aMid = math.Max(20.0, tail[0])
			aHi = math.Max(60.0, tail[0]*2.2)
		default:
			aLo = math.Max(15.0, e*0.20)
			aMid = math.Max(30.0, e*0.60)
			aHi = math.Max(90.0, e*1.60)
		}
		sumActLo += aLo
		sumActMid += aMid
		sumActHi += aHi
		critLo = math.Max(critLo, aLo)
		critMid = math.Max(critMid, aMid)
		critHi = math.Max(critHi, aHi)
	}

	concInt := len(activeElapsed)
	if concInt <= 0 {
		concInt = parallelCap
	}
	if concInt <= 0 {
		concInt = 1
	}
	if concInt > remaining {
		concInt = remaining
	}
	conc := float64(concInt)
	concHi := math.Max(1.0, conc*0.75)

	loSec := math.Max((unstartedLo+sumActLo)/conc, critLo)
	midSec := math.Max((unstartedMid+sumActMid)/conc, critMid)
	hiSec := math.Max((unstartedHi+sumActHi)/concHi, critHi)
	loSec = math.Min(loSec, midSec)
	hiSec = math.Max(hiSec, midSec)

	return roundETABound(time.Duration(loSec * float64(time.Second))),
		roundETABound(time.Duration(hiSec * float64(time.Second))),
		true
}

// estimateCounterProgressETA computes a scaling-symmetric [lo, hi] ETA range
// for a workflow-managed manual counter track (SetProgress / AmendProgress)
// using active-clock progress observations since the track's baseline.
func estimateCounterProgressETA(samples []progressSample, activeElapsed, sinceLast time.Duration, observedDone, remaining int) (lo, hi time.Duration, ok bool) {
	if remaining <= 0 || observedDone < progressETAMinSamples || activeElapsed <= 0 {
		return 0, 0, false
	}
	dts := make([]float64, 0, len(samples))
	for _, s := range samples {
		if s.Duration <= 0 || s.Delta <= 0 {
			continue
		}
		dts = append(dts, s.Duration.Seconds()/float64(s.Delta))
	}
	if len(dts) < progressETAMinSamples {
		return 0, 0, false
	}
	_, sd := logMeanStd(dts)
	sdEff := math.Max(0.35, math.Min(1.10, sd))
	n := len(dts)
	zPred := 1.28 * math.Sqrt(1.0+2.0/float64(n))
	agg := math.Sqrt(0.35*0.35 + (1.0-0.35*0.35)/float64(max(1, remaining)))

	elapsedSec := activeElapsed.Seconds()
	cumPace := elapsedSec / float64(observedDone)
	midSec := float64(remaining) * cumPace
	loSec := midSec * math.Exp(-zPred*sdEff*agg)
	hiSec := midSec * math.Exp(zPred*sdEff*agg)

	avgObsInterval := elapsedSec / float64(n)
	sinceSec := math.Max(0, sinceLast.Seconds())
	if sinceSec < avgObsInterval {
		loSec = math.Max(10.0, loSec-0.5*sinceSec)
		midSec = math.Max(20.0, midSec-0.5*sinceSec)
	} else {
		// DFR-safe: running past average inter-observation interval never collapses to 0.
		hiSec = math.Max(hiSec, midSec+0.5*sinceSec)
	}
	loSec = math.Min(loSec, midSec)
	hiSec = math.Max(hiSec, midSec)

	return roundETABound(time.Duration(loSec * float64(time.Second))),
		roundETABound(time.Duration(hiSec * float64(time.Second))),
		true
}

// roundETABound rounds an ETA bound to coarse, human-honest granularity:
// <5m to 10s (minimum 10s), 5m..30m to 1m, 30m..2h to 5m, >=2h to 10m.
func roundETABound(d time.Duration) time.Duration {
	if d <= 0 {
		return 10 * time.Second
	}
	var step time.Duration
	switch {
	case d < 5*time.Minute:
		step = 10 * time.Second
	case d < 30*time.Minute:
		step = time.Minute
	case d < 2*time.Hour:
		step = 5 * time.Minute
	default:
		step = 10 * time.Minute
	}
	r := d.Round(step)
	if r < step {
		return step
	}
	return r
}

func fmtCoarseDuration(d time.Duration) string {
	d = roundETABound(d)
	if d >= time.Hour {
		h := int(d / time.Hour)
		m := int((d % time.Hour) / time.Minute)
		if m == 0 {
			return fmt.Sprintf("%dh", h)
		}
		return fmt.Sprintf("%dh%02dm", h, m)
	}
	if d >= 5*time.Minute {
		return fmt.Sprintf("%dm", int(d/time.Minute))
	}
	m := int(d / time.Minute)
	s := int((d % time.Minute) / time.Second)
	if m == 0 {
		return fmt.Sprintf("%ds", s)
	}
	if s == 0 {
		return fmt.Sprintf("%dm", m)
	}
	return fmt.Sprintf("%dm%02ds", m, s)
}

func fmtETARange(lo, hi time.Duration) string {
	lo = roundETABound(lo)
	hi = roundETABound(hi)
	if hi < lo {
		hi = lo
	}
	ls, hs := fmtCoarseDuration(lo), fmtCoarseDuration(hi)
	if ls == hs {
		return "~" + ls
	}
	return ls + "-" + hs
}

// ---------------------------------------------------------------- status derivation

func (c *cycle) statusProgressTracks(rs *RunStatus, now time.Time) []ProgressTrackStatus {
	paused := c.st.paused || rs.Binding == BindingHuman || rs.Breakpoint != nil || rs.BudgetStop != "" || len(rs.Held) > 0
	var out []ProgressTrackStatus
	seenAuto := map[string]bool{}

	// 1. Auto-bound Map and SpawnGraph states currently executing.
	for _, id := range c.st.order {
		in := c.st.insts[id]
		if in == nil || in.Settled || in.Phase == phaseDone || in.Terminal != "" {
			continue
		}
		n := in.node()
		if n == nil {
			continue
		}
		switch k := n.kind.(type) {
		case *mapKind:
			if k.progressTrack == "" {
				continue
			}
			pt := c.autoMapProgress(in, n, k, now, paused)
			seenAuto[pt.Name] = true
			out = append(out, pt)
		case *spawnGraphKind:
			if k.progressTrack == "" {
				continue
			}
			pt, ok := c.autoGraphProgress(in, n, k, now, paused)
			if !ok {
				continue
			}
			seenAuto[pt.Name] = true
			out = append(out, pt)
		}
	}

	// 2. Explicit workflow-managed manual tracks (SetProgress / AmendProgress).
	for _, name := range c.st.workTrackOrder {
		if seenAuto[name] {
			continue
		}
		wt := c.st.workTracks[name]
		if wt == nil {
			continue
		}
		pt := ProgressTrackStatus{
			Name:         wt.Name,
			Done:         wt.Done,
			Total:        wt.Total,
			Bounded:      wt.Bounded,
			AmendedDelta: wt.AmendedDelta,
			Paused:       paused,
		}
		observedDone := wt.Done - wt.BaselineDone
		rem := wt.Total - wt.Done
		if !paused && rem > 0 {
			if observedDone < progressETAMinSamples || len(wt.Samples) < progressETAMinSamples {
				pt.Learning = true
			} else {
				activeElapsed := c.st.activeDuration(wt.OpenedAt, wt.LastDoneAt)
				sinceLast := c.st.activeDuration(wt.LastDoneAt, now)
				if lo, hi, ok := estimateCounterProgressETA(wt.Samples, activeElapsed, sinceLast, observedDone, rem); ok {
					pt.ETAKnown, pt.ETALow, pt.ETAHigh = true, lo, hi
				} else {
					pt.Learning = true
				}
			}
		}
		out = append(out, pt)
	}
	return out
}

func (c *cycle) autoMapProgress(in *instance, n *node, k *mapKind, now time.Time, paused bool) ProgressTrackStatus {
	entry := in.Visits[n.name]
	var completed []time.Duration
	var active []time.Duration
	for _, cid := range c.st.order {
		ch := c.st.insts[cid]
		if ch == nil || ch.Parent != in.ID || ch.Spawner != n.name || ch.Entry != entry {
			continue
		}
		if ch.Settled {
			if ch.Cancelled {
				continue
			}
			completed = append(completed, max(time.Second, c.st.activeDuration(ch.spawnedAt, ch.settledAt)))
		} else {
			active = append(active, c.st.activeDuration(ch.spawnedAt, now))
		}
	}
	waiting := len(k.waiting(c, in, n))
	done := len(completed)
	total := done + len(active) + waiting
	bounded := !k.requery
	pt := ProgressTrackStatus{
		Name:    k.progressTrack,
		Done:    done,
		Total:   total,
		Bounded: bounded,
		Paused:  paused,
	}
	rem := total - done
	if !paused && rem > 0 {
		if done < progressETAMinSamples {
			pt.Learning = true
		} else if lo, hi, ok := estimateAutoProgressETA(completed, active, rem, k.parallel); ok {
			pt.ETAKnown, pt.ETALow, pt.ETAHigh = true, lo, hi
		}
	}
	return pt
}

func (c *cycle) autoGraphProgress(in *instance, n *node, k *spawnGraphKind, now time.Time, paused bool) (ProgressTrackStatus, bool) {
	entry := in.Visits[n.name]
	g := in.Graphs[n.name]
	if g == nil || g.Entry != entry || !g.Admitted {
		return ProgressTrackStatus{}, false
	}
	byKey := map[string]*instance{}
	for _, cid := range c.st.order {
		ch := c.st.insts[cid]
		if ch == nil || ch.Parent != in.ID || ch.Spawner != n.name || ch.Entry != entry {
			continue
		}
		byKey[ch.Key] = ch
	}
	var completed []time.Duration
	var active []time.Duration
	total := 0
	canStillExpand := false
	for _, nodeID := range g.Order {
		ns := g.Nodes[nodeID]
		if ns == nil || ns.Dropped {
			continue
		}
		total++
		ch := byKey[nodeID]
		switch {
		case ch != nil && ch.Settled:
			if ch.Cancelled {
				total--
				continue
			}
			completed = append(completed, max(time.Second, c.st.activeDuration(ch.spawnedAt, ch.settledAt)))
		case ch != nil:
			active = append(active, c.st.activeDuration(ch.spawnedAt, now))
			if k.onNodeSettled != nil && ns.ExpandRound < k.bounds.MaxExpandRounds {
				canStillExpand = true
			}
		default:
			if k.onNodeSettled != nil && ns.ExpandRound < k.bounds.MaxExpandRounds {
				canStillExpand = true
			}
		}
	}
	done := len(completed)
	bounded := !canStillExpand
	parCap := k.parallel
	if g.Parallel > 0 {
		parCap = g.Parallel
	}
	pt := ProgressTrackStatus{
		Name:         k.progressTrack,
		Done:         done,
		Total:        total,
		Bounded:      bounded,
		AmendedDelta: g.LastAdded,
		Paused:       paused,
	}
	rem := total - done
	if !paused && rem > 0 {
		if done < progressETAMinSamples {
			pt.Learning = true
		} else if lo, hi, ok := estimateAutoProgressETA(completed, active, rem, parCap); ok {
			pt.ETAKnown, pt.ETALow, pt.ETAHigh = true, lo, hi
		}
	}
	return pt, true
}
