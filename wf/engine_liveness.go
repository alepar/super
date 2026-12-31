package wf

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"time"

	"github.com/alepar/super/harness"
)

// DefaultToolQuietAfter is how long an active tool call suppresses quiet checks
// with no stream or transcript writes before surfacing UnitQuiet.
const DefaultToolQuietAfter = 20 * time.Minute

type livenessSource uint8

const (
	livenessNone livenessSource = iota
	livenessHeadlessStream
	livenessTranscript
)

type unitLiveness struct {
	source            livenessSource
	path              string
	harness           string
	headless          bool
	customCmd         bool
	procState         HeadlessState
	unstatable        bool
	mtime             time.Time
	progressMtime     time.Time
	substantiveBytes  int64
	estimatedProgress bool
	activity          harness.TurnActivity
}

type activityEntry struct {
	mtime             time.Time
	logicalMtime      time.Time
	size              int64
	source            livenessSource
	harness           string
	detail            harness.ActivityDetail
	substantiveBytes  int64
	substantiveMtime  time.Time
	estimatedProgress bool
}

// suppressesStall reports whether the unit is demonstrably executing a tool
// call or waiting on a background task (and, for a headless child, its
// supervisor confirms the process is alive). Long tool calls are never flagged
// as stalls.
func (lv unitLiveness) suppressesStall() bool {
	if lv.activity != harness.ActivityTool {
		return false
	}
	return !lv.headless || lv.procState == HeadlessRunning
}

// observableModelTurn reports whether the unit is demonstrably in a model turn
// on an active stream or transcript.
func (lv unitLiveness) observableModelTurn() bool {
	if lv.source == livenessNone || lv.unstatable {
		return false
	}
	if lv.headless && lv.procState != HeadlessRunning {
		return false
	}
	return lv.activity == harness.ActivityModelTurn
}

// classStats is the estimates folded from this cycle's records, folded again
// only when a record was appended since.
func (c *cycle) classStats() *classStats {
	if c.stats == nil || c.statsAt != c.lastSeq {
		c.stats = foldStats(c.queryStatsEvents(), c.st, statsConfig{StallDefault: c.e.opts.StallDefault})
		c.statsAt = c.lastSeq
	}
	return c.stats
}

// lastSign is when the unit last showed life: its start or its last heartbeat.
func (u *unit) lastSign() time.Time {
	if u.BeatAt.After(u.StartedAt) {
		return u.BeatAt
	}
	return u.StartedAt
}

// liveAt is the unit's latest sign of life of any kind: its claim, a
// heartbeat, a prompt fetch, a later started, or a headless launch/resume.
func (u *unit) liveAt() time.Time {
	t := u.lastSign()
	for _, s := range []time.Time{u.FetchedAt, u.RestartedAt, u.HeadlessAt} {
		if s.After(t) {
			t = s
		}
	}
	return t
}

// livenessOf computes and caches the stream/transcript liveness and turn
// activity of in's unit for this cycle. It never appends journal records.
func (c *cycle) livenessOf(in *instance) unitLiveness {
	if in == nil || in.Unit == nil {
		return unitLiveness{}
	}
	u := in.Unit
	if c.liveness != nil {
		if lv, ok := c.liveness[u.Name]; ok {
			return lv
		}
	}
	var lv unitLiveness
	if !c.untilUnitAllows(in) || in.Settled || !u.State.claimed() || u.waveClaim() {
		return lv
	}
	if hs := headlessOf(u); hs != nil && hs.Out != "" && !c.headlessInert() {
		lv.source = livenessHeadlessStream
		lv.path = hs.Out
		lv.harness = normalizeHarness(hs.Harness)
		lv.headless = true
		lv.customCmd = c.headless().customCmd(hs.Harness) != nil
		lv.procState = c.e.headlessProcess().State(*hs)
	} else if u.Claim != nil && u.Claim.Transcript != "" {
		lv.source = livenessTranscript
		lv.path = u.Claim.Transcript
		lv.harness = normalizeHarness(u.Claim.Harness)
	}
	if lv.source != livenessNone {
		mtimeFn := c.e.opts.TranscriptMtime
		if mtimeFn == nil {
			mtimeFn = func(path string) (time.Time, error) {
				fi, err := os.Stat(path)
				if err != nil {
					return time.Time{}, err
				}
				return fi.ModTime(), nil
			}
		}
		mt, err := mtimeFn(lv.path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			// File not written yet: no mtime, activity unknown (unless a
			// synthetic TranscriptMtime test seam stands in for a watched
			// native transcript path that does not exist on real disk).
			if c.e.customMtime && lv.source == livenessTranscript {
				lv.activity = harness.ActivityModelTurn
			}
		case err != nil:
			lv.unstatable = true
		default:
			lv.mtime = mt
			c.readUnitActivity(u, &lv)
		}
	}
	if c.liveness == nil {
		c.liveness = map[string]unitLiveness{}
	}
	c.liveness[u.Name] = lv
	return lv
}

// readUnitActivity classifies lv's stream or transcript into TurnActivity and
// substantive progress timestamp, caching by (path, mtime, size) on Engine so
// unchanged files are read once and periodic heartbeat-only frames do not
// reset substantive quiet bounds.
func (c *cycle) readUnitActivity(u *unit, lv *unitLiveness) {
	if lv.path == "" || lv.unstatable || lv.customCmd {
		lv.activity = harness.ActivityUnknown
		lv.progressMtime = lv.mtime
		return
	}
	fi, statErr := os.Stat(lv.path)
	if statErr != nil {
		// In unit tests that inject TranscriptMtime over synthetic in-memory
		// paths (e.g. "/t/a.jsonl"), treat an existing synthetic mtime with no
		// backing file on disk as an active model turn.
		if c.e.customMtime {
			lv.activity = harness.ActivityModelTurn
		} else {
			lv.activity = harness.ActivityUnknown
		}
		lv.progressMtime = lv.mtime
		return
	}
	size := fi.Size()
	cacheMtime := fi.ModTime()

	c.e.mu.Lock()
	prev, ok := c.e.activityCache[lv.path]
	hadPrev := ok && prev.source == lv.source && prev.harness == lv.harness
	diskSame := hadPrev && prev.mtime.Equal(cacheMtime) && prev.size == size
	if diskSame && prev.logicalMtime.Equal(lv.mtime) {
		c.e.mu.Unlock()
		lv.activity = prev.detail.Activity
		lv.progressMtime = prev.substantiveMtime
		lv.substantiveBytes = prev.substantiveBytes
		lv.estimatedProgress = prev.estimatedProgress
		return
	}
	cachedDetail := prev.detail
	c.e.mu.Unlock()

	var detail harness.ActivityDetail
	if diskSame {
		detail = cachedDetail
	} else {
		switch lv.source {
		case livenessHeadlessStream:
			detail = harness.ReadHeadlessActivityDetail(lv.harness, lv.path)
		case livenessTranscript:
			detail = harness.ReadTranscriptActivityDetail(lv.harness, lv.path)
		}
	}

	var (
		substantiveBytes  = detail.SubstantiveBytes
		substantiveMtime  time.Time
		estimatedProgress bool
		journaledBytes    int64
		floor             time.Time
	)
	if u != nil {
		journaledBytes = u.SubstantiveBytes
		floor = u.liveAt()
		if u.State.needsCheck() && u.StalledAt.After(floor) {
			floor = u.StalledAt
		}
	}
	// A warm cache entry predating floor (for example when another process wrote
	// an explicit heartbeat active or prompt fetch since this Engine last sampled
	// the file) cannot prove that byte growth relative to prev occurred after floor.
	warmAfterFloor := hadPrev && (floor.IsZero() || !prev.logicalMtime.Before(floor))
	switch {
	case !detail.TrailingHeartbeat:
		substantiveMtime = lv.mtime
	case journaledBytes > 0 && detail.SubstantiveBytes <= journaledBytes:
		// No substantive growth beyond the boundary already persisted at floor.
		if warmAfterFloor && detail.SubstantiveBytes == prev.substantiveBytes {
			substantiveMtime = prev.substantiveMtime
			estimatedProgress = prev.estimatedProgress
		}
	case hadPrev && detail.SubstantiveBytes == prev.substantiveBytes:
		substantiveBytes = prev.substantiveBytes
		substantiveMtime = prev.substantiveMtime
		estimatedProgress = prev.estimatedProgress
	case journaledBytes > 0 && detail.SubstantiveBytes > journaledBytes:
		if detail.TrailingIdle > 0 {
			if est := lv.mtime.Add(-detail.TrailingIdle); est.After(floor) {
				substantiveMtime = est
			} else {
				substantiveMtime = lv.mtime
			}
		} else {
			substantiveMtime = lv.mtime
		}
	case warmAfterFloor && detail.SubstantiveBytes > prev.substantiveBytes:
		if detail.TrailingIdle > 0 {
			if est := lv.mtime.Add(-detail.TrailingIdle); est.After(prev.logicalMtime) && est.After(floor) {
				substantiveMtime = est
			} else {
				substantiveMtime = lv.mtime
			}
		} else {
			substantiveMtime = lv.mtime
		}
	case detail.TrailingIdle > 0:
		substantiveMtime = lv.mtime.Add(-detail.TrailingIdle)
		estimatedProgress = true
	default:
		estimatedProgress = true
	}

	c.e.mu.Lock()
	if c.e.activityCache == nil {
		c.e.activityCache = map[string]activityEntry{}
	}
	c.e.activityCache[lv.path] = activityEntry{
		mtime:             cacheMtime,
		logicalMtime:      lv.mtime,
		size:              size,
		source:            lv.source,
		harness:           lv.harness,
		detail:            detail,
		substantiveBytes:  substantiveBytes,
		substantiveMtime:  substantiveMtime,
		estimatedProgress: estimatedProgress,
	}
	c.e.mu.Unlock()

	lv.activity = detail.Activity
	lv.progressMtime = substantiveMtime
	lv.substantiveBytes = substantiveBytes
	lv.estimatedProgress = estimatedProgress
}

// sampleTranscripts stats the public stdout stream (for headless children) or
// transcript (for native children) of every started, running, quiet or stalled
// unit that has one, and journals a heartbeat (active, by "stream" or
// "transcript") for each written since the unit's last sign of life. That
// clears a stall/quiet state and renews a leased unit's lease.
//
// The heartbeat is debounced: a write is journaled only when it is at least a
// quarter of the unit's window past the last sign, the window being the stall
// threshold, lowered to the Map lease when that is shorter. A busy stream or
// transcript then costs at most four records per window instead of one per
// drive. A write inside the margin is not lost: when the unit's stall or lease
// deadline is due (or the unit is already stalled/quiet) the margin is zero,
// so the write is journaled first and postpones the deadline. The heartbeat
// carries the write's own mtime (never later than now), so a deferred write
// moves the deadlines only as far as the write itself.
func (c *cycle) sampleTranscripts() error {
	c.liveness = nil
	due := map[string]bool{}
	now := c.now()
	for _, d := range c.deadlines(now) {
		if (d.Kind == deadlineStall || d.Kind == deadlineLease || d.Kind == deadlineToolQuiet) && d.Unit != "" && !now.Before(d.Due) {
			due[d.Unit] = true
		}
	}
	for _, id := range append([]string(nil), c.st.order...) {
		in := c.st.insts[id]
		u := in.Unit
		if !c.untilUnitAllows(in) || u == nil || in.Settled || !u.State.claimed() || u.waveClaim() {
			continue
		}
		lv := c.livenessOf(in)
		if lv.source == livenessNone || lv.unstatable || lv.progressMtime.IsZero() {
			continue
		}
		if lv.estimatedProgress && u.State.needsCheck() && !lv.progressMtime.After(u.StalledAt) {
			continue
		}
		window := c.stallThreshold(in)
		if lease := c.mapLeaseOf(in); lease > 0 && lease < window {
			window = lease
		}
		if lv.suppressesStall() {
			if tq := c.toolQuietThreshold(); tq > 0 && tq < window {
				window = tq
			}
		}
		margin := window / 4
		if due[u.Name] || u.State.needsCheck() {
			margin = 0
		}
		last := u.liveAt()
		if !lv.progressMtime.After(last) || lv.progressMtime.Sub(last) < margin {
			continue
		}
		seen := lv.progressMtime
		if seen.After(now) {
			seen = now
		}
		by := "transcript"
		if lv.source == livenessHeadlessStream {
			by = "stream"
		}
		d := HeartbeatData{
			Name:             u.Name,
			Status:           "active",
			By:               by,
			Written:          seen,
			SubstantiveBytes: lv.substantiveBytes,
		}
		if lease := c.mapLeaseOf(in); lease > 0 {
			d.Expires = seen.Add(lease)
		}
		if err := c.emit(in, JournalHeartbeat, 0, d); err != nil {
			return err
		}
	}
	return nil
}

// stallThreshold is how long a unit of in's class may go without a write
// during a model turn before it is reported stalled: the state's StallAfter
// hint, else the class default (3x duration EWMA, floored at StallDefault).
func (c *cycle) stallThreshold(in *instance) time.Duration {
	if n := in.node(); n != nil {
		if k, ok := n.kind.(*agentKind); ok {
			if d := hintsOf(k.dispatch).StallAfter; d != 0 {
				return d
			}
		}
	}
	if d := c.classStats().StallThreshold(c.st.qualified(in)); d > 0 {
		return d
	}
	return c.e.opts.StallDefault
}

// toolQuietThreshold is how long an active tool execution may run with no new
// stream or transcript writes before surfacing UnitQuiet.
func (c *cycle) toolQuietThreshold() time.Duration {
	if c != nil && c.e != nil && c.e.opts.ToolQuietAfter > 0 {
		return c.e.opts.ToolQuietAfter
	}
	return DefaultToolQuietAfter
}

// toolQuietExpired transitions in's unit to UnitQuiet once an observed tool
// execution remains silent past toolQuietThreshold. Silence never kills the
// child or spends retry budget.
func (c *cycle) toolQuietExpired(in *instance, d deadline) error {
	if u := in.Unit; u != nil && u.Name == d.Unit && !u.FetchedAt.IsZero() && !u.waveClaim() && (u.State == UnitStarted || u.State == UnitRunning) {
		if c.livenessOf(in).suppressesStall() {
			return c.markQuiet(in, d)
		}
	}
	return nil
}

// watched reports whether the engine observes an active model turn on in's
// unit this cycle. Only a watched unit has a stall deadline and can be flagged
// UnitStalled.
func (c *cycle) watched(in *instance) bool {
	return c.livenessOf(in).observableModelTurn()
}

// leaseExpired handles the passed lease deadline d of in's unit. Silence is
// not evidence of death, so a fetched unit whose lease runs out is never lost
// on its own: if the engine positively observes a model turn, it is reported
// stalled; if a tool call is visibly executing on a live child, the lease is
// deferred; if activity phase is unknown (opencode, Generic, custom command,
// unresolved transcript, or stale supervisor heartbeat), it is reported quiet
// (asking the coordinator to check without calling it "stalled"). A unit never
// fetched (a Map lease on a started claim) and a wave claim are lost to their
// lease.
func (c *cycle) leaseExpired(in *instance, d deadline) error {
	if u := in.Unit; u != nil && u.Name == d.Unit && !u.FetchedAt.IsZero() && !u.waveClaim() && (u.State == UnitStarted || u.State == UnitRunning) {
		lv := c.livenessOf(in)
		if lv.suppressesStall() {
			return nil
		}
		if lv.observableModelTurn() {
			return c.stall(in, d)
		}
		return c.markQuiet(in, d)
	}
	return c.loseExpired(in, d, LostCauseLease)
}

// stallRecheck is when next puts in's check question to the coordinator
// (again): at once when it never asked, else one recheck interval after it
// last did. A coordinator that cannot tell answers neither way; a blocking
// next that already asked waits for this (or a sign of life) and asks again,
// so a child that died unseen is asked about on a bounded schedule. ok is
// false for a unit that is neither stalled nor quiet.
func (c *cycle) stallRecheck(in *instance) (time.Time, bool) {
	u := in.Unit
	every := c.recheckEvery(in)
	if u == nil || in.Settled || !u.State.needsCheck() || u.Recovery != nil || u.PendingResume != nil || every <= 0 {
		return time.Time{}, false
	}
	if u.AskedAt.IsZero() {
		return u.StalledAt, true
	}
	return u.AskedAt.Add(every), true
}

// askStalled is the stall/quiet check question of in's unit when it is due at
// now, nil otherwise. quiet is true when the unit is in UnitQuiet (unobservable
// activity phase) rather than a confirmed model-turn UnitStalled. Asking
// journals heartbeat asked, which starts the wait for the next recheck.
func (c *cycle) askStalled(in *instance, now time.Time) (*StalledView, bool, error) {
	due, ok := c.stallRecheck(in)
	if !ok || now.Before(due) {
		return nil, false, nil
	}
	u := in.Unit
	if err := c.emit(in, JournalHeartbeat, 0, HeartbeatData{Name: u.Name, Status: "asked", By: "next"}); err != nil {
		return nil, false, err
	}
	v := &StalledView{
		Name:         u.Name,
		Since:        u.liveAt(),
		Claim:        u.Bound,
		Unprogressed: u.Unprogressed,
		Asks:         u.Asks,
	}
	lv := c.livenessOf(in)
	if u.State == UnitQuiet && lv.suppressesStall() {
		v.ToolQuiet = true
	}
	if hs := headlessOf(u); hs != nil {
		v.Headless = hs.Harness
		v.Handle = hs.Handle
		v.LiveMessaging = c.headlessProc().CanMessage(*hs)
		if hs.Out != "" && !lv.customCmd {
			if hl := harness.HeadlessFor(normalizeHarness(hs.Harness)); hl != nil {
				v.LastTool = hl.ReadTail(hs.Out).LastTool
			}
		}
	} else if u.Claim != nil && u.Claim.Transcript != "" {
		if tr := harness.For(u.Claim.Harness).Transcripts(); tr != nil && tr.Telemetry() != nil {
			v.LastTool, _ = tr.Telemetry().Tail(u.Claim.Transcript)
		}
	}
	v.Recheck, _ = c.stallRecheck(in)
	return v, u.State == UnitQuiet, nil
}

// recheckEvery is the interval of stallRecheck: the unit's lease length,
// else its stall threshold (capped at toolQuietThreshold while in tool execution).
func (c *cycle) recheckEvery(in *instance) time.Duration {
	every := c.leaseLength(in)
	if every <= 0 {
		every = c.stallThreshold(in)
	}
	if c.livenessOf(in).suppressesStall() {
		if tq := c.toolQuietThreshold(); tq > 0 && (every <= 0 || tq < every) {
			return tq
		}
	}
	return every
}

// leaseLength is how long a fetched unit of in's class lives past its last
// sign of life before the coordinator is asked about it: the state's
// StallAfter hint, the workflow's per-step length, else FetchedLease.
func (c *cycle) leaseLength(in *instance) time.Duration {
	if n := in.node(); n != nil {
		if k, ok := n.kind.(*agentKind); ok {
			if d := hintsOf(k.dispatch).StallAfter; d > 0 {
				return d
			}
		}
	}
	return c.e.opts.FetchedLease
}

// toolPollInterval returns the next wakeup interval for NextWait when any
// live unit is currently suppressing stalls due to an active tool call, or 0
// when no unit is in tool execution.
func (c *cycle) toolPollInterval() time.Duration {
	if c == nil || c.st == nil || c.st.ended || c.st.paused {
		return 0
	}
	var best time.Duration
	for _, id := range c.st.order {
		in := c.st.insts[id]
		if in == nil || in.Settled || !c.untilUnitAllows(in) {
			continue
		}
		u := in.Unit
		if u == nil || !u.State.claimed() || u.Recovery != nil || u.PendingResume != nil || u.waveClaim() {
			continue
		}
		if !c.livenessOf(in).suppressesStall() {
			continue
		}
		window := c.stallThreshold(in)
		if lease := c.mapLeaseOf(in); lease > 0 && lease < window {
			window = lease
		}
		if tq := c.toolQuietThreshold(); tq > 0 && tq < window {
			window = tq
		}
		step := min(30*time.Second, max(50*time.Millisecond, window/4))
		if best == 0 || step < best {
			best = step
		}
	}
	return best
}

// renewDue reports whether a call from in's child (validate, which writes
// nothing) should renew its lease: it fetched its prompt, it is not settled
// or a wave claim, and it is stalled/quiet (the call answers the coordinator's
// question) or a quarter of its lease has passed since its last sign of life.
// The debounce keeps a busy child to about four records per lease.
func (c *cycle) renewDue(in *instance) bool {
	u := in.Unit
	if u == nil || in.Settled || !u.State.claimed() || u.FetchedAt.IsZero() || u.waveClaim() {
		return false
	}
	// A unit its coordinator vouched for without progress journals any child
	// call: the call is the progress that starts the count over.
	return u.State.needsCheck() || u.Unprogressed > 0 || c.now().Sub(u.liveAt()) >= c.effectiveLease(in)/4
}

// effectiveLease is the lease in's unit lives by: the Map's lease when the
// workflow declared one, else leaseLength.
func (c *cycle) effectiveLease(in *instance) time.Duration {
	if lease := c.mapLeaseOf(in); lease > 0 {
		return lease
	}
	return c.leaseLength(in)
}

// renewByCall renews the lease of unit name after its child called a verb
// that writes nothing (validate), when renewDue says so: the call is a sign
// of life the engine sees directly. It journals a heartbeat active by "child".
// Like any writing verb, its cycle may journal a pending migration first. A
// run held by another call skips the renewal: the child's next call renews it.
func (e *Engine) renewByCall(run RunID, name string) error {
	err := e.withRun(run, func(c *cycle) error {
		in, _, err := c.claimedUnit("renew", name)
		if err != nil || !c.renewDue(in) {
			return nil
		}
		d := HeartbeatData{
			Name:             name,
			Status:           "active",
			By:               "child",
			SubstantiveBytes: c.livenessOf(in).substantiveBytes,
		}
		if lease := c.mapLeaseOf(in); lease > 0 {
			d.Expires = c.now().Add(lease)
		}
		return c.emit(in, JournalHeartbeat, 0, d)
	})
	if errors.Is(err, ErrRunLocked) {
		return nil
	}
	return err
}

// stall journals that the unit a passed stall deadline d was listed for has
// gone quiet during an observed model turn. It is a report, never a loss: the
// coordinator answers with Heartbeat, or a stream/transcript write clears it.
func (c *cycle) stall(in *instance, d deadline) error {
	if in.Unit == nil || in.Unit.Name != d.Unit || (in.Unit.State != UnitRunning && in.Unit.State != UnitStarted) {
		return nil
	}
	lv := c.livenessOf(in)
	if !lv.observableModelTurn() {
		return nil
	}
	return c.emit(in, JournalHeartbeat, 0, HeartbeatData{
		Name:             d.Unit,
		Status:           "stalled",
		By:               "engine",
		SubstantiveBytes: lv.substantiveBytes,
	})
}

// markQuiet journals that an unobservable unit passed its lease without a sign
// of life. The coordinator is asked to check on it without labeling it stalled.
func (c *cycle) markQuiet(in *instance, d deadline) error {
	if in.Unit == nil || in.Unit.Name != d.Unit || (in.Unit.State != UnitRunning && in.Unit.State != UnitStarted) {
		return nil
	}
	lv := c.livenessOf(in)
	return c.emit(in, JournalHeartbeat, 0, HeartbeatData{
		Name:             d.Unit,
		Status:           "quiet",
		By:               "engine",
		SubstantiveBytes: lv.substantiveBytes,
	})
}

// Heartbeat implements Executor.
func (e *Engine) Heartbeat(run RunID, t HeartbeatTarget, alive bool) error {
	return e.HeartbeatAs(run, t, alive, Coordinator{})
}

// HeartbeatAs is Heartbeat from coordinator co: a died report on a child of a
// session co replaced (or that a later session replaced) loses it as an
// orphan, exempt from the lost cap. So does an operator's died report (wf
// dev heartbeat): the person attests that the child is gone and no
// coordinator is left to answer for it.
func (e *Engine) HeartbeatAs(run RunID, t HeartbeatTarget, alive bool, co Coordinator) error {
	return e.withRun(run, func(c *cycle) error {
		if err := c.checkSegment("heartbeat", harness.Caller{Harness: co.Harness, Session: co.Session, Root: co.Root, FromEnv: co.Session != ""}); err != nil {
			return err
		}
		if t.Name == "" {
			if t.Session == "" {
				return fmt.Errorf("%w: heartbeat: a unit name or a session is required", ErrRejected)
			}
			if alive {
				return fmt.Errorf("%w: heartbeat: alive is per unit, not per session", ErrRejected)
			}
			if b := c.st.untilUnit; b != nil {
				in := c.st.insts[b.Target.Instance]
				if err := c.checkUntilUnitMutation(in); err != nil {
					return err
				}
				if in.Unit == nil || in.Unit.Claim == nil || in.Unit.Claim.Session != t.Session {
					return fmt.Errorf("%w: session is outside immutable until-unit boundary", ErrRejected)
				}
			}
			if err := c.loseSession(t.Session, c.e.opts.operatorChild); err != nil {
				return err
			}
			return c.drive()
		}
		in, _, err := c.claimedUnit("heartbeat", t.Name)
		if err != nil {
			return err
		}
		if alive {
			d := HeartbeatData{
				Name:             t.Name,
				Status:           "active",
				By:               "coordinator",
				Note:             t.Note,
				SubstantiveBytes: c.livenessOf(in).substantiveBytes,
			}
			switch u := in.Unit; {
			case t.Note != "":
				// Observed work is evidence: the count starts over.
			case u == nil:
				d.Unprogressed = 1
			case u.Answered:
				d.Unprogressed = u.Unprogressed // one count per episode
			default:
				d.Unprogressed = u.Unprogressed + 1
			}
			if lease := c.mapLeaseOf(in); lease > 0 {
				d.Expires = c.now().Add(lease)
			}
			if err := c.emit(in, JournalHeartbeat, 0, d); err != nil {
				return err
			}
			return c.drive()
		}
		if c.st.ended {
			return nil
		}
		if u := in.Unit; u != nil && u.Claim != nil && (u.Claim.Agent == "" || u.Claim.Transcript == "") {
			c.searchNow = true
			if err := c.resolveChildren(); err != nil {
				return err
			}
		}
		if in.Settled {
			// A late voter: its child already settled for an early join. Nothing
			// reissues it (deadline.go); withdraw its dead claim so its usage
			// and any headless stream are harvested.
			reason := "reported died"
			if c.e.opts.operatorChild {
				reason = "an operator reported its child gone"
			}
			if err := c.withdrawSettledUnit(in, reason); err != nil {
				return err
			}
			return c.drive()
		}
		if err := c.emit(in, JournalHeartbeat, 0, HeartbeatData{Name: t.Name, Status: "died", By: "coordinator"}); err != nil {
			return err
		}
		if c.e.opts.operatorChild {
			// A person reports the child gone (dev heartbeat): its
			// coordinator is not there to answer, so the child was lost with
			// it, not by its own fault.
			if err := c.loseOrphan(in, "an operator reported its child gone"); err != nil {
				return err
			}
			return c.drive()
		}
		if u := in.Unit; u != nil && c.childCoordinatorReplaced(co, u) {
			// Its coordinator was replaced: the child was lost with it, not
			// by its own fault, so it never reaches the lost cap.
			if err := c.loseOrphan(in, fmt.Sprintf("reported died; its coordinator session %s was replaced", u.childOwner())); err != nil {
				return err
			}
			return c.drive()
		}
		if err := c.lose(in, LostCauseDied); err != nil {
			return err
		}
		return c.drive()
	})
}

// loseSession loses every claimed unit whose claim names session, the orphans
// of a coordinator that is gone. No such unit journals nothing. An operator's
// report (wf dev heartbeat) says so in each unit's degraded record.
func (c *cycle) loseSession(session string, operator bool) error {
	resolved := false
	for _, id := range append([]string(nil), c.st.order...) {
		if c.st.ended {
			return nil
		}
		in := c.st.insts[id]
		u := in.Unit
		if !c.untilUnitAllows(in) || u == nil || !u.State.claimed() || u.Claim == nil || u.Claim.Session != session {
			continue
		}
		if !resolved && (u.Claim.Agent == "" || u.Claim.Transcript == "") {
			resolved = true
			c.searchNow = true
			if err := c.resolveChildren(); err != nil {
				return err
			}
			u = in.Unit
			if u == nil || !u.State.claimed() || u.Claim == nil {
				continue
			}
		}
		if in.Settled {
			reason := fmt.Sprintf("coordinator session %s gone", session)
			if operator {
				reason = fmt.Sprintf("an operator reported the children of coordinator session %s gone", session)
			}
			if err := c.withdrawSettledUnit(in, reason); err != nil {
				return err
			}
			continue
		}
		var err error
		if operator {
			err = c.loseOrphan(in, fmt.Sprintf("an operator reported the children of coordinator session %s gone", session))
		} else {
			err = c.lose(in, LostCauseOrphan)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
