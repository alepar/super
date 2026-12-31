package wf

import (
	"cmp"
	"fmt"
	"strings"
	"time"

	"github.com/alepar/super/harness"
)

func pidSuffix(pid int) string {
	if pid > 0 {
		return fmt.Sprintf(" (pid %d)", pid)
	}
	return ""
}

func formatInterruptCause(hs *HeadlessStartedData, unitName, actor, reason string) string {
	cause := fmt.Sprintf("the headless %s child of %s%s was interrupted by %s", hs.Harness, unitName, pidSuffix(hs.Pid), actor)
	if reason != "" {
		cause += ": " + reason
	}
	return cause
}

func formatUndrainedInterruptErr(name string, pid int, state HeadlessState, stopErr error) error {
	if stopErr != nil {
		return fmt.Errorf("interrupt: failed to request stop for %s%s (%w); child is still live (%v) with interrupt recovery pending — clear the stop error and re-run interrupt", name, pidSuffix(pid), stopErr, state)
	}
	return fmt.Errorf("interrupt: stop signaled for %s%s, and its process group is still draining (%v); wait for it to exit or re-run interrupt before recovering", name, pidSuffix(pid), state)
}

// Interrupt stops one claimed live headless child cleanly and opens its
// recovery offer without affecting sibling units or spending retry budget.
func (e *Engine) Interrupt(run RunID, unit string) (InterruptResult, error) {
	return e.InterruptWith(run, unit, InterruptOptions{}, Coordinator{})
}

// InterruptWith stops the named claimed unit's live headless child via its
// owned supervisor stop file, waits outside the run lock for its process group
// to finish draining, and opens a coordinator-interrupted recovery offer (or,
// when opts.ResumeText is set and the child session is resumable, atomically
// answers the offer with RecoveryResume).
func (e *Engine) InterruptWith(run RunID, name string, opts InterruptOptions, co Coordinator) (InterruptResult, error) {
	var (
		hsCopy   HeadlessStartedData
		proc     HeadlessProcess
		operator bool
		stopErr  error
	)
	caller := harness.Caller{Harness: co.Harness, Session: co.Session, Root: co.Root, FromEnv: co.Session != ""}
	if err := e.withRun(run, func(c *cycle) error {
		if err := c.checkSegment("interrupt", caller); err != nil {
			return err
		}
		if c.st.ended {
			return fmt.Errorf("%w: interrupt: run %s already ended", ErrRejected, run)
		}
		in, u, err := c.claimedUnit("interrupt", name)
		if err != nil {
			return err
		}
		if in.Settled {
			return fmt.Errorf("%w: interrupt: unit %s already settled", ErrRejected, name)
		}
		if u.Recovery != nil {
			return fmt.Errorf("%w: interrupt: unit %s already has an open recovery offer; answer it with recover", ErrRejected, name)
		}
		if u.PendingResume != nil {
			return fmt.Errorf("%w: interrupt: unit %s already has a resume queued", ErrRejected, name)
		}
		hs := headlessOf(u)
		if u.ChildHarness == "" || hs == nil {
			return fmt.Errorf("%w: interrupt: unit %s has no live headless child", ErrRejected, name)
		}
		hsCopy = *hs
		proc = c.headlessProc()
		operator = c.e.opts.operatorChild
		hsDrain := hsCopy
		hsDrain.SingleShot = true
		st := proc.State(hsDrain)
		if st == HeadlessExited && u.InterruptPending == "" {
			return fmt.Errorf("%w: interrupt: unit %s has no live headless child", ErrRejected, name)
		}
		actor := "coordinator"
		if operator {
			actor = "operator"
		}
		cause := formatInterruptCause(hs, u.Name, actor, opts.Reason)
		if u.InterruptPending == "" || (opts.Reason != "" && u.InterruptPending != cause) {
			if err := c.emit(in, JournalHeartbeat, 0, HeartbeatData{Name: u.Name, Status: "interrupted", By: actor, Note: cause}); err != nil {
				return err
			}
		}
		if st != HeadlessExited {
			stopErr = proc.Stop(hsCopy)
		}
		return nil
	}); err != nil {
		return InterruptResult{}, err
	}

	hsDrain := hsCopy
	hsDrain.SingleShot = true
	gone := proc.State(hsDrain) == HeadlessExited
	if !gone && spawnStopWait > 0 {
		step := headlessPoll / 4
		if step <= 0 {
			step = 50 * time.Millisecond
		}
		for deadline := time.Now().Add(spawnStopWait); !gone && time.Now().Before(deadline); {
			time.Sleep(step)
			gone = proc.State(hsDrain) == HeadlessExited
		}
	}
	if !gone {
		return InterruptResult{}, formatUndrainedInterruptErr(name, hsCopy.Pid, proc.State(hsDrain), stopErr)
	}

	var res InterruptResult
	err := e.withRun(run, func(c *cycle) error {
		if err := c.checkSegment("interrupt", caller); err != nil {
			return err
		}
		if c.st.ended {
			return fmt.Errorf("%w: interrupt: run %s ended while %s was draining", ErrRejected, run, name)
		}
		in, u, ok := c.st.unitByName(name)
		if !ok {
			if c.st.retired[name] {
				return fmt.Errorf("%w: interrupt: unit %s settled before interrupt completed", ErrRejected, name)
			}
			return fmt.Errorf("%w: interrupt: no unit %s", ErrRejected, name)
		}
		if !c.untilUnitAllows(in) {
			return fmt.Errorf("%w: outside immutable until-unit boundary", ErrRejected)
		}
		if in.Settled || !u.State.claimed() {
			return fmt.Errorf("%w: interrupt: unit %s settled before interrupt completed", ErrRejected, name)
		}
		if u.PendingResume != nil {
			return fmt.Errorf("%w: interrupt: unit %s already has a resume queued", ErrRejected, name)
		}
		curHS := headlessOf(u)
		if curHS == nil || curHS.Claim != hsCopy.Claim {
			return fmt.Errorf("%w: interrupt: unit %s changed launch while draining", ErrRejected, name)
		}
		curDrain := *curHS
		curDrain.SingleShot = true
		if st := c.headlessProc().State(curDrain); st != HeadlessExited {
			return formatUndrainedInterruptErr(name, curHS.Pid, st, stopErr)
		}
		if u.Recovery != nil && !u.Recovery.Interrupted {
			return fmt.Errorf("%w: interrupt: unit %s already has an open recovery offer; answer it with recover", ErrRejected, name)
		}

		if u.Recovery == nil {
			actor := "coordinator"
			if operator || c.e.opts.operatorChild {
				actor = "operator"
			}
			cause := cmp.Or(u.InterruptPending, formatInterruptCause(curHS, u.Name, actor, opts.Reason))
			if err := c.offerEndedWith(in, cause, true); err != nil {
				return err
			}
		}

		res = InterruptResult{
			Unit:    u.Name,
			Harness: curHS.Harness,
			Pid:     curHS.Pid,
		}
		if u.Recovery != nil {
			res.ResumeSession = u.Recovery.ResumeSession
		}
		ps := pidSuffix(curHS.Pid)
		if opts.ResumeText != "" {
			if u.Recovery == nil || u.Recovery.Resume == "" || u.Recovery.ResumeSession == "" {
				return fmt.Errorf("%w: interrupt: stopped %s on %s, and its session cannot be resumed in place; its recovery offer is open for restart (--note) or give-up", ErrRejected, u.Name, curHS.Harness)
			}
			sid := u.Recovery.ResumeSession
			if err := c.recoverEnded(in, RecoveryResume, RecoverOptions{ResumeText: opts.ResumeText}); err != nil {
				return err
			}
			res.ResumeSession = sid
			res.Resumed = true
			res.Summary = fmt.Sprintf("interrupted %s on %s%s and queued resume of session %s; run next (or drive) to spawn it", u.Name, curHS.Harness, ps, sid)
			return nil
		}
		if res.ResumeSession != "" {
			res.Summary = fmt.Sprintf("interrupted %s on %s%s; recovery offer open (session %s resumable): run next or recover", u.Name, curHS.Harness, ps, res.ResumeSession)
		} else {
			res.Summary = fmt.Sprintf("interrupted %s on %s%s; recovery offer open (restart or give-up): run next or recover", u.Name, curHS.Harness, ps)
		}
		return nil
	})
	if err != nil {
		return InterruptResult{}, err
	}
	return res, nil
}

type driveCheckPause struct {
	ins    Instruction
	reason string
}

// dueDriveChecks inspects run for any claimed unit that entered UnitQuiet on an
// active tool execution reaching its configured ToolQuietAfter bound, recording
// the asked stamp when due so status and rechecks stay coherent while giving
// RunDriver a pause report. Other quiet/stalled states keep existing drive behavior.
func (e *Engine) dueDriveChecks(run RunID, co Coordinator) ([]driveCheckPause, error) {
	var out []driveCheckPause
	caller := harness.Caller{Harness: co.Harness, Session: co.Session, Root: co.Root, FromEnv: co.Session != ""}
	err := e.withRun(run, func(c *cycle) error {
		if !co.Program {
			if err := c.checkSegment("drive", caller); err != nil {
				return err
			}
		}
		if c.e.opts.caller.Harness == "" && co.Harness != "" {
			c.commandHarness = co.Harness
			defer func() { c.commandHarness = "" }()
		}
		if c.st.ended || c.st.paused {
			return nil
		}
		now := c.now()
		for _, id := range c.st.order {
			in := c.st.insts[id]
			if in == nil || in.Settled || !c.untilUnitAllows(in) {
				continue
			}
			u := in.Unit
			if u == nil || u.State != UnitQuiet || u.Recovery != nil || u.PendingResume != nil {
				continue
			}
			lv := c.livenessOf(in)
			if !lv.suppressesStall() {
				continue
			}
			v, _, err := c.askStalled(in, now)
			if err != nil {
				return err
			}
			if v == nil {
				// Already asked inside the current recheck window: build the
				// current check view without incrementing Asks again so a
				// re-invoked `wf drive` still pauses rather than spinning.
				v = &StalledView{
					Name:         u.Name,
					Since:        u.liveAt(),
					Claim:        u.Bound,
					Unprogressed: u.Unprogressed,
					Asks:         u.Asks,
					ToolQuiet:    true,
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
				}
				v.Recheck, _ = c.stallRecheck(in)
			}
			var b strings.Builder
			renderStallCheck(&b, *v, true, c.verbLine)
			out = append(out, driveCheckPause{
				ins: Instruction{
					Run:       c.run,
					State:     c.st.qualified(in),
					Kind:      InstructionKind("quiet"),
					Attempt:   in.Attempt,
					Name:      u.Name,
					Child:     in.ID,
					Prompt:    strings.TrimRight(b.String(), "\n"),
					Workspace: c.workspace(),
				},
				reason: "its child has been quiet inside a tool call past the tool-quiet threshold",
			})
		}
		return nil
	})
	return out, err
}
