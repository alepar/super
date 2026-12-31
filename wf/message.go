package wf

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/alepar/super/form"
	"github.com/alepar/super/harness"
)

// MessageMode classifies how Engine.MessageWith delivers a live message to a
// supervised protocol-driven headless child.
type MessageMode string

const (
	// MessageSteer delivers a gentle message into or behind the active turn
	// without interrupting running tools.
	MessageSteer MessageMode = "steer"
	// MessageInterrupt cancels the child's in-flight turn/tool inside the live
	// process, drains any interrupted command processes where supported, and
	// starts a new turn with the message text once cancellation is confirmed.
	MessageInterrupt MessageMode = "interrupt"
)

// ErrMessageOutcomeUnknown reports that a live message request was dispatched
// (or could not be confirmed rejected before delivery), leaving it uncertain
// whether the follow-up is already in flight or running in the live child.
// Callers should inspect child output/status rather than replaying the message
// blindly via interrupt --resume-text.
var ErrMessageOutcomeUnknown = errors.New("live message delivery outcome unknown")

// DefaultMessageTimeout bounds how long Engine.MessageWith waits outside the
// run lock for the child's supervisor and protocol driver to acknowledge a
// live message (spanning the 10s interrupt/drain window plus the 30s live-turn
// RPC budget with mailbox margin).
const DefaultMessageTimeout = 45 * time.Second

// MessageOptions configures Engine.MessageWith.
type MessageOptions struct {
	Text      string
	Interrupt bool
	Timeout   time.Duration // <= 0 uses DefaultMessageTimeout
}

// MessageResult reports the confirmed delivery of one live message.
type MessageResult struct {
	Unit      string      `json:"unit"`
	Harness   string      `json:"harness"`
	Pid       int         `json:"pid,omitempty"`
	Mode      MessageMode `json:"mode"`
	Delivery  string      `json:"delivery"` // "steered" | "queued" | "interrupted_and_sent" | "started_turn"
	MessageID string      `json:"messageId"`
	Summary   string      `json:"summary"`
}

func formatMessageNote(mode MessageMode, delivery, text string) string {
	clean := escapeControl(strings.TrimSpace(text))
	const maxRunes = 120
	if utf8.RuneCountInString(clean) > maxRunes {
		var b strings.Builder
		n := 0
		for _, r := range clean {
			if n >= maxRunes {
				break
			}
			b.WriteRune(r)
			n++
		}
		b.WriteString("...")
		clean = b.String()
	}
	how := string(mode)
	if delivery != "" && delivery != how {
		how += "/" + delivery
	}
	return fmt.Sprintf("live message (%s): %s", how, clean)
}

func (c *cycle) headlessResumableForHint(u *unit, hs *HeadlessStartedData) bool {
	if hs == nil || c.headless().customCmd(hs.Harness) != nil {
		return false
	}
	hl := harness.HeadlessFor(normalizeHarness(hs.Harness))
	if hl == nil || hl.Resume() == nil {
		return false
	}
	if hs.Ephemeral && hl.Resume().Meta().EphemeralUnresumable {
		return false
	}
	if hs.Session != "" || (u != nil && u.Claim != nil && u.Claim.Session != "") {
		return true
	}
	if hs.Out != "" {
		return hl.ReadTail(hs.Out).Session != ""
	}
	return false
}

func (c *cycle) formatMessageInterruptFallback(u *unit, hs *HeadlessStartedData) string {
	if c.headlessResumableForHint(u, hs) {
		return fmt.Sprintf("stop into recovery and queue an in-place resume with:\n  %s",
			c.verbLine("interrupt", u.Name, "--resume-text", "<guidance>"))
	}
	return fmt.Sprintf("stop it cleanly into recovery with:\n  %s",
		c.verbLine("interrupt", u.Name))
}

// Message delivers a gentle live message to the named unit's protocol-driven
// headless child over stdio without stopping the process or opening recovery.
func (e *Engine) Message(run RunID, unit, text string) (MessageResult, error) {
	return e.MessageWith(run, unit, MessageOptions{Text: text}, Coordinator{})
}

// MessageWith delivers a live message (gentle steer/queue or in-process
// --interrupt) to the named claimed unit's protocol-driven supervised headless
// child outside the run lock and records an active heartbeat note on confirmed
// delivery. Confirmed pre-delivery rejections (including non-driven harnesses,
// unsupported terminal cleanup, or undrained interrupted commands) fail closed
// with ErrRejected and an actionable supervised interrupt fallback without
// killing the child. Timeouts, stale acknowledgements, or ambiguous
// post-dispatch RPC outcomes return ErrMessageOutcomeUnknown without
// suggesting supervised replay.
func (e *Engine) MessageWith(run RunID, name string, opts MessageOptions, co Coordinator) (MessageResult, error) {
	if strings.TrimSpace(opts.Text) == "" {
		return MessageResult{}, fmt.Errorf("%w: message: message text must not be empty", ErrRejected)
	}
	mode := MessageSteer
	if opts.Interrupt {
		mode = MessageInterrupt
	}
	var (
		hsCopy   HeadlessStartedData
		proc     HeadlessProcess
		operator bool
	)
	caller := harness.Caller{Harness: co.Harness, Session: co.Session, Root: co.Root, FromEnv: co.Session != ""}
	if err := e.withRun(run, func(c *cycle) error {
		if c.e.opts.caller.Harness == "" && co.Harness != "" {
			c.commandHarness = co.Harness
			defer func() { c.commandHarness = "" }()
		}
		if err := c.checkSegment("message", caller); err != nil {
			return err
		}
		if c.st.ended {
			return fmt.Errorf("%w: message: run %s already ended", ErrRejected, run)
		}
		in, u, err := c.claimedUnit("message", name)
		if err != nil {
			return err
		}
		if in.Settled {
			return fmt.Errorf("%w: message: unit %s already settled", ErrRejected, name)
		}
		if u.Recovery != nil {
			return fmt.Errorf("%w: message: unit %s already has an open recovery offer; answer it with recover", ErrRejected, name)
		}
		if u.PendingResume != nil {
			return fmt.Errorf("%w: message: unit %s already has a resume queued", ErrRejected, name)
		}
		if u.InterruptPending != "" {
			return fmt.Errorf("%w: message: unit %s is already stopping for an interrupt", ErrRejected, name)
		}
		hs := headlessOf(u)
		if u.ChildHarness == "" || hs == nil {
			return fmt.Errorf("%w: message: unit %s is a native child, not a supervised headless child", ErrRejected, name)
		}
		proc = c.headlessProc()
		operator = c.e.opts.operatorChild
		st := proc.State(*hs)
		if st == HeadlessExited || st == HeadlessDraining {
			return fmt.Errorf("%w: message: unit %s has no live headless child", ErrRejected, name)
		}
		if !proc.CanMessage(*hs) {
			return fmt.Errorf("%w: message: unit %s on %s does not run a live-message stdio driver; %s",
				ErrRejected, u.Name, hs.Harness, c.formatMessageInterruptFallback(u, hs))
		}
		hsCopy = *hs
		return nil
	}); err != nil {
		return MessageResult{}, err
	}

	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return MessageResult{}, fmt.Errorf("message: mint message id: %w", err)
	}
	msgID := form.NewControlMessageID(rnd)
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultMessageTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	liveInterruptFallback := func() string {
		var fb string
		_ = e.withRun(run, func(c *cycle) error {
			if c.e.opts.caller.Harness == "" && co.Harness != "" {
				c.commandHarness = co.Harness
				defer func() { c.commandHarness = "" }()
			}
			if c.st.ended {
				return nil
			}
			in, u, ok := c.st.unitByName(name)
			if !ok || u == nil || !c.untilUnitAllows(in) || in.Settled || !u.State.claimed() || u.Recovery != nil || u.PendingResume != nil || u.InterruptPending != "" {
				return nil
			}
			curHS := headlessOf(u)
			if curHS == nil || curHS.Claim != hsCopy.Claim {
				return nil
			}
			st := c.headlessProc().State(*curHS)
			if st == HeadlessExited || st == HeadlessDraining {
				return nil
			}
			fb = c.formatMessageInterruptFallback(u, curHS)
			return nil
		})
		return fb
	}

	ack, err := proc.SendMessage(ctx, hsCopy, harness.DriveMessage{
		ID:        msgID,
		Text:      opts.Text,
		Interrupt: opts.Interrupt,
		SentAt:    time.Now().UTC(),
	})
	if err != nil {
		return MessageResult{}, fmt.Errorf("%w: message: %s%s: %w (delivery outcome is unknown; the request may still be in flight or already running — inspect tail/status before retrying or interrupting)",
			ErrMessageOutcomeUnknown, name, pidSuffix(hsCopy.Pid), err)
	}
	if ack.ID != "" && ack.ID != msgID {
		return MessageResult{}, fmt.Errorf("%w: message: %s%s: received stale acknowledgement %q for request %q (delivery outcome is unknown; inspect tail/status before retrying or interrupting)",
			ErrMessageOutcomeUnknown, name, pidSuffix(hsCopy.Pid), ack.ID, msgID)
	}
	if !ack.OK {
		if ack.Code == "ended" {
			if !ack.Undelivered {
				return MessageResult{}, fmt.Errorf("%w: message: %s%s: %s (worker ended without confirming whether the message was delivered; inspect tail/status before replaying)",
					ErrMessageOutcomeUnknown, name, pidSuffix(hsCopy.Pid), cmp.Or(ack.Error, "child exited"))
			}
			return MessageResult{}, fmt.Errorf("%w: message: unit %s%s ended before the message could be delivered (%s)",
				ErrRejected, name, pidSuffix(hsCopy.Pid), cmp.Or(ack.Error, "child exited"))
		}
		if !isConfirmedUndeliveredAck(ack) {
			return MessageResult{}, fmt.Errorf("%w: message: %s%s: %s (delivery outcome is unknown; the follow-up may already be in flight or running — inspect tail/status before retrying or interrupting)",
				ErrMessageOutcomeUnknown, name, pidSuffix(hsCopy.Pid), cmp.Or(ack.Error, ack.Code, "unconfirmed delivery"))
		}
		if ack.Code == "pending_turn" {
			return MessageResult{}, fmt.Errorf("%w: message: message to %s%s was not sent because a previous turn/start is still pending (%s); inspect tail/status for that earlier turn before retrying",
				ErrRejected, name, pidSuffix(hsCopy.Pid), cmp.Or(ack.Error, "prior turn pending"))
		}
		fbSuffix := ""
		if fb := liveInterruptFallback(); fb != "" {
			fbSuffix = "; " + fb
		}
		switch ack.Code {
		case "unsupported":
			return MessageResult{}, fmt.Errorf("%w: message: unit %s%s does not support live messaging (%s)%s",
				ErrRejected, name, pidSuffix(hsCopy.Pid), cmp.Or(ack.Error, "unsupported"), fbSuffix)
		default:
			return MessageResult{}, fmt.Errorf("%w: message: failed to deliver message to %s%s: %s%s",
				ErrRejected, name, pidSuffix(hsCopy.Pid), cmp.Or(ack.Error, ack.Code, "driver rejected message"), fbSuffix)
		}
	}

	resolvedID := cmp.Or(ack.ID, msgID)
	delivery := cmp.Or(ack.Delivery, string(mode))
	res := MessageResult{
		Unit:      name,
		Harness:   hsCopy.Harness,
		Pid:       hsCopy.Pid,
		Mode:      mode,
		Delivery:  delivery,
		MessageID: resolvedID,
		Summary:   fmt.Sprintf("messaged %s on %s%s (%s, %s, id %s)", name, hsCopy.Harness, pidSuffix(hsCopy.Pid), mode, delivery, resolvedID),
	}

	if err := e.withRun(run, func(c *cycle) error {
		if c.e.opts.caller.Harness == "" && co.Harness != "" {
			c.commandHarness = co.Harness
			defer func() { c.commandHarness = "" }()
		}
		if err := c.checkSegment("message", caller); err != nil {
			return err
		}
		if c.st.ended {
			return nil
		}
		in, u, ok := c.st.unitByName(name)
		if !ok || u == nil || !c.untilUnitAllows(in) || in.Settled || !u.State.claimed() {
			return nil
		}
		curHS := headlessOf(u)
		if curHS == nil || curHS.Claim != hsCopy.Claim {
			return nil
		}
		actor := "coordinator"
		if operator || c.e.opts.operatorChild {
			actor = "operator"
		}
		d := HeartbeatData{
			Name:             u.Name,
			Status:           "active",
			By:               actor,
			Note:             formatMessageNote(mode, delivery, opts.Text),
			SubstantiveBytes: c.livenessOf(in).substantiveBytes,
		}
		if lease := c.mapLeaseOf(in); lease > 0 {
			d.Expires = c.now().Add(lease)
		}
		return c.emit(in, JournalHeartbeat, 0, d)
	}); err != nil {
		return MessageResult{}, err
	}

	return res, nil
}

func isConfirmedUndeliveredAck(ack harness.DriveMessageAck) bool {
	if ack.OK || ack.Code == "unknown" {
		return false
	}
	if ack.Undelivered {
		return true
	}
	switch ack.Code {
	case "unsupported", "undrained", "pending_turn", "invalid_request":
		return true
	default:
		return false
	}
}
