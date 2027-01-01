package harness

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/alepar/super/form"
)

// ParentVar is the environment entry the engine's spawn verb gives a headless
// child: "<coordinator harness>:<coordinator session>".
const ParentVar = "SUPER_WF_PARENT"

// ClaimVar names the claim token a headless child was started for.
const ClaimVar = "SUPER_WF_CLAIM"

// HandleVar names the opaque non-secret process handle ("wf-<16hex>") the
// engine's spawn verb mints for each headless child launch.
const HandleVar = "SUPER_WF_HANDLE"

// SettleFileVar names the settled marker file path watched by early-settle
// hooks (e.g. Claude PostToolUse) once wf done or terminal wf failed commits.
const SettleFileVar = "SUPER_WF_SETTLE_FILE"

func parentSession(v string) string {
	_, s, ok := strings.Cut(v, ":")
	if !ok {
		return ""
	}
	return s
}

func headlessChild(c Caller, own string, env Env) (Caller, bool) {
	parent := parentSession(env(ParentVar))
	if own == "" || parent == "" || parent == own {
		return c, false
	}
	c.Session, c.Agent, c.Is = parent, own, IsChild
	return c, true
}

// SupportLevel classifies how a headless CLI supports one launch or observation capability.
type SupportLevel uint8

const (
	// SupportUndeclared is the invalid zero value; rejected by validateHeadless.
	SupportUndeclared SupportLevel = iota
	// SupportNative means the CLI natively supports the capability in full.
	SupportNative
	// SupportPartial means the CLI supports a constrained subset (Reason required).
	SupportPartial
	// SupportUnsupported means the CLI has no support for the capability (Reason required).
	SupportUnsupported
)

// Capability pairs a SupportLevel with a human-readable explanation (required when non-native).
type Capability struct {
	Level  SupportLevel
	Reason string
}

// Native declares full native CLI support (with optional detail text).
func Native(detail ...string) Capability {
	var r string
	if len(detail) > 0 {
		r = detail[0]
	}
	return Capability{Level: SupportNative, Reason: r}
}

// Partial declares constrained native CLI support; reason must be non-empty.
func Partial(reason string) Capability {
	return Capability{Level: SupportPartial, Reason: reason}
}

// Unsupported declares that the CLI does not support this capability; reason must be non-empty.
func Unsupported(reason string) Capability {
	return Capability{Level: SupportUnsupported, Reason: reason}
}

// Supported reports whether Level is SupportNative or SupportPartial.
func (c Capability) Supported() bool {
	return c.Level == SupportNative || c.Level == SupportPartial
}

// HeadlessCapabilities is the explicit, exhaustive support matrix for
// non-derivable launch and observation capabilities of a headless CLI.
// Mechanical capabilities (login-home env, subscription proof, session fork,
// cross-model fork, ephemeral leaf forks, session resume) are derived directly
// from HeadlessSpec.Env, LoginCheck, Fork(), and Resume().
// Every field MUST be non-zero (SupportUndeclared fails Register and completeness tests).
type HeadlessCapabilities struct {
	// MCP & tool/skill policy enforcement
	NoMCP           Capability
	MCPConfig       Capability
	AllowedTools    Capability
	DisallowedTools Capability
	BuiltinTools    Capability
	RequiredMCP     Capability
	NoSkills        Capability
	SkillIsolation  Capability

	// Confinement & profiles
	Sandbox         Capability
	Profile         Capability
	CapabilityHints Capability

	// Init health & tool inventory observation
	InitMCPStatus Capability
	InitToolList  Capability

	// Lifecycle & live messaging
	EarlySettle Capability
	LiveMessage Capability
}

// StreamAccounting describes whether a harness's forked/resumed event stream
// reports cumulative lineage counters or cumulative cost across parent sessions,
// and how its provider caches prompt prefixes across turns.
type StreamAccounting struct {
	CumulativeTokens   bool
	CumulativeCost     bool
	ImplicitCacheWrite bool  // provider caches full prompt without reporting cache_write tokens (Codex, Agy)
	CacheBlockTokens   int64 // cache block alignment granularity in tokens (default 1024 when <= 0)
	MinCacheableTokens int64 // minimum prompt size eligible for caching (default 1024 when <= 0)
}

// HeadlessSpec groups a headless CLI's static metadata and capabilities.
type HeadlessSpec struct {
	Env                 HeadlessEnvSpec
	Capabilities        HeadlessCapabilities
	Accounting          StreamAccounting
	EffortLadder        []string
	PromptDelivery      PromptDeliverySpec
	ValidateModelEffort func(model, effort string) error
	EffectiveEffort     func(model, effort string) string
	ReadActivityDetail  func(stdout string) ActivityDetail
}

// LaunchMode selects the session lifecycle mode of one headless child launch.
type LaunchMode string

const (
	// LaunchFresh starts a brand-new headless session.
	LaunchFresh LaunchMode = ""
	// LaunchFork forks ParentSession into a new child session.
	LaunchFork LaunchMode = "fork"
	// LaunchBridgeSeed runs a 1-turn restricted bridge seed (forking
	// ParentSession when non-empty).
	LaunchBridgeSeed LaunchMode = "bridge"
	// LaunchResume resumes ParentSession in place.
	LaunchResume LaunchMode = "resume"
)

// StreamReadContext controls how Headless.ReadStream reads and optionally
// enriches usage telemetry from a headless child's output stream.
type StreamReadContext struct {
	Env               Env
	SessionID         string
	Ephemeral         bool
	AllowDiskEnrich   bool
	ForkParentContext int64 // parent session's LastTurnContextTokens when forked (0 when unforked/unknown)
}

// HeadlessEnvSpec describes a headless CLI's default binary and environment ownership.
type HeadlessEnvSpec struct {
	DefaultBin          string
	MinVersion          string
	IdentityVars        []string
	BillingVars         []string
	LoginHomeVar        string
	TmpDirSocketReserve int
}

// HeadlessLoginSpec describes a headless CLI's public login and subscription proof checks.
type HeadlessLoginSpec struct {
	Argv           []string
	LoggedIn       func(out []byte, exit int) bool
	SubscriptionOK func(out []byte, exit int) bool // nil iff Capabilities().SubscriptionProof is Unsupported
}

// PromptDeliverySpec describes headless prompt/submission transport constraints.
type PromptDeliverySpec struct {
	NoReadOnlyHeredoc bool
}

// UnsupportedOption describes one requested launch option that a headless CLI
// could not enforce (or could only partially enforce), surfaced by wf as
// DegradedHarnessCapability.
type UnsupportedOption struct {
	Feature string
	Reason  string
}

// LaunchDriver carries adapter-owned, non-secret driver configuration attached
// to a LaunchPlan when the headless child requires a bidirectional protocol
// session driven by the supervisor. Credentials MUST NEVER appear in Config;
// pass secrets via LaunchPlan.Env.
type LaunchDriver struct {
	Harness     string          `json:"harness"`
	Kind        string          `json:"kind"`
	Config      json.RawMessage `json:"config,omitempty"`
	LiveMessage bool            `json:"liveMessage,omitempty"`
}

// DriveMessage is one live coordinator or operator message delivered to a
// protocol-driven supervised headless child over stdio.
type DriveMessage struct {
	ID        string    `json:"id"`
	Text      string    `json:"text"`
	Interrupt bool      `json:"interrupt,omitempty"`
	SentAt    time.Time `json:"sentAt,omitzero"`
}

// DriveMessageAck is the driver's or supervisor's acknowledgement of one
// DriveMessage.
type DriveMessageAck struct {
	ID       string `json:"id"`
	OK       bool   `json:"ok"`
	Delivery string `json:"delivery,omitempty"` // "steered" | "queued" | "interrupted_and_sent" | "started_turn"
	Code     string `json:"code,omitempty"`     // "ended" | "unsupported" | "undrained" | "pending_turn" | "invalid_request" | "unknown" | "rpc_error" | "timeout"
	Error    string `json:"error,omitempty"`
	// Undelivered is true only when the supervisor or protocol driver confirms
	// that the message text was never submitted to a turn in the child session
	// (for example unsupported live messaging, an undrained interrupted command,
	// or a pre-send cancellation/cleanup failure before writing the follow-up).
	// When OK is false and Undelivered is false (including post-write Code=="ended"),
	// delivery is unknown or ambiguous because the follow-up may already be in flight.
	Undelivered bool `json:"undelivered,omitempty"`
}

// DriveMessageDelivery pairs an inbound DriveMessage with a reply channel back
// to the supervisor.
type DriveMessageDelivery struct {
	Message DriveMessage
	Reply   chan<- DriveMessageAck
}

// Respond delivers ack on d.Reply without blocking if the caller has moved on.
func (d DriveMessageDelivery) Respond(ack DriveMessageAck) {
	if d.Reply == nil {
		return
	}
	if ack.ID == "" {
		ack.ID = d.Message.ID
	}
	select {
	case d.Reply <- ack:
	default:
	}
}

func drainUnreadLiveMessages(ch <-chan DriveMessageDelivery) {
	if ch == nil {
		return
	}
	for {
		select {
		case del, ok := <-ch:
			if !ok {
				return
			}
			del.Respond(DriveMessageAck{
				ID:          del.Message.ID,
				OK:          false,
				Code:        "ended",
				Undelivered: true,
				Error:       "driver exited",
			})
		default:
			return
		}
	}
}

// LaunchPlan is the command vector, extra environment bindings, optional
// protocol driver, and capability diagnostics built by Headless.BuildLaunch.
type LaunchPlan struct {
	Argv        []string
	Env         []string
	Driver      *LaunchDriver
	NoInitEvent bool // true when a fallback transport will not emit a byte-0 init event
	Unsupported []UnsupportedOption
}

// SupervisedProc is one live non-zombie OS process entry observed by the
// headless supervisor.
type SupervisedProc struct {
	Pid   int
	Ppid  int
	Pgrp  int
	Start uint64
}

// HeadlessDriveIO is the I/O bundle passed by the supervisor to
// Headless.DriveLaunch when LaunchPlan.Driver is non-nil.
type HeadlessDriveIO struct {
	Kind           string
	Config         json.RawMessage
	Brief          io.Reader                                  // prompt/brief file (.brief)
	ChildStdin     io.WriteCloser                             // pipe to child's stdin
	ChildStdout    io.Reader                                  // pipe from child's stdout
	StreamOut      io.Writer                                  // normalized JSONL output (.stdout)
	Log            io.Writer                                  // diagnostic log (.stderr)
	SettledPath    string                                     // early-settle marker path (<status>.settled), empty when disabled
	Messages       <-chan DriveMessageDelivery                // optional live coordinator messages (nil when disabled)
	ChildPid       int                                        // supervised worker OS pid (0 when unsupervised)
	ObserveProcs   func() ([]SupervisedProc, bool)            // optional live non-zombie OS process table snapshot
	ObserveProcExe func(pid int, start uint64) (string, bool) // optional generation-checked executable path lookup
	// OnInit, when non-nil, is called synchronously by the driver after
	// emitting the byte-0 init event to StreamOut and before starting the
	// model turn, passing the observed HeadlessInit reading directly.
	// Returning a non-nil error aborts before turn/start.
	OnInit func(HeadlessInit) error
}

// LaunchContext gives Headless.BuildLaunch access to the resolved executable,
// child environment, working directory, and read-only CLI probe runner.
// When RunCheck is nil, adapters build argv offline without spawning subprocesses.
type LaunchContext struct {
	Bin      string
	Env      []string
	Dir      string
	NoDriver bool // true when a custom HeadlessProcess cannot run LaunchPlan.Driver
	RunCheck func(argv, env []string, dir string) ([]byte, int)
}

// HeadlessSandbox selects the sandbox policy a headless CLI runs under where supported.
type HeadlessSandbox string

const (
	SandboxDefault          HeadlessSandbox = ""
	SandboxOff              HeadlessSandbox = "off"
	SandboxReadOnly         HeadlessSandbox = "read-only"
	SandboxWorkspaceWrite   HeadlessSandbox = "workspace-write"
	SandboxDangerFullAccess HeadlessSandbox = "danger-full-access"
	SandboxInherit          HeadlessSandbox = "inherit"
)

// ParseHeadlessSandbox parses a sandbox mode value.
func ParseHeadlessSandbox(s string) (HeadlessSandbox, error) {
	switch HeadlessSandbox(s) {
	case SandboxOff, SandboxReadOnly, SandboxWorkspaceWrite, SandboxDangerFullAccess, SandboxInherit:
		return HeadlessSandbox(s), nil
	default:
		return "", fmt.Errorf("unknown headless sandbox %q (want: off, read-only, workspace-write, danger-full-access, inherit)", s)
	}
}

// ParseHeadlessSeedSandbox parses a bridge-seed sandbox mode value. Only
// read-only and inherit are accepted so 1-turn bridge seeds can never be
// configured to run writable or unconfined.
func ParseHeadlessSeedSandbox(s string) (HeadlessSandbox, error) {
	switch HeadlessSandbox(s) {
	case SandboxReadOnly, SandboxInherit:
		return HeadlessSandbox(s), nil
	default:
		return "", fmt.Errorf("unknown headless seed sandbox %q (want: read-only, inherit)", s)
	}
}

func pathWithin(child, root string) bool {
	if child == "" || root == "" {
		return false
	}
	cRoot := filepath.Clean(root)
	cChild := filepath.Clean(child)
	if filepath.IsAbs(cRoot) != filepath.IsAbs(cChild) {
		return false
	}
	rel, err := filepath.Rel(cRoot, cChild)
	return err == nil && (rel == "." || filepath.IsLocal(rel))
}

func extraTmpDir(tmpDir string, coveredRoots ...string) string {
	trimmed := strings.TrimSpace(tmpDir)
	if trimmed == "" {
		return ""
	}
	for _, root := range coveredRoots {
		if pathWithin(trimmed, strings.TrimSpace(root)) {
			return ""
		}
	}
	return trimmed
}

// HeadlessSpawn is what a headless launch needs beyond the brief on stdin.
type HeadlessSpawn struct {
	Bin               string
	Model             string
	Effort            string
	Session           string
	Workspace         string
	StateDir          string
	TmpDir            string
	WF                string
	Writable          bool
	Network           bool
	Shell             bool
	Browser           bool
	Mode              LaunchMode
	ParentSession     string
	Ephemeral         bool
	Tools             ToolPolicy
	Sandbox           HeadlessSandbox
	Profile           string
	SettledPath       string
	LaunchDir         string
	TraceDir          string
	MCPToolTimeout    time.Duration
	MCPStartupTimeout time.Duration
	MCPTokenEnvVar    string
}

// Validate checks LaunchMode invariants on req.
func (req HeadlessSpawn) Validate() error {
	switch req.Mode {
	case LaunchFresh:
		if req.ParentSession != "" {
			return fmt.Errorf("fresh launch must not set ParentSession %q", req.ParentSession)
		}
	case LaunchFork:
		if req.ParentSession == "" {
			return errors.New("fork launch requires ParentSession")
		}
	case LaunchBridgeSeed:
		if req.SettledPath != "" {
			return errors.New("bridge seed launch must not set SettledPath")
		}
	case LaunchResume:
		if req.ParentSession == "" {
			return errors.New("resume launch requires ParentSession")
		}
		if req.Ephemeral {
			return errors.New("resume launch must not set Ephemeral")
		}
	default:
		return fmt.Errorf("unknown LaunchMode %q", req.Mode)
	}
	return nil
}

// UnsupportedFor returns UnsupportedOption diagnostics for every non-zero
// option requested on req whose capability on hl is SupportUnsupported.
// Adapters call this once at the top of BuildLaunch and append only
// partial-support diagnostics.
func UnsupportedFor(hl Headless, req HeadlessSpawn) []UnsupportedOption {
	caps := hl.Spec().Capabilities
	var unsup []UnsupportedOption
	if req.Tools.MCP.DisablesLoginHome() && !caps.NoMCP.Supported() {
		unsup = append(unsup, UnsupportedOption{Feature: "no-mcp", Reason: caps.NoMCP.Reason})
	}
	if req.Tools.MCP.ConfigPath() != "" && !caps.MCPConfig.Supported() {
		unsup = append(unsup, UnsupportedOption{Feature: "mcp-config", Reason: caps.MCPConfig.Reason})
	}
	if len(req.Tools.AllowedTools) > 0 && !caps.AllowedTools.Supported() {
		unsup = append(unsup, UnsupportedOption{Feature: "allowed-tools", Reason: caps.AllowedTools.Reason})
	}
	if len(req.Tools.DisallowedTools) > 0 && !caps.DisallowedTools.Supported() {
		unsup = append(unsup, UnsupportedOption{Feature: "disallowed-tools", Reason: caps.DisallowedTools.Reason})
	}
	if len(req.Tools.MinMCPTools) > 0 && !caps.RequiredMCP.Supported() && !caps.InitToolList.Supported() {
		var reqServers []string
		for srv, n := range req.Tools.MinMCPTools {
			if n > 0 {
				reqServers = append(reqServers, srv)
			}
		}
		slices.Sort(reqServers)
		for _, srv := range reqServers {
			unsup = append(unsup, UnsupportedOption{
				Feature: "min-mcp-tools",
				Reason:  fmt.Sprintf("%s (server %q requires >= %d tools)", caps.RequiredMCP.Reason, srv, req.Tools.MinMCPTools[srv]),
			})
		}
	}
	if builtin := canonicalSortedNonEmpty(req.Tools.BuiltinTools); len(builtin) > 0 && !(len(builtin) == 1 && builtin[0] == form.BuiltinToolsDefault) && !caps.BuiltinTools.Supported() {
		unsup = append(unsup, UnsupportedOption{Feature: "builtin-tools", Reason: caps.BuiltinTools.Reason})
	}
	if req.Tools.Skills.Mode == SkillsNone && !caps.NoSkills.Supported() {
		unsup = append(unsup, UnsupportedOption{Feature: "no-skills", Reason: caps.NoSkills.Reason})
	}
	if len(req.Tools.Skills.DisabledPaths()) > 0 && !caps.SkillIsolation.Supported() {
		unsup = append(unsup, UnsupportedOption{Feature: "skill-isolation", Reason: caps.SkillIsolation.Reason})
	}
	if req.Sandbox != SandboxDefault && !caps.Sandbox.Supported() {
		unsup = append(unsup, UnsupportedOption{Feature: "sandbox", Reason: caps.Sandbox.Reason})
	}
	if req.Profile != "" && !caps.Profile.Supported() {
		unsup = append(unsup, UnsupportedOption{Feature: "profile", Reason: caps.Profile.Reason})
	}
	if (req.Network || req.Shell || req.Browser) && !caps.CapabilityHints.Supported() {
		unsup = append(unsup, UnsupportedOption{Feature: "capability-hints", Reason: caps.CapabilityHints.Reason})
	}
	if req.Ephemeral {
		fk := hl.Fork()
		if fk == nil || !fk.Meta().EphemeralLeafForks {
			reason := "harness does not support ephemeral leaf forks"
			if fk != nil {
				reason = "harness forks preserve prompt cache without an ephemeral mode flag"
			}
			unsup = append(unsup, UnsupportedOption{Feature: "ephemeral", Reason: reason})
		}
	}
	return unsup
}

// ForkMeta describes static properties of a headless CLI's session fork capability.
type ForkMeta struct {
	ProbeArgs           []string
	CrossModel          bool
	WritableFork        bool
	EphemeralLeafForks  bool
	SharedCacheKeyForks bool // ephemeral leaf forks share the parent's sticky cache key (Codex)
}

// Forker implements headless session forking and optional cross-model bridge driving.
type Forker interface {
	Meta() ForkMeta
	SessionExists(env Env, workspace, sessionID string) bool
	Bridge() BridgeDriver // nil iff !Meta().CrossModel
}

// BridgeDriver supplies the 1-turn bridge stdin and stream verifier for cross-model forks.
type BridgeDriver interface {
	Prompt() string
	VerifyStream(stdout string) bool
}

// ResumeMeta describes static properties of a headless CLI's in-place session resume.
type ResumeMeta struct {
	ProbeArgs            []string
	EphemeralUnresumable bool
}

// Resumer implements headless in-place session resume metadata.
type Resumer interface {
	Meta() ResumeMeta
}

// Headless is the complete, unified contract for an adapter whose CLI can run a
// workflow unit as a supervised headless child process.
type Headless interface {
	Spec() HeadlessSpec
	CheckVersion(out []byte, exit int) error
	LoginCheck(bin string) HeadlessLoginSpec
	ValidateModel(model string) error
	ValidateToolRule(rule string) error

	SessionID(claim string) string
	ToolPrefixKey(p ToolPolicy) string
	BuildLaunch(ctx LaunchContext, req HeadlessSpawn) (LaunchPlan, error)
	DriveLaunch(ctx context.Context, io HeadlessDriveIO) error

	ReadStream(ctx StreamReadContext, stdout string) HeadlessReading
	ReadTail(stdout string) HeadlessReading
	ReadInit(stdout string) HeadlessInit
	ReadActivity(stdout string) TurnActivity

	Fork() Forker    // nil when session forking is unsupported
	Resume() Resumer // nil when in-place session resume is unsupported
}

func validateCapability(harnessName, field string, c Capability) error {
	switch c.Level {
	case SupportUndeclared:
		return fmt.Errorf("harness %q HeadlessCapabilities.%s is SupportUndeclared (0)", harnessName, field)
	case SupportNative:
		return nil
	case SupportPartial, SupportUnsupported:
		if strings.TrimSpace(c.Reason) == "" {
			return fmt.Errorf("harness %q HeadlessCapabilities.%s (%d) requires a non-empty Reason", harnessName, field, c.Level)
		}
		return nil
	default:
		return fmt.Errorf("harness %q HeadlessCapabilities.%s has unknown SupportLevel %d", harnessName, field, c.Level)
	}
}

func validateHeadless(name string, hl Headless) error {
	spec := hl.Spec()
	if strings.TrimSpace(spec.Env.DefaultBin) == "" {
		return fmt.Errorf("harness %q Headless.Spec().Env.DefaultBin is empty", name)
	}
	caps := spec.Capabilities
	checks := []struct {
		field string
		cap   Capability
	}{
		{"NoMCP", caps.NoMCP},
		{"MCPConfig", caps.MCPConfig},
		{"AllowedTools", caps.AllowedTools},
		{"DisallowedTools", caps.DisallowedTools},
		{"BuiltinTools", caps.BuiltinTools},
		{"RequiredMCP", caps.RequiredMCP},
		{"NoSkills", caps.NoSkills},
		{"SkillIsolation", caps.SkillIsolation},
		{"Sandbox", caps.Sandbox},
		{"Profile", caps.Profile},
		{"CapabilityHints", caps.CapabilityHints},
		{"InitMCPStatus", caps.InitMCPStatus},
		{"InitToolList", caps.InitToolList},
		{"EarlySettle", caps.EarlySettle},
		{"LiveMessage", caps.LiveMessage},
	}
	for _, chk := range checks {
		if err := validateCapability(name, chk.field, chk.cap); err != nil {
			return err
		}
	}
	if caps.InitToolList.Supported() && !caps.InitMCPStatus.Supported() {
		return fmt.Errorf("harness %q declares InitToolList supported without InitMCPStatus", name)
	}
	login := hl.LoginCheck("")
	if len(login.Argv) == 0 || login.LoggedIn == nil {
		return fmt.Errorf("harness %q LoginCheck must return non-empty Argv and non-nil LoggedIn", name)
	}
	if fk := hl.Fork(); fk != nil {
		fm := fk.Meta()
		if (fk.Bridge() != nil) != fm.CrossModel {
			return fmt.Errorf("harness %q Fork().Bridge() (%v) contradicts Fork().Meta().CrossModel (%v)", name, fk.Bridge() != nil, fm.CrossModel)
		}
	}
	return nil
}

// HeadlessFor returns the named harness's Headless implementation, or nil when it has none.
func HeadlessFor(name string) Headless {
	a := For(Canonical(name))
	for range maxUnwrapDepth {
		if a == nil {
			return nil
		}
		if hl := a.Headless(); hl != nil {
			return hl
		}
		u, ok := a.(adapterUnwrapper)
		if !ok {
			return nil
		}
		a = u.Unwrap()
	}
	return nil
}

// ValidateHeadlessModelEffort runs hl's optional Spec().ValidateModelEffort
// validator, returning nil when hl is nil or declares no pair validator.
func ValidateHeadlessModelEffort(hl Headless, model, effort string) error {
	if hl == nil {
		return nil
	}
	if fn := hl.Spec().ValidateModelEffort; fn != nil {
		return fn(model, effort)
	}
	return nil
}

// EffectiveHeadlessEffort runs hl's optional Spec().EffectiveEffort normalizer,
// returning effort unchanged when hl is nil or declares none.
func EffectiveHeadlessEffort(hl Headless, model, effort string) string {
	if hl == nil {
		return effort
	}
	if fn := hl.Spec().EffectiveEffort; fn != nil {
		return fn(model, effort)
	}
	return effort
}

var canonicalEfforts = [...]string{"low", "medium", "high", "xhigh", "max"}

// EffortLadder returns the ordered reasoning-effort levels supported by the
// named harness (for headless launches when headless is true, otherwise for
// native subagent launches), or nil when the harness declares none.
func EffortLadder(name string, headless bool) []string {
	canon := Canonical(name)
	if headless {
		if hl := HeadlessFor(canon); hl != nil {
			if ladder := hl.Spec().EffortLadder; ladder != nil {
				if len(ladder) == 0 {
					return nil
				}
				out := make([]string, len(ladder))
				copy(out, ladder)
				return out
			}
		}
	}
	adapter := For(canon)
	if ladder := adapter.Models().EffortLadder; ladder != nil {
		if len(ladder) == 0 {
			return nil
		}
		return slices.Clone(ladder)
	}
	tiers := adapter.Tiers()
	if len(tiers) == 0 {
		return nil
	}
	var out []string
	for _, e := range canonicalEfforts {
		for _, tm := range tiers {
			if tm.Effort == e {
				out = append(out, e)
				break
			}
		}
	}
	return out
}

// HeadlessLoginArgv returns hl's login check argv (with argv[0] replaced by bin
// when bin is non-empty) and its login predicate.
func HeadlessLoginArgv(hl Headless, bin string) ([]string, func([]byte, int) bool) {
	spec := hl.LoginCheck(bin)
	return spec.Argv, spec.LoggedIn
}

// HeadlessScrub returns every environment variable pattern scrubbed from
// headless children (every registered harness's markers, ParentVar, ClaimVar,
// HandleVar, SettleFileVar, and every headless harness's IdentityVars).
func HeadlessScrub() []string {
	registryRead.Store(true)
	out := append(MarkerNames(), ParentVar, ClaimVar, HandleVar, SettleFileVar)
	for _, a := range registry {
		if hl := a.Headless(); hl != nil {
			out = append(out, hl.Spec().Env.IdentityVars...)
		}
	}
	return out
}

// HeadlessBilling returns every headless harness's BillingVars in registry order.
func HeadlessBilling() []string {
	registryRead.Store(true)
	var out []string
	for _, a := range registry {
		if hl := a.Headless(); hl != nil {
			out = append(out, hl.Spec().Env.BillingVars...)
		}
	}
	return out
}

// HeadlessReserved returns every environment name a headless child's launch owns:
// HeadlessScrub, HeadlessBilling, and each headless harness's LoginHomeVar.
func HeadlessReserved() []string {
	out := append(HeadlessScrub(), HeadlessBilling()...)
	for _, a := range registry {
		if hl := a.Headless(); hl != nil {
			if homeVar := hl.Spec().Env.LoginHomeVar; homeVar != "" {
				out = append(out, homeVar)
			}
		}
	}
	return out
}

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func validateBasicHeadlessModel(model string) error {
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return errors.New("headless model must not be empty")
	}
	if trimmed[0] == '-' {
		return fmt.Errorf("headless model %q must not start with '-'", model)
	}
	if trimmed != model || !utf8.ValidString(model) {
		return fmt.Errorf("headless model %q contains whitespace or invalid UTF-8", model)
	}
	for i := 0; i < len(model); i++ {
		if b := model[i]; b <= ' ' || b == 0x7f {
			return fmt.Errorf("headless model %q contains whitespace or control characters", model)
		}
	}
	return nil
}

func validateBasicToolRule(rule string) error {
	trimmed := strings.TrimSpace(rule)
	if trimmed == "" {
		return errors.New("tool rule must not be empty")
	}
	if trimmed[0] == '-' {
		return fmt.Errorf("tool rule %q must not start with '-'", rule)
	}
	if !utf8.ValidString(rule) {
		return fmt.Errorf("tool rule %q contains invalid UTF-8", rule)
	}
	for i := 0; i < len(rule); i++ {
		if b := rule[i]; b < 0x20 || b == 0x7f {
			return fmt.Errorf("tool rule %q contains control characters", rule)
		}
	}
	return nil
}

// --- Codex Headless implementation ---

type codexHeadless struct{}

type codexForker struct{}

type codexBridge struct{}

type codexResumer struct{}

func (codexBridge) Prompt() string                  { return codexBridgePrompt() }
func (codexBridge) VerifyStream(stdout string) bool { return codexBridgeOK(stdout) }

func (codexForker) Meta() ForkMeta {
	return ForkMeta{
		ProbeArgs:           []string{"exec", "fork", "--help"},
		CrossModel:          true,
		WritableFork:        true,
		EphemeralLeafForks:  true,
		SharedCacheKeyForks: true,
	}
}

func (codexForker) SessionExists(env Env, workspace, sessionID string) bool {
	return codexSessionExists(env, workspace, sessionID)
}

func (codexForker) Bridge() BridgeDriver { return codexBridge{} }

func (codexResumer) Meta() ResumeMeta {
	return ResumeMeta{
		ProbeArgs:            []string{"exec", "resume", "--help"},
		EphemeralUnresumable: true,
	}
}

func (codexHeadless) Spec() HeadlessSpec {
	return HeadlessSpec{
		Env: HeadlessEnvSpec{
			DefaultBin:   "codex",
			IdentityVars: []string{"CODEX_THREAD_ID", "CODEX_SESSION_ID", "CODEX_TOOL_CALL_ID", "CODEX_CI", "CODEX_SANDBOX*"},
			BillingVars:  []string{"CODEX_API_KEY", "OPENAI_API_KEY"},
			LoginHomeVar: "CODEX_HOME",
		},
		Capabilities: HeadlessCapabilities{
			NoMCP:           Native("with LaunchDir overlay (MCP gateway runs), materializes a launch-private CODEX_HOME stripping mcp_servers/projects/apps/plugins and disabling features.apps and features.plugins (probing codex features list for -c gates); without LaunchDir, disables configured servers from codex mcp list --json via -c mcp_servers.<name>.enabled=false while inheriting ambient CODEX_HOME apps/plugins"),
			MCPConfig:       Partial("translates stdio and streamable-HTTP servers from MCP JSON into -c mcp_servers.<name>={...} TOML overrides"),
			AllowedTools:    Partial("supports MCP rules (mcp__<server>__<tool>) via -c mcp_servers.<server>.enabled_tools; built-in tool rules are unsupported"),
			DisallowedTools: Partial("supports MCP rules (mcp__<server>__<tool> / mcp__<server>__*) via -c mcp_servers.<server>.disabled_tools/enabled=false; built-in tool rules are unsupported"),
			BuiltinTools:    Unsupported("codex CLI has no built-in tool allowlist flag"),
			RequiredMCP:     Native("passes -c mcp_servers.<name>.required=true and verifies per-server tool counts via app-server byte-0 init (codex exec fallback enforces startup only)"),
			NoSkills:        Unsupported("codex CLI has no stable blanket skill-disable flag; use DisableSkills for per-path skills.config"),
			SkillIsolation:  Native("disables named SKILL.md paths via -c skills.config=[{path=...,enabled=false}]"),
			Sandbox:         Native("passes -s or -c sandbox_mode=... (and SandboxPolicy on app-server); defaults to danger-full-access"),
			Profile:         Native("passes -p <profile> via codex exec --json fallback (codex app-server rejects --profile)"),
			CapabilityHints: Unsupported("codex headless does not map wf.Network, wf.Shell, or wf.Browser hints to CLI flags"),
			InitMCPStatus:   Native("codex app-server --stdio emits normalized byte-0 init from mcpServerStatus/list (older binaries or --headless-profile fall back to codex exec --json without init visibility)"),
			InitToolList:    Native("codex app-server --stdio emits observed MCP tools and per-server tool counts from mcpServerStatus/list (codex exec fallback omits tool inventory)"),
			EarlySettle:     Native("app-server driver interrupts the turn cleanly when the settled marker is present; codex exec falls back to natural turn end"),
			LiveMessage:     Native("app-server --stdio driver supports live in-process turn/steer and turn/interrupt with terminal and command-process draining before turn/start over supervisor control mailbox (codex exec fallback requires interrupt into recovery)"),
		},
		Accounting: StreamAccounting{
			CumulativeTokens:   true,
			CumulativeCost:     false,
			ImplicitCacheWrite: true,
			CacheBlockTokens:   128,
			MinCacheableTokens: 1024,
		},
	}
}

func (codexHeadless) CheckVersion([]byte, int) error { return nil }

var codexSubscription = []byte("Logged in using ChatGPT")

func codexSubscriptionLogin(out []byte, exit int) bool {
	if exit != 0 {
		return false
	}
	sc := bufio.NewScanner(bytes.NewReader(out))
	for sc.Scan() {
		if bytes.Equal(bytes.TrimSpace(sc.Bytes()), codexSubscription) {
			return true
		}
	}
	return false
}

func (codexHeadless) LoginCheck(bin string) HeadlessLoginSpec {
	exe := cmp.Or(bin, "codex")
	return HeadlessLoginSpec{
		Argv:           []string{exe, "login", "status"},
		LoggedIn:       func(_ []byte, exit int) bool { return exit == 0 },
		SubscriptionOK: codexSubscriptionLogin,
	}
}

func (codexHeadless) ValidateModel(model string) error   { return validateBasicHeadlessModel(model) }
func (codexHeadless) ValidateToolRule(rule string) error { return validateBasicToolRule(rule) }
func (codexHeadless) SessionID(string) string            { return "" }
func (codexHeadless) ToolPrefixKey(p ToolPolicy) string {
	return codexToolPrefixKey(p)
}

func (h codexHeadless) BuildLaunch(ctx LaunchContext, req HeadlessSpawn) (LaunchPlan, error) {
	if err := req.Validate(); err != nil {
		return LaunchPlan{}, err
	}
	bin := cmp.Or(req.Bin, "codex")
	useAppServer, err := selectCodexTransport(ctx, req, bin)
	if err != nil {
		return LaunchPlan{}, err
	}
	unsup := UnsupportedFor(h, req)
	mcpArgs, mcpEnv, mcpUnsup := buildCodexMCPAndSkillArgs(ctx, req, bin, useAppServer)
	unsup = append(unsup, mcpUnsup...)
	if useAppServer {
		return buildCodexAppServerLaunchPlan(bin, req, mcpArgs, mcpEnv, unsup)
	}

	switch req.Mode {
	case LaunchResume:
		argv := []string{bin, "exec"}
		if req.Profile != "" {
			argv = append(argv, "-p", req.Profile)
		}
		if req.Writable && req.Workspace != "" {
			argv = append(argv, "-C", req.Workspace, "--add-dir", req.StateDir)
			if extraTmp := extraTmpDir(req.TmpDir, req.StateDir, req.Workspace); extraTmp != "" {
				argv = append(argv, "--add-dir", extraTmp)
			}
		} else {
			argv = append(argv, "-C", req.StateDir)
			if extraTmp := extraTmpDir(req.TmpDir, req.StateDir); extraTmp != "" {
				argv = append(argv, "--add-dir", extraTmp)
			}
		}
		argv = append(argv, "resume", "--skip-git-repo-check")
		switch req.Sandbox {
		case SandboxInherit:
		case SandboxReadOnly, SandboxWorkspaceWrite:
			argv = append(argv, "-c", fmt.Sprintf("sandbox_mode=%q", string(req.Sandbox)))
		default:
			argv = append(argv, "-c", fmt.Sprintf("sandbox_mode=%q", string(SandboxDangerFullAccess)))
		}
		argv = append(argv, "-c", `approval_policy="never"`)
		argv = append(argv, mcpArgs...)
		if req.Model != "" {
			argv = append(argv, "-m", req.Model)
		}
		if req.Effort != "" {
			argv = append(argv, "-c", "model_reasoning_effort="+req.Effort)
		}
		return LaunchPlan{Argv: append(argv, "--json", req.ParentSession, "-"), Env: mcpEnv, NoInitEvent: true, Unsupported: unsup}, nil

	case LaunchFork:
		argv := []string{bin, "exec"}
		if req.Profile != "" {
			argv = append(argv, "-p", req.Profile)
		}
		if req.Writable && req.Workspace != "" {
			argv = append(argv, "-C", req.Workspace, "--add-dir", req.StateDir)
			if extraTmp := extraTmpDir(req.TmpDir, req.StateDir, req.Workspace); extraTmp != "" {
				argv = append(argv, "--add-dir", extraTmp)
			}
		} else {
			argv = append(argv, "-C", req.StateDir)
			if extraTmp := extraTmpDir(req.TmpDir, req.StateDir); extraTmp != "" {
				argv = append(argv, "--add-dir", extraTmp)
			}
		}
		argv = append(argv, "fork", "--skip-git-repo-check")
		switch req.Sandbox {
		case SandboxInherit:
		case SandboxReadOnly, SandboxWorkspaceWrite:
			argv = append(argv, "-c", fmt.Sprintf("sandbox_mode=%q", string(req.Sandbox)))
		default:
			argv = append(argv, "-c", fmt.Sprintf("sandbox_mode=%q", string(SandboxDangerFullAccess)))
		}
		argv = append(argv, "-c", `approval_policy="never"`)
		argv = append(argv, mcpArgs...)
		if req.Model != "" {
			argv = append(argv, "-m", req.Model)
		}
		if req.Effort != "" {
			argv = append(argv, "-c", "model_reasoning_effort="+req.Effort)
		}
		if req.Ephemeral {
			argv = append(argv, "--ephemeral")
		}
		return LaunchPlan{Argv: append(argv, "--json", req.ParentSession, "-"), Env: mcpEnv, NoInitEvent: true, Unsupported: unsup}, nil

	case LaunchBridgeSeed:
		if req.ParentSession != "" {
			argv := []string{bin, "exec"}
			if req.Profile != "" {
				argv = append(argv, "-p", req.Profile)
			}
			argv = append(argv, "-C", req.StateDir)
			if extraTmp := extraTmpDir(req.TmpDir, req.StateDir); extraTmp != "" {
				argv = append(argv, "--add-dir", extraTmp)
			}
			argv = append(argv, "fork", "--skip-git-repo-check")
			if req.Sandbox != SandboxInherit {
				argv = append(argv, "-c", `sandbox_mode="read-only"`)
			}
			argv = append(argv, "-c", `approval_policy="never"`)
			argv = append(argv, mcpArgs...)
			if req.Model != "" {
				argv = append(argv, "-m", req.Model)
			}
			if req.Effort != "" {
				argv = append(argv, "-c", "model_reasoning_effort="+req.Effort)
			}
			return LaunchPlan{Argv: append(argv, "--json", req.ParentSession, "-"), Env: mcpEnv, NoInitEvent: true, Unsupported: unsup}, nil
		}
		argv := []string{bin, "exec", "--skip-git-repo-check"}
		if req.Sandbox != SandboxInherit {
			argv = append(argv, "-s", string(SandboxReadOnly))
		}
		if req.Profile != "" {
			argv = append(argv, "-p", req.Profile)
		}
		argv = append(argv, "-c", `approval_policy="never"`)
		argv = append(argv, mcpArgs...)
		argv = append(argv, "-C", req.StateDir)
		if extraTmp := extraTmpDir(req.TmpDir, req.StateDir); extraTmp != "" {
			argv = append(argv, "--add-dir", extraTmp)
		}
		if req.Model != "" {
			argv = append(argv, "-m", req.Model)
		}
		if req.Effort != "" {
			argv = append(argv, "-c", "model_reasoning_effort="+req.Effort)
		}
		return LaunchPlan{Argv: append(argv, "--json", "-"), Env: mcpEnv, NoInitEvent: true, Unsupported: unsup}, nil

	default:
		argv := []string{bin, "exec", "--skip-git-repo-check"}
		switch req.Sandbox {
		case SandboxInherit:
		case SandboxReadOnly, SandboxWorkspaceWrite:
			argv = append(argv, "-s", string(req.Sandbox))
		default:
			argv = append(argv, "-s", string(SandboxDangerFullAccess))
		}
		if req.Profile != "" {
			argv = append(argv, "-p", req.Profile)
		}
		argv = append(argv, "-c", `approval_policy="never"`)
		argv = append(argv, mcpArgs...)
		if req.Writable && req.Workspace != "" {
			argv = append(argv, "-C", req.Workspace, "--add-dir", req.StateDir)
			if extraTmp := extraTmpDir(req.TmpDir, req.StateDir, req.Workspace); extraTmp != "" {
				argv = append(argv, "--add-dir", extraTmp)
			}
		} else {
			argv = append(argv, "-C", req.StateDir)
			if extraTmp := extraTmpDir(req.TmpDir, req.StateDir); extraTmp != "" {
				argv = append(argv, "--add-dir", extraTmp)
			}
		}
		if req.Model != "" {
			argv = append(argv, "-m", req.Model)
		}
		if req.Effort != "" {
			argv = append(argv, "-c", "model_reasoning_effort="+req.Effort)
		}
		return LaunchPlan{Argv: append(argv, "--json", "-"), Env: mcpEnv, NoInitEvent: true, Unsupported: unsup}, nil
	}
}

func (codexHeadless) DriveLaunch(ctx context.Context, dio HeadlessDriveIO) error {
	return driveCodexLaunch(ctx, dio)
}

func (codexHeadless) ReadStream(ctx StreamReadContext, stdout string) HeadlessReading {
	r := codexHeadlessReadWith(stdout, ctx.ForkParentContext)
	if ctx.AllowDiskEnrich && !ctx.Ephemeral {
		if sid := cmp.Or(ctx.SessionID, r.Session); sid != "" {
			codexEnrichUsage(ctx.Env, sid, ctx.ForkParentContext, &r)
		}
	}
	return r
}
func (codexHeadless) ReadTail(stdout string) HeadlessReading { return codexHeadlessReadTail(stdout) }
func (codexHeadless) ReadInit(stdout string) HeadlessInit    { return codexHeadlessReadInit(stdout) }
func (codexHeadless) ReadActivity(stdout string) TurnActivity {
	return codexHeadlessReadActivity(stdout)
}
func (codexHeadless) Fork() Forker    { return codexForker{} }
func (codexHeadless) Resume() Resumer { return codexResumer{} }

// --- Claude Headless implementation ---

type claudeHeadless struct{}

type claudeForker struct{}

type claudeBridge struct{}

type claudeResumer struct{}

func (claudeBridge) Prompt() string                  { return claudeBridgePrompt() }
func (claudeBridge) VerifyStream(stdout string) bool { return claudeBridgeOK(stdout) }

func (claudeForker) Meta() ForkMeta {
	return ForkMeta{
		CrossModel:         true,
		WritableFork:       true,
		EphemeralLeafForks: false,
	}
}

func (claudeForker) SessionExists(env Env, workspace, sessionID string) bool {
	return claudeSessionExists(env, workspace, sessionID)
}

func (claudeForker) Bridge() BridgeDriver { return claudeBridge{} }

func (claudeResumer) Meta() ResumeMeta {
	return ResumeMeta{
		EphemeralUnresumable: false,
	}
}

func (claudeHeadless) Spec() HeadlessSpec {
	return HeadlessSpec{
		Env: HeadlessEnvSpec{
			DefaultBin: "claude",
			IdentityVars: []string{
				"CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CODE_SESSION_*",
				"CLAUDE_CODE_MESSAGING_*", "CLAUDE_CODE_CHILD_*",
				"CLAUDE_CODE_EXECPATH", "CLAUDE_CODE_PLUGIN_DIRS", "CLAUDE_PID", "CLAUDE_EFFORT",
			},
			BillingVars:         []string{"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_PROFILE", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX"},
			LoginHomeVar:        "CLAUDE_CONFIG_DIR",
			TmpDirSocketReserve: 35,
		},
		Capabilities: HeadlessCapabilities{
			NoMCP:           Native("passes --strict-mcp-config"),
			MCPConfig:       Native("passes --mcp-config <file>"),
			AllowedTools:    Native("appends rules to --allowedTools"),
			DisallowedTools: Native("passes --disallowedTools"),
			BuiltinTools:    Native(`passes --tools <csv> (or --tools "" for none)`),
			RequiredMCP:     Native("verifies connected MCP servers and per-server minimum tool counts from system/init"),
			NoSkills:        Native("passes --disable-slash-commands"),
			SkillIsolation:  Unsupported("claude -p has no per-path skill disable flag; use NoSkills for --disable-slash-commands"),
			Sandbox:         Partial("maps off/danger-full-access (default) to --dangerously-skip-permissions, workspace-write to --permission-mode auto/dontAsk with scoped --allowedTools, and read-only to --permission-mode dontAsk without workspace writes; claude -p has no OS sandbox flag"),
			Profile:         Unsupported("claude -p has no configuration profile flag"),
			CapabilityHints: Unsupported("claude -p does not map wf.Network, wf.Shell, or wf.Browser hints to CLI flags"),
			InitMCPStatus:   Native("byte-0 system/init reports per-server mcp_servers connection status"),
			InitToolList:    Native("byte-0 system/init reports full observed tools array and per-server tool counts"),
			EarlySettle:     Native("PostToolUse Bash hook stops before the next model turn when the settled marker is present"),
			LiveMessage:     Native("claude --input-format stream-json driver supports live user messages and control_request interrupt; pipe fallback does not"),
		},
		Accounting: StreamAccounting{
			CumulativeTokens:   false,
			CumulativeCost:     true,
			ImplicitCacheWrite: false,
			CacheBlockTokens:   1024,
			MinCacheableTokens: 1024,
		},
		PromptDelivery:     PromptDeliverySpec{NoReadOnlyHeredoc: true},
		ReadActivityDetail: claudeHeadlessReadActivityDetail,
	}
}

func (claudeHeadless) CheckVersion([]byte, int) error { return nil }

const claudeSubscription = "claude.ai"

type claudeAuth struct {
	LoggedIn   bool   `json:"loggedIn"`
	AuthMethod string `json:"authMethod"`
}

func claudeAuthStatus(out []byte, exit int) (claudeAuth, bool) {
	if exit != 0 {
		return claudeAuth{}, false
	}
	s, ok := parseClaudeAuth(out)
	return s, ok && s.LoggedIn
}

func parseClaudeAuth(out []byte) (claudeAuth, bool) {
	var s claudeAuth
	trimmed := bytes.TrimSpace(out)
	if len(trimmed) == 0 {
		return s, false
	}
	if json.Unmarshal(trimmed, &s) == nil {
		return s, true
	}
	for i := range trimmed {
		if trimmed[i] != '{' {
			continue
		}
		var cand claudeAuth
		if json.NewDecoder(bytes.NewReader(trimmed[i:])).Decode(&cand) == nil {
			return cand, true
		}
	}
	return s, false
}

func (claudeHeadless) LoginCheck(bin string) HeadlessLoginSpec {
	exe := cmp.Or(bin, "claude")
	return HeadlessLoginSpec{
		Argv: []string{exe, "auth", "status"},
		LoggedIn: func(out []byte, exit int) bool {
			_, ok := claudeAuthStatus(out, exit)
			return ok
		},
		SubscriptionOK: func(out []byte, exit int) bool {
			s, ok := claudeAuthStatus(out, exit)
			return ok && s.AuthMethod == claudeSubscription
		},
	}
}

func (claudeHeadless) ValidateModel(model string) error   { return validateBasicHeadlessModel(model) }
func (claudeHeadless) ValidateToolRule(rule string) error { return validateBasicToolRule(rule) }
func (claudeHeadless) SessionID(string) string            { return newUUID() }

func claudeToolPrefixKey(p ToolPolicy) string {
	disallowed := canonicalSortedNonEmpty(p.DisallowedTools)
	builtin := canonicalSortedNonEmpty(p.BuiltinTools)
	if len(builtin) == 1 && builtin[0] == form.BuiltinToolsDefault {
		builtin = nil
	}
	noMCP := p.MCP.DisablesLoginHome()
	mcpCfg := p.MCP.ConfigPath()
	noSkills := p.Skills.Mode == SkillsNone
	if !noMCP && mcpCfg == "" && len(disallowed) == 0 && len(builtin) == 0 && !noSkills {
		return ""
	}
	var b strings.Builder
	if noMCP {
		b.WriteString("no-mcp")
	}
	if mcpCfg != "" {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString("mcp-config=")
		b.WriteString(strconv.Quote(mcpCfg))
	}
	writeList := func(label string, items []string) {
		if len(items) == 0 {
			return
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(label)
		b.WriteString("=[")
		for i, r := range items {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.Quote(r))
		}
		b.WriteByte(']')
	}
	writeList("disallowed-tools", disallowed)
	writeList("builtin-tools", builtin)
	if noSkills {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString("no-skills")
	}
	return b.String()
}

func (claudeHeadless) ToolPrefixKey(p ToolPolicy) string { return claudeToolPrefixKey(p) }

func parseClaudeMCPConfigKnownServers(path string) []string {
	if path == "" {
		return nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var doc struct {
		MCPServers map[string]json.RawMessage `json:"mcpServers"`
	}
	if json.Unmarshal(raw, &doc) != nil || len(doc.MCPServers) == 0 {
		return nil
	}
	var out []string
	for _, name := range slices.Sorted(maps.Keys(doc.MCPServers)) {
		if form.CheckMCPServerName(name) != nil {
			continue
		}
		out = append(out, name)
		if norm := form.NormalizeClaudeMCPServerSegment(name); norm != name && form.CheckMCPServerName(norm) == nil {
			out = append(out, norm)
		}
	}
	return canonicalSortedNonEmpty(out)
}

func normalizeClaudeToolRules(rules []string, knownServers []string) []string {
	if len(rules) == 0 {
		return nil
	}
	out := make([]string, 0, len(rules))
	for _, rule := range rules {
		if srv, tool, ok := form.ParseMCPToolServer(rule, knownServers); ok {
			out = append(out, form.FormatMCPToolName(form.NormalizeClaudeMCPServerSegment(srv), tool))
			continue
		}
		out = append(out, rule)
	}
	return out
}

func ceilMillis(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	ms := int64(d / time.Millisecond)
	if d%time.Millisecond != 0 {
		ms++
	}
	if ms < 1 {
		ms = 1
	}
	return ms
}

func (h claudeHeadless) BuildLaunch(ctx LaunchContext, req HeadlessSpawn) (LaunchPlan, error) {
	if err := req.Validate(); err != nil {
		return LaunchPlan{}, err
	}
	bin := cmp.Or(req.Bin, "claude")
	useStreamDriver, err := selectClaudeTransport(ctx, req, bin)
	if err != nil {
		return LaunchPlan{}, err
	}
	unsup := UnsupportedFor(h, req)

	argv := []string{bin, "-p"}
	if req.Model != "" {
		argv = append(argv, "--model", req.Model)
	}
	if req.Effort != "" {
		argv = append(argv, "--effort", req.Effort)
	}
	switch req.Mode {
	case LaunchResume:
		argv = append(argv, "--resume", req.ParentSession)
	case LaunchFork:
		argv = append(argv, "--resume", req.ParentSession, "--fork-session")
		if req.Session != "" {
			argv = append(argv, "--session-id", req.Session)
		}
	case LaunchBridgeSeed:
		if req.ParentSession != "" {
			argv = append(argv, "--resume", req.ParentSession, "--fork-session")
		}
		if req.Session != "" {
			argv = append(argv, "--session-id", req.Session)
		}
	default:
		if req.Session != "" {
			argv = append(argv, "--session-id", req.Session)
		}
	}
	if req.Mode == LaunchBridgeSeed || req.Mode == LaunchFork {
		argv = append(argv, "--exclude-dynamic-system-prompt-sections")
	}
	if req.Tools.MCP.DisablesLoginHome() {
		argv = append(argv, "--strict-mcp-config")
	}
	mcpCfg := req.Tools.MCP.ConfigPath()
	if mcpCfg != "" {
		argv = append(argv, "--mcp-config", mcpCfg)
	}
	knownServers := parseClaudeMCPConfigKnownServers(mcpCfg)
	if builtin := canonicalSortedNonEmpty(req.Tools.BuiltinTools); len(builtin) > 0 {
		var arg string
		switch {
		case len(builtin) == 1 && builtin[0] == form.BuiltinToolsNone:
			arg = ""
		case len(builtin) == 1 && builtin[0] == form.BuiltinToolsDefault:
			arg = form.BuiltinToolsDefault
		default:
			arg = form.FormatBuiltinToolsFlag(builtin)
		}
		argv = append(argv, "--tools", arg)
	}
	if req.Tools.Skills.Mode == SkillsNone {
		argv = append(argv, "--disable-slash-commands")
	}
	if len(req.Tools.DisallowedTools) > 0 {
		argv = append(argv, "--disallowedTools")
		argv = append(argv, normalizeClaudeToolRules(req.Tools.DisallowedTools, knownServers)...)
	}
	var launchEnv []string
	if ms := ceilMillis(req.MCPStartupTimeout); ms > 0 {
		launchEnv = append(launchEnv, form.FormatParamKV("MCP_TIMEOUT", strconv.FormatInt(ms, 10)))
	}
	if req.Mode == LaunchBridgeSeed {
		argv = append(argv, "--settings", claudeSeedSettings, "--include-hook-events", "--input-format", "stream-json",
			"--permission-mode", "dontAsk", "--add-dir", req.StateDir)
		if extraTmp := extraTmpDir(req.TmpDir, req.StateDir); extraTmp != "" {
			argv = append(argv, "--add-dir", extraTmp)
		}
		return LaunchPlan{
			Argv: append(argv, "--output-format", "stream-json", "--verbose",
				"--allowedTools", "Grep("+claudeSeedNowhere+")", "Glob("+claudeSeedNowhere+")"),
			Env:         launchEnv,
			Unsupported: unsup,
		}, nil
	}
	if ms := ceilMillis(req.MCPToolTimeout); ms > 0 {
		launchEnv = append(launchEnv, form.FormatParamKV("MCP_TOOL_TIMEOUT", strconv.FormatInt(ms, 10)))
	}
	allowWorkspaceWrites := req.Writable && req.Sandbox != SandboxReadOnly
	switch req.Sandbox {
	case SandboxWorkspaceWrite, SandboxInherit:
		mode := "dontAsk"
		if req.Writable {
			mode = "auto"
		}
		argv = append(argv, "--permission-mode", mode)
	case SandboxReadOnly:
		argv = append(argv, "--permission-mode", "dontAsk")
	default:
		argv = append(argv, "--dangerously-skip-permissions")
	}
	if req.SettledPath != "" {
		argv = append(argv, "--settings", claudeSettleSettings)
		launchEnv = append(launchEnv, form.FormatParamKV(SettleFileVar, req.SettledPath))
	}
	argv = append(argv, "--add-dir", req.StateDir)
	if extraTmp := extraTmpDir(req.TmpDir, req.StateDir); extraTmp != "" {
		argv = append(argv, "--add-dir", extraTmp)
	}
	var driver *LaunchDriver
	if useStreamDriver {
		argv = append(argv, "--input-format", "stream-json", "--replay-user-messages")
		driver = &LaunchDriver{
			Harness:     "claude",
			Kind:        claudeDriverKindStreamJSON,
			LiveMessage: true,
		}
	}
	argv = append(argv, "--output-format", "stream-json", "--verbose", "--include-partial-messages", "--allowedTools")
	if req.WF != "" {
		argv = append(argv, "Bash("+req.WF+" *)")
	}
	if req.Workspace != "" {
		argv = append(argv, "Bash(cd "+req.Workspace+" *)")
	}
	abs := "/" + req.StateDir
	argv = append(argv, "Read", "Grep", "Glob", "Write("+abs+"/**)", "Edit("+abs+"/**)")
	if allowWorkspaceWrites && req.Workspace != "" {
		wsAbs := "/" + req.Workspace
		argv = append(argv, "Write("+wsAbs+"/**)", "Edit("+wsAbs+"/**)")
	}
	return LaunchPlan{
		Argv:        append(argv, normalizeClaudeToolRules(req.Tools.AllowedTools, knownServers)...),
		Env:         launchEnv,
		Driver:      driver,
		Unsupported: unsup,
	}, nil
}

func (claudeHeadless) DriveLaunch(ctx context.Context, dio HeadlessDriveIO) error {
	return driveClaudeLaunch(ctx, dio)
}
func (claudeHeadless) ReadStream(ctx StreamReadContext, stdout string) HeadlessReading {
	return claudeHeadlessReadWith(stdout, ctx.ForkParentContext)
}
func (claudeHeadless) ReadTail(stdout string) HeadlessReading { return claudeHeadlessReadTail(stdout) }
func (claudeHeadless) ReadInit(stdout string) HeadlessInit    { return claudeHeadlessReadInit(stdout) }
func (claudeHeadless) ReadActivity(stdout string) TurnActivity {
	return claudeHeadlessReadActivity(stdout)
}
func (claudeHeadless) Fork() Forker    { return claudeForker{} }
func (claudeHeadless) Resume() Resumer { return claudeResumer{} }

var _ = []Headless{claudeHeadless{}, codexHeadless{}, agyHeadless{}}

// ScrubbedEnv is environ without the entries whose name matches one of
// names (a trailing * matches a prefix).
func ScrubbedEnv(environ []string, names []string) []string {
	var out []string
	for _, kv := range environ {
		k, _, _ := strings.Cut(kv, "=")
		drop := false
		for _, n := range names {
			if p, ok := strings.CutSuffix(n, "*"); ok && strings.HasPrefix(k, p) || k == n {
				drop = true
				break
			}
		}
		if !drop {
			out = append(out, kv)
		}
	}
	return out
}
