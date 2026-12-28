package wf

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
)

// GitAuthority is the git authority a run grants an agent state's units: the
// refs they may touch, the operations allowed and forbidden on them, and the
// name of the AGENTS.md section that states the same grant.
//
// Owns: carrying the run's git authority on an instruction (Instruction.GitAuthority),
// so the agent and an approvals reviewer read the same statement.
// Does not: compute, validate or enforce it (the client declares it per state
// with Agent.GitAuthority; the Engine only copies it), or know what any ref or
// operation means.
// Extend by: a new part of the statement is one field here; how a client builds
// or enforces it lives in the client.
// Role: data carried on an instruction.
type GitAuthority struct {
	Refs      []string `json:"refs,omitempty"`
	Allowed   []string `json:"allowed,omitempty"`
	Forbidden []string `json:"forbidden,omitempty"`
	// Section names the AGENTS.md section that states this authority.
	Section string `json:"section,omitempty"`
}

// MCPMode, MCPPolicy, SkillMode, SkillPolicy, and ToolPolicy are re-exported
// from harness so workflow definitions, HeadlessConfig, and headless adapters
// share one single policy value type.
type (
	MCPMode     = harness.MCPMode
	MCPPolicy   = harness.MCPPolicy
	SkillMode   = harness.SkillMode
	SkillPolicy = harness.SkillPolicy
	ToolPolicy  = harness.ToolPolicy
)

const (
	MCPModeInherit = harness.MCPInherit
	MCPModeDefault = harness.MCPDefault
	MCPModeNone    = harness.MCPNone
	MCPModeOnly    = harness.MCPOnly
	MCPModeAdd     = harness.MCPAdd

	SkillModeInherit = harness.SkillsInherit
	SkillModeDefault = harness.SkillsDefault
	SkillModeNone    = harness.SkillsNone
	SkillModeDisable = harness.SkillsDisable
)

func toolPolicyPrefixKey(p ToolPolicy, hl harness.Headless) string {
	if hl == nil {
		return p.DefaultPrefixKey()
	}
	return hl.ToolPrefixKey(p)
}

func appendUniqueStrings(dst, src []string) []string {
	for _, r := range src {
		if r == "" || slices.Contains(dst, r) {
			continue
		}
		dst = append(dst, r)
	}
	return dst
}

func sortedUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	var filtered []string
	for _, r := range in {
		if r != "" {
			filtered = append(filtered, r)
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	slices.Sort(filtered)
	return slices.Clip(slices.Compact(filtered))
}

func validateModelName(m string) string {
	trimmed := strings.TrimSpace(m)
	if trimmed == "" {
		return "empty model hint"
	}
	if trimmed[0] == '-' {
		return fmt.Sprintf("model %q must not start with '-'", m)
	}
	if trimmed != m || !utf8.ValidString(m) || hasControlByte(m) {
		return fmt.Sprintf("model %q contains whitespace or invalid characters", m)
	}
	for _, r := range m {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Sprintf("model %q contains whitespace or control characters", m)
		}
	}
	return ""
}

func validRoleSelector(role string) bool {
	if role == "" || !utf8.ValidString(role) {
		return false
	}
	for i := 0; i < len(role); i++ {
		b := role[i]
		if b <= ' ' || b == 0x7f || b == '=' {
			return false
		}
	}
	return true
}

// DispatchHints are the per-agent hints of an agent state: the model, effort
// and agent type the coordinator should spawn its subagent with, and how long
// the subagent's transcript may stay quiet before it is reported stalled.
//
// Owns: the hints as definition data, the tier included. They feed render (the dispatch: line),
// the hash and RuleDispatchHint, and are copied into Instruction.Dispatch. The
// stall threshold is the one hint the Engine reads itself: it overrides the
// class default (3x the duration EWMA, else StallDefault).
// Does not: choose how a state runs (every agent instruction is "spawn a
// subagent"; Map.Parallel is a semantic limit only, the definition's own
// constraint, and throughput is the n the coordinator passes to wf next), or
// change at run time (the model map is applied by the Engine at issue time).
// Extend by: a new hint is one field here, one sealed DispatchOption and its
// lint check.
type DispatchHints struct {
	Model     string `json:"model,omitempty"`
	Effort    string `json:"effort,omitempty"`
	AgentType string `json:"agentType,omitempty"`
	// Tier is the abstract model tier; the host resolves it to a model.
	Tier Tier `json:"tier,omitempty"`
	// StallAfter, when non-zero, is the state's stall threshold.
	StallAfter time.Duration `json:"stallAfter,omitempty"`
	// Family is the harness the state's units run on: empty for the
	// coordinator's own, FamilyOther, or a named harness. On an instruction
	// it is the resolved harness, set only when it is not the coordinator's.
	Family Family `json:"family,omitempty"`
	// Writable says the state's units change the workspace. A unit started
	// as a headless child gets its harness's writable launch
	// (harness.HeadlessSpawn.Writable) in place of the read-mostly one.
	Writable bool `json:"writable,omitempty"`
	// Network says the state's units need network access (for example web
	// research, remote APIs, or package downloads).
	Network bool `json:"network,omitempty"`
	// Shell says the state's units need shell/command execution (for example
	// running builds, linters, or tests).
	Shell bool `json:"shell,omitempty"`
	// Browser says the state's units need interactive browser access.
	Browser bool `json:"browser,omitempty"`
	// ForkFrom names the upstream agent state whose session trajectory this
	// state's units fork when run as single-shot headless children.
	ForkFrom string `json:"forkFrom,omitempty"`
	// MaxConcurrentForks caps concurrently active children per fork parent
	// session by holding excess ready units in the hand-out queue.
	MaxConcurrentForks int `json:"maxConcurrentForks,omitempty"`
	// ForkShardSize targets at most ForkShardSize concurrent forks per parent
	// session cache key on sticky-cache-key harnesses via automatic shard bridges.
	ForkShardSize int `json:"forkShardSize,omitempty"`
}

// String is the canonical form that render and the hash read: fixed field
// order, empty fields omitted.
func (h DispatchHints) String() string {
	var parts []string
	if h.Model != "" {
		parts = append(parts, "model="+h.Model)
	}
	if h.Effort != "" {
		parts = append(parts, "effort="+h.Effort)
	}
	if h.AgentType != "" {
		parts = append(parts, "agent-type="+h.AgentType)
	}
	if h.Tier != "" {
		parts = append(parts, "tier="+string(h.Tier))
	}
	if h.StallAfter != 0 {
		parts = append(parts, "stall-after="+h.StallAfter.String())
	}
	if h.Family != "" {
		parts = append(parts, "family="+string(h.Family))
	}
	if h.Writable {
		parts = append(parts, "writable")
	}
	if h.Network {
		parts = append(parts, "network")
	}
	if h.Shell {
		parts = append(parts, "shell")
	}
	if h.Browser {
		parts = append(parts, "browser")
	}
	if h.ForkFrom != "" {
		parts = append(parts, "fork-from="+h.ForkFrom)
	}
	if h.MaxConcurrentForks > 0 {
		parts = append(parts, "max-concurrent-forks="+strconv.Itoa(h.MaxConcurrentForks))
	}
	if h.ForkShardSize > 0 {
		parts = append(parts, "fork-shard-size="+strconv.Itoa(h.ForkShardSize))
	}
	return strings.Join(parts, " ")
}

type dispatchField int

const (
	dispatchModel dispatchField = iota + 1
	dispatchEffort
	dispatchAgentType
	dispatchStallAfter
	dispatchTier
	dispatchFamily
	dispatchWritable
	dispatchNetwork
	dispatchShell
	dispatchBrowser
	dispatchForkFrom
	dispatchMaxConcurrentForks
	dispatchForkShardSize
	dispatchMCP
	dispatchAllowedTools
	dispatchDisallowedTools
	dispatchMinMCPTools
	dispatchBuiltinTools
	dispatchSkills
	dispatchNotesFile
)

// Tier is an abstract model tier.
type Tier string

const (
	TierLight    Tier = "light"
	TierStandard Tier = "standard"
	TierStrong   Tier = "strong"
	TierTop      Tier = "top"
)

var dispatchTiers = []Tier{TierLight, TierStandard, TierStrong, TierTop}

// DispatchOption sets one hint on an agent, Map, or SpawnGraph state. It is
// sealed: build one with Model, Effort, AgentType, ModelTier, StallAfter,
// OnFamily, Writable, Network, Shell, Browser, or ForkFrom. See DispatchHints
// for what the hints own.
type DispatchOption struct {
	field    dispatchField
	value    string
	list     []string
	count    int
	dur      time.Duration
	forkFrom *node
	mcp      MCPPolicy
	skills   SkillPolicy
}

// Model hints the model of the agent's subagent.
func Model(name string) DispatchOption { return DispatchOption{field: dispatchModel, value: name} }

// Effort hints the effort level: low, medium, high, xhigh or max.
func Effort(level string) DispatchOption { return DispatchOption{field: dispatchEffort, value: level} }

// AgentType hints the agent type of the agent's subagent.
func AgentType(name string) DispatchOption {
	return DispatchOption{field: dispatchAgentType, value: name}
}

// StallAfter sets the state's stall threshold and lease: a running subagent
// whose transcript has not changed for d, or that fetched its prompt and has
// shown no sign of life for d (no validate, heartbeat or re-fetch), is
// reported stalled, a question for its coordinator (never reissued). It
// overrides the class default (3x the duration EWMA, else StallDefault) and,
// for the lease, FetchedLease.
func StallAfter(d time.Duration) DispatchOption {
	return DispatchOption{field: dispatchStallAfter, dur: d}
}

// ModelTier hints the abstract model tier of the agent's subagent. (The spec's
// name Tier is taken by the Tier type.)
func ModelTier(t Tier) DispatchOption { return DispatchOption{field: dispatchTier, value: string(t)} }

// Family is the harness an agent state's units run on: a named harness
// (FamilyNamed), or FamilyOther, the run's other family for the
// coordinator's harness. A unit of another harness than the coordinator's is
// started by the engine's spawn verb as a headless process of that harness's
// CLI (harness.Headless), never on the coordinator's harness: when that
// harness is unavailable the unit settles with class Unavailable.
type Family string

// FamilyOther is the run's other family: claude for a codex coordinator and
// codex for a claude one by default (run flag --family other=H for others).
const FamilyOther Family = "other"

// FamilyNamed is the family of one named harness, in its canonical name.
func FamilyNamed(h string) Family { return Family(harness.Canonical(h)) }

// OnFamily hints the harness the agent's units run on (Family). The default,
// no hint, is the coordinator's own harness.
func OnFamily(f Family) DispatchOption {
	return DispatchOption{field: dispatchFamily, value: string(f)}
}

// Writable declares that the agent state's units change the workspace (an
// implementer, not a scout or a judge). It is the definition's own fact
// about the step: a headless child of the state is started writable, under
// its CLI's automatic permission mode, where every other child may write
// only under the run's state dir.
func Writable() DispatchOption { return DispatchOption{field: dispatchWritable} }

// Network declares that the agent state's units need network access (such as
// web research, remote APIs, or fetching dependencies).
func Network() DispatchOption { return DispatchOption{field: dispatchNetwork} }

// Shell declares that the agent state's units need shell/command execution
// (such as running builds, tests, or linters).
func Shell() DispatchOption { return DispatchOption{field: dispatchShell} }

// Browser declares that the agent state's units need browser automation or
// web UI inspection.
func Browser() DispatchOption { return DispatchOption{field: dispatchBrowser} }

// ForkFrom declares that this state's single-shot headless units fork the
// session trajectory of upstream (an upstream Agent state in the same or an
// enclosing definition). Usable on Agent.Dispatch, Map.Dispatch, and
// SpawnGraph.Dispatch; when upstream has no compatible exited headless session,
// children fall back cleanly to a fresh session.
func ForkFrom(upstream State) DispatchOption {
	var n *node
	if upstream != nil {
		n = upstream.node()
	}
	return DispatchOption{field: dispatchForkFrom, forkFrom: n}
}

// MaxConcurrentForks caps concurrently active children per fork parent session
// by holding excess ready units in the hand-out queue until active forks finish.
func MaxConcurrentForks(n int) DispatchOption {
	return DispatchOption{field: dispatchMaxConcurrentForks, count: n}
}

// ForkShardSize targets at most n concurrent forks per parent session cache key.
// On harnesses whose ephemeral forks share a sticky cache key (ForkMeta.SharedCacheKeyForks),
// SeedShared automatically creates 1-turn persisted bridge shards of the completed
// upstream session so all children can run concurrently without cache-key contention.
func ForkShardSize(n int) DispatchOption {
	return DispatchOption{field: dispatchForkShardSize, count: n}
}

// MCPDefault resets this agent state to the harness's login-home MCP servers,
// overriding any lower-layer MCPNone, MCPOnly, or MCPAdd policy.
func MCPDefault() DispatchOption {
	return DispatchOption{field: dispatchMCP, mcp: MCPPolicy{Mode: MCPModeDefault}}
}

// MCPNone declares that this agent state requires no MCP servers, disabling
// login-home MCP servers and clearing any inherited MCP config or MinMCPTools.
func MCPNone() DispatchOption {
	return DispatchOption{field: dispatchMCP, mcp: MCPPolicy{Mode: MCPModeNone}}
}

// MCPOnly disables login-home MCP servers and loads only the MCP configuration
// file at path (absolute, or clean workspace-relative resolved against the run
// workspace at spawn time).
func MCPOnly(path string) DispatchOption {
	return DispatchOption{field: dispatchMCP, mcp: MCPPolicy{Mode: MCPModeOnly, Config: path}}
}

// MCPAdd keeps login-home MCP servers and adds the MCP configuration file at
// path (absolute, or clean workspace-relative resolved against the run
// workspace at spawn time).
func MCPAdd(path string) DispatchOption {
	return DispatchOption{field: dispatchMCP, mcp: MCPPolicy{Mode: MCPModeAdd, Config: path}}
}

// AllowedTools declares additional tool permission rules appended to this
// agent state's headless allow list (where the harness supports it).
func AllowedTools(rules ...string) DispatchOption {
	return DispatchOption{field: dispatchAllowedTools, list: slices.Clone(rules)}
}

// DisallowedTools declares tool permission rules explicitly denied on this
// agent state's headless launch (where the harness supports it).
func DisallowedTools(rules ...string) DispatchOption {
	return DispatchOption{field: dispatchDisallowedTools, list: slices.Clone(rules)}
}

// RequireMCPTools asserts that server is connected and exposes at least
// minCount tools in this agent state's headless initialization event. May be
// repeated for distinct servers on one Agent.Dispatch call. On harnesses
// without initialization tool-inventory visibility, the engine logs a
// DegradedHarnessCapability warning (and passes native server-required flags
// where supported) rather than failing the workflow.
func RequireMCPTools(server string, minCount int) DispatchOption {
	return DispatchOption{field: dispatchMinMCPTools, value: server, count: minCount}
}

// BuiltinTools restricts the built-in tool set on harnesses that support it
// (e.g. Claude `--tools`). Pass bare tool names (such as "Bash", "Read",
// "Grep"), or sole "default" (restores the harness default on merge) or sole
// "none" (disables all built-in tools).
func BuiltinTools(names ...string) DispatchOption {
	return DispatchOption{field: dispatchBuiltinTools, list: slices.Clone(names)}
}

// SkillsDefault resets this agent state to the harness's default slash
// commands and skills, overriding any lower-layer SkillsNone or DisableSkills.
func SkillsDefault() DispatchOption {
	return DispatchOption{field: dispatchSkills, skills: SkillPolicy{Mode: SkillModeDefault}}
}

// SkillsNone disables all slash commands / skills on harnesses that support a
// blanket disable flag (e.g. Claude and agy `--disable-slash-commands`), and
// clears any inherited lower-layer DisableSkills paths.
func SkillsNone() DispatchOption {
	return DispatchOption{field: dispatchSkills, skills: SkillPolicy{Mode: SkillModeNone}}
}

// DisableSkills declares SKILL.md paths to disable on harnesses that support
// per-path skill isolation (e.g. Codex `-c skills.config=...`). Paths may be
// absolute or clean workspace-relative paths resolved against the run
// workspace at spawn time.
func DisableSkills(paths ...string) DispatchOption {
	return DispatchOption{field: dispatchSkills, skills: SkillPolicy{Mode: SkillModeDisable, DisablePaths: slices.Clone(paths)}}
}

// NotesFile declares an opt-in visit-scoped scratch notes file for this agent
// state, allocated under the run's state directory (<RunDir>/scratch/notes/...).
// The path persists across retries of the same state visit, stays distinct
// across states and revisits/SendBack rounds, is writable even in read-only
// sandboxes, and is never recorded in SubmittedData.Artifacts or required on
// done.
func NotesFile(name string) DispatchOption {
	return DispatchOption{field: dispatchNotesFile, value: name}
}

// hintsOf folds the options; a repeated option is a lint problem, so which of
// its values wins does not matter.
func hintsOf(opts []DispatchOption) DispatchHints {
	var h DispatchHints
	for _, o := range opts {
		switch o.field {
		case dispatchModel:
			h.Model = o.value
		case dispatchEffort:
			h.Effort = o.value
		case dispatchAgentType:
			h.AgentType = o.value
		case dispatchStallAfter:
			h.StallAfter = o.dur
		case dispatchTier:
			h.Tier = Tier(o.value)
		case dispatchFamily:
			h.Family = Family(o.value)
		case dispatchWritable:
			h.Writable = true
		case dispatchNetwork:
			h.Network = true
		case dispatchShell:
			h.Shell = true
		case dispatchBrowser:
			h.Browser = true
		case dispatchForkFrom:
			if o.forkFrom != nil {
				h.ForkFrom = o.forkFrom.name
			}
		case dispatchMaxConcurrentForks:
			h.MaxConcurrentForks = o.count
		case dispatchForkShardSize:
			h.ForkShardSize = o.count
		}
	}
	return h
}

// toolPolicyOf extracts the canonicalized ToolPolicy declared in opts.
func toolPolicyOf(opts []DispatchOption) ToolPolicy {
	var p ToolPolicy
	for _, o := range opts {
		switch o.field {
		case dispatchMCP:
			p.MCP = o.mcp
		case dispatchAllowedTools:
			p.AllowedTools = append(p.AllowedTools, o.list...)
		case dispatchDisallowedTools:
			p.DisallowedTools = append(p.DisallowedTools, o.list...)
		case dispatchMinMCPTools:
			if o.value != "" && o.count > 0 {
				if p.MinMCPTools == nil {
					p.MinMCPTools = map[string]int{}
				}
				p.MinMCPTools[o.value] = o.count
			}
		case dispatchBuiltinTools:
			p.BuiltinTools = append(p.BuiltinTools, o.list...)
		case dispatchSkills:
			p.Skills = o.skills.Clone()
		}
	}
	return p.Canonical()
}

// notesFileOption returns the declared NotesFile relative name in opts, or "".
func notesFileOption(opts []DispatchOption) string {
	var name string
	for _, o := range opts {
		if o.field == dispatchNotesFile {
			name = o.value
		}
	}
	return name
}

func notesFileOf(n *node) string {
	if n == nil {
		return ""
	}
	return notesFileOption(n.kind.dispatchOptions())
}

func validateNotesFileName(name string) string {
	if name == "" {
		return "empty notes-file name"
	}
	if strings.TrimSpace(name) != name {
		return fmt.Sprintf("notes-file %q must not have leading or trailing whitespace", name)
	}
	if !utf8.ValidString(name) || hasControlByte(name) || strings.ContainsFunc(name, unicode.IsControl) {
		return fmt.Sprintf("notes-file %q contains invalid UTF-8 or control characters", name)
	}
	if filepath.IsAbs(name) || name == "." || name == ".." {
		return fmt.Sprintf("notes-file %q must be a clean relative file name", name)
	}
	for i := 0; i < len(name); i++ {
		if name[i] == '\\' {
			return fmt.Sprintf("notes-file %q must not contain backslashes", name)
		}
	}
	if !fs.ValidPath(name) {
		return fmt.Sprintf("notes-file %q is not a clean relative path", name)
	}
	return ""
}

// dispatchViewString renders opts for StateView.Dispatch, Render, and
// Def.Hash(), returning hintsOf(opts).String() unchanged when no ToolPolicy
// or NotesFile option is set.
func dispatchViewString(opts []DispatchOption) string {
	hs := hintsOf(opts).String()
	ts := toolPolicyOf(opts).String()
	ns := ""
	if nf := notesFileOption(opts); nf != "" {
		ns = "notes-file=" + strconv.Quote(nf)
	}
	var b strings.Builder
	for _, part := range []string{hs, ts, ns} {
		if part == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(part)
	}
	return b.String()
}

func dispatchOptionText(o DispatchOption) string {
	if s := dispatchViewString([]DispatchOption{o}); s != "" {
		return s
	}
	switch o.field {
	case dispatchModel:
		return "model"
	case dispatchEffort:
		return "effort"
	case dispatchAgentType:
		return "agent-type"
	case dispatchStallAfter:
		return "stall-after"
	case dispatchTier:
		return "tier"
	case dispatchFamily:
		return "family"
	case dispatchForkFrom:
		return "fork-from"
	case dispatchMaxConcurrentForks:
		return "max-concurrent-forks"
	case dispatchForkShardSize:
		return "fork-shard-size"
	case dispatchMCP:
		return "mcp"
	case dispatchAllowedTools:
		return "allowed-tools"
	case dispatchDisallowedTools:
		return "disallowed-tools"
	case dispatchMinMCPTools:
		return "min-mcp-tools"
	case dispatchBuiltinTools:
		return "builtin-tools"
	case dispatchSkills:
		return "skills"
	case dispatchNotesFile:
		return "notes-file"
	default:
		return "zero"
	}
}

var dispatchEfforts = []string{"low", "medium", "high", "xhigh", "max"}

// lintDispatch is RuleDispatchHint: an empty model or agent type, an effort
// outside the closed set, a non-positive stall threshold, invalid MCP/tool
// policy rules, a repeated option or a zero DispatchOption.
func lintDispatch(n *node, opts []DispatchOption) []Problem {
	var out []Problem
	seen := map[dispatchField]bool{}
	seenMinServers := map[string]bool{}
	var mcpMode MCPMode
	var allowed, disallowed []string
	for _, o := range opts {
		if o.field != dispatchMinMCPTools && seen[o.field] {
			out = append(out, n.problem(RuleDispatchHint, "dispatch option repeated: %s", dispatchOptionText(o)))
		}
		seen[o.field] = true
		switch o.field {
		case dispatchModel:
			if o.value == "" {
				out = append(out, n.problem(RuleDispatchHint, "empty model hint"))
			} else if why := validateModelName(o.value); why != "" {
				out = append(out, n.problem(RuleDispatchHint, "invalid model %q: %s", o.value, why))
			}
		case dispatchAgentType:
			if o.value == "" {
				out = append(out, n.problem(RuleDispatchHint, "empty agent type hint"))
			}
		case dispatchEffort:
			if !slices.Contains(dispatchEfforts, o.value) {
				out = append(out, n.problem(RuleDispatchHint, "effort %q is not one of %s", o.value, strings.Join(dispatchEfforts, ", ")))
			}
		case dispatchTier:
			if !slices.Contains(dispatchTiers, Tier(o.value)) {
				out = append(out, n.problem(RuleDispatchHint, "tier %q is not one of light, standard, strong, top", o.value))
			}
		case dispatchFamily:
			if why := familyProblem(Family(o.value)); why != "" {
				out = append(out, n.problem(RuleDispatchHint, "%s", why))
			}
		case dispatchStallAfter:
			if o.dur <= 0 {
				out = append(out, n.problem(RuleDispatchHint, "stall-after must be positive"))
			}
		case dispatchWritable, dispatchNetwork, dispatchShell, dispatchBrowser:
		case dispatchMCP:
			mcpMode = o.mcp.Mode
			if o.mcp.Mode == MCPModeOnly || o.mcp.Mode == MCPModeAdd {
				if why := harness.ValidatePolicyPath("mcp-config", o.mcp.Config, true); why != "" {
					out = append(out, n.problem(RuleDispatchHint, "%s", why))
				}
			}
		case dispatchAllowedTools:
			if len(o.list) == 0 {
				out = append(out, n.problem(RuleDispatchHint, "AllowedTools requires at least one rule"))
			}
			for _, r := range o.list {
				if why := harness.ValidateToolRule(r); why != "" {
					out = append(out, n.problem(RuleDispatchHint, "AllowedTools: %s", why))
					continue
				}
				allowed = append(allowed, r)
			}
		case dispatchDisallowedTools:
			if len(o.list) == 0 {
				out = append(out, n.problem(RuleDispatchHint, "DisallowedTools requires at least one rule"))
			}
			for _, r := range o.list {
				if why := harness.ValidateToolRule(r); why != "" {
					out = append(out, n.problem(RuleDispatchHint, "DisallowedTools: %s", why))
					continue
				}
				disallowed = append(disallowed, r)
			}
		case dispatchMinMCPTools:
			if err := form.CheckMCPServerName(o.value); err != nil {
				out = append(out, n.problem(RuleDispatchHint, "RequireMCPTools: %v", err))
			} else if seenMinServers[o.value] {
				out = append(out, n.problem(RuleDispatchHint, "RequireMCPTools server repeated: %q", o.value))
			} else {
				seenMinServers[o.value] = true
			}
			if o.count <= 0 {
				out = append(out, n.problem(RuleDispatchHint, "RequireMCPTools(%q): minCount must be positive (got %d)", o.value, o.count))
			}
		case dispatchBuiltinTools:
			if len(o.list) == 0 {
				out = append(out, n.problem(RuleDispatchHint, "BuiltinTools requires at least one tool name"))
			} else if err := form.CheckBuiltinTools(o.list); err != nil {
				out = append(out, n.problem(RuleDispatchHint, "BuiltinTools: %v", err))
			}
		case dispatchSkills:
			if o.skills.Mode == SkillModeDisable {
				if len(o.skills.DisablePaths) == 0 {
					out = append(out, n.problem(RuleDispatchHint, "DisableSkills requires at least one path"))
				}
				for _, sp := range o.skills.DisablePaths {
					if why := harness.ValidatePolicyPath("disable-skill", sp, true); why != "" {
						out = append(out, n.problem(RuleDispatchHint, "DisableSkills: %s", why))
					}
				}
			}
		case dispatchForkFrom:
			if o.forkFrom == nil {
				out = append(out, n.problem(RuleDispatchHint, "nil ForkFrom upstream state"))
			}
		case dispatchMaxConcurrentForks:
			if o.count < 1 {
				out = append(out, n.problem(RuleDispatchHint, "MaxConcurrentForks must be at least 1 (got %d)", o.count))
			}
		case dispatchForkShardSize:
			if o.count < 1 {
				out = append(out, n.problem(RuleDispatchHint, "ForkShardSize must be at least 1 (got %d)", o.count))
			}
		case dispatchNotesFile:
			if why := validateNotesFileName(o.value); why != "" {
				out = append(out, n.problem(RuleDispatchHint, "%s", why))
			}
		default:
			out = append(out, n.problem(RuleDispatchHint, "zero DispatchOption"))
		}
	}
	for _, r := range sortedUniqueStrings(allowed) {
		if slices.Contains(disallowed, r) {
			out = append(out, n.problem(RuleDispatchHint, "tool rule %q cannot appear in both AllowedTools and DisallowedTools", r))
		}
	}
	if mcpMode == MCPModeNone && seen[dispatchMinMCPTools] {
		out = append(out, n.problem(RuleDispatchHint, "RequireMCPTools cannot be combined with MCPNone"))
	}
	if fam := hintsOf(opts).Family; fam != "" && fam != FamilyOther {
		if hl := harness.HeadlessFor(string(fam)); hl != nil {
			for _, r := range sortedUniqueStrings(allowed) {
				if err := hl.ValidateToolRule(r); err != nil {
					out = append(out, n.problem(RuleDispatchHint, "AllowedTools for %s: %v", fam, err))
				}
			}
			for _, r := range sortedUniqueStrings(disallowed) {
				if err := hl.ValidateToolRule(r); err != nil {
					out = append(out, n.problem(RuleDispatchHint, "DisallowedTools for %s: %v", fam, err))
				}
			}
		}
	}
	return out
}

// lintCompositeDispatch checks DispatchOptions declared on a Map or SpawnGraph
// state, where only ForkFrom, MaxConcurrentForks, and ForkShardSize are permitted.
func lintCompositeDispatch(n *node, opts []DispatchOption) []Problem {
	out := lintDispatch(n, opts)
	for _, o := range opts {
		switch o.field {
		case 0, dispatchForkFrom, dispatchMaxConcurrentForks, dispatchForkShardSize:
		default:
			out = append(out, n.problem(RuleDispatchHint, "%s state Dispatch only accepts ForkFrom, MaxConcurrentForks, and ForkShardSize, got %s", n.kind.kindName(), dispatchOptionText(o)))
		}
	}
	return out
}

// familyProblem is why f is not a family a state can run on: empty, or a
// named harness with no headless launch (harness.Headless). FamilyOther is
// resolved per run and always lints.
func familyProblem(f Family) string {
	switch {
	case f == "":
		return "empty family hint"
	case f == FamilyOther:
		return ""
	case string(f) != harness.Canonical(string(f)):
		return fmt.Sprintf("family %q is not a canonical harness name (want %q)", f, harness.Canonical(string(f)))
	case harness.HeadlessFor(string(f)) == nil:
		return fmt.Sprintf("family %q: harness %s has no headless launch (have: %s)", f, f, strings.Join(headlessNames(), ", "))
	}
	return ""
}

// headlessNames are the harnesses with a headless launch.
func headlessNames() []string {
	var out []string
	for _, n := range harness.Names() {
		if harness.HeadlessFor(n) != nil {
			out = append(out, n)
		}
	}
	return out
}
