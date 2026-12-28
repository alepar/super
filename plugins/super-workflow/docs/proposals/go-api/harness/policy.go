package harness

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
)

// MCPMode selects how MCP servers are configured for a headless child launch.
type MCPMode string

const (
	// MCPInherit inherits the lower policy layer's MCP configuration.
	MCPInherit MCPMode = ""
	// MCPDefault explicitly resets to the harness's login-home MCP servers,
	// overriding any lower-layer MCPNone/MCPOnly/MCPAdd policy.
	MCPDefault MCPMode = "default"
	// MCPNone disables login-home MCP servers and clears any inherited
	// MCPConfig and MinMCPTools.
	MCPNone MCPMode = "none"
	// MCPOnly disables login-home MCP servers and loads only MCPPolicy.Config.
	MCPOnly MCPMode = "only"
	// MCPAdd keeps login-home MCP servers and adds MCPPolicy.Config.
	MCPAdd MCPMode = "add"
)

// MCPPolicy declares MCP server selection for one policy layer.
type MCPPolicy struct {
	Mode   MCPMode `json:"mode,omitempty"`
	Config string  `json:"config,omitempty"`
}

// IsZero reports whether m is unset (inherits lower layers).
func (m MCPPolicy) IsZero() bool {
	return m.Mode == MCPInherit && m.Config == ""
}

// DisablesLoginHome reports whether m suppresses login-home MCP servers.
func (m MCPPolicy) DisablesLoginHome() bool {
	return m.Mode == MCPNone || m.Mode == MCPOnly
}

// ConfigPath returns the active MCP config path when Mode is MCPOnly or MCPAdd.
func (m MCPPolicy) ConfigPath() string {
	if m.Mode == MCPOnly || m.Mode == MCPAdd {
		return m.Config
	}
	return ""
}

// String formats m canonically (empty when zero).
func (m MCPPolicy) String() string {
	switch m.Mode {
	case MCPDefault:
		return "default"
	case MCPNone:
		return "none"
	case MCPOnly:
		return "only:" + m.Config
	case MCPAdd:
		return "add:" + m.Config
	default:
		return ""
	}
}

// SkillMode selects how slash commands and skills are controlled on a headless
// child launch.
type SkillMode string

const (
	// SkillsInherit inherits the lower policy layer's skill configuration.
	SkillsInherit SkillMode = ""
	// SkillsDefault explicitly resets to the harness's default skills,
	// overriding any lower-layer SkillsNone or SkillsDisable policy.
	SkillsDefault SkillMode = "default"
	// SkillsNone disables all slash commands and skills where supported.
	SkillsNone SkillMode = "none"
	// SkillsDisable disables named SKILL.md paths where supported.
	SkillsDisable SkillMode = "disable"
)

// SkillPolicy declares skill/slash-command controls for one policy layer.
type SkillPolicy struct {
	Mode         SkillMode `json:"mode,omitempty"`
	DisablePaths []string  `json:"disablePaths,omitempty"`
}

// IsZero reports whether s is unset (inherits lower layers).
func (s SkillPolicy) IsZero() bool {
	return s.Mode == SkillsInherit && len(s.DisablePaths) == 0
}

// DisabledPaths returns the disabled SKILL.md paths when Mode is SkillsDisable.
func (s SkillPolicy) DisabledPaths() []string {
	if s.Mode == SkillsDisable {
		return s.DisablePaths
	}
	return nil
}

// Clone returns a deep copy of s.
func (s SkillPolicy) Clone() SkillPolicy {
	return SkillPolicy{
		Mode:         s.Mode,
		DisablePaths: slices.Clone(s.DisablePaths),
	}
}

// ToolPolicy declares per-run, per-state, per-node, or per-role MCP, skill,
// built-in tool, and tool-permission overrides for headless child launches.
//
// Owns: the single shared policy value carried across wf definitions,
// HeadlessConfig, HeadlessSpawn, and Headless.ToolPrefixKey, plus legacy JSON
// decoding for pre-v0.39 journals (noMCP, mcpConfig, noSkills, disabledSkillPaths).
type ToolPolicy struct {
	MCP             MCPPolicy      `json:"mcp,omitzero"`
	Skills          SkillPolicy    `json:"skills,omitzero"`
	BuiltinTools    []string       `json:"builtinTools,omitempty"`
	AllowedTools    []string       `json:"allowedTools,omitempty"`
	DisallowedTools []string       `json:"disallowedTools,omitempty"`
	MinMCPTools     map[string]int `json:"minMCPTools,omitempty"`
}

// UnmarshalJSON decodes both the canonical v0.39+ ToolPolicy JSON and legacy
// pre-v0.39 flat fields (noMCP, mcpConfig, noSkills, disabledSkillPaths).
func (p *ToolPolicy) UnmarshalJSON(data []byte) error {
	type wire struct {
		MCP             MCPPolicy      `json:"mcp"`
		Skills          SkillPolicy    `json:"skills"`
		BuiltinTools    []string       `json:"builtinTools"`
		AllowedTools    []string       `json:"allowedTools"`
		DisallowedTools []string       `json:"disallowedTools"`
		MinMCPTools     map[string]int `json:"minMCPTools"`

		// Legacy pre-v0.39 flat JSON fields (decoded when mcp/skills are zero).
		NoMCP              bool     `json:"noMCP"`
		MCPConfig          string   `json:"mcpConfig"`
		NoSkills           bool     `json:"noSkills"`
		DisabledSkillPaths []string `json:"disabledSkillPaths"`
	}
	var w wire
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	out := ToolPolicy{
		MCP:             w.MCP,
		Skills:          w.Skills,
		BuiltinTools:    w.BuiltinTools,
		AllowedTools:    w.AllowedTools,
		DisallowedTools: w.DisallowedTools,
		MinMCPTools:     w.MinMCPTools,
	}
	if out.MCP.IsZero() {
		switch {
		case w.NoMCP && w.MCPConfig != "":
			out.MCP = MCPPolicy{Mode: MCPOnly, Config: w.MCPConfig}
		case w.NoMCP:
			out.MCP = MCPPolicy{Mode: MCPNone}
		case w.MCPConfig != "":
			out.MCP = MCPPolicy{Mode: MCPAdd, Config: w.MCPConfig}
		}
	}
	if out.Skills.IsZero() {
		switch {
		case w.NoSkills:
			out.Skills = SkillPolicy{Mode: SkillsNone}
		case len(w.DisabledSkillPaths) > 0:
			out.Skills = SkillPolicy{Mode: SkillsDisable, DisablePaths: w.DisabledSkillPaths}
		}
	}
	*p = out
	return nil
}

// IsZero reports whether p declares no MCP, skill, built-in tool, or
// tool-permission overrides.
func (p ToolPolicy) IsZero() bool {
	return p.MCP.IsZero() && p.Skills.IsZero() &&
		len(p.BuiltinTools) == 0 && len(p.AllowedTools) == 0 &&
		len(p.DisallowedTools) == 0 && len(p.MinMCPTools) == 0
}

// Clone returns a deep copy of p.
func (p ToolPolicy) Clone() ToolPolicy {
	var minMCP map[string]int
	if len(p.MinMCPTools) > 0 {
		minMCP = maps.Clone(p.MinMCPTools)
	}
	return ToolPolicy{
		MCP:             p.MCP,
		Skills:          p.Skills.Clone(),
		BuiltinTools:    slices.Clone(p.BuiltinTools),
		AllowedTools:    slices.Clone(p.AllowedTools),
		DisallowedTools: slices.Clone(p.DisallowedTools),
		MinMCPTools:     minMCP,
	}
}

func canonicalMinMCPTools(in map[string]int) map[string]int {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]int, len(in))
	for k, v := range in {
		if k != "" && v > 0 {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Canonical returns a normalized copy of p with sorted, deduplicated slices and
// positive MinMCPTools entries.
func (p ToolPolicy) Canonical() ToolPolicy {
	sk := p.Skills
	if sk.Mode == SkillsDisable {
		sk.DisablePaths = canonicalSortedNonEmpty(sk.DisablePaths)
	} else {
		sk.DisablePaths = nil
	}
	mcp := p.MCP
	if mcp.Mode != MCPOnly && mcp.Mode != MCPAdd {
		mcp.Config = ""
	}
	return ToolPolicy{
		MCP:             mcp,
		Skills:          sk,
		BuiltinTools:    canonicalSortedNonEmpty(p.BuiltinTools),
		AllowedTools:    canonicalSortedNonEmpty(p.AllowedTools),
		DisallowedTools: canonicalSortedNonEmpty(p.DisallowedTools),
		MinMCPTools:     canonicalMinMCPTools(p.MinMCPTools),
	}
}

// String is the canonical rendering of p for StateView.Dispatch, Render, and
// Def.Hash(): fixed field order, empty fields omitted, paths and rules quoted.
func (p ToolPolicy) String() string {
	c := p.Canonical()
	if c.IsZero() {
		return ""
	}
	var b strings.Builder
	writeField := func(s string) {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(s)
	}
	switch c.MCP.Mode {
	case MCPDefault:
		writeField("mcp=default")
	case MCPNone:
		writeField("mcp=none")
	case MCPOnly:
		writeField("mcp=only:" + strconv.Quote(c.MCP.Config))
	case MCPAdd:
		writeField("mcp=add:" + strconv.Quote(c.MCP.Config))
	}
	writeQuotedSlice := func(key string, items []string) {
		if len(items) == 0 {
			return
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(key)
		b.WriteString("=[")
		for i, r := range items {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.Quote(r))
		}
		b.WriteByte(']')
	}
	writeQuotedSlice("allowed-tools", c.AllowedTools)
	writeQuotedSlice("disallowed-tools", c.DisallowedTools)
	if len(c.MinMCPTools) > 0 {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString("min-mcp-tools=[")
		for i, srv := range slices.Sorted(maps.Keys(c.MinMCPTools)) {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.Quote(srv))
			b.WriteByte('=')
			b.WriteString(strconv.Itoa(c.MinMCPTools[srv]))
		}
		b.WriteByte(']')
	}
	writeQuotedSlice("builtin-tools", c.BuiltinTools)
	switch c.Skills.Mode {
	case SkillsDefault:
		writeField("skills=default")
	case SkillsNone:
		writeField("skills=none")
	case SkillsDisable:
		writeQuotedSlice("disable-skills", c.Skills.DisablePaths)
	}
	return b.String()
}

// DefaultPrefixKey returns a canonical signature of the fields of p that alter
// a headless child's prompt prefix when no harness adapter is available.
func (p ToolPolicy) DefaultPrefixKey() string {
	disallowed := canonicalSortedNonEmpty(p.DisallowedTools)
	builtin := canonicalSortedNonEmpty(p.BuiltinTools)
	if len(builtin) == 1 && builtin[0] == form.BuiltinToolsDefault {
		builtin = nil
	}
	disabledSkills := canonicalSortedNonEmpty(p.Skills.DisabledPaths())
	noMCP := p.MCP.DisablesLoginHome()
	mcpCfg := p.MCP.ConfigPath()
	noSkills := p.Skills.Mode == SkillsNone
	if !noMCP && mcpCfg == "" && len(disallowed) == 0 && len(builtin) == 0 && !noSkills && len(disabledSkills) == 0 {
		return ""
	}
	var b strings.Builder
	writeField := func(s string) {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(s)
	}
	if noMCP {
		writeField("no-mcp")
	}
	if mcpCfg != "" {
		writeField("mcp-config=" + strconv.Quote(mcpCfg))
	}
	writeQuotedSlice := func(key string, items []string) {
		if len(items) == 0 {
			return
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(key)
		b.WriteString("=[")
		for i, r := range items {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.Quote(r))
		}
		b.WriteByte(']')
	}
	writeQuotedSlice("disallowed-tools", disallowed)
	writeQuotedSlice("builtin-tools", builtin)
	if noSkills {
		writeField("no-skills")
	}
	writeQuotedSlice("disable-skills", disabledSkills)
	return b.String()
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

// Merge overlays overlay onto p:
//   - MCP: non-empty overlay.MCP.Mode replaces p.MCP; MCPNone also clears
//     inherited MinMCPTools; MCPDefault resets MCP to default.
//   - Skills: SkillsNone / SkillsDefault replaces p.Skills; SkillsDisable
//     appends uniquely onto an existing SkillsDisable or replaces lower modes.
//   - BuiltinTools: non-empty overlay replaces p.BuiltinTools; sole "default"
//     resets BuiltinTools to nil.
//   - AllowedTools, DisallowedTools, and MinMCPTools merge additively.
func (p ToolPolicy) Merge(overlay ToolPolicy) ToolPolicy {
	out := p.Clone()
	switch overlay.MCP.Mode {
	case MCPNone:
		out.MCP = MCPPolicy{Mode: MCPNone}
		out.MinMCPTools = nil
	case MCPDefault:
		out.MCP = MCPPolicy{Mode: MCPDefault}
	case MCPOnly:
		out.MCP = MCPPolicy{Mode: MCPOnly, Config: overlay.MCP.Config}
	case MCPAdd:
		out.MCP = MCPPolicy{Mode: MCPAdd, Config: overlay.MCP.Config}
	}
	switch overlay.Skills.Mode {
	case SkillsNone:
		out.Skills = SkillPolicy{Mode: SkillsNone}
	case SkillsDefault:
		out.Skills = SkillPolicy{Mode: SkillsDefault}
	case SkillsDisable:
		if out.Skills.Mode == SkillsDisable {
			out.Skills.DisablePaths = appendUniqueStrings(out.Skills.DisablePaths, overlay.Skills.DisablePaths)
		} else {
			out.Skills = SkillPolicy{
				Mode:         SkillsDisable,
				DisablePaths: appendUniqueStrings(nil, overlay.Skills.DisablePaths),
			}
		}
	}
	if len(overlay.BuiltinTools) > 0 {
		if len(overlay.BuiltinTools) == 1 && overlay.BuiltinTools[0] == form.BuiltinToolsDefault {
			out.BuiltinTools = nil
		} else {
			out.BuiltinTools = appendUniqueStrings(nil, overlay.BuiltinTools)
		}
	}
	out.AllowedTools = appendUniqueStrings(out.AllowedTools, overlay.AllowedTools)
	out.DisallowedTools = appendUniqueStrings(out.DisallowedTools, overlay.DisallowedTools)
	for _, srv := range slices.Sorted(maps.Keys(overlay.MinMCPTools)) {
		if n := overlay.MinMCPTools[srv]; n > 0 {
			if out.MinMCPTools == nil {
				out.MinMCPTools = map[string]int{}
			}
			out.MinMCPTools[srv] = n
		}
	}
	if len(out.MinMCPTools) == 0 {
		out.MinMCPTools = nil
	}
	return out
}

func hasControlByte(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

// ValidateToolRule checks basic syntax for a tool permission rule.
func ValidateToolRule(rule string) string {
	if err := validateBasicToolRule(rule); err != nil {
		return err.Error()
	}
	return ""
}

// ValidatePolicyPath checks a clean absolute or (when allowRelative is true)
// clean forward-slash workspace-relative path for MCPConfig or DisableSkills.
func ValidatePolicyPath(kind, p string, allowRelative bool) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return fmt.Sprintf("empty %s path", kind)
	}
	if trimmed != p {
		return fmt.Sprintf("%s %q must not have leading or trailing whitespace", kind, p)
	}
	if trimmed[0] == '-' {
		return fmt.Sprintf("%s %q must not start with '-'", kind, p)
	}
	if !utf8.ValidString(p) || hasControlByte(p) {
		return fmt.Sprintf("%s %q contains invalid UTF-8 or control characters", kind, p)
	}
	if filepath.IsAbs(p) {
		return ""
	}
	if !allowRelative {
		return fmt.Sprintf("%s %q must be an absolute path", kind, p)
	}
	for i := 0; i < len(p); i++ {
		if p[i] == '\\' {
			return fmt.Sprintf("%s %q must use clean forward-slash workspace-relative paths", kind, p)
		}
	}
	if p == "." || !fs.ValidPath(p) {
		return fmt.Sprintf("%s %q is not a clean workspace-relative path", kind, p)
	}
	return ""
}

// Validate checks p for structural validity. When allowRelative is true,
// MCP.Config and Skills.DisablePaths may be clean workspace-relative paths;
// otherwise they must be absolute.
func (p ToolPolicy) Validate(allowRelative bool) string {
	switch p.MCP.Mode {
	case MCPInherit:
		if p.MCP.Config != "" {
			return "mcp config path requires mode \"only\" or \"add\""
		}
	case MCPDefault, MCPNone:
		if p.MCP.Config != "" {
			return fmt.Sprintf("mcp mode %q must not specify a config path", p.MCP.Mode)
		}
	case MCPOnly, MCPAdd:
		if why := ValidatePolicyPath("mcp-config", p.MCP.Config, allowRelative); why != "" {
			return why
		}
	default:
		return fmt.Sprintf("unknown mcp mode %q (want: default, none, only, add)", p.MCP.Mode)
	}
	switch p.Skills.Mode {
	case SkillsInherit:
		if len(p.Skills.DisablePaths) > 0 {
			return "disabled skill paths require skills mode \"disable\""
		}
	case SkillsDefault, SkillsNone:
		if len(p.Skills.DisablePaths) > 0 {
			return fmt.Sprintf("skills mode %q must not specify disabled skill paths", p.Skills.Mode)
		}
	case SkillsDisable:
		if len(p.Skills.DisablePaths) == 0 {
			return "skills mode \"disable\" requires at least one skill path"
		}
		for _, sp := range p.Skills.DisablePaths {
			if why := ValidatePolicyPath("disable-skill", sp, allowRelative); why != "" {
				return why
			}
		}
	default:
		return fmt.Sprintf("unknown skills mode %q (want: default, none, disable)", p.Skills.Mode)
	}
	if len(p.BuiltinTools) > 0 {
		if err := form.CheckBuiltinTools(p.BuiltinTools); err != nil {
			return err.Error()
		}
	}
	for _, r := range p.AllowedTools {
		if err := validateBasicToolRule(r); err != nil {
			return err.Error()
		}
	}
	for _, r := range p.DisallowedTools {
		if err := validateBasicToolRule(r); err != nil {
			return err.Error()
		}
	}
	for _, a := range p.AllowedTools {
		if slices.Contains(p.DisallowedTools, a) {
			return fmt.Sprintf("tool rule %q cannot appear in both allowed and disallowed tools", a)
		}
	}
	if len(p.MinMCPTools) > 0 {
		if p.MCP.Mode == MCPNone {
			return "min-mcp-tools cannot be combined with mcp=none"
		}
		for _, srv := range slices.Sorted(maps.Keys(p.MinMCPTools)) {
			if err := form.CheckMCPServerName(srv); err != nil {
				return fmt.Sprintf("min-mcp-tools server %q: %v", srv, err)
			}
			if p.MinMCPTools[srv] <= 0 {
				return fmt.Sprintf("min-mcp-tools for %q must be > 0 (got %d)", srv, p.MinMCPTools[srv])
			}
		}
	}
	return ""
}
