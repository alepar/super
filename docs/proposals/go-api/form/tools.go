package form

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// BuiltinToolsDefault is the sole-element sentinel that restores the
	// harness default built-in tool set on merge.
	BuiltinToolsDefault = "default"
	// BuiltinToolsNone is the sole-element sentinel that disables all built-in
	// tools on harnesses that support it (e.g. Claude `--tools ""`).
	BuiltinToolsNone = "none"
)

var (
	// ErrNotBuiltinToolName is the refusal of an invalid bare built-in tool name.
	ErrNotBuiltinToolName = errors.New("invalid built-in tool name")
	// ErrNotBuiltinToolsFlag is the refusal of an invalid built-in tools flag list.
	ErrNotBuiltinToolsFlag = errors.New("want comma-separated built-in tool names (or \"default\" or \"none\")")
	// ErrNotRoleBuiltinToolsFlag is the refusal of a string not in <role>=<tool1[,tool2...]> form.
	ErrNotRoleBuiltinToolsFlag = errors.New("want <role>=<tool1[,tool2...]>")
	// ErrNotMCPPolicyFlag is the refusal of a string not in default|none|only:<abs-path>|add:<abs-path> form.
	ErrNotMCPPolicyFlag = errors.New("want default, none, only:<absolute-path>, or add:<absolute-path>")
	// ErrNotRoleMCPPolicyFlag is the refusal of a string not in <role>=<default|none|only:<abs-path>|add:<abs-path>> form.
	ErrNotRoleMCPPolicyFlag = errors.New("want <role>=<default|none|only:<absolute-path>|add:<absolute-path>>")
	// ErrNotSkillsFlag is the refusal of a string not in default|none|disable:<abs-path> form.
	ErrNotSkillsFlag = errors.New("want default, none, or disable:<absolute-path>")
	// ErrNotRoleSkillsFlag is the refusal of a string not in <role>=<default|none|disable:<abs-path>> form.
	ErrNotRoleSkillsFlag = errors.New("want <role>=<default|none|disable:<absolute-path>>")
)

// BuiltinToolName is the grammar of one bare built-in tool identifier (or one
// of the sentinels "default" / "none").
type BuiltinToolName struct{}

func (BuiltinToolName) Name() string { return "builtin-tool-name" }
func (BuiltinToolName) Samples() []string {
	return []string{"Bash", "Read", "Grep", "Glob", BuiltinToolsDefault, BuiltinToolsNone}
}

func (BuiltinToolName) Check(s string) error {
	return CheckBuiltinToolName(s)
}

// CheckBuiltinToolName validates one bare built-in tool name: non-empty, valid
// UTF-8, no leading '-', no whitespace/commas/control characters, and no
// permission-pattern parentheses '(' or ')'.
func CheckBuiltinToolName(s string) error {
	if s == "" {
		return fmt.Errorf("%w: empty tool name", ErrNotBuiltinToolName)
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("%w: invalid UTF-8", ErrNotBuiltinToolName)
	}
	if s[0] == '-' {
		return fmt.Errorf("%w: %q must not start with '-'", ErrNotBuiltinToolName, s)
	}
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: %q contains whitespace or control characters", ErrNotBuiltinToolName, s)
		}
		if r == ',' || r == '(' || r == ')' {
			return fmt.Errorf("%w: %q must be a bare tool name (no commas or parentheses)", ErrNotBuiltinToolName, s)
		}
	}
	return nil
}

// CheckBuiltinTools validates a slice of built-in tool names: every entry must
// satisfy CheckBuiltinToolName, and the sentinels "default" and "none" are
// valid only as a sole element.
func CheckBuiltinTools(names []string) error {
	for _, name := range names {
		if err := CheckBuiltinToolName(name); err != nil {
			return err
		}
	}
	if len(names) > 1 {
		for _, name := range names {
			if name == BuiltinToolsDefault || name == BuiltinToolsNone {
				return fmt.Errorf("%w: sentinel %q must be the sole element", ErrNotBuiltinToolName, name)
			}
		}
	}
	return nil
}

// BuiltinToolsFlag is the CLI flag grammar "<tool1>[,<tool2>...]" (or sole
// "default" / "none") for --headless-builtin-tools.
type BuiltinToolsFlag struct{}

func (BuiltinToolsFlag) Name() string { return "builtin-tools-flag" }
func (BuiltinToolsFlag) Samples() []string {
	return []string{"Bash,Read,Grep", "Read", BuiltinToolsDefault, BuiltinToolsNone}
}

func (BuiltinToolsFlag) Check(s string) error {
	_, err := ParseBuiltinToolsFlag(s)
	return err
}

// ParseBuiltinToolsFlag parses a comma-separated list of bare built-in tool
// names (or sole "default" / "none").
func ParseBuiltinToolsFlag(s string) ([]string, error) {
	if s == "" || !utf8.ValidString(s) {
		return nil, fmt.Errorf("%w: got %q", ErrNotBuiltinToolsFlag, s)
	}
	parts := strings.Split(s, ",")
	if err := CheckBuiltinTools(parts); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNotBuiltinToolsFlag, err)
	}
	return parts, nil
}

// FormatBuiltinToolsFlag formats built-in tool names as a comma-separated list.
func FormatBuiltinToolsFlag(names []string) string {
	return strings.Join(names, ",")
}

// RoleBuiltinToolsFlag is the CLI flag grammar "<role>=<tool1[,tool2...]>" for
// --headless-role-builtin-tools.
type RoleBuiltinToolsFlag struct{}

func (RoleBuiltinToolsFlag) Name() string { return "role-builtin-tools-flag" }
func (RoleBuiltinToolsFlag) Samples() []string {
	return []string{"scout=Read,Grep,Glob", "main/Judge=none", "worker=default"}
}

func (RoleBuiltinToolsFlag) Check(s string) error {
	_, _, err := ParseRoleBuiltinToolsFlag(s)
	return err
}

// ParseRoleBuiltinToolsFlag parses "<role>=<tool1[,tool2...]>".
func ParseRoleBuiltinToolsFlag(s string) (role string, names []string, err error) {
	r, rest, found := strings.Cut(s, "=")
	if !found || !validRoleToken(r) {
		return "", nil, fmt.Errorf("%w: got %q", ErrNotRoleBuiltinToolsFlag, s)
	}
	names, err = ParseBuiltinToolsFlag(rest)
	if err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrNotRoleBuiltinToolsFlag, err)
	}
	return r, names, nil
}

// FormatRoleBuiltinToolsFlag formats role and names as "<role>=<tool1[,tool2...]>".
func FormatRoleBuiltinToolsFlag(role string, names []string) string {
	return role + "=" + FormatBuiltinToolsFlag(names)
}

func validAbsPolicyPath(p string) bool {
	trimmed := strings.TrimSpace(p)
	return trimmed != "" && trimmed == p && p[0] != '-' && utf8.ValidString(p) && !hasControl(p) && filepath.IsAbs(p)
}

// MCPPolicyFlag is the CLI/TOML grammar for unified MCP policy selection:
// "default", "none", "only:<absolute-path>", or "add:<absolute-path>".
type MCPPolicyFlag struct{}

func (MCPPolicyFlag) Name() string { return "mcp-policy-flag" }
func (MCPPolicyFlag) Samples() []string {
	return []string{"default", "none", "only:/etc/mcp.json", "add:/ws/extra-mcp.json"}
}

func (MCPPolicyFlag) Check(s string) error {
	_, _, err := ParseMCPPolicyFlag(s)
	return err
}

// ParseMCPPolicyFlag parses "default", "none", "only:<abs-path>", or "add:<abs-path>".
func ParseMCPPolicyFlag(s string) (mode, path string, err error) {
	switch s {
	case "default", "none":
		return s, "", nil
	}
	if p, ok := strings.CutPrefix(s, "only:"); ok && validAbsPolicyPath(p) {
		return "only", p, nil
	}
	if p, ok := strings.CutPrefix(s, "add:"); ok && validAbsPolicyPath(p) {
		return "add", p, nil
	}
	return "", "", fmt.Errorf("%w: got %q", ErrNotMCPPolicyFlag, s)
}

// FormatMCPPolicyFlag formats an MCP policy mode and optional path.
func FormatMCPPolicyFlag(mode, path string) string {
	switch mode {
	case "only", "add":
		return mode + ":" + path
	default:
		return mode
	}
}

// RoleMCPPolicyFlag is the CLI flag grammar "<role>=<default|none|only:<abs>|add:<abs>>"
// for --headless-role-mcp.
type RoleMCPPolicyFlag struct{}

func (RoleMCPPolicyFlag) Name() string { return "role-mcp-policy-flag" }
func (RoleMCPPolicyFlag) Samples() []string {
	return []string{"judge=none", "scout=default", "main/Code=only:/etc/mcp.json", "worker=add:/ws/mcp.json"}
}

func (RoleMCPPolicyFlag) Check(s string) error {
	_, _, _, err := ParseRoleMCPPolicyFlag(s)
	return err
}

// ParseRoleMCPPolicyFlag parses "<role>=<default|none|only:<abs-path>|add:<abs-path>>".
func ParseRoleMCPPolicyFlag(s string) (role, mode, path string, err error) {
	r, rest, found := strings.Cut(s, "=")
	if !found || !validRoleToken(r) {
		return "", "", "", fmt.Errorf("%w: got %q", ErrNotRoleMCPPolicyFlag, s)
	}
	mode, path, err = ParseMCPPolicyFlag(rest)
	if err != nil {
		return "", "", "", fmt.Errorf("%w: %v", ErrNotRoleMCPPolicyFlag, err)
	}
	return r, mode, path, nil
}

// FormatRoleMCPPolicyFlag formats role, mode, and optional path.
func FormatRoleMCPPolicyFlag(role, mode, path string) string {
	return role + "=" + FormatMCPPolicyFlag(mode, path)
}

// SkillsFlag is the CLI/TOML grammar for unified skill policy selection:
// "default", "none", or "disable:<absolute-path>".
type SkillsFlag struct{}

func (SkillsFlag) Name() string { return "skills-flag" }
func (SkillsFlag) Samples() []string {
	return []string{"default", "none", "disable:/workspace/skills/heavy/SKILL.md"}
}

func (SkillsFlag) Check(s string) error {
	_, _, err := ParseSkillsFlag(s)
	return err
}

// ParseSkillsFlag parses "default", "none", or "disable:<abs-path>".
func ParseSkillsFlag(s string) (mode, path string, err error) {
	switch s {
	case "default", "none":
		return s, "", nil
	}
	if p, ok := strings.CutPrefix(s, "disable:"); ok && validAbsPolicyPath(p) {
		return "disable", p, nil
	}
	return "", "", fmt.Errorf("%w: got %q", ErrNotSkillsFlag, s)
}

// FormatSkillsFlag formats a skills mode and optional path.
func FormatSkillsFlag(mode, path string) string {
	if mode == "disable" {
		return "disable:" + path
	}
	return mode
}

// RoleSkillsFlag is the CLI flag grammar "<role>=<default|none|disable:<abs-path>>"
// for --headless-role-skills.
type RoleSkillsFlag struct{}

func (RoleSkillsFlag) Name() string { return "role-skills-flag" }
func (RoleSkillsFlag) Samples() []string {
	return []string{"judge=none", "worker=default", "scout=disable:/workspace/skills/heavy/SKILL.md"}
}

func (RoleSkillsFlag) Check(s string) error {
	_, _, _, err := ParseRoleSkillsFlag(s)
	return err
}

// ParseRoleSkillsFlag parses "<role>=<default|none|disable:<abs-path>>".
func ParseRoleSkillsFlag(s string) (role, mode, path string, err error) {
	r, rest, found := strings.Cut(s, "=")
	if !found || !validRoleToken(r) {
		return "", "", "", fmt.Errorf("%w: got %q", ErrNotRoleSkillsFlag, s)
	}
	mode, path, err = ParseSkillsFlag(rest)
	if err != nil {
		return "", "", "", fmt.Errorf("%w: %v", ErrNotRoleSkillsFlag, err)
	}
	return r, mode, path, nil
}

// FormatRoleSkillsFlag formats role, mode, and optional path.
func FormatRoleSkillsFlag(role, mode, path string) string {
	return role + "=" + FormatSkillsFlag(mode, path)
}

func init() {
	Register[BuiltinToolName]()
	Register[BuiltinToolsFlag]()
	Register[RoleBuiltinToolsFlag]()
	Register[MCPPolicyFlag]()
	Register[RoleMCPPolicyFlag]()
	Register[SkillsFlag]()
	Register[RoleSkillsFlag]()
}
