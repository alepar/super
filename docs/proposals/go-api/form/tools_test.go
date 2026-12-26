package form_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
)

func TestBuiltinToolNameAndFlags(t *testing.T) {
	for _, ok := range []string{"Bash", "Read", "Grep", "Glob", "WebSearch", "default", "none"} {
		if err := form.CheckBuiltinToolName(ok); err != nil {
			t.Errorf("CheckBuiltinToolName(%q) = %v, want nil", ok, err)
		}
		got, err := form.Parse[form.BuiltinToolName](ok)
		if err != nil || got.String() != ok {
			t.Errorf("Parse[BuiltinToolName](%q) = (%q, %v)", ok, got, err)
		}
	}

	for _, bad := range []string{
		"",
		"-tools",
		"--bad",
		"Bash(git *)",
		"Read)",
		"(Read",
		"Bash Read",
		"Bash,Read",
		"Read\t",
		"Read\n",
		"Read\x00",
		"bad\xff",
	} {
		err := form.CheckBuiltinToolName(bad)
		if err == nil {
			t.Errorf("CheckBuiltinToolName(%q) accepted, want error", bad)
			continue
		}
		if !errors.Is(err, form.ErrNotBuiltinToolName) {
			t.Errorf("CheckBuiltinToolName(%q) err = %v, want ErrNotBuiltinToolName", bad, err)
		}
	}

	for _, tc := range []struct {
		raw  string
		want []string
	}{
		{"Read", []string{"Read"}},
		{"Bash,Read,Grep", []string{"Bash", "Read", "Grep"}},
		{"default", []string{"default"}},
		{"none", []string{"none"}},
	} {
		got, err := form.ParseBuiltinToolsFlag(tc.raw)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Fatalf("ParseBuiltinToolsFlag(%q) = (%v, %v), want (%v, nil)", tc.raw, got, err, tc.want)
		}
		if formatted := form.FormatBuiltinToolsFlag(got); formatted != tc.raw {
			t.Errorf("FormatBuiltinToolsFlag(%v) = %q, want %q", got, formatted, tc.raw)
		}
		if p, err := form.Parse[form.BuiltinToolsFlag](tc.raw); err != nil || p.String() != tc.raw {
			t.Errorf("Parse[BuiltinToolsFlag](%q) = (%q, %v)", tc.raw, p, err)
		}
	}

	for _, bad := range []string{
		"",
		",",
		"Read,",
		",Read",
		"Read,,Grep",
		"default,Read",
		"Read,default",
		"none,Read",
		"Read,none",
		"default,none",
		"default,default",
		"none,none",
		"Bash(git *)",
		"-x",
		"Read, Grep",
	} {
		if _, err := form.ParseBuiltinToolsFlag(bad); !errors.Is(err, form.ErrNotBuiltinToolsFlag) {
			t.Errorf("ParseBuiltinToolsFlag(%q) err = %v, want ErrNotBuiltinToolsFlag", bad, err)
		}
	}
}

func TestRoleBuiltinToolsFlags(t *testing.T) {
	for _, tc := range []struct {
		raw   string
		role  string
		names []string
	}{
		{"scout=Read,Grep", "scout", []string{"Read", "Grep"}},
		{"main/Judge=none", "main/Judge", []string{"none"}},
		{"worker=default", "worker", []string{"default"}},
	} {
		role, names, err := form.ParseRoleBuiltinToolsFlag(tc.raw)
		if err != nil || role != tc.role || !slices.Equal(names, tc.names) {
			t.Fatalf("ParseRoleBuiltinToolsFlag(%q) = (%q, %v, %v)", tc.raw, role, names, err)
		}
		if formatted := form.FormatRoleBuiltinToolsFlag(role, names); formatted != tc.raw {
			t.Errorf("FormatRoleBuiltinToolsFlag = %q, want %q", formatted, tc.raw)
		}
		if p, err := form.Parse[form.RoleBuiltinToolsFlag](tc.raw); err != nil || p.String() != tc.raw {
			t.Errorf("Parse[RoleBuiltinToolsFlag](%q) = (%q, %v)", tc.raw, p, err)
		}
	}
	for _, bad := range []string{
		"",
		"scout",
		"=Read",
		"scout=",
		"bad role=Read",
		"scout=default,Read",
		"scout=none,Bash",
		"scout=Bash(git *)",
	} {
		if _, _, err := form.ParseRoleBuiltinToolsFlag(bad); !errors.Is(err, form.ErrNotRoleBuiltinToolsFlag) {
			t.Errorf("ParseRoleBuiltinToolsFlag(%q) err = %v, want ErrNotRoleBuiltinToolsFlag", bad, err)
		}
	}
}

func TestMCPAndSkillsPolicyFlags(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		mode string
		path string
	}{
		{"default", "default", ""},
		{"none", "none", ""},
		{"only:/etc/mcp.json", "only", "/etc/mcp.json"},
		{"add:/ws/my mcp.json", "add", "/ws/my mcp.json"},
	} {
		mode, path, err := form.ParseMCPPolicyFlag(tc.raw)
		if err != nil || mode != tc.mode || path != tc.path {
			t.Fatalf("ParseMCPPolicyFlag(%q) = (%q, %q, %v)", tc.raw, mode, path, err)
		}
		if got := form.FormatMCPPolicyFlag(mode, path); got != tc.raw {
			t.Errorf("FormatMCPPolicyFlag = %q, want %q", got, tc.raw)
		}
		if p, err := form.Parse[form.MCPPolicyFlag](tc.raw); err != nil || p.String() != tc.raw {
			t.Errorf("Parse[MCPPolicyFlag](%q) = (%q, %v)", tc.raw, p, err)
		}
	}
	for _, bad := range []string{
		"", "strict:/abs.json", "only:", "add:", "only:rel/mcp.json",
		"add: /abs.json", "only:/abs.json ", "only:-/abs.json", "only:/abs\x00.json", "default:/abs.json",
	} {
		if _, _, err := form.ParseMCPPolicyFlag(bad); !errors.Is(err, form.ErrNotMCPPolicyFlag) {
			t.Errorf("ParseMCPPolicyFlag(%q) err = %v, want ErrNotMCPPolicyFlag", bad, err)
		}
	}

	for _, tc := range []struct {
		raw  string
		role string
		mode string
		path string
	}{
		{"judge=none", "judge", "none", ""},
		{"scout=default", "scout", "default", ""},
		{"main/Code=only:/etc/mcp.json", "main/Code", "only", "/etc/mcp.json"},
		{"worker=add:/ws/mcp.json", "worker", "add", "/ws/mcp.json"},
	} {
		role, mode, path, err := form.ParseRoleMCPPolicyFlag(tc.raw)
		if err != nil || role != tc.role || mode != tc.mode || path != tc.path {
			t.Fatalf("ParseRoleMCPPolicyFlag(%q) = (%q, %q, %q, %v)", tc.raw, role, mode, path, err)
		}
		if got := form.FormatRoleMCPPolicyFlag(role, mode, path); got != tc.raw {
			t.Errorf("FormatRoleMCPPolicyFlag = %q, want %q", got, tc.raw)
		}
		if p, err := form.Parse[form.RoleMCPPolicyFlag](tc.raw); err != nil || p.String() != tc.raw {
			t.Errorf("Parse[RoleMCPPolicyFlag](%q) = (%q, %v)", tc.raw, p, err)
		}
	}
	for _, bad := range []string{
		"", "judge", "=none", "judge=", "bad role=none", "judge=only:rel.json",
	} {
		if _, _, _, err := form.ParseRoleMCPPolicyFlag(bad); !errors.Is(err, form.ErrNotRoleMCPPolicyFlag) {
			t.Errorf("ParseRoleMCPPolicyFlag(%q) err = %v, want ErrNotRoleMCPPolicyFlag", bad, err)
		}
	}

	for _, tc := range []struct {
		raw  string
		mode string
		path string
	}{
		{"default", "default", ""},
		{"none", "none", ""},
		{"disable:/ws/skills/heavy/SKILL.md", "disable", "/ws/skills/heavy/SKILL.md"},
	} {
		mode, path, err := form.ParseSkillsFlag(tc.raw)
		if err != nil || mode != tc.mode || path != tc.path {
			t.Fatalf("ParseSkillsFlag(%q) = (%q, %q, %v)", tc.raw, mode, path, err)
		}
		if got := form.FormatSkillsFlag(mode, path); got != tc.raw {
			t.Errorf("FormatSkillsFlag = %q, want %q", got, tc.raw)
		}
		if p, err := form.Parse[form.SkillsFlag](tc.raw); err != nil || p.String() != tc.raw {
			t.Errorf("Parse[SkillsFlag](%q) = (%q, %v)", tc.raw, p, err)
		}
	}
	for _, bad := range []string{
		"", "disable:", "disable:rel/SKILL.md", "disable: /abs/SKILL.md",
		"disable:/abs/SKILL.md ", "disable:-/abs/SKILL.md", "disable:/abs/\x00/SKILL.md", "all",
	} {
		if _, _, err := form.ParseSkillsFlag(bad); !errors.Is(err, form.ErrNotSkillsFlag) {
			t.Errorf("ParseSkillsFlag(%q) err = %v, want ErrNotSkillsFlag", bad, err)
		}
	}

	for _, tc := range []struct {
		raw  string
		role string
		mode string
		path string
	}{
		{"judge=none", "judge", "none", ""},
		{"worker=default", "worker", "default", ""},
		{"scout=disable:/ws/skills/heavy/SKILL.md", "scout", "disable", "/ws/skills/heavy/SKILL.md"},
	} {
		role, mode, path, err := form.ParseRoleSkillsFlag(tc.raw)
		if err != nil || role != tc.role || mode != tc.mode || path != tc.path {
			t.Fatalf("ParseRoleSkillsFlag(%q) = (%q, %q, %q, %v)", tc.raw, role, mode, path, err)
		}
		if got := form.FormatRoleSkillsFlag(role, mode, path); got != tc.raw {
			t.Errorf("FormatRoleSkillsFlag = %q, want %q", got, tc.raw)
		}
		if p, err := form.Parse[form.RoleSkillsFlag](tc.raw); err != nil || p.String() != tc.raw {
			t.Errorf("Parse[RoleSkillsFlag](%q) = (%q, %v)", tc.raw, p, err)
		}
	}
	for _, bad := range []string{
		"", "scout", "=none", "scout=", "bad role=none", "scout=disable:rel/SKILL.md",
	} {
		if _, _, _, err := form.ParseRoleSkillsFlag(bad); !errors.Is(err, form.ErrNotRoleSkillsFlag) {
			t.Errorf("ParseRoleSkillsFlag(%q) err = %v, want ErrNotRoleSkillsFlag", bad, err)
		}
	}
}
