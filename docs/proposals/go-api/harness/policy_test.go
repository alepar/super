package harness

import (
	"encoding/json"
	"slices"
	"testing"
)

func TestToolPolicyMergeAndResetToDefault(t *testing.T) {
	base := ToolPolicy{
		MCP:             MCPPolicy{Mode: MCPNone},
		Skills:          SkillPolicy{Mode: SkillsNone},
		BuiltinTools:    []string{"Bash", "Read"},
		AllowedTools:    []string{"Read"},
		DisallowedTools: []string{"WebFetch"},
	}

	// Role resets MCP and Skills back to default, and BuiltinTools back to default.
	reset := base.Merge(ToolPolicy{
		MCP:          MCPPolicy{Mode: MCPDefault},
		Skills:       SkillPolicy{Mode: SkillsDefault},
		BuiltinTools: []string{"default"},
	})
	if reset.MCP.Mode != MCPDefault || reset.MCP.DisablesLoginHome() || reset.MCP.ConfigPath() != "" {
		t.Errorf("reset MCP = %+v, want MCPDefault", reset.MCP)
	}
	if reset.Skills.Mode != SkillsDefault || len(reset.Skills.DisabledPaths()) != 0 {
		t.Errorf("reset Skills = %+v, want SkillsDefault", reset.Skills)
	}
	if len(reset.BuiltinTools) != 0 {
		t.Errorf("reset BuiltinTools = %v, want nil", reset.BuiltinTools)
	}
	if !slices.Equal(reset.AllowedTools, []string{"Read"}) || !slices.Equal(reset.DisallowedTools, []string{"WebFetch"}) {
		t.Errorf("reset tools mutated: allow=%v deny=%v", reset.AllowedTools, reset.DisallowedTools)
	}

	// MCPOnly sets both DisablesLoginHome and ConfigPath; MCPNone clears inherited MinMCPTools.
	withOnly := ToolPolicy{
		MCP:         MCPPolicy{Mode: MCPOnly, Config: "/etc/a.json"},
		MinMCPTools: map[string]int{"srv": 2},
	}
	if !withOnly.MCP.DisablesLoginHome() || withOnly.MCP.ConfigPath() != "/etc/a.json" {
		t.Fatalf("MCPOnly helpers wrong: %+v", withOnly.MCP)
	}
	cleared := withOnly.Merge(ToolPolicy{MCP: MCPPolicy{Mode: MCPNone}})
	if cleared.MCP.Mode != MCPNone || cleared.MCP.Config != "" || len(cleared.MinMCPTools) != 0 {
		t.Errorf("MCPNone merge = %+v, want cleared Config and MinMCPTools", cleared)
	}

	// SkillsDisable merges additively across layers and is cleared by SkillsNone.
	s1 := ToolPolicy{Skills: SkillPolicy{Mode: SkillsDisable, DisablePaths: []string{"/a/SKILL.md"}}}
	s2 := s1.Merge(ToolPolicy{Skills: SkillPolicy{Mode: SkillsDisable, DisablePaths: []string{"/b/SKILL.md", "/a/SKILL.md"}}})
	if !slices.Equal(s2.Skills.DisabledPaths(), []string{"/a/SKILL.md", "/b/SKILL.md"}) {
		t.Errorf("additive SkillsDisable = %v", s2.Skills.DisabledPaths())
	}
	s3 := s2.Merge(ToolPolicy{Skills: SkillPolicy{Mode: SkillsNone}})
	if s3.Skills.Mode != SkillsNone || len(s3.Skills.DisabledPaths()) != 0 {
		t.Errorf("SkillsNone overlay = %+v", s3.Skills)
	}
}

func TestToolPolicyLegacyJSONUnmarshal(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want ToolPolicy
	}{
		{
			name: "legacy noMCP only",
			raw:  `{"noMCP":true,"disallowedTools":["Task"]}`,
			want: ToolPolicy{MCP: MCPPolicy{Mode: MCPNone}, DisallowedTools: []string{"Task"}},
		},
		{
			name: "legacy noMCP + mcpConfig -> MCPOnly",
			raw:  `{"noMCP":true,"mcpConfig":"/etc/strict.json"}`,
			want: ToolPolicy{MCP: MCPPolicy{Mode: MCPOnly, Config: "/etc/strict.json"}},
		},
		{
			name: "legacy mcpConfig only -> MCPAdd",
			raw:  `{"mcpConfig":"/etc/extra.json"}`,
			want: ToolPolicy{MCP: MCPPolicy{Mode: MCPAdd, Config: "/etc/extra.json"}},
		},
		{
			name: "legacy noSkills",
			raw:  `{"noSkills":true,"builtinTools":["Bash","Read"]}`,
			want: ToolPolicy{Skills: SkillPolicy{Mode: SkillsNone}, BuiltinTools: []string{"Bash", "Read"}},
		},
		{
			name: "legacy disabledSkillPaths",
			raw:  `{"disabledSkillPaths":["/ws/skills/a/SKILL.md"]}`,
			want: ToolPolicy{Skills: SkillPolicy{Mode: SkillsDisable, DisablePaths: []string{"/ws/skills/a/SKILL.md"}}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got ToolPolicy
			if err := json.Unmarshal([]byte(tc.raw), &got); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if got.MCP != tc.want.MCP || got.Skills.Mode != tc.want.Skills.Mode ||
				!slices.Equal(got.Skills.DisablePaths, tc.want.Skills.DisablePaths) ||
				!slices.Equal(got.BuiltinTools, tc.want.BuiltinTools) ||
				!slices.Equal(got.DisallowedTools, tc.want.DisallowedTools) {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestHeadlessSpawnValidate(t *testing.T) {
	if err := (HeadlessSpawn{Mode: LaunchFresh}).Validate(); err != nil {
		t.Errorf("valid fresh failed: %v", err)
	}
	if err := (HeadlessSpawn{Mode: LaunchFresh, ParentSession: "p1"}).Validate(); err == nil {
		t.Error("fresh with ParentSession accepted")
	}
	if err := (HeadlessSpawn{Mode: LaunchFork}).Validate(); err == nil {
		t.Error("fork without ParentSession accepted")
	}
	if err := (HeadlessSpawn{Mode: LaunchResume}).Validate(); err == nil {
		t.Error("resume without ParentSession accepted")
	}
	if err := (HeadlessSpawn{Mode: LaunchResume, ParentSession: "p1", Ephemeral: true}).Validate(); err == nil {
		t.Error("resume with Ephemeral accepted")
	}
	if err := (HeadlessSpawn{Mode: LaunchBridgeSeed, SettledPath: "/tmp/s"}).Validate(); err == nil {
		t.Error("bridge seed with SettledPath accepted")
	}
	if err := (HeadlessSpawn{Mode: LaunchMode("bogus")}).Validate(); err == nil {
		t.Error("bogus LaunchMode accepted")
	}
}
