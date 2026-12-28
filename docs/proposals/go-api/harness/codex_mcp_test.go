package harness_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
)

func TestCodexMCPDiscoveryCachingAndLaunchTranslation(t *testing.T) {
	harness.ResetCodexMCPListCache()
	t.Cleanup(harness.ResetCodexMCPListCache)

	cx := harness.HeadlessFor("codex")
	if cx == nil {
		t.Fatal("codex Headless is nil")
	}

	t.Run("cached mcp list --json with profile flag ordering and config mtime invalidation", func(t *testing.T) {
		harness.ResetCodexMCPListCache()
		codexHome := t.TempDir()
		workDir := t.TempDir()
		cfgToml := filepath.Join(codexHome, "config.toml")
		if err := os.WriteFile(cfgToml, []byte("# initial\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		var calls atomic.Int32
		var lastArgv []string
		serverJSON := "WARNING: proceeding without PATH alias\n" +
			`[{"name":"herdr","enabled":true},{"name":"github","enabled":true},{"name":"off_srv","enabled":false},{"name":"dotted.srv","enabled":true}]`

		ctx := harness.LaunchContext{
			Bin: "/opt/bin/codex",
			Dir: workDir,
			Env: []string{"CODEX_HOME=" + codexHome},
			RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
				calls.Add(1)
				lastArgv = slices.Clone(argv)
				return []byte(serverJSON), 0
			},
		}

		req := harness.HeadlessSpawn{
			Bin:      "/opt/bin/codex",
			Profile:  "review",
			Tools:    harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPNone}},
			StateDir: "/s",
		}
		plan1, err := cx.BuildLaunch(ctx, req)
		if err != nil {
			t.Fatalf("BuildLaunch 1: %v", err)
		}
		// -p <profile> MUST precede mcp list --json so profile-layered MCP servers are included.
		wantProbe := []string{"/opt/bin/codex", "-p", "review", "mcp", "list", "--json"}
		if !slices.Equal(lastArgv, wantProbe) {
			t.Fatalf("probe argv = %v, want %v", lastArgv, wantProbe)
		}
		if calls.Load() != 1 {
			t.Fatalf("calls = %d, want 1", calls.Load())
		}
		if len(plan1.Unsupported) != 0 {
			t.Fatalf("unexpected Unsupported: %+v", plan1.Unsupported)
		}
		joined := strings.Join(plan1.Argv, " ")
		// Enabled servers disabled in sorted order; already-disabled server omitted; dotted name TOML-quoted.
		for _, want := range []string{
			`-c mcp_servers."dotted.srv".enabled=false`,
			`-c mcp_servers.github.enabled=false`,
			`-c mcp_servers.herdr.enabled=false`,
		} {
			if !strings.Contains(joined, want) {
				t.Errorf("NoMCP argv missing %s:\n%s", want, joined)
			}
		}
		if strings.Contains(joined, "off_srv") || strings.Contains(joined, "mcp_servers={}") {
			t.Errorf("NoMCP argv should omit already-disabled server and fallback: %s", joined)
		}

		// Second call with identical (bin, codexHome, dir, profile) hits the cache.
		plan2, err := cx.BuildLaunch(ctx, req)
		if err != nil || !slices.Equal(plan1.Argv, plan2.Argv) {
			t.Fatalf("cached BuildLaunch mismatch: %v vs %v (err=%v)", plan2.Argv, plan1.Argv, err)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected cache hit (1 call), got %d calls", calls.Load())
		}

		// Updating config.toml mtime invalidates the cache immediately.
		future := time.Now().Add(2 * time.Second)
		if err := os.Chtimes(cfgToml, future, future); err != nil {
			t.Fatal(err)
		}
		serverJSON = `[{"name":"fresh_srv","enabled":true}]`
		plan3, err := cx.BuildLaunch(ctx, req)
		if err != nil {
			t.Fatalf("BuildLaunch after mtime bump: %v", err)
		}
		if calls.Load() != 2 {
			t.Fatalf("expected cache invalidation on config.toml mtime change (2 calls), got %d", calls.Load())
		}
		if !strings.Contains(strings.Join(plan3.Argv, " "), "-c mcp_servers.fresh_srv.enabled=false") {
			t.Fatalf("updated NoMCP argv = %v", plan3.Argv)
		}
	})

	t.Run("MCPConfig stdio and HTTP TOML translation combined with NoMCP and env indirection", func(t *testing.T) {
		harness.ResetCodexMCPListCache()
		mcpPath := filepath.Join(t.TempDir(), "mcp.json")
		const (
			envSentinel    = "test_sentinel_gamma_env_value"
			headerSentinel = "test_sentinel_remote_header_value"
		)
		raw := `{
			"mcpServers": {
				"gamma": {
					"command": "/usr/local/bin/gamma-mcp",
					"args": ["--port", "8080"],
					"env": {"API_TOKEN": "` + envSentinel + `"},
					"cwd": "/srv/gamma"
				},
				"remote_api": {
					"url": "https://mcp.example.com/v1",
					"headers": {"Authorization": "Bearer ` + headerSentinel + `"}
				},
				"legacy_sse": {
					"type": "sse"
				}
			}
		}`
		if err := os.WriteFile(mcpPath, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}

		ctx := harness.LaunchContext{
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + t.TempDir()},
			RunCheck: func(_ []string, _ []string, _ string) ([]byte, int) {
				// config.toml has "herdr" and "gamma"; NoMCP must disable "herdr" while keeping "gamma" from MCPConfig!
				return []byte(`[{"name":"herdr","enabled":true},{"name":"gamma","enabled":true}]`), 0
			},
		}

		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			StateDir: "/s",
			Tools:    harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpPath}},
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		joined := strings.Join(plan.Argv, " ")
		for _, want := range []string{
			`-c mcp_servers.herdr.enabled=false`,
			`-c mcp_servers.gamma={enabled = true, command = "/usr/local/bin/gamma-mcp", args = ["--port", "8080"], env_vars = ["API_TOKEN"], cwd = "/srv/gamma"}`,
			`-c mcp_servers.remote_api={enabled = true, url = "https://mcp.example.com/v1", env_http_headers = {Authorization = "WF_MCP_HDR_REMOTE_API_0"}}`,
		} {
			if !strings.Contains(joined, want) {
				t.Errorf("argv missing %s:\n%s", want, joined)
			}
		}
		if strings.Contains(joined, envSentinel) || strings.Contains(joined, headerSentinel) {
			t.Fatalf("launch argv leaked credential sentinels:\n%s", joined)
		}
		for _, wantEnv := range []string{
			"API_TOKEN=" + envSentinel,
			"WF_MCP_HDR_REMOTE_API_0=Bearer " + headerSentinel,
		} {
			if !slices.Contains(plan.Env, wantEnv) {
				t.Errorf("plan.Env = %v, missing %q", plan.Env, wantEnv)
			}
		}
		if strings.Contains(joined, "mcp_servers.gamma.enabled=false") {
			t.Errorf("MCPConfig server gamma must not be disabled by NoMCP: %s", joined)
		}
		// legacy_sse without url reports UnsupportedOption{Feature: "mcp-config"}.
		if len(plan.Unsupported) != 1 || plan.Unsupported[0].Feature != "mcp-config" || !strings.Contains(plan.Unsupported[0].Reason, "legacy_sse") {
			t.Fatalf("Unsupported = %+v, want legacy_sse mcp-config warning", plan.Unsupported)
		}
	})

	t.Run("MCPConfig disabled servers across NoMCP false, NoMCP true, and discovery unavailable", func(t *testing.T) {
		harness.ResetCodexMCPListCache()
		mcpPath := filepath.Join(t.TempDir(), "mcp-disabled.json")
		raw := `{
			"mcpServers": {
				"existing": {"disabled": true},
				"unconfigured": {"disabled": true},
				"injected": {"command": "/usr/bin/injected-mcp"}
			}
		}`
		if err := os.WriteFile(mcpPath, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}

		ctxOK := harness.LaunchContext{
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + t.TempDir()},
			RunCheck: func(_ []string, _ []string, _ string) ([]byte, int) {
				return []byte(`[{"name":"existing","enabled":true},{"name":"keep_me","enabled":true}]`), 0
			},
		}

		// 1. MCPAdd — "existing" disabled via -c, "unconfigured" omitted so Codex does not fail bootstrap, "keep_me" untouched.
		planFalse, err := cx.BuildLaunch(ctxOK, harness.HeadlessSpawn{
			StateDir: "/s",
			Tools:    harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPAdd, Config: mcpPath}},
		})
		if err != nil {
			t.Fatalf("BuildLaunch(NoMCP=false): %v", err)
		}
		joinedFalse := strings.Join(planFalse.Argv, " ")
		if !strings.Contains(joinedFalse, "-c mcp_servers.existing.enabled=false") {
			t.Fatalf("NoMCP=false argv did not disable configured server 'existing':\n%s", joinedFalse)
		}
		if strings.Contains(joinedFalse, "mcp_servers.unconfigured.enabled=false") {
			t.Fatalf("NoMCP=false argv emitted enabled=false for unconfigured server (crashes codex bootstrap):\n%s", joinedFalse)
		}
		if strings.Contains(joinedFalse, "mcp_servers.keep_me.enabled=false") {
			t.Fatalf("NoMCP=false argv unexpectedly disabled keep_me:\n%s", joinedFalse)
		}
		if !strings.Contains(joinedFalse, `-c mcp_servers.injected={enabled = true, command = "/usr/bin/injected-mcp"}`) {
			t.Fatalf("NoMCP=false argv missing injected server:\n%s", joinedFalse)
		}
		if len(planFalse.Unsupported) != 0 {
			t.Fatalf("NoMCP=false unexpected Unsupported: %+v", planFalse.Unsupported)
		}

		// 2. MCPOnly — both "existing" and "keep_me" disabled; "injected" kept active.
		planTrue, err := cx.BuildLaunch(ctxOK, harness.HeadlessSpawn{
			StateDir: "/s",
			Tools:    harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpPath}},
		})
		if err != nil {
			t.Fatalf("BuildLaunch(NoMCP=true): %v", err)
		}
		joinedTrue := strings.Join(planTrue.Argv, " ")
		for _, want := range []string{
			"-c mcp_servers.existing.enabled=false",
			"-c mcp_servers.keep_me.enabled=false",
			`-c mcp_servers.injected={enabled = true, command = "/usr/bin/injected-mcp"}`,
		} {
			if !strings.Contains(joinedTrue, want) {
				t.Errorf("NoMCP=true argv missing %s:\n%s", want, joinedTrue)
			}
		}
		if len(planTrue.Unsupported) != 0 {
			t.Fatalf("NoMCP=true unexpected Unsupported: %+v", planTrue.Unsupported)
		}

		// 3. Discovery unavailable — degrades loudly with Feature: "mcp-config" for both NoMCP=false and NoMCP=true.
		ctxNoProbe := harness.LaunchContext{
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + t.TempDir()},
		}
		for _, mode := range []harness.MCPMode{harness.MCPAdd, harness.MCPOnly} {
			planDeg, err := cx.BuildLaunch(ctxNoProbe, harness.HeadlessSpawn{
				StateDir: "/s",
				Tools:    harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: mode, Config: mcpPath}},
			})
			if err != nil {
				t.Fatalf("BuildLaunch(noProbe, mode=%v): %v", mode, err)
			}
			mcpCfgWarns := 0
			for _, u := range planDeg.Unsupported {
				if u.Feature == "mcp-config" {
					mcpCfgWarns++
				}
			}
			if mcpCfgWarns < 2 {
				t.Fatalf("mode=%v without discovery must report mcp-config warnings for disabled entries, got %+v", mode, planDeg.Unsupported)
			}
		}
	})

	t.Run("MCPConfig credential hygiene on env collisions and protected launch vars", func(t *testing.T) {
		harness.ResetCodexMCPListCache()
		mcpPath := filepath.Join(t.TempDir(), "mcp-hygiene.json")
		const (
			sentA         = "test_sentinel_conflict_alpha"
			sentB         = "test_sentinel_conflict_beta"
			sentProtected = "test_sentinel_protected_openai_key"
		)
		raw := `{
			"mcpServers": {
				"srv_a": {
					"command": "mcp-a",
					"env": {"SHARED_TOKEN": "` + sentA + `"}
				},
				"srv_b": {
					"command": "mcp-b",
					"env": {"SHARED_TOKEN": "` + sentB + `"}
				},
				"srv_hijack": {
					"command": "mcp-c",
					"env": {"OPENAI_API_KEY": "` + sentProtected + `"}
				}
			}
		}`
		if err := os.WriteFile(mcpPath, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}

		ctx := harness.LaunchContext{
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + t.TempDir()},
			RunCheck: func(_ []string, _ []string, _ string) ([]byte, int) {
				return []byte(`[]`), 0
			},
		}
		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			StateDir: "/s",
			Tools:    harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPAdd, Config: mcpPath}},
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		joinedArgv := strings.Join(plan.Argv, " ")
		joinedEnv := strings.Join(plan.Env, " ")
		var reasons strings.Builder
		for _, u := range plan.Unsupported {
			reasons.WriteString(u.Reason)
			reasons.WriteByte('\n')
		}
		for _, s := range []string{sentA, sentB, sentProtected} {
			if strings.Contains(joinedArgv, s) {
				t.Errorf("argv leaked sentinel %q: %s", s, joinedArgv)
			}
			if strings.Contains(reasons.String(), s) {
				t.Errorf("Unsupported diagnostic leaked sentinel %q: %s", s, reasons.String())
			}
		}
		if !slices.Contains(plan.Env, "SHARED_TOKEN="+sentA) {
			t.Errorf("plan.Env missing first server's SHARED_TOKEN: %v", plan.Env)
		}
		if strings.Contains(joinedEnv, sentB) || strings.Contains(joinedEnv, sentProtected) {
			t.Errorf("plan.Env must not include conflicting or protected values: %v", plan.Env)
		}
		if len(plan.Unsupported) != 2 {
			t.Fatalf("expected 2 mcp-config warnings (conflicting srv_b + protected srv_hijack), got %+v", plan.Unsupported)
		}
	})

	t.Run("MCP-scoped tool rules vs built-in rules, MinMCPTools required=true gating, and skills.config", func(t *testing.T) {
		harness.ResetCodexMCPListCache()
		ctx := harness.LaunchContext{
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + t.TempDir()},
			RunCheck: func(_ []string, _ []string, _ string) ([]byte, int) {
				return []byte(`[{"name":"github","enabled":true},{"name":"srv__v2","enabled":true},{"name":"kill_me","enabled":true}]`), 0
			},
		}

		plan, err := cx.BuildLaunch(ctx, harness.HeadlessSpawn{
			StateDir: "/s",
			Tools: harness.ToolPolicy{
				AllowedTools: []string{
					"mcp__github__get_issue",
					"mcp__srv__v2__query",
					"Bash(git status)", // built-in -> Unsupported
				},
				DisallowedTools: []string{
					"mcp__github__delete_repo",
					"mcp__kill_me__*", // whole-server wildcard -> enabled=false
					"WebFetch",        // built-in -> Unsupported
				},
				MinMCPTools: map[string]int{
					"github":      2, // active -> emits required=true + min-mcp-tools warning
					"missing_srv": 1, // unconfigured -> MUST NOT emit required=true; emits min-mcp-tools warning
					"kill_me":     1, // disabled by mcp__kill_me__* -> MUST NOT emit required=true; emits warning
				},
				Skills: harness.SkillPolicy{
					Mode:         harness.SkillsDisable,
					DisablePaths: []string{"/workspace/skills/heavy/SKILL.md"},
				},
			},
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		joined := strings.Join(plan.Argv, " ")
		for _, want := range []string{
			`-c mcp_servers.kill_me.enabled=false`,
			`-c mcp_servers.github.enabled_tools=["get_issue"]`,
			`-c mcp_servers.srv__v2.enabled_tools=["query"]`,
			`-c mcp_servers.github.disabled_tools=["delete_repo"]`,
			`-c mcp_servers.github.required=true`,
			`-c skills.config=[{path = "/workspace/skills/heavy/SKILL.md", enabled = false}]`,
		} {
			if !strings.Contains(joined, want) {
				t.Errorf("argv missing %s:\n%s", want, joined)
			}
		}
		for _, forbid := range []string{
			"mcp_servers.missing_srv.required=true",
			"mcp_servers.kill_me.required=true",
		} {
			if strings.Contains(joined, forbid) {
				t.Errorf("argv must not emit %s (would crash codex bootstrap): %s", forbid, joined)
			}
		}

		// Verify Unsupported contains: 1 allowed-tools (Bash), 1 disallowed-tools (WebFetch), and 3 min-mcp-tools warnings.
		counts := map[string]int{}
		for _, u := range plan.Unsupported {
			counts[u.Feature]++
		}
		if counts["allowed-tools"] != 1 || counts["disallowed-tools"] != 1 || counts["min-mcp-tools"] != 3 {
			t.Fatalf("Unsupported feature counts = %v (full: %+v)", counts, plan.Unsupported)
		}
	})

	t.Run("ToolPrefixKey hashes only prompt-prefix-affecting knobs per harness", func(t *testing.T) {
		cl := harness.HeadlessFor("claude")
		ag := harness.HeadlessFor("agy")

		// Built-in AllowedTools do not alter prompt tool prefix on Claude, Codex, or agy.
		builtinOnly := harness.ToolPolicy{AllowedTools: []string{"Bash(git *)"}}
		for _, h := range []harness.Headless{cl, cx, ag} {
			if got := h.ToolPrefixKey(builtinOnly); got != "" {
				t.Errorf("ToolPrefixKey(builtin AllowedTools) = %q, want empty", got)
			}
		}

		// Built-in DisallowedTools alter Claude and agy, but NOT Codex (Codex ignores built-in tool rules).
		builtinDeny := harness.ToolPolicy{DisallowedTools: []string{"WebFetch"}}
		if cl.ToolPrefixKey(builtinDeny) == "" || ag.ToolPrefixKey(builtinDeny) == "" {
			t.Error("Claude and agy must include DisallowedTools in ToolPrefixKey")
		}
		if got := cx.ToolPrefixKey(builtinDeny); got != "" {
			t.Errorf("Codex ToolPrefixKey must ignore unsupported built-in DisallowedTools, got %q", got)
		}

		// MCP-scoped AllowedTools and DisallowedTools alter Codex's prompt tool prefix.
		mcpRules := harness.ToolPolicy{
			MCP:             harness.MCPPolicy{Mode: harness.MCPOnly, Config: "/etc/mcp.json"},
			AllowedTools:    []string{"mcp__github__get_issue"},
			DisallowedTools: []string{"mcp__herdr__*"},
		}
		cxKey := cx.ToolPrefixKey(mcpRules)
		if !strings.Contains(cxKey, "no-mcp") || !strings.Contains(cxKey, "mcp-config=") ||
			!strings.Contains(cxKey, "allowed-tools=") || !strings.Contains(cxKey, "disallowed-tools=") {
			t.Fatalf("Codex ToolPrefixKey(mcpRules) = %q", cxKey)
		}
		// agy ignores MCP in ToolPrefixKey because agy CLI has neither flag.
		if got := ag.ToolPrefixKey(harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPOnly, Config: "/etc/mcp.json"}}); got != "" {
			t.Errorf("agy ToolPrefixKey(MCPOnly) = %q, want empty", got)
		}

		// Codex includes DisabledSkillPaths in ToolPrefixKey and ignores BuiltinTools / SkillsNone.
		if got := cx.ToolPrefixKey(harness.ToolPolicy{BuiltinTools: []string{"Read"}, Skills: harness.SkillPolicy{Mode: harness.SkillsNone}}); got != "" {
			t.Errorf("Codex ToolPrefixKey(BuiltinTools+SkillsNone) = %q, want empty", got)
		}
		cxSkillKey := cx.ToolPrefixKey(harness.ToolPolicy{Skills: harness.SkillPolicy{Mode: harness.SkillsDisable, DisablePaths: []string{"/ws/b/SKILL.md", "/ws/a/SKILL.md"}}})
		if !strings.Contains(cxSkillKey, `disable-skills=["/ws/a/SKILL.md","/ws/b/SKILL.md"]`) {
			t.Errorf("Codex ToolPrefixKey(DisabledSkillPaths) = %q", cxSkillKey)
		}
	})

	t.Run("Codex BuiltinTools and SkillsNone report UnsupportedOption", func(t *testing.T) {
		plan, err := cx.BuildLaunch(harness.LaunchContext{}, harness.HeadlessSpawn{
			StateDir: "/s",
			Tools: harness.ToolPolicy{
				BuiltinTools: []string{"Read", "Grep"},
				Skills:       harness.SkillPolicy{Mode: harness.SkillsNone},
			},
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		seen := map[string]bool{}
		for _, u := range plan.Unsupported {
			seen[u.Feature] = true
		}
		if !seen["builtin-tools"] || !seen["no-skills"] {
			t.Fatalf("expected builtin-tools and no-skills UnsupportedOption, got %+v", plan.Unsupported)
		}
	})
}

func TestCodexHomeOverlayCollisionsTimeoutsAndApproval(t *testing.T) {
	harness.ResetCodexMCPListCache()
	harness.ResetCodexAppServerProbeCache()
	t.Cleanup(func() {
		harness.ResetCodexMCPListCache()
		harness.ResetCodexAppServerProbeCache()
	})

	cx := harness.HeadlessFor("codex")

	t.Run("launch-private CODEX_HOME overlay strips mcp_servers, projects trust, and profile mcp_servers while symlinking auth and sessions", func(t *testing.T) {
		origHome := t.TempDir()
		workDir := t.TempDir()
		launchDir := filepath.Join(t.TempDir(), "launch-L1")

		origConfig := `
model = "gpt-6.3-astra"

[agents]
max_threads = 12

[mcp_servers.gw]
command = "echo"
enabled = true

[mcp_servers.off_stdio]
command = "echo"
enabled = false

[mcp_servers.http_leak]
url = "https://ambient.example.invalid/mcp"
bearer_token_env_var = "AMBIENT_SECRET"
http_headers = { X-Ambient = "leaked-header" }
enabled_tools = ["only_ambient"]
disabled_tools = ["secret_tool"]

[projects.` + `"` + workDir + `"` + `]
trust_level = "trusted"

[profiles.review]
model = "gpt-6.3-mini"

[profiles.review.mcp_servers.prof_inline]
command = "echo"
`
		if err := os.WriteFile(filepath.Join(origHome, "config.toml"), []byte(origConfig), 0o600); err != nil {
			t.Fatal(err)
		}
		reviewProfCfg := `
approval_policy = "never"

[mcp_servers.prof_ext]
command = "echo"
enabled = false

[projects."/other"]
trust_level = "trusted"
`
		if err := os.WriteFile(filepath.Join(origHome, "review.config.toml"), []byte(reviewProfCfg), 0o600); err != nil {
			t.Fatal(err)
		}
		// Non-active profile config and backup files must be symlinked (exact equality skip only).
		if err := os.WriteFile(filepath.Join(origHome, "other.config.toml"), []byte("model = \"other\"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(origHome, "my-config.toml.bak"), []byte("# backup\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(origHome, "auth.json"), []byte(`{"token":"test-auth"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(origHome, "models_cache.json"), []byte(`{}`), 0o600); err != nil {
			t.Fatal(err)
		}
		sessDir := filepath.Join(origHome, "sessions", "2026", "12", "26")
		if err := os.MkdirAll(sessDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sessDir, "rollout-parent.jsonl"), []byte("{}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		// Trusted project-local .codex/config.toml with colliding disabled stdio server.
		if err := os.MkdirAll(filepath.Join(workDir, ".codex"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(workDir, ".codex", "config.toml"), []byte("[mcp_servers.gw]\ncommand = \"echo\"\nenabled = false\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		mcpCfg := filepath.Join(t.TempDir(), "launch.mcp.json")
		mcpJSON := `{"mcpServers":{
			"gw":{"type":"http","url":"http://127.0.0.1:18080/mcp/0123456789abcdef0123456789abcdef/gw"},
			"http_leak":{"type":"http","url":"http://127.0.0.1:18080/mcp/0123456789abcdef0123456789abcdef/http_leak"}
		}}`
		if err := os.WriteFile(mcpCfg, []byte(mcpJSON), 0o600); err != nil {
			t.Fatal(err)
		}

		var mcpListProbes atomic.Int32
		plan, err := cx.BuildLaunch(harness.LaunchContext{
			Bin: "/usr/bin/codex",
			Dir: workDir,
			Env: []string{"CODEX_HOME=" + origHome},
			RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
				if slices.Contains(argv, "mcp") && slices.Contains(argv, "list") {
					mcpListProbes.Add(1)
					// Even if ambient home had colliding servers, overlay must bypass ambient bleed.
					return []byte(`[{"name":"gw","enabled":true},{"name":"off_stdio","enabled":false},{"name":"http_leak","enabled":true}]`), 0
				}
				return nil, 1
			},
		}, harness.HeadlessSpawn{
			Bin:       "/usr/bin/codex",
			Profile:   "review",
			Workspace: workDir,
			StateDir:  workDir,
			LaunchDir: launchDir,
			Tools: harness.ToolPolicy{
				MCP:          harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpCfg},
				AllowedTools: []string{"mcp__gw__*", "mcp__http_leak__*"},
			},
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		if len(plan.Unsupported) != 0 {
			t.Fatalf("expected zero Unsupported with CODEX_HOME overlay, got %+v", plan.Unsupported)
		}
		if mcpListProbes.Load() != 0 {
			t.Fatalf("overlay path should not probe ambient codex mcp list --json, got %d calls", mcpListProbes.Load())
		}

		overlayDir := filepath.Join(launchDir, "codex-home")
		if !slices.Contains(plan.Env, "CODEX_HOME="+overlayDir) {
			t.Fatalf("plan.Env = %v, missing CODEX_HOME=%s", plan.Env, overlayDir)
		}

		// Verify config.toml and review.config.toml are regular 0600 files stripped of mcp_servers and projects.
		for _, cfgName := range []string{"config.toml", "review.config.toml"} {
			p := filepath.Join(overlayDir, cfgName)
			fi, err := os.Lstat(p)
			if err != nil {
				t.Fatalf("Lstat(%s): %v", p, err)
			}
			if fi.Mode()&os.ModeSymlink != 0 {
				t.Fatalf("%s must be a sanitized regular file, got symlink", cfgName)
			}
			if fi.Mode().Perm() != 0o600 {
				t.Errorf("%s perm = %#o, want 0600", cfgName, fi.Mode().Perm())
			}
			raw, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			decoded := map[string]any{}
			if err := toml.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("decode sanitized %s: %v", cfgName, err)
			}
			if _, has := decoded["mcp_servers"]; has {
				t.Errorf("%s retained [mcp_servers]:\n%s", cfgName, raw)
			}
			if _, has := decoded["projects"]; has {
				t.Errorf("%s retained [projects]:\n%s", cfgName, raw)
			}
			if profs, ok := decoded["profiles"].(map[string]any); ok {
				if rev, ok := profs["review"].(map[string]any); ok {
					if _, has := rev["mcp_servers"]; has {
						t.Errorf("%s retained [profiles.review.mcp_servers]:\n%s", cfgName, raw)
					}
					if rev["model"] != "gpt-6.3-mini" {
						t.Errorf("profiles.review.model = %v, want gpt-6.3-mini", rev["model"])
					}
				}
			}
			if cfgName == "config.toml" && decoded["model"] != "gpt-6.3-astra" {
				t.Errorf("config.toml lost model setting: %v", decoded["model"])
			}
		}

		// Verify all other entries in origHome were symlinked by exact-name skip.
		for _, symName := range []string{"auth.json", "sessions", "models_cache.json", "other.config.toml", "my-config.toml.bak"} {
			p := filepath.Join(overlayDir, symName)
			fi, err := os.Lstat(p)
			if err != nil {
				t.Fatalf("Lstat(%s): %v", p, err)
			}
			if fi.Mode()&os.ModeSymlink == 0 {
				t.Errorf("%s should be a symlink in overlay, got mode %v", symName, fi.Mode())
			}
		}
		if _, err := os.Stat(filepath.Join(overlayDir, "sessions", "2026", "12", "26", "rollout-parent.jsonl")); err != nil {
			t.Errorf("symlinked rollout file unreadable through overlay: %v", err)
		}

		// Clean overlay must not emit -c mcp_servers.off_stdio.enabled=false (crashes bootstrap on unconfigured servers).
		argvStr := strings.Join(plan.Argv, " ")
		if strings.Contains(argvStr, "off_stdio") {
			t.Errorf("overlay argv must not reference stripped ambient servers:\n%s", argvStr)
		}
	})

	t.Run("overlay fails closed with UnsupportedOption no-mcp on malformed TOML or invalid CODEX_HOME", func(t *testing.T) {
		badHome := t.TempDir()
		if err := os.WriteFile(filepath.Join(badHome, "config.toml"), []byte("[mcp_servers = broken\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		launchDir := filepath.Join(t.TempDir(), "launch-bad")
		plan, err := cx.BuildLaunch(harness.LaunchContext{
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + badHome},
		}, harness.HeadlessSpawn{
			StateDir:  "/s",
			LaunchDir: launchDir,
			Tools:     harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPNone}},
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		for _, kv := range plan.Env {
			if strings.HasPrefix(kv, "CODEX_HOME=") {
				t.Fatalf("failed overlay must not emit CODEX_HOME in LaunchPlan.Env: %v", plan.Env)
			}
		}
		hasNoMCP := false
		for _, u := range plan.Unsupported {
			if u.Feature == "no-mcp" {
				hasNoMCP = true
			}
		}
		if !hasNoMCP {
			t.Fatalf("expected UnsupportedOption{Feature: \"no-mcp\"} on malformed config.toml, got %+v", plan.Unsupported)
		}

		// Also fail closed when CODEX_HOME points to a regular file instead of a directory.
		notDirHome := filepath.Join(t.TempDir(), "codex-file")
		if err := os.WriteFile(notDirHome, []byte("not a dir"), 0o600); err != nil {
			t.Fatal(err)
		}
		plan2, err := cx.BuildLaunch(harness.LaunchContext{
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + notDirHome},
		}, harness.HeadlessSpawn{
			StateDir:  "/s",
			LaunchDir: filepath.Join(t.TempDir(), "launch-notdir"),
			Tools:     harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPNone}},
		})
		if err != nil {
			t.Fatalf("BuildLaunch(notDirHome): %v", err)
		}
		hasNoMCP2 := false
		for _, u := range plan2.Unsupported {
			if u.Feature == "no-mcp" {
				hasNoMCP2 = true
			}
		}
		if !hasNoMCP2 {
			t.Fatalf("expected UnsupportedOption{Feature: \"no-mcp\"} on non-directory CODEX_HOME, got %+v", plan2.Unsupported)
		}
	})

	t.Run("non-overlay paths invalidate cache on workspace .codex/config.toml mtime and reject ambient stdio/HTTP collisions including enabled=false", func(t *testing.T) {
		harness.ResetCodexMCPListCache()
		codexHome := t.TempDir()
		workDir := t.TempDir()
		wsCodexDir := filepath.Join(workDir, ".codex")
		if err := os.MkdirAll(wsCodexDir, 0o700); err != nil {
			t.Fatal(err)
		}
		wsCfg := filepath.Join(wsCodexDir, "config.toml")
		if err := os.WriteFile(wsCfg, []byte("# workspace v1\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		var probes atomic.Int32
		listedJSON := `[{"name":"stdio_on","enabled":true},{"name":"stdio_off","enabled":false},{"name":"http_ambient","enabled":false}]`
		lctx := harness.LaunchContext{
			Bin: "/usr/bin/codex",
			Dir: workDir,
			Env: []string{"CODEX_HOME=" + codexHome},
			RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
				if slices.Contains(argv, "mcp") && slices.Contains(argv, "list") {
					probes.Add(1)
					return []byte(listedJSON), 0
				}
				return nil, 1
			},
		}

		mcpCfg := filepath.Join(t.TempDir(), "non-overlay.mcp.json")
		mcpRaw := `{"mcpServers":{
			"stdio_on":{"type":"http","url":"http://127.0.0.1:18080/mcp/0123456789abcdef0123456789abcdef/stdio_on"},
			"stdio_off":{"type":"http","url":"http://127.0.0.1:18080/mcp/0123456789abcdef0123456789abcdef/stdio_off"},
			"http_ambient":{"type":"http","url":"http://127.0.0.1:18080/mcp/0123456789abcdef0123456789abcdef/http_ambient"},
			"clean_gw":{"type":"http","url":"http://127.0.0.1:18080/mcp/0123456789abcdef0123456789abcdef/clean_gw"}
		}}`
		if err := os.WriteFile(mcpCfg, []byte(mcpRaw), 0o600); err != nil {
			t.Fatal(err)
		}

		// LaunchDir == "" forces non-overlay path even under MCPOnly (and MCPAdd always uses non-overlay).
		for _, mode := range []harness.MCPMode{harness.MCPAdd, harness.MCPOnly} {
			plan, err := cx.BuildLaunch(lctx, harness.HeadlessSpawn{
				Bin:       "/usr/bin/codex",
				Workspace: workDir,
				StateDir:  workDir,
				Tools:     harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: mode, Config: mcpCfg}},
			})
			if err != nil {
				t.Fatalf("BuildLaunch(mode=%v): %v", mode, err)
			}
			collided := 0
			for _, u := range plan.Unsupported {
				if u.Feature == "mcp-config" {
					collided++
				}
			}
			if collided != 3 {
				t.Fatalf("mode=%v: expected 3 mcp-config collision warnings (stdio_on, stdio_off, http_ambient), got %d (%+v)", mode, collided, plan.Unsupported)
			}
			argvStr := strings.Join(plan.Argv, " ")
			if !strings.Contains(argvStr, "mcp_servers.clean_gw={") {
				t.Errorf("mode=%v: expected non-colliding clean_gw to remain active:\n%s", mode, argvStr)
			}
			for _, bad := range []string{"mcp_servers.stdio_on={", "mcp_servers.stdio_off={", "mcp_servers.http_ambient={", "mcp_servers.stdio_off.enabled=false"} {
				if strings.Contains(argvStr, bad) {
					t.Errorf("mode=%v: argv must not contain %q:\n%s", mode, bad, argvStr)
				}
			}
		}
		if probes.Load() != 1 {
			t.Fatalf("expected second non-overlay BuildLaunch to hit discovery cache (1 probe), got %d", probes.Load())
		}

		// Updating workspace .codex/config.toml mtime must invalidate codexMCPCacheKey immediately.
		future := time.Now().Add(5 * time.Second)
		if err := os.Chtimes(wsCfg, future, future); err != nil {
			t.Fatal(err)
		}
		listedJSON = `[]`
		planAfter, err := cx.BuildLaunch(lctx, harness.HeadlessSpawn{
			Bin:       "/usr/bin/codex",
			Workspace: workDir,
			StateDir:  workDir,
			Tools:     harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPAdd, Config: mcpCfg}},
		})
		if err != nil {
			t.Fatalf("BuildLaunch after workspace .codex/config.toml mtime bump: %v", err)
		}
		if probes.Load() != 2 {
			t.Fatalf("expected cache invalidation on workspace .codex/config.toml mtime bump (2 probes), got %d", probes.Load())
		}
		if len(planAfter.Unsupported) != 0 {
			t.Fatalf("expected 0 Unsupported after clearing ambient collisions, got %+v", planAfter.Unsupported)
		}
	})

	t.Run("ceilSeconds timeouts and default_tools_approval_mode=approve gating across normal and seed launches", func(t *testing.T) {
		mcpCfg := filepath.Join(t.TempDir(), "timeouts.mcp.json")
		raw := `{"mcpServers":{
			"gw_http":{"type":"http","url":"http://127.0.0.1:18080/mcp/0123456789abcdef0123456789abcdef/gw_http"},
			"unapproved_http":{"type":"http","url":"http://127.0.0.1:18080/mcp/0123456789abcdef0123456789abcdef/unapproved_http"},
			"stdio_srv":{"command":"/usr/bin/stdio-mcp"}
		}}`
		if err := os.WriteFile(mcpCfg, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}

		cases := []struct {
			startupDur  time.Duration
			toolDur     time.Duration
			wantStartup string
			wantTool    string
		}{
			{1 * time.Nanosecond, 500 * time.Millisecond, "startup_timeout_sec=1", "tool_timeout_sec=1"},
			{1 * time.Second, 1001 * time.Millisecond, "startup_timeout_sec=1", "tool_timeout_sec=2"},
			{1500 * time.Millisecond, 3 * time.Minute, "startup_timeout_sec=2", "tool_timeout_sec=180"},
		}
		for _, tc := range cases {
			launchDir := filepath.Join(t.TempDir(), "launch")
			plan, err := cx.BuildLaunch(harness.LaunchContext{
				Dir: t.TempDir(),
				Env: []string{"CODEX_HOME=" + t.TempDir()},
			}, harness.HeadlessSpawn{
				StateDir:          "/s",
				LaunchDir:         launchDir,
				MCPStartupTimeout: tc.startupDur,
				MCPToolTimeout:    tc.toolDur,
				Tools: harness.ToolPolicy{
					MCP:          harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpCfg},
					AllowedTools: []string{"mcp__gw_http__*", "mcp__stdio_srv__*", "mcp__unapproved_http__ping"},
				},
			})
			if err != nil {
				t.Fatalf("BuildLaunch(%v, %v): %v", tc.startupDur, tc.toolDur, err)
			}
			argvStr := strings.Join(plan.Argv, " ")
			if !strings.Contains(argvStr, `mcp_servers.gw_http.default_tools_approval_mode="approve"`) {
				t.Errorf("missing approval mode for wildcard-allowed HTTP server:\n%s", argvStr)
			}
			if strings.Contains(argvStr, "unapproved_http.default_tools_approval_mode") {
				t.Errorf("HTTP server without wildcard allow rule must not set default_tools_approval_mode:\n%s", argvStr)
			}
			if strings.Contains(argvStr, "stdio_srv.default_tools_approval_mode") {
				t.Errorf("stdio server must not set default_tools_approval_mode:\n%s", argvStr)
			}
			for _, want := range []string{
				"mcp_servers.gw_http." + tc.wantStartup,
				"mcp_servers.gw_http." + tc.wantTool,
			} {
				if !strings.Contains(argvStr, want) {
					t.Errorf("argv missing %q:\n%s", want, argvStr)
				}
			}
		}

		// LaunchBridgeSeed MUST NEVER emit default_tools_approval_mode="approve".
		seedPlan, err := cx.BuildLaunch(harness.LaunchContext{
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + t.TempDir()},
		}, harness.HeadlessSpawn{
			Mode:              harness.LaunchBridgeSeed,
			StateDir:          "/s",
			LaunchDir:         filepath.Join(t.TempDir(), "seed-launch"),
			MCPStartupTimeout: 1200 * time.Millisecond,
			Tools: harness.ToolPolicy{
				MCP:          harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpCfg},
				AllowedTools: []string{"mcp__gw_http__*"},
			},
		})
		if err != nil {
			t.Fatalf("seed BuildLaunch: %v", err)
		}
		seedArgv := strings.Join(seedPlan.Argv, " ")
		if strings.Contains(seedArgv, "default_tools_approval_mode") {
			t.Fatalf("LaunchBridgeSeed must never emit default_tools_approval_mode:\n%s", seedArgv)
		}
		if !strings.Contains(seedArgv, "mcp_servers.gw_http.startup_timeout_sec=2") {
			t.Errorf("LaunchBridgeSeed missing startup_timeout_sec=2:\n%s", seedArgv)
		}
	})

	t.Run("MCPTokenEnvVar excludes launch bearer token and minted HTTP header vars from Codex shell_environment_policy while preserving config.toml excludes", func(t *testing.T) {
		origHome := t.TempDir()
		if err := os.WriteFile(filepath.Join(origHome, "config.toml"), []byte(`
[shell_environment_policy]
exclude = ["USER_EXISTING_SECRET"]
`), 0o600); err != nil {
			t.Fatalf("write config.toml: %v", err)
		}
		mcpCfg := filepath.Join(t.TempDir(), "launch-mcp.json")
		if err := os.WriteFile(mcpCfg, []byte(`{
  "mcpServers": {
    "alpha": {
      "type": "http",
      "url": "http://127.0.0.1:43111/mcp/alpha",
      "headers": {
        "Authorization": "Bearer ${NEUTRAL_RPC_TOKEN}"
      }
    }
  }
}`), 0o600); err != nil {
			t.Fatalf("write launch-mcp.json: %v", err)
		}

		plan, err := cx.BuildLaunch(harness.LaunchContext{
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + origHome},
		}, harness.HeadlessSpawn{
			StateDir:       "/s",
			LaunchDir:      filepath.Join(t.TempDir(), "launch-dir"),
			MCPTokenEnvVar: "NEUTRAL_RPC_TOKEN",
			Tools: harness.ToolPolicy{
				MCP: harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpCfg},
			},
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		argvStr := strings.Join(plan.Argv, " ")
		wantExclude := `-c shell_environment_policy.exclude=["NEUTRAL_RPC_TOKEN", "USER_EXISTING_SECRET", "WF_MCP_HDR_ALPHA_0"]`
		if !strings.Contains(argvStr, wantExclude) {
			t.Fatalf("argv missing %s:\n%s", wantExclude, argvStr)
		}

		// Invalid MCPTokenEnvVar reports UnsupportedOption without crashing.
		badPlan, err := cx.BuildLaunch(harness.LaunchContext{
			Dir: t.TempDir(),
		}, harness.HeadlessSpawn{
			StateDir:       "/s",
			MCPTokenEnvVar: "123-INVALID",
		})
		if err != nil {
			t.Fatalf("BuildLaunch invalid MCPTokenEnvVar: %v", err)
		}
		foundUnsup := false
		for _, u := range badPlan.Unsupported {
			if u.Feature == "mcp-token-env" {
				foundUnsup = true
			}
		}
		if !foundUnsup {
			t.Fatalf("expected mcp-token-env UnsupportedOption, got %+v", badPlan.Unsupported)
		}
	})

	t.Run("overlay strips apps and plugins tables and gates -c features.apps=false / features.plugins=false on codex features list", func(t *testing.T) {
		harness.ResetCodexMCPListCache()
		origHome := t.TempDir()
		if err := os.MkdirAll(filepath.Join(origHome, "plugins", "my-plugin"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(origHome, "config.toml"), []byte(`
model = "gpt-5.4"
[features]
apps = true
plugins = true
[apps.calendar]
enabled = true
[plugins.helper]
enabled = true
`), 0o600); err != nil {
			t.Fatal(err)
		}

		launchDir := filepath.Join(t.TempDir(), "launch-features")
		plan, err := cx.BuildLaunch(harness.LaunchContext{
			Bin: "/opt/bin/codex-modern",
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + origHome},
			RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
				if slices.Equal(argv, []string{"/opt/bin/codex-modern", "features", "list"}) {
					return []byte("apps\tstable\ttrue\nplugins\tstable\ttrue\nshell_tool\tstable\ttrue\n"), 0
				}
				return nil, 1
			},
		}, harness.HeadlessSpawn{
			Bin:       "/opt/bin/codex-modern",
			StateDir:  "/s",
			LaunchDir: launchDir,
			Tools:     harness.ToolPolicy{MCP: harness.MCPPolicy{Mode: harness.MCPNone}},
		})
		if err != nil {
			t.Fatalf("BuildLaunch: %v", err)
		}
		argvStr := strings.Join(plan.Argv, " ")
		for _, want := range []string{"-c features.apps=false", "-c features.plugins=false"} {
			if !strings.Contains(argvStr, want) {
				t.Errorf("argv missing %q:\n%s", want, argvStr)
			}
		}

		overlayDir := filepath.Join(launchDir, "codex-home")
		if _, err := os.Lstat(filepath.Join(overlayDir, "plugins")); !os.IsNotExist(err) {
			t.Errorf("overlay must not symlink plugins directory, err=%v", err)
		}
		rawCfg, err := os.ReadFile(filepath.Join(overlayDir, "config.toml"))
		if err != nil {
			t.Fatal(err)
		}
		decoded := map[string]any{}
		if err := toml.Unmarshal(rawCfg, &decoded); err != nil {
			t.Fatal(err)
		}
		if _, has := decoded["apps"]; has {
			t.Errorf("overlay config.toml retained [apps]:\n%s", rawCfg)
		}
		if _, has := decoded["plugins"]; has {
			t.Errorf("overlay config.toml retained [plugins]:\n%s", rawCfg)
		}
		feats, _ := decoded["features"].(map[string]any)
		if feats["apps"] != false || feats["plugins"] != false {
			t.Errorf("overlay config.toml [features] = %+v, want apps=false and plugins=false", feats)
		}
	})
}
