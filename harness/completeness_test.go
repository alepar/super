package harness

import (
	"bytes"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func parseNonTestHarnessFiles(t *testing.T) (*token.FileSet, map[string]*ast.File) {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir(.): %v", err)
	}
	fset := token.NewFileSet()
	files := make(map[string]*ast.File)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", name, err)
		}
		files[name] = f
	}
	if len(files) == 0 {
		t.Fatal("found zero non-test .go files in harness/")
	}
	return fset, files
}

func TestBuiltInAdaptersDoNotEmbedGeneric(t *testing.T) {
	fset, files := parseNonTestHarnessFiles(t)
	for name, f := range files {
		ast.Inspect(f, func(n ast.Node) bool {
			ts, ok := n.(*ast.TypeSpec)
			if !ok {
				return true
			}
			st, ok := ts.Type.(*ast.StructType)
			if !ok || st.Fields == nil {
				return true
			}
			for _, field := range st.Fields.List {
				if len(field.Names) > 0 {
					continue
				}
				switch ft := field.Type.(type) {
				case *ast.Ident:
					if ft.Name == "Generic" {
						pos := fset.Position(field.Pos())
						t.Errorf("%s:%d: struct %s embeds Generic; built-in adapters must implement Adapter directly", name, pos.Line, ts.Name.Name)
					}
				case *ast.StarExpr:
					if id, ok := ft.X.(*ast.Ident); ok && id.Name == "Generic" {
						pos := fset.Position(field.Pos())
						t.Errorf("%s:%d: struct %s embeds *Generic; built-in adapters must implement Adapter directly", name, pos.Line, ts.Name.Name)
					}
				}
			}
			return true
		})
	}
}

func TestCapabilitiesLiteralsExhaustive(t *testing.T) {
	rt := reflect.TypeFor[HeadlessCapabilities]()
	wantFields := make([]string, 0, rt.NumField())
	for i := range rt.NumField() {
		wantFields = append(wantFields, rt.Field(i).Name)
	}
	slices.Sort(wantFields)

	fset, files := parseNonTestHarnessFiles(t)
	literalCount := 0
	for name, f := range files {
		ast.Inspect(f, func(n ast.Node) bool {
			cl, ok := n.(*ast.CompositeLit)
			if !ok {
				return true
			}
			id, ok := cl.Type.(*ast.Ident)
			if !ok || id.Name != "HeadlessCapabilities" {
				return true
			}
			literalCount++
			pos := fset.Position(cl.Pos())
			seen := make(map[string]bool, len(cl.Elts))
			for _, elt := range cl.Elts {
				kv, ok := elt.(*ast.KeyValueExpr)
				if !ok {
					t.Errorf("%s:%d: unkeyed element in HeadlessCapabilities literal", name, pos.Line)
					continue
				}
				keyIdent, ok := kv.Key.(*ast.Ident)
				if !ok {
					t.Errorf("%s:%d: non-ident key in HeadlessCapabilities literal", name, pos.Line)
					continue
				}
				seen[keyIdent.Name] = true
			}
			for _, field := range wantFields {
				if !seen[field] {
					t.Errorf("%s:%d: HeadlessCapabilities literal omits field %s", name, pos.Line, field)
				}
			}
			return true
		})
	}
	if literalCount < 3 {
		t.Fatalf("found %d HeadlessCapabilities literals in harness/, want at least 3 (claude, codex, agy)", literalCount)
	}
}

func TestBuiltInHarnessesComplete(t *testing.T) {
	rt := reflect.TypeFor[HeadlessCapabilities]()
	names := append(slices.Clone(Names()), "generic")
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			a := For(name)
			if err := validateAdapter(a); err != nil {
				t.Fatalf("validateAdapter(%q): %v", name, err)
			}
			hl := a.Headless()
			if hl == nil {
				return
			}
			caps := hl.Spec().Capabilities
			rv := reflect.ValueOf(caps)
			for i := range rt.NumField() {
				fieldName := rt.Field(i).Name
				c, ok := rv.Field(i).Interface().(Capability)
				if !ok {
					t.Fatalf("HeadlessCapabilities.%s has unexpected type %s", fieldName, rt.Field(i).Type)
				}
				if err := validateCapability(name, fieldName, c); err != nil {
					t.Errorf("%v", err)
				}
			}
		})
	}
}

func hasUnsupportedFeature(unsup []UnsupportedOption, feature string) bool {
	for _, u := range unsup {
		if u.Feature == feature {
			if strings.TrimSpace(u.Reason) == "" {
				return false
			}
			return true
		}
	}
	return false
}

func sameLaunchDriver(a, b *LaunchDriver) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	if a == nil {
		return true
	}
	return a.Harness == b.Harness && a.Kind == b.Kind && a.LiveMessage == b.LiveMessage && bytes.Equal(bytes.TrimSpace(a.Config), bytes.TrimSpace(b.Config))
}

func sameLaunchBehavior(a, b LaunchPlan) bool {
	return slices.Equal(a.Argv, b.Argv) && slices.Equal(a.Env, b.Env) && sameLaunchDriver(a.Driver, b.Driver)
}

func TestHeadlessBuildLaunchContract(t *testing.T) {
	ResetCodexMCPListCache()
	ResetCodexAppServerProbeCache()
	ResetClaudeStreamInputProbeCache()
	ResetAgyACPProbeCache()
	t.Cleanup(func() {
		ResetCodexMCPListCache()
		ResetCodexAppServerProbeCache()
		ResetClaudeStreamInputProbeCache()
		ResetAgyACPProbeCache()
	})

	mcpConfigPath := filepath.Join(t.TempDir(), "mcp.json")
	mcpDoc := map[string]any{
		"mcpServers": map[string]any{
			"gamma": map[string]any{
				"command": "echo",
				"args":    []string{"ok"},
			},
		},
	}
	rawMCP, err := json.Marshal(mcpDoc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(mcpConfigPath, rawMCP, 0o600); err != nil {
		t.Fatal(err)
	}

	ctx := LaunchContext{
		Dir: t.TempDir(),
		Env: []string{"CODEX_HOME=" + t.TempDir()},
		RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
			if slices.Contains(argv, "app-server") && slices.Contains(argv, "--help") {
				return []byte("Usage: codex app-server [OPTIONS]\n      --stdio\n"), 0
			}
			if slices.Contains(argv, "mcp") && slices.Contains(argv, "list") {
				return []byte(`[{"name":"alpha","enabled":true},{"name":"beta","enabled":true}]`), 0
			}
			return nil, 1
		},
	}

	headlessCount := 0
	for _, name := range Names() {
		hl := HeadlessFor(name)
		if hl == nil {
			continue
		}
		headlessCount++
		t.Run(name, func(t *testing.T) {
			caps := hl.Spec().Capabilities
			base := HeadlessSpawn{
				Workspace: "/w",
				StateDir:  "/s",
				WF:        "/bin/wf",
			}
			basePlan, err := hl.BuildLaunch(ctx, base)
			if err != nil {
				t.Fatalf("baseline BuildLaunch: %v", err)
			}
			if len(basePlan.Unsupported) != 0 {
				t.Fatalf("baseline BuildLaunch reported unsupported options: %+v", basePlan.Unsupported)
			}

			// 1. MCPNone
			{
				req := base
				req.Tools.MCP = MCPPolicy{Mode: MCPNone}
				plan, err := hl.BuildLaunch(ctx, req)
				if err != nil {
					t.Fatalf("NoMCP BuildLaunch: %v", err)
				}
				if caps.NoMCP.Supported() {
					if sameLaunchBehavior(plan, basePlan) {
						t.Errorf("NoMCP supported on %s, but LaunchPlan did not change: %+v", name, plan)
					}
					if hasUnsupportedFeature(plan.Unsupported, "no-mcp") {
						t.Errorf("NoMCP with active RunCheck unexpectedly reported unsupported: %+v", plan.Unsupported)
					}
				} else if !hasUnsupportedFeature(plan.Unsupported, "no-mcp") {
					t.Errorf("NoMCP unsupported on %s, but LaunchPlan.Unsupported = %+v", name, plan.Unsupported)
				}
			}

			// 2. MCPAdd
			{
				req := base
				req.Tools.MCP = MCPPolicy{Mode: MCPAdd, Config: mcpConfigPath}
				plan, err := hl.BuildLaunch(ctx, req)
				if err != nil {
					t.Fatalf("MCPConfig BuildLaunch: %v", err)
				}
				if caps.MCPConfig.Supported() {
					if sameLaunchBehavior(plan, basePlan) {
						t.Errorf("MCPConfig supported on %s, but LaunchPlan did not change: %+v", name, plan)
					}
					if hasUnsupportedFeature(plan.Unsupported, "mcp-config") {
						t.Errorf("valid stdio MCPConfig unexpectedly reported unsupported on %s: %+v", name, plan.Unsupported)
					}
				} else if !hasUnsupportedFeature(plan.Unsupported, "mcp-config") {
					t.Errorf("MCPConfig unsupported on %s, but LaunchPlan.Unsupported = %+v", name, plan.Unsupported)
				}
			}

			// 3. AllowedTools (MCP rule + built-in rule)
			{
				reqMCP := base
				reqMCP.Tools.AllowedTools = []string{"mcp__alpha__ping"}
				planMCP, err := hl.BuildLaunch(ctx, reqMCP)
				if err != nil {
					t.Fatalf("AllowedTools(MCP) BuildLaunch: %v", err)
				}
				if caps.AllowedTools.Supported() {
					if sameLaunchBehavior(planMCP, basePlan) {
						t.Errorf("AllowedTools(MCP) supported on %s, but LaunchPlan did not change", name)
					}
				} else if !hasUnsupportedFeature(planMCP.Unsupported, "allowed-tools") {
					t.Errorf("AllowedTools unsupported on %s, but LaunchPlan.Unsupported = %+v", name, planMCP.Unsupported)
				}

				reqBuiltin := base
				reqBuiltin.Tools.AllowedTools = []string{"WebSearch"}
				planBuiltin, err := hl.BuildLaunch(ctx, reqBuiltin)
				if err != nil {
					t.Fatalf("AllowedTools(builtin) BuildLaunch: %v", err)
				}
				switch caps.AllowedTools.Level {
				case SupportNative:
					if sameLaunchBehavior(planBuiltin, basePlan) {
						t.Errorf("AllowedTools native on %s, but built-in rule did not change LaunchPlan", name)
					}
				case SupportPartial, SupportUnsupported:
					if sameLaunchBehavior(planBuiltin, basePlan) && !hasUnsupportedFeature(planBuiltin.Unsupported, "allowed-tools") {
						t.Errorf("AllowedTools partial/unsupported on %s dropped built-in rule silently: %+v", name, planBuiltin)
					}
				}
			}

			// 4. DisallowedTools (MCP rule + built-in rule)
			{
				reqMCP := base
				reqMCP.Tools.DisallowedTools = []string{"mcp__alpha__drop"}
				planMCP, err := hl.BuildLaunch(ctx, reqMCP)
				if err != nil {
					t.Fatalf("DisallowedTools(MCP) BuildLaunch: %v", err)
				}
				if caps.DisallowedTools.Supported() {
					if sameLaunchBehavior(planMCP, basePlan) {
						t.Errorf("DisallowedTools(MCP) supported on %s, but LaunchPlan did not change", name)
					}
				} else if !hasUnsupportedFeature(planMCP.Unsupported, "disallowed-tools") {
					t.Errorf("DisallowedTools unsupported on %s, but LaunchPlan.Unsupported = %+v", name, planMCP.Unsupported)
				}

				reqBuiltin := base
				reqBuiltin.Tools.DisallowedTools = []string{"WebFetch"}
				planBuiltin, err := hl.BuildLaunch(ctx, reqBuiltin)
				if err != nil {
					t.Fatalf("DisallowedTools(builtin) BuildLaunch: %v", err)
				}
				switch caps.DisallowedTools.Level {
				case SupportNative:
					if sameLaunchBehavior(planBuiltin, basePlan) {
						t.Errorf("DisallowedTools native on %s, but built-in rule did not change LaunchPlan", name)
					}
				case SupportPartial, SupportUnsupported:
					if sameLaunchBehavior(planBuiltin, basePlan) && !hasUnsupportedFeature(planBuiltin.Unsupported, "disallowed-tools") {
						t.Errorf("DisallowedTools partial/unsupported on %s dropped built-in rule silently: %+v", name, planBuiltin)
					}
				}
			}

			// 5. MinMCPTools
			{
				req := base
				req.Tools.MinMCPTools = map[string]int{"alpha": 2}
				plan, err := hl.BuildLaunch(ctx, req)
				if err != nil {
					t.Fatalf("MinMCPTools BuildLaunch: %v", err)
				}
				if caps.InitToolList.Supported() {
					if hasUnsupportedFeature(plan.Unsupported, "min-mcp-tools") {
						t.Errorf("%s supports InitToolList, so MinMCPTools must not report unsupported: %+v", name, plan.Unsupported)
					}
				} else {
					if !hasUnsupportedFeature(plan.Unsupported, "min-mcp-tools") {
						t.Errorf("%s lacks InitToolList, so MinMCPTools must report min-mcp-tools in Unsupported: %+v", name, plan.Unsupported)
					}
					if caps.RequiredMCP.Supported() && sameLaunchBehavior(plan, basePlan) {
						t.Errorf("%s supports RequiredMCP, so active server alpha must modify LaunchPlan: %+v", name, plan)
					}
				}
			}

			// 6. BuiltinTools
			{
				req := base
				req.Tools.BuiltinTools = []string{"Read", "Grep"}
				plan, err := hl.BuildLaunch(ctx, req)
				if err != nil {
					t.Fatalf("BuiltinTools BuildLaunch: %v", err)
				}
				if caps.BuiltinTools.Supported() {
					if sameLaunchBehavior(plan, basePlan) {
						t.Errorf("BuiltinTools supported on %s, but BuiltinTools did not change LaunchPlan", name)
					}
					if hasUnsupportedFeature(plan.Unsupported, "builtin-tools") {
						t.Errorf("BuiltinTools supported on %s, but unexpectedly reported unsupported: %+v", name, plan.Unsupported)
					}
				} else if !hasUnsupportedFeature(plan.Unsupported, "builtin-tools") {
					t.Errorf("BuiltinTools unsupported on %s, but LaunchPlan.Unsupported = %+v", name, plan.Unsupported)
				}
			}

			// 6b. SkillsNone
			{
				req := base
				req.Tools.Skills = SkillPolicy{Mode: SkillsNone}
				plan, err := hl.BuildLaunch(ctx, req)
				if err != nil {
					t.Fatalf("NoSkills BuildLaunch: %v", err)
				}
				if caps.NoSkills.Supported() {
					if sameLaunchBehavior(plan, basePlan) {
						t.Errorf("NoSkills supported on %s, but NoSkills did not change LaunchPlan", name)
					}
					if hasUnsupportedFeature(plan.Unsupported, "no-skills") {
						t.Errorf("NoSkills supported on %s, but unexpectedly reported unsupported: %+v", name, plan.Unsupported)
					}
				} else if !hasUnsupportedFeature(plan.Unsupported, "no-skills") {
					t.Errorf("NoSkills unsupported on %s, but LaunchPlan.Unsupported = %+v", name, plan.Unsupported)
				}
			}

			// 6c. SkillsDisable
			{
				req := base
				req.Tools.Skills = SkillPolicy{Mode: SkillsDisable, DisablePaths: []string{"/skills/demo/SKILL.md"}}
				plan, err := hl.BuildLaunch(ctx, req)
				if err != nil {
					t.Fatalf("DisabledSkillPaths BuildLaunch: %v", err)
				}
				if caps.SkillIsolation.Supported() {
					if sameLaunchBehavior(plan, basePlan) {
						t.Errorf("SkillIsolation supported on %s, but DisabledSkillPaths did not change LaunchPlan", name)
					}
					if hasUnsupportedFeature(plan.Unsupported, "skill-isolation") {
						t.Errorf("SkillIsolation supported on %s, but unexpectedly reported unsupported: %+v", name, plan.Unsupported)
					}
				} else if !hasUnsupportedFeature(plan.Unsupported, "skill-isolation") {
					t.Errorf("SkillIsolation unsupported on %s, but LaunchPlan.Unsupported = %+v", name, plan.Unsupported)
				}
			}

			// 7. Sandbox (against Writable baseline so SandboxReadOnly always alters confinement when supported)
			{
				wBase := base
				wBase.Writable = true
				wPlan, err := hl.BuildLaunch(ctx, wBase)
				if err != nil {
					t.Fatalf("Writable baseline BuildLaunch: %v", err)
				}
				req := wBase
				req.Sandbox = SandboxReadOnly
				plan, err := hl.BuildLaunch(ctx, req)
				if err != nil {
					t.Fatalf("Sandbox BuildLaunch: %v", err)
				}
				if caps.Sandbox.Supported() {
					if sameLaunchBehavior(plan, wPlan) {
						t.Errorf("Sandbox supported on %s, but SandboxReadOnly did not change Writable LaunchPlan", name)
					}
				} else if !hasUnsupportedFeature(plan.Unsupported, "sandbox") {
					t.Errorf("Sandbox unsupported on %s, but LaunchPlan.Unsupported = %+v", name, plan.Unsupported)
				}
			}

			// 8. Profile
			{
				req := base
				req.Profile = "review"
				plan, err := hl.BuildLaunch(ctx, req)
				if err != nil {
					t.Fatalf("Profile BuildLaunch: %v", err)
				}
				if caps.Profile.Supported() {
					if sameLaunchBehavior(plan, basePlan) {
						t.Errorf("Profile supported on %s, but Profile did not change LaunchPlan", name)
					}
				} else if !hasUnsupportedFeature(plan.Unsupported, "profile") {
					t.Errorf("Profile unsupported on %s, but LaunchPlan.Unsupported = %+v", name, plan.Unsupported)
				}
			}

			// 9. CapabilityHints
			{
				req := base
				req.Network = true
				plan, err := hl.BuildLaunch(ctx, req)
				if err != nil {
					t.Fatalf("CapabilityHints BuildLaunch: %v", err)
				}
				if caps.CapabilityHints.Supported() {
					if sameLaunchBehavior(plan, basePlan) {
						t.Errorf("CapabilityHints supported on %s, but Network did not change LaunchPlan", name)
					}
				} else if !hasUnsupportedFeature(plan.Unsupported, "capability-hints") {
					t.Errorf("CapabilityHints unsupported on %s, but LaunchPlan.Unsupported = %+v", name, plan.Unsupported)
				}
			}

			// 10. SessionFork & EphemeralLeafForks
			{
				fk := hl.Fork()
				forkBase := base
				forkBase.Mode = LaunchFork
				forkBase.ParentSession = "parent-sess-1"
				forkPlan, err := hl.BuildLaunch(ctx, forkBase)
				if fk != nil {
					if err != nil {
						t.Fatalf("Fork supported on %s, but BuildLaunch failed: %v", name, err)
					}
					if sameLaunchBehavior(forkPlan, basePlan) {
						t.Errorf("Fork supported on %s, but LaunchFork did not change LaunchPlan", name)
					}
					ephReq := forkBase
					ephReq.Ephemeral = true
					ephPlan, err := hl.BuildLaunch(ctx, ephReq)
					if err != nil {
						t.Fatalf("Ephemeral fork BuildLaunch on %s: %v", name, err)
					}
					if fk.Meta().EphemeralLeafForks {
						if sameLaunchBehavior(ephPlan, forkPlan) {
							t.Errorf("EphemeralLeafForks supported on %s, but Ephemeral did not change fork LaunchPlan", name)
						}
					} else if !hasUnsupportedFeature(ephPlan.Unsupported, "ephemeral") {
						t.Errorf("EphemeralLeafForks unsupported on %s, but LaunchPlan.Unsupported = %+v", name, ephPlan.Unsupported)
					}
				} else {
					if err == nil {
						t.Errorf("Fork unsupported on %s, but BuildLaunch(LaunchFork) succeeded: %v", name, forkPlan.Argv)
					}
					ephFresh := base
					ephFresh.Ephemeral = true
					ephPlan, err := hl.BuildLaunch(ctx, ephFresh)
					if err != nil {
						t.Fatalf("Ephemeral fresh BuildLaunch on %s: %v", name, err)
					}
					if !hasUnsupportedFeature(ephPlan.Unsupported, "ephemeral") {
						t.Errorf("EphemeralLeafForks unsupported on %s, but LaunchPlan.Unsupported = %+v", name, ephPlan.Unsupported)
					}
				}
			}

			// 11. SessionResume
			{
				resReq := base
				resReq.Mode = LaunchResume
				resReq.ParentSession = "prior-sess-1"
				resPlan, err := hl.BuildLaunch(ctx, resReq)
				if hl.Resume() != nil {
					if err != nil {
						t.Fatalf("Resume supported on %s, but BuildLaunch(LaunchResume) failed: %v", name, err)
					}
					if sameLaunchBehavior(resPlan, basePlan) {
						t.Errorf("Resume supported on %s, but LaunchResume did not change LaunchPlan", name)
					}
				} else if err == nil {
					t.Errorf("Resume unsupported on %s, but BuildLaunch(LaunchResume) succeeded: %v", name, resPlan.Argv)
				}
			}

			// 12. EarlySettle
			{
				settleReq := base
				settleReq.SettledPath = "/s/unit.status.settled"
				settlePlan, err := hl.BuildLaunch(ctx, settleReq)
				if err != nil {
					t.Fatalf("EarlySettle BuildLaunch on %s: %v", name, err)
				}
				if caps.EarlySettle.Supported() {
					if sameLaunchBehavior(settlePlan, basePlan) {
						t.Errorf("EarlySettle supported on %s, but SettledPath did not change LaunchPlan", name)
					}
				} else if !sameLaunchBehavior(settlePlan, basePlan) {
					t.Errorf("EarlySettle unsupported on %s, but SettledPath changed LaunchPlan: %+v", name, settlePlan)
				}
			}
		})
	}
	if headlessCount < 3 {
		t.Fatalf("tested %d headless harnesses, want at least 3", headlessCount)
	}

	t.Run("codex-exec-fallback", func(t *testing.T) {
		cx := HeadlessFor("codex")
		fallbackCtx := LaunchContext{
			Dir: t.TempDir(),
			Env: []string{"CODEX_HOME=" + t.TempDir()},
			RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
				if slices.Contains(argv, "mcp") && slices.Contains(argv, "list") {
					return []byte(`[{"name":"alpha","enabled":true}]`), 0
				}
				return nil, 1 // app-server --help unavailable
			},
		}
		plan, err := cx.BuildLaunch(fallbackCtx, HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Tools:     ToolPolicy{MinMCPTools: map[string]int{"alpha": 2}},
		})
		if err != nil {
			t.Fatalf("fallback BuildLaunch: %v", err)
		}
		if plan.Driver != nil || !plan.NoInitEvent {
			t.Fatalf("fallback LaunchPlan = %+v, want Driver=nil and NoInitEvent=true", plan)
		}
		if !slices.Contains(plan.Argv, "exec") || !hasUnsupportedFeature(plan.Unsupported, "min-mcp-tools") {
			t.Fatalf("fallback LaunchPlan must use codex exec and surface min-mcp-tools warning: %+v", plan)
		}
	})

	t.Run("claude-stream-json", func(t *testing.T) {
		ResetClaudeStreamInputProbeCache()
		t.Cleanup(ResetClaudeStreamInputProbeCache)

		cl := HeadlessFor("claude")
		streamCtx := LaunchContext{
			Dir: t.TempDir(),
			RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
				if slices.Contains(argv, "--help") {
					return []byte("Usage: claude [options]\n  --input-format <format>\n  --replay-user-messages\n"), 0
				}
				return nil, 1
			},
		}
		plan, err := cl.BuildLaunch(streamCtx, HeadlessSpawn{
			Workspace:   "/w",
			StateDir:    "/s",
			WF:          "/bin/wf",
			SettledPath: "/s/unit.status.settled",
		})
		if err != nil {
			t.Fatalf("claude stream-json BuildLaunch: %v", err)
		}
		if plan.Driver == nil || plan.Driver.Harness != "claude" || plan.Driver.Kind != claudeDriverKindStreamJSON || !plan.Driver.LiveMessage || plan.NoInitEvent {
			t.Fatalf("claude stream-json LaunchPlan.Driver = %+v (NoInitEvent=%v), want claude/%s LiveMessage=true NoInitEvent=false",
				plan.Driver, plan.NoInitEvent, claudeDriverKindStreamJSON)
		}
		inIdx := slices.Index(plan.Argv, "--input-format")
		replayIdx := slices.Index(plan.Argv, "--replay-user-messages")
		outIdx := slices.Index(plan.Argv, "--output-format")
		if inIdx < 0 || inIdx+1 >= len(plan.Argv) || plan.Argv[inIdx+1] != "stream-json" || replayIdx != inIdx+2 || outIdx != replayIdx+1 {
			t.Fatalf("expected --input-format stream-json --replay-user-messages immediately before --output-format: %v", plan.Argv)
		}
		if !slices.Contains(plan.Argv, "--settings") || !slices.Contains(plan.Env, SettleFileVar+"=/s/unit.status.settled") {
			t.Fatalf("claude stream-json LaunchPlan dropped EarlySettle settings/env: argv=%v env=%v", plan.Argv, plan.Env)
		}

		// LaunchBridgeSeed always stays 1-turn without live driver even when stream-json is supported.
		seedPlan, err := cl.BuildLaunch(streamCtx, HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Mode:      LaunchBridgeSeed,
		})
		if err != nil {
			t.Fatalf("claude LaunchBridgeSeed BuildLaunch: %v", err)
		}
		if seedPlan.Driver != nil || slices.Contains(seedPlan.Argv, "--replay-user-messages") {
			t.Fatalf("LaunchBridgeSeed must stay 1-turn without Driver or --replay-user-messages: %+v", seedPlan)
		}
	})

	t.Run("agy-acp", func(t *testing.T) {
		ResetAgyACPProbeCache()
		t.Cleanup(ResetAgyACPProbeCache)

		ag := HeadlessFor("agy")
		acpCtx := LaunchContext{
			Dir: t.TempDir(),
			RunCheck: func(argv, _ []string, _ string) ([]byte, int) {
				if slices.Contains(argv, "acp") && slices.Contains(argv, "--help") {
					return []byte("Usage: agy acp [options]\n  --stdio\n"), 0
				}
				return nil, 1
			},
		}
		plan, err := ag.BuildLaunch(acpCtx, HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			TmpDir:    "/short-tmp",
			WF:        "/bin/wf",
		})
		if err != nil {
			t.Fatalf("agy acp BuildLaunch: %v", err)
		}
		if plan.Driver == nil || plan.Driver.Harness != "agy" || plan.Driver.Kind != agyDriverKindACP || !plan.Driver.LiveMessage || plan.NoInitEvent {
			t.Fatalf("agy acp LaunchPlan.Driver = %+v (NoInitEvent=%v), want agy/%s LiveMessage=true NoInitEvent=false",
				plan.Driver, plan.NoInitEvent, agyDriverKindACP)
		}
		wantArgv := []string{"agy", "acp", "--stdio", "--dangerously-skip-permissions", "--add-dir", "/s", "--add-dir", "/short-tmp"}
		if !slices.Equal(plan.Argv, wantArgv) {
			t.Fatalf("agy acp default argv = %v, want %v", plan.Argv, wantArgv)
		}

		// ConfinedReadOnly / policy rules omit --dangerously-skip-permissions and add --sandbox where requested.
		roPlan, err := ag.BuildLaunch(acpCtx, HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			WF:        "/bin/wf",
			Sandbox:   SandboxReadOnly,
		})
		if err != nil {
			t.Fatalf("agy acp SandboxReadOnly BuildLaunch: %v", err)
		}
		if slices.Contains(roPlan.Argv, "--dangerously-skip-permissions") || !slices.Contains(roPlan.Argv, "--sandbox") {
			t.Fatalf("agy acp SandboxReadOnly argv = %v, want --sandbox without --dangerously-skip-permissions", roPlan.Argv)
		}

		// SkillsNone under auto falls back cleanly to print mode (--disable-slash-commands).
		noSkillsPlan, err := ag.BuildLaunch(acpCtx, HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Tools:     ToolPolicy{Skills: SkillPolicy{Mode: SkillsNone}},
		})
		if err != nil {
			t.Fatalf("agy auto SkillsNone BuildLaunch: %v", err)
		}
		if noSkillsPlan.Driver != nil || !slices.Contains(noSkillsPlan.Argv, "--disable-slash-commands") {
			t.Fatalf("agy auto SkillsNone must fall back to print mode with --disable-slash-commands: %+v", noSkillsPlan)
		}

		// Explicit SUPER_WF_AGY_TRANSPORT=acp refuses SkillsNone clearly.
		explicitACPCtx := acpCtx
		explicitACPCtx.Env = []string{AgyTransportVar + "=acp"}
		if _, err := ag.BuildLaunch(explicitACPCtx, HeadlessSpawn{
			Workspace: "/w",
			StateDir:  "/s",
			Tools:     ToolPolicy{Skills: SkillPolicy{Mode: SkillsNone}},
		}); err == nil {
			t.Fatal("expected explicit SUPER_WF_AGY_TRANSPORT=acp + SkillsNone to return an error")
		}
	})
}
