package harness_test

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
)

// TestMCPSpillSandboxAndPermissionInvariants verifies offline launch-config and
// file-permission invariants for oversized (>256 KiB / >50,000-char) MCP tool
// payload spills across Codex and Claude:
//
//   - Codex app-server: the supervisor's driver spills raw >256 KiB MCP
//     arguments/result/error fields atomically (0600) into TraceDir
//     (<runDir>/traces/mcp/<sha256>.json under StateRoot), and SandboxReadOnly
//     emits codexSandboxPolicy{Type: "readOnly", NetworkAccess: false} which
//     permits local filesystem reads of StateDir / TMPDIR while blocking writes
//     and outbound network access.
//
//   - Claude Code ([R14], [R15]): Claude Code itself spills oversized MCP text
//     tool results (>50,000 characters or >MAX_MCP_OUTPUT_TOKENS, default
//     25,000 tokens) into ~/.claude/projects/<project>/<session>/tool-results/
//     (under $CLAUDE_CONFIG_DIR / ~/.claude), NOT into req.StateDir. Thus
//     `--add-dir <StateDir>` alone does NOT cover Claude's MCP spill directory;
//     instead, reading spilled MCP results under `--permission-mode dontAsk`
//     (emitted for SandboxReadOnly and non-writable SandboxWorkspaceWrite)
//     depends on bare `Read` in `--allowedTools` (which pre-approves Read
//     outside working directories under default Claude settings, subject to
//     BuiltinTools/DisallowedTools not stripping Read and user/managed/repo
//     settings not enabling permissions.blockReadsOutsideWorkingDirectories).
//     End-to-end live CLI verification is covered in claude_mcp_live_test.go
//     and codex_app_server_live_test.go under WF_LIVE_HARNESS_TEST=1.
func TestMCPSpillSandboxAndPermissionInvariants(t *testing.T) {
	t.Run("codex SandboxReadOnly emits readOnly policy and writes readable 0600 spill blobs under StateDir/traces/mcp", func(t *testing.T) {
		cx := harness.HeadlessFor("codex")
		stateDir := t.TempDir()
		workDir := t.TempDir()
		traceDir := filepath.Join(stateDir, "runs", "r-spill", "traces", "mcp")
		launchDir := filepath.Join(stateDir, "runs", "r-spill", "launches", "L1")

		mcpCfg := filepath.Join(stateDir, "launch.mcp.json")
		if err := os.WriteFile(mcpCfg, []byte(`{"mcpServers":{"gw":{"type":"http","url":"http://127.0.0.1:18080/mcp/0123456789abcdef0123456789abcdef/gw"}}}`), 0o600); err != nil {
			t.Fatal(err)
		}

		plan, err := cx.BuildLaunch(appServerProbeCtx(t), harness.HeadlessSpawn{
			Workspace: workDir,
			StateDir:  stateDir,
			LaunchDir: launchDir,
			TraceDir:  traceDir,
			Sandbox:   harness.SandboxReadOnly,
			Tools: harness.ToolPolicy{
				MCP:          harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpCfg},
				AllowedTools: []string{"mcp__gw__*"},
			},
		})
		if err != nil || plan.Driver == nil {
			t.Fatalf("codex BuildLaunch: plan=%+v err=%v", plan, err)
		}

		var cfg struct {
			Cwd           string `json:"cwd"`
			SandboxMode   string `json:"sandboxMode"`
			TraceDir      string `json:"traceDir"`
			SandboxPolicy *struct {
				Type          string   `json:"type"`
				WritableRoots []string `json:"writableRoots"`
				NetworkAccess *bool    `json:"networkAccess"`
			} `json:"sandboxPolicy"`
		}
		if err := json.Unmarshal(plan.Driver.Config, &cfg); err != nil {
			t.Fatalf("decode Driver.Config: %v", err)
		}
		if cfg.SandboxMode != "read-only" || cfg.SandboxPolicy == nil || cfg.SandboxPolicy.Type != "readOnly" {
			t.Fatalf("expected SandboxMode=read-only & SandboxPolicy.Type=readOnly, got %+v", cfg)
		}
		if cfg.SandboxPolicy.NetworkAccess == nil || *cfg.SandboxPolicy.NetworkAccess {
			t.Fatalf("expected NetworkAccess=false under SandboxReadOnly, got %+v", cfg.SandboxPolicy)
		}
		if len(cfg.SandboxPolicy.WritableRoots) != 0 {
			t.Fatalf("expected zero WritableRoots under SandboxReadOnly, got %v", cfg.SandboxPolicy.WritableRoots)
		}
		if cfg.TraceDir != traceDir {
			t.Fatalf("TraceDir = %q, want %q", cfg.TraceDir, traceDir)
		}

		// Drive a >256 KiB tool result and confirm the spilled blob under StateDir is readable by the current user (0600).
		hugePayload := strings.Repeat("S", (256<<10)+8192) + "_SENTINEL_END"
		_, _, _, driveErr := runFakeCodexPeer(t, context.Background(), plan, "Read spill", nil,
			func(t *testing.T, r *bufio.Reader, writeFrame func(v any), rec *[]fakeRPCFrame) {
				for {
					f, ok := readPeerFrame(r, rec)
					if !ok {
						return
					}
					switch f.Method {
					case "initialize":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
					case "thread/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"thread": map[string]any{"id": "tid-spill"}}})
					case "mcpServerStatus/list":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"data": []any{}}})
					case "turn/start":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-spill"}}})
						writeFrame(map[string]any{
							"method": "item/completed",
							"params": map[string]any{
								"threadId": "tid-spill",
								"turnId":   "turn-spill",
								"item": map[string]any{
									"id":        "spill-1",
									"type":      "mcpToolCall",
									"server":    "gw",
									"tool":      "big_tool",
									"status":    "completed",
									"arguments": map[string]any{},
									"result":    map[string]any{"content": []any{map[string]any{"type": "text", "text": hugePayload}}},
								},
							},
						})
						writeFrame(map[string]any{
							"method": "turn/completed",
							"params": map[string]any{"threadId": "tid-spill", "turn": map[string]any{"id": "turn-spill", "status": "completed"}},
						})
					case "thread/unsubscribe":
						writeFrame(map[string]any{"id": f.ID, "result": map[string]any{}})
						return
					}
				}
			})
		if driveErr != nil {
			t.Fatalf("DriveLaunch: %v", driveErr)
		}

		entries, err := os.ReadDir(traceDir)
		if err != nil || len(entries) != 1 {
			t.Fatalf("ReadDir(%s) = (%d entries, %v), want 1 spill file", traceDir, len(entries), err)
		}
		spillFile := filepath.Join(traceDir, entries[0].Name())
		fi, err := os.Stat(spillFile)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Errorf("spill file mode = %#o, want 0600", fi.Mode().Perm())
		}
		rawSpill, err := os.ReadFile(spillFile)
		if err != nil || !strings.Contains(string(rawSpill), "_SENTINEL_END") {
			t.Fatalf("spill file unreadable or missing trailing sentinel (err=%v)", err)
		}
	})

	t.Run("claude dontAsk launch pre-approves bare Read and normalized gateway rules for ~/.claude/projects/.../tool-results/ spills", func(t *testing.T) {
		cl := harness.HeadlessFor("claude")
		stateDir := t.TempDir()
		workDir := t.TempDir()
		mcpCfg := filepath.Join(stateDir, "claude.mcp.json")
		if err := os.WriteFile(mcpCfg, []byte(`{"mcpServers":{"my.server":{"type":"http","url":"http://127.0.0.1:18080/mcp/0123456789abcdef0123456789abcdef/my.server"}}}`), 0o600); err != nil {
			t.Fatal(err)
		}

		for _, sb := range []harness.HeadlessSandbox{harness.SandboxReadOnly, harness.SandboxWorkspaceWrite} {
			plan, err := cl.BuildLaunch(harness.LaunchContext{}, harness.HeadlessSpawn{
				Workspace: workDir,
				StateDir:  stateDir,
				Sandbox:   sb,
				Writable:  false,
				Tools: harness.ToolPolicy{
					MCP:          harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpCfg},
					AllowedTools: []string{"mcp__my.server__*"},
				},
			})
			if err != nil {
				t.Fatalf("claude BuildLaunch(%q): %v", sb, err)
			}
			permIdx := slices.Index(plan.Argv, "--permission-mode")
			if permIdx < 0 || permIdx+1 >= len(plan.Argv) || plan.Argv[permIdx+1] != "dontAsk" {
				t.Fatalf("sandbox=%q expected --permission-mode dontAsk, got %v", sb, plan.Argv)
			}
			allowIdx := slices.Index(plan.Argv, "--allowedTools")
			if allowIdx < 0 {
				t.Fatalf("sandbox=%q missing --allowedTools: %v", sb, plan.Argv)
			}
			allowed := plan.Argv[allowIdx+1:]
			// Bare "Read" (unscoped to StateDir/Workspace) is required so Claude dontAsk
			// can read >50,000-char MCP results spilled into ~/.claude/projects/<project>/<session>/tool-results/.
			if !slices.Contains(allowed, "Read") {
				t.Errorf("sandbox=%q --allowedTools missing bare Read required for ~/.claude/projects/.../tool-results/ spill readback: %v", sb, allowed)
			}
			if !slices.Contains(allowed, "mcp__my_server__*") {
				t.Errorf("sandbox=%q --allowedTools missing normalized mcp__my_server__*: %v", sb, allowed)
			}
		}
	})
}
