package wf

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

func TestServerCallTimeoutWithMarginAndTimeoutPrecedence(t *testing.T) {
	if got := ServerCallTimeoutWithMargin(0, 0); got != 0 {
		t.Fatalf("ServerCallTimeoutWithMargin(0, 0) = %s, want 0", got)
	}
	if got := ServerCallTimeoutWithMargin(120*time.Second, 0); got != 108*time.Second {
		t.Fatalf("ServerCallTimeoutWithMargin(120s, 0) = %s, want 108s", got)
	}
	if got := ServerCallTimeoutWithMargin(10*time.Second, 0); got != 8*time.Second {
		t.Fatalf("ServerCallTimeoutWithMargin(10s, 0) = %s, want 8s", got)
	}
	if got := ServerCallTimeoutWithMargin(200*time.Millisecond, 0); got != 150*time.Millisecond {
		t.Fatalf("ServerCallTimeoutWithMargin(200ms, 0) = %s, want 150ms", got)
	}
	if got := ServerCallTimeoutWithMargin(60*time.Second, 15*time.Second); got != 45*time.Second {
		t.Fatalf("ServerCallTimeoutWithMargin(60s, 15s) = %s, want 45s", got)
	}

	// Verify per-harness and run-level profile TOML parsing for mcp_tool_timeout / mcp_tool_timeouts.
	profPath := filepath.Join(t.TempDir(), "profiles.toml")
	if err := os.WriteFile(profPath, []byte(`
default = "tuned"
[profiles.tuned.headless]
mcp_tool_timeout = "90s"
mcp_startup_timeout = "25s"
[profiles.tuned.headless.mcp_tool_timeouts]
codex = "150s"
[profiles.tuned.headless.mcp_startup_timeouts]
claude = "12s"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	rp, err := ResolveProfile("tuned", "demo", ProfileLookupOptions{ProfileFile: profPath})
	if err != nil {
		t.Fatalf("ResolveProfile: %v", err)
	}
	if rp == nil || rp.Headless == nil {
		t.Fatalf("ResolvedProfile.Headless is nil: %+v", rp)
	}
	if rp.Headless.MCPToolTimeout != 90*time.Second || rp.Headless.MCPStartupTimeout != 25*time.Second {
		t.Fatalf("Headless base MCP timeouts = (%s, %s), want (90s, 25s)", rp.Headless.MCPToolTimeout, rp.Headless.MCPStartupTimeout)
	}
	if rp.Headless.HarnessMCPToolTimeouts["codex"] != 150*time.Second || rp.Headless.HarnessMCPStartupTimeouts["claude"] != 12*time.Second {
		t.Fatalf("Headless per-harness MCP timeouts = (%+v, %+v)", rp.Headless.HarnessMCPToolTimeouts, rp.Headless.HarnessMCPStartupTimeouts)
	}

	c := &cycle{
		e: &Engine{opts: EngineOptions{}},
		st: &runState{
			started: &RunStartedData{
				Headless: rp.Headless,
				MCPGateway: &MCPGatewayJournalConfig{
					ToolTimeout:    60 * time.Second,
					StartupTimeout: 10 * time.Second,
				},
			},
		},
	}
	// Per-harness override wins for codex; run-wide HeadlessConfig wins for claude; explicit MCPGatewayConfig wins over both.
	if got := c.gatewayToolTimeoutFor("codex"); got != 150*time.Second {
		t.Errorf("gatewayToolTimeoutFor(codex) = %s, want 150s", got)
	}
	if got := c.gatewayToolTimeoutFor("claude"); got != 90*time.Second {
		t.Errorf("gatewayToolTimeoutFor(claude) = %s, want 90s", got)
	}
	if got := c.gatewayStartupTimeoutFor("claude"); got != 12*time.Second {
		t.Errorf("gatewayStartupTimeoutFor(claude) = %s, want 12s", got)
	}
	c.e.opts.MCPGatewayConfig = &MCPGatewayRunConfig{ToolTimeout: 45 * time.Second}
	if got := c.gatewayToolTimeoutFor("codex"); got != 45*time.Second {
		t.Errorf("explicit MCPGatewayConfig gatewayToolTimeoutFor(codex) = %s, want 45s", got)
	}
}

func TestModeAServerTimeoutMarginAndModeBCallTimeoutMSCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Mode A: RunDriver with GatewayToolTimeout=200ms configures embedded server CallTimeout=150ms
	// while passing 200ms to the headless client, so a slow tool times out cleanly on the server
	// with CallStatusTimedOut, CancelSourceServerTimeout, and a committed DeliveryReceipt!
	slowFactory := mcpgw.ResolverFactory(func(context.Context, mcpgw.RunRef) (mcpgw.Resolver, error) {
		return &slowTimeoutResolver{}, nil
	})

	d := New("gw-timeout-margin")
	ag := NewAgent[gwAskA, gwAns](d)
	ag.Labels("mcp-worker")
	end := NewTerminal[gwDone](d, Success)
	stop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, stop)
	toEnd := ag.To(end, "done")
	ag.Spec(PromptText("call slow tool"), Retry[gwAskA](Const(1), ag.To(stop, "stop")))
	ag.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
	ag.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

	wsDir := t.TempDir()
	stateDir := filepath.Join(t.TempDir(), "mode-a-state")
	proc := newGWMockProc()
	var childClientTimeoutEnv string
	proc.onStart = func(rec *gwLaunchRecord) error {
		childClientTimeoutEnv = envValue(rec.env, "MCP_TOOL_TIMEOUT")
		cfgPath := extractMCPConfigPathFromArgv(rec.argv)
		claim := envValue(rec.env, harness.ClaimVar)
		recEnv := slices.Clone(rec.env)
		go func(pid int, cpath, claimTok, outPath string, envSnap []string) {
			performMCPHandshakeAndCallWithEnv(t, cpath, envSnap, "alpha", "slow_op", map[string]any{})
			writeClaudeInitStream(t, outPath, "sess-timeout-margin", []string{"alpha"}, true)
			eng := NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
				Defs:      []*Def{d},
				Workspace: wsDir,
				StateRoot: stateDir,
				RunDir:    func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			}).(*Engine)
			entries, _ := os.ReadDir(filepath.Join(stateDir, "runs"))
			for _, ent := range entries {
				rid, perr := ParseRunID(ent.Name())
				if perr != nil {
					continue
				}
				var unitName string
				_ = eng.withReadOnly(rid, func(c *cycle) error {
					unitName = c.unitByClaim(claimTok)
					return nil
				})
				if unitName != "" {
					_, _ = eng.Done(rid, unitName, Submission{Output: json.RawMessage(`{"msg":"done"}`)})
					proc.setState(pid, HeadlessExited)
					return
				}
			}
		}(rec.pid, cfgPath, claim, rec.stdoutPath, recEnv)
		return nil
	}

	res, err := RunIsolated[struct{}](ctx, IsolatedRunConfig{
		Def:                d,
		Workspace:          wsDir,
		StateRoot:          stateDir,
		HeadlessProcess:    proc,
		ResolverFactory:    slowFactory,
		RequireGateway:     true,
		GatewayToolTimeout: 200 * time.Millisecond,
		Poll:               10 * time.Millisecond,
	})
	if err != nil || res.Outcome != Success {
		t.Fatalf("RunIsolated(Mode A margin) = (%+v, %v), want Success", res, err)
	}
	if childClientTimeoutEnv != "200" {
		t.Fatalf("Claude child MCP_TOOL_TIMEOUT = %q, want \"200\" (full client timeout)", childClientTimeoutEnv)
	}
	if res.Usage.Total.MCPCallCount != 1 || res.Usage.Total.MCPTimeoutCount != 1 {
		t.Fatalf("res.Usage.Total MCP stats = %+v, want 1 call / 1 timeout", res.Usage.Total)
	}
	renderedUsage := RenderUsage(res.Usage)
	for _, col := range []string{"MCP CALLS", "MCP TIMEOUTS", "MCP WAIT"} {
		if !strings.Contains(renderedUsage, col) {
			t.Errorf("RenderUsage missing column %q:\n%s", col, renderedUsage)
		}
	}

	// Inspect MCPTelemetry to verify CancelSourceServerTimeout and paired DeliveryReceipt!
	inspectEng := NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
		Defs:      []*Def{d},
		Workspace: wsDir,
		StateRoot: stateDir,
	}).(*Engine)
	tel, err := inspectEng.MCPTelemetry(res.RunID)
	if err != nil {
		t.Fatalf("MCPTelemetry: %v", err)
	}
	if len(tel.Calls) != 1 {
		t.Fatalf("tel.Calls len = %d, want 1", len(tel.Calls))
	}
	if tel.Calls[0].Receipt.Status != mcpgw.CallStatusTimedOut || tel.Calls[0].Receipt.CancelSource != mcpgw.CancelSourceServerTimeout {
		t.Fatalf("CallReceipt = %+v, want CallStatusTimedOut + CancelSourceServerTimeout", tel.Calls[0].Receipt)
	}
	if tel.Calls[0].Delivery == nil || !tel.Calls[0].Delivery.WriteOK || tel.Calls[0].Delivery.CallID != tel.Calls[0].Receipt.CallID {
		t.Fatalf("CorrelatedMCPCall.Delivery = %+v, want WriteOK DeliveryReceipt matching CallID", tel.Calls[0].Delivery)
	}

	// 2. Mode B external ControlServer with CallTimeout=5s >= client ToolTimeout=2s:
	// - Required=true fails closed with ErrRejected.
	// - Required=false (auto) records DegradedMCPTimeoutMargin once and continues.
	cs, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
		AdminToken:    "0123456789abcdef0123456789abcdef",
		Factory:       slowFactory,
		ListenAddr:    "127.0.0.1:0",
		ServerOptions: []mcpgw.ServerOption{mcpgw.WithCallTimeout(5 * time.Second)},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctrlFile, stopDaemon := startCountingControlDaemon(t, cs, &http.Server{Handler: cs.Handler()}, "0123456789abcdef0123456789abcdef", d.Name())
	defer stopDaemon()

	extClient, err := newHTTPGatewayClientFromFile(ctrlFile)
	if err != nil {
		t.Fatal(err)
	}
	defer extClient.Close(ctx)

	// Required=true -> fails closed!
	reqState := filepath.Join(t.TempDir(), "mode-b-req")
	reqEng := NewEngine(FileJournal(reqState), NewAdapters(), EngineOptions{
		Defs:      []*Def{d},
		Workspace: wsDir,
		StateRoot: reqState,
		Harness:   "generic",
		MCPGatewayConfig: &MCPGatewayRunConfig{
			Required:    true,
			ToolTimeout: 2 * time.Second,
		},
		MCPGateway: extClient,
	}).(*Engine)
	reqRun, err := reqEng.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	reqDrv := &RunDriver{
		Run:                reqRun,
		Coordinator:        Coordinator{Program: true},
		ExternalGateway:    extClient,
		RequireGateway:     true,
		GatewayToolTimeout: 2 * time.Second,
	}
	if _, serr := reqDrv.Step(reqEng); !errors.Is(serr, ErrRejected) || !strings.Contains(serr.Error(), "must be shorter than client tool timeout") {
		t.Fatalf("Mode B required Step err = %v, want ErrRejected timeout margin error", serr)
	}

	// Required=false (auto) -> proceeds and records DegradedMCPTimeoutMargin once!
	autoState := filepath.Join(t.TempDir(), "mode-b-auto")
	autoEng := NewEngine(FileJournal(autoState), NewAdapters(), EngineOptions{
		Defs:            []*Def{d},
		Workspace:       wsDir,
		StateRoot:       autoState,
		Harness:         "generic",
		HeadlessProcess: proc,
		HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
			return HarnessCheckedData{Available: true}
		},
		MCPGatewayConfig: &MCPGatewayRunConfig{
			Required:    false,
			ToolTimeout: 2 * time.Second,
		},
		MCPGateway: extClient,
	}).(*Engine)
	autoRun, err := autoEng.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := autoEng.HandOut(autoRun, 1); err != nil {
		t.Fatalf("Mode B auto HandOut err = %v, want nil with degraded warning", err)
	}
	if _, err := autoEng.HandOut(autoRun, 1); err != nil {
		t.Fatalf("Mode B auto second HandOut err = %v", err)
	}
	stAuto, err := autoEng.Status(autoRun)
	if err != nil {
		t.Fatal(err)
	}
	marginWarns := 0
	for _, dg := range stAuto.Degraded {
		if dg.Kind == DegradedMCPTimeoutMargin {
			marginWarns++
		}
	}
	if marginWarns != 1 {
		t.Fatalf("DegradedMCPTimeoutMargin count = %d, want 1 (deduplicated): %+v", marginWarns, stAuto.Degraded)
	}
}

type slowTimeoutResolver struct{}

func (slowTimeoutResolver) Catalog(context.Context, mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
	return []mcpgw.Server{
		{
			Name:  "alpha",
			Tools: []mcpgw.Tool{{Name: "slow_op", InputSchema: json.RawMessage(`{"type":"object"}`)}},
		},
	}, nil
}

func (slowTimeoutResolver) Resolve(ctx context.Context, _ mcpgw.Call) (mcpgw.Reply, error) {
	<-ctx.Done()
	return mcpgw.Reply{}, ctx.Err()
}

func (slowTimeoutResolver) Close(context.Context) error { return nil }

func TestUsageClientDisconnectTimeoutCountingAndAmbiguousDuplicateTelemetry(t *testing.T) {
	base := time.Date(2026, 12, 28, 8, 0, 0, 0, time.UTC)
	calls, timeouts, cancels, waitMS := summarizeMCPReceipts([]mcpgw.CallReceipt{
		{
			CallID:      "c1",
			Status:      mcpgw.CallStatusOK,
			StartedAt:   base,
			CompletedAt: base.Add(100 * time.Millisecond),
		},
		{
			CallID:       "c2",
			Status:       mcpgw.CallStatusTimedOut,
			CancelSource: mcpgw.CancelSourceServerTimeout,
			StartedAt:    base.Add(200 * time.Millisecond),
			CompletedAt:  base.Add(500 * time.Millisecond),
		},
		{
			CallID:       "c3",
			Status:       mcpgw.CallStatusCancelled,
			CancelSource: mcpgw.CancelSourceClientDisconnect,
			StartedAt:    base.Add(600 * time.Millisecond),
			CompletedAt:  base.Add(1000 * time.Millisecond),
		},
		{
			CallID:       "c4",
			Status:       mcpgw.CallStatusCancelled,
			CancelSource: mcpgw.CancelSourceProtocolCancel,
			StartedAt:    base.Add(1100 * time.Millisecond),
			CompletedAt:  base.Add(1200 * time.Millisecond),
		},
	})
	if calls != 4 || timeouts != 2 || cancels != 1 || waitMS != 900 {
		t.Fatalf("summarizeMCPReceipts = (calls=%d, timeouts=%d, cancels=%d, waitMS=%d), want (4, 2, 1, 900)", calls, timeouts, cancels, waitMS)
	}

	// Non-MCP UsageReport renders zero MCP columns.
	nonMCPRender := RenderUsage(UsageReport{
		ByLabel: []LabelUsage{{Label: "worker", UnitCount: 1, InputTokens: 10, OutputTokens: 5}},
		Total:   LabelUsage{Label: "TOTAL", IsTotal: true, UnitCount: 1, InputTokens: 10, OutputTokens: 5},
	})
	if strings.Contains(nonMCPRender, "MCP CALLS") {
		t.Fatalf("non-MCP RenderUsage must omit MCP columns:\n%s", nonMCPRender)
	}

	// Ambiguous duplicate call correlation sets AmbiguousDuplicate=true and Summary.AmbiguousDuplicateCount!
	correlated, amb := correlateIdenticalCallGroup(
		[]mcpgw.CallReceipt{
			{CallID: "dup-1", Server: "s", Tool: "t", Status: mcpgw.CallStatusOK, StartedAt: base, CompletedAt: base.Add(10 * time.Millisecond)},
			{CallID: "dup-2", Server: "s", Tool: "t", Status: mcpgw.CallStatusOK, StartedAt: base.Add(20 * time.Millisecond), CompletedAt: base.Add(30 * time.Millisecond)},
		},
		[]harness.ObservedMCPCall{
			{StreamCallID: "sc-1", Server: "s", Tool: "t", Status: "completed"},
		},
		"codex",
		time.Time{},
	)
	if !amb || len(correlated) != 2 || !correlated[0].AmbiguousDuplicate || !correlated[1].AmbiguousDuplicate {
		t.Fatalf("correlateIdenticalCallGroup = (%+v, amb=%v), want AmbiguousDuplicate=true on both calls", correlated, amb)
	}
	sum := buildMCPTelemetrySummary(correlated)
	if sum.AmbiguousDuplicateCount != 2 {
		t.Fatalf("AmbiguousDuplicateCount = %d, want 2", sum.AmbiguousDuplicateCount)
	}
	renderedTel := RenderMCPTelemetry(MCPTelemetryReport{
		Run:               "r-amb",
		TelemetryComplete: true,
		Calls:             correlated,
		Summary:           sum,
	})
	if !strings.Contains(renderedTel, "Ambiguous duplicate calls: 2") {
		t.Fatalf("RenderMCPTelemetry missing 'Ambiguous duplicate calls: 2':\n%s", renderedTel)
	}
}
