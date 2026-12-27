package wf

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

type (
	smokeAskStep  struct{}
	smokeCalcStep struct{}
	smokeDoneStep struct{}
	smokeStopStep struct{}
)

type smokeAnswer struct {
	Answer string `json:"answer" description:"Computed answer returned via the MCP gateway"`
}

type smokeSubYield struct {
	Answer string  `json:"answer"`
	Note   RunPath `json:"note"`
}

type smokeSubDecoded struct {
	Answer string `json:"answer"`
	Note   string `json:"note"`
}

// TestMCPGatewayCrossFeatureSmoke exercises embedded RunDriver gateway hosting,
// the offline CLI wf done pre-commit inventory gate, Claude stream MCP call
// extraction (including dotted server name reverse-mapping), wf.RunIsolated
// execution inside Resolver.Resolve, file-delivered wf done refusal
// self-correction, offline CLI mcp-report / Engine.MCPTelemetry, and UsageReport
// linkage (ParentLink, Tags, MCPCallCount, MCPWaitMS) end-to-end.
func TestMCPGatewayCrossFeatureSmoke(t *testing.T) {
	wsDir := t.TempDir()
	stateDir := filepath.Join(t.TempDir(), "outer-state")
	isoBaseDir := filepath.Join(t.TempDir(), "isolated-subruns")

	// Inner isolated sub-workflow executed inside Resolver.Resolve.
	subDef := New("smoke-sub")
	Typed[struct{}, smokeSubYield](subDef)
	calc := NewCompute[smokeCalcStep, smokeSubYield](subDef, func(Ctx) (smokeSubYield, error) {
		return smokeSubYield{
			Answer: "sub-computed-42",
			Note:   RunPath("records/sub.txt"),
		}, nil
	})
	subDone := NewTerminal[smokeDoneStep](subDef, Success)
	calc.ThenTo(subDone, "computed")
	Yield(subDone, func(c Ctx) smokeSubYield { return ComputedOf(c, calc) })

	var subRuns int32
	resolver := &gwTestResolver{
		servers: []mcpgw.Server{
			{
				Name:         "sub.wf",
				Version:      "1.0.0",
				ReadOnlySeed: true,
				Tools: []mcpgw.Tool{
					{
						Name:        "compute",
						Description: "Runs an isolated sub-workflow to compute the answer",
						InputSchema: json.RawMessage(`{"type":"object","properties":{"x":{"type":"integer"}},"required":["x"]}`),
					},
				},
			},
		},
	}
	resolver.resolveFn = func(ctx context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
		n := atomic.AddInt32(&subRuns, 1)
		subRoot := filepath.Join(isoBaseDir, "sub-"+call.CallID)
		dirtyEnv := []string{
			"PATH=" + os.Getenv("PATH"),
			"SUPER_WF_CLAIM=outer-claim-leak",
			MCPGatewayControlVar + "=/nonexistent/outer-control.json",
			"SUPER_WF_STATE_DIR=" + stateDir,
			"CLAUDECODE=1",
			"CLAUDE_CODE_SESSION_ID=outer-claude-sess",
		}
		subLink := &mcpgw.RunLink{
			RunID:    call.Launch.RunID,
			Unit:     call.Launch.Unit,
			State:    call.Launch.State,
			Attempt:  call.Launch.Attempt,
			LaunchID: call.Launch.LaunchID,
			CallID:   call.CallID,
			Server:   call.Server,
			Tool:     call.Tool,
		}
		subRes, err := RunIsolated[smokeSubDecoded](ctx, IsolatedRunConfig{
			Def:             subDef,
			Workspace:       wsDir,
			StateRoot:       subRoot,
			ParentStateRoot: stateDir,
			Environ:         dirtyEnv,
			Poll:            10 * time.Millisecond,
			ParentLink:      subLink,
			Tags:            map[string]string{"origin": "resolver"},
		})
		if err != nil {
			t.Errorf("RunIsolated #%d error: %v", n, err)
			return mcpgw.Reply{}, err
		}
		if subRes.Outcome != Success || !subRes.HasValue || subRes.Value.Answer != "sub-computed-42" {
			t.Errorf("RunIsolated #%d unexpected result: %+v", n, subRes)
			return mcpgw.Reply{}, errors.New("unexpected sub-run result")
		}
		if subRes.Usage.ParentLink == nil || subRes.Usage.ParentLink.CallID != call.CallID || subRes.Usage.Tags["origin"] != "resolver" {
			t.Errorf("RunIsolated #%d unexpected usage linkage: parentLink=%+v tags=%+v", n, subRes.Usage.ParentLink, subRes.Usage.Tags)
		}
		// Confirm no recursive gateway inheritance on the isolated sub-run.
		subJ := FileJournal(subRoot)
		unlock, lerr := subJ.Lock(subRes.RunID)
		if lerr != nil {
			return mcpgw.Reply{}, lerr
		}
		subRecs, rerr := subJ.Records(subRes.RunID)
		unlock()
		if rerr != nil {
			return mcpgw.Reply{}, rerr
		}
		subStarted, serr := firstStarted(subRecs)
		if serr != nil {
			return mcpgw.Reply{}, serr
		}
		if subStarted.MCPGateway != nil {
			t.Errorf("isolated sub-run unexpectedly inherited MCPGateway: %+v", subStarted.MCPGateway)
		}
		return mcpgw.Reply{
			Content:      []mcpgw.ContentBlock{mcpgw.TextContent(subRes.Value.Answer)},
			Completeness: mcpgw.CompletenessComplete,
		}, nil
	}

	// Outer workflow definition with Checkf validation (for file-delivery refusal self-correction).
	outerDef := New("smoke-outer")
	ask := NewAgent[smokeAskStep, smokeAnswer](outerDef).Labels("smoke-worker")
	done := NewTerminal[smokeDoneStep](outerDef, Success)
	stop := NewTerminal[smokeStopStep](outerDef, Stopped)
	outerDef.OnFailure(Blocked, stop)
	ask.Spec(
		PromptText("Compute the answer using mcp__sub.wf__compute."),
		Retry[smokeAskStep](Const(2), ask.To(stop, "exhausted")).MaxRefusals(3),
		Checkf("exact-sub-answer", func(a smokeAnswer, _ Ctx) error {
			if a.Answer != "sub-computed-42" {
				return errors.New("answer must equal sub-computed-42, got " + a.Answer)
			}
			return nil
		}),
	)
	ask.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"), AllowedTools("mcp__sub.wf__compute"))
	ask.ThenTo(done, "verified")

	reg := Registration{
		Def:             outerDef,
		ResolverFactory: resolver.Factory(),
		RequireGateway:  true,
	}
	cliCfg := MainConfig{
		Defs:     []Registration{reg},
		Adapters: NewAdapters(),
	}
	callCLI := func(args ...string) (int, string, string) {
		var out, errb bytes.Buffer
		code := CLIWithEnv(cliCfg, args, &out, &errb, func(string) string { return "" })
		return code, out.String(), errb.String()
	}

	proc := newGWMockProc()
	binding := json.RawMessage(`{"smoke":true,"version":1}`)
	outerLink := &mcpgw.RunLink{
		RunID:  "upstream-root",
		Unit:   "Root#1",
		CallID: "C-up-1",
	}
	outerTags := map[string]string{
		"env":  "smoke",
		"tier": "e2e",
	}

	newOuterEngine := func(create bool) *Engine {
		opts := EngineOptions{
			Defs:            []*Def{outerDef},
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			LostCap:         2,
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
		}
		if create {
			opts.RunID = "r-smoke-e2e"
			opts.ParentLink = outerLink
			opts.Tags = outerTags
			opts.MCPGatewayConfig = &MCPGatewayRunConfig{
				Required: true,
				Binding:  binding,
			}
		}
		return NewEngine(FileJournal(stateDir), NewAdapters(), opts).(*Engine)
	}

	runID, err := newOuterEngine(true).Run(outerDef, nil, nil)
	if err != nil {
		t.Fatalf("Engine.Run: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	drv := &RunDriver{
		Run:             runID,
		SingleShot:      true,
		Out:             io.Discard,
		Ctx:             ctx,
		ResolverFactory: reg.ResolverFactory,
		RequireGateway:  true,
		GatewayBinding:  binding,
	}
	defer func() {
		_ = drv.Close(context.Background(), newOuterEngine(false))
	}()

	// 1. Step 1 launches Attempt 1 (smokeAskStep#1) against the embedded gateway.
	if st, err := drv.Step(newOuterEngine(false)); err != nil || st != DriveGoing {
		t.Fatalf("Step 1 = (%v, %v), want DriveGoing", st, err)
	}
	st1, err := newOuterEngine(false).Status(runID)
	if err != nil || len(st1.Units) != 1 || st1.Units[0].Pid == 0 {
		t.Fatalf("Status after Step 1 = (%+v, %v)", st1, err)
	}
	pid1 := st1.Units[0].Pid
	unit1 := st1.Units[0].Name
	claim1, outFile1 := findHandedClaimAndOutput(t, stateDir, runID, unit1)

	// Write valid output BEFORE tools/list inventory verification and run offline CLI `done`:
	// must fail closed (exit 4 ErrRejected) and lose Attempt 1 with LostCauseGatewayInventory!
	if err := os.MkdirAll(filepath.Dir(outFile1), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outFile1, []byte(`{"answer":"sub-computed-42"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	code1, _, errTxt1 := callCLI("done", string(runID), unit1, "--claim", claim1, "--state-dir", stateDir)
	if code1 != exitRejected {
		t.Fatalf("unverified inventory CLI done exited %d (stderr: %s), want exit %d", code1, errTxt1, exitRejected)
	}
	proc.setState(pid1, HeadlessExited)
	assertLatestLostCause(t, stateDir, runID, LostCauseGatewayInventory)

	// 2. Step 2 re-launches Attempt 2 (smokeAskStep#2) on the embedded gateway.
	if st, err := drv.Step(newOuterEngine(false)); err != nil || st != DriveGoing {
		t.Fatalf("Step 2 = (%v, %v), want DriveGoing", st, err)
	}
	st2, err := newOuterEngine(false).Status(runID)
	if err != nil {
		t.Fatal(err)
	}
	var pid2 int
	var unit2 string
	for _, u := range st2.Units {
		if u.Attempt == 2 && u.Pid != 0 {
			pid2 = u.Pid
			unit2 = u.Name
		}
	}
	if pid2 == 0 {
		t.Fatalf("Attempt 2 not launched in Status: %+v", st2.Units)
	}
	claim2, outFile2 := findHandedClaimAndOutput(t, stateDir, runID, unit2)
	rec2 := proc.record(pid2)
	cfgPath2 := extractMCPConfigPathFromArgv(rec2.argv)
	if cfgPath2 == "" {
		t.Fatalf("missing MCP config path in Attempt 2 argv: %v", rec2.argv)
	}

	// 3. Perform live HTTP MCP initialize + paginated tools/list + tools/call ("sub.wf" / "compute"),
	// which executes wf.RunIsolated inside Resolver.Resolve!
	toolReply := performMCPHandshakeAndCallWithEnv(t, cfgPath2, rec2.env, "sub.wf", "compute", map[string]any{"x": 21})
	if toolReply != "sub-computed-42" {
		t.Fatalf("tools/call reply = %q, want %q", toolReply, "sub-computed-42")
	}
	if got := atomic.LoadInt32(&subRuns); got != 1 {
		t.Fatalf("isolated sub-run count = %d, want 1", got)
	}

	// 4. Write Claude headless stream with normalized tool name mcp__sub_wf__compute and token usage.
	streamLines := strings.Join([]string{
		`{"type":"system","subtype":"init","session_id":"sess-smoke-2","mcp_servers":[{"name":"sub.wf","status":"connected"}],"tools":["Bash","mcp__sub_wf__compute"]}`,
		`{"type":"assistant","message":{"id":"m1","model":"claude-sonnet-4-6","role":"assistant","usage":{"input_tokens":120,"output_tokens":45},"content":[{"type":"tool_use","id":"tu_smoke_1","name":"mcp__sub_wf__compute","input":{"x":21}}],"stop_reason":"tool_use"}}`,
		`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_smoke_1","content":"sub-computed-42"}]}}`,
		`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","usage":{"input_tokens":120,"output_tokens":45},"model_usage_since_last_result":{"claude-sonnet-4-6":{"costUSD":0.04}}}`,
	}, "\n") + "\n"
	if err := os.MkdirAll(filepath.Dir(rec2.stdoutPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rec2.stdoutPath, []byte(streamLines), 0o600); err != nil {
		t.Fatal(err)
	}

	// 5. File-delivered CLI `wf done` failing Checkf keeps Attempt 2 open (exit 5),
	// then corrected file settles Attempt 2 cleanly (exit 0) using offline receipts.jsonl!
	if err := os.MkdirAll(filepath.Dir(outFile2), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outFile2, []byte(`{"answer":"draft-wrong"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	codeRefused, _, errRefused := callCLI("done", string(runID), unit2, "--claim", claim2, "--state-dir", stateDir)
	if codeRefused != exitRefused || !strings.Contains(errRefused, attemptStillOpen) {
		t.Fatalf("file-delivery Checkf refusal = (%d, %q), want exit %d containing %q", codeRefused, errRefused, exitRefused, attemptStillOpen)
	}

	if err := os.WriteFile(outFile2, []byte(`{"answer":"sub-computed-42"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	codeOK, _, errOK := callCLI("done", string(runID), unit2, "--claim", claim2, "--state-dir", stateDir)
	if codeOK != exitOK {
		t.Fatalf("corrected offline CLI done exited %d: %s", codeOK, errOK)
	}
	proc.setState(pid2, HeadlessExited)

	// Drive to terminal completion and close embedded gateway.
	if st, err := drv.Step(newOuterEngine(false)); err != nil || st != DriveSucceeded {
		t.Fatalf("final Step = (%v, %v), want DriveSucceeded", st, err)
	}
	if err := drv.Close(ctx, newOuterEngine(false)); err != nil {
		t.Fatalf("RunDriver.Close: %v", err)
	}

	// 6. Verify offline `mcp-report --json`, `mcp-report` text rendering, and `usage --json`.
	codeRepJSON, repJSONOut, repJSONErr := callCLI("mcp-report", string(runID), "--json", "--state-dir", stateDir)
	if codeRepJSON != exitOK {
		t.Fatalf("mcp-report --json exited %d: %s", codeRepJSON, repJSONErr)
	}
	var telRep MCPTelemetryReport
	if err := json.Unmarshal([]byte(repJSONOut), &telRep); err != nil {
		t.Fatalf("unmarshal mcp-report --json: %v\n%s", err, repJSONOut)
	}
	if telRep.Run != runID || !telRep.TelemetryComplete || len(telRep.IncompleteReasons) != 0 {
		t.Fatalf("unexpected MCPTelemetryReport completeness: %+v", telRep)
	}
	if len(telRep.Inventories) != 1 || telRep.Inventories[0].Server != "sub.wf" || telRep.Inventories[0].Status != mcpgw.InventoryVerified {
		t.Fatalf("unexpected Inventories: %+v", telRep.Inventories)
	}
	if len(telRep.Calls) != 1 {
		t.Fatalf("unexpected Calls count: %+v", telRep.Calls)
	}
	cc := telRep.Calls[0]
	if cc.Receipt.Server != "sub.wf" || cc.Receipt.Tool != "compute" || cc.Receipt.Status != mcpgw.CallStatusOK ||
		cc.Harness != "claude" || cc.DeliveryState != DeliveryReceived || cc.StreamCallID != "tu_smoke_1" {
		t.Fatalf("unexpected CorrelatedMCPCall: %+v", cc)
	}
	if telRep.Summary.TotalCalls != 1 || telRep.Summary.ByDeliveryState[string(DeliveryReceived)] != 1 || telRep.Summary.ByHarness["claude"] != 1 {
		t.Fatalf("unexpected MCPTelemetrySummary: %+v", telRep.Summary)
	}

	codeRepTxt, repTxtOut, repTxtErr := callCLI("mcp-report", "--run-id", string(runID), "--state-dir", stateDir)
	if codeRepTxt != exitOK {
		t.Fatalf("mcp-report text exited %d: %s", codeRepTxt, repTxtErr)
	}
	for _, want := range []string{"Run: r-smoke-e2e", "Telemetry complete: true", "Total calls: 1", "sub.wf", "compute", "received"} {
		if !strings.Contains(repTxtOut, want) {
			t.Fatalf("mcp-report text missing %q:\n%s", want, repTxtOut)
		}
	}

	codeUsage, usageOut, usageErr := callCLI("usage", string(runID), "--json", "--state-dir", stateDir)
	if codeUsage != exitOK {
		t.Fatalf("usage --json exited %d: %s", codeUsage, usageErr)
	}
	var uRep UsageReport
	if err := json.Unmarshal([]byte(usageOut), &uRep); err != nil {
		t.Fatalf("unmarshal usage --json: %v", err)
	}
	if uRep.ParentLink == nil || uRep.ParentLink.CallID != "C-up-1" || uRep.Tags["env"] != "smoke" || uRep.Tags["tier"] != "e2e" {
		t.Fatalf("unexpected UsageReport linkage: parentLink=%+v tags=%+v", uRep.ParentLink, uRep.Tags)
	}
	var attempt2Row *UnitUsageRow
	for i := range uRep.Units {
		if uRep.Units[i].UnitName == unit2 {
			attempt2Row = &uRep.Units[i]
			break
		}
	}
	if attempt2Row == nil {
		t.Fatalf("missing Attempt 2 row %q in UsageReport.Units: %+v", unit2, uRep.Units)
	}
	wantWait := ComputeMCPWaitMS([]mcpgw.CallReceipt{cc.Receipt})
	if attempt2Row.SubmissionRefusals != 1 || attempt2Row.Outcome != UnitOutcomeAccepted ||
		attempt2Row.MCPCallCount != 1 || attempt2Row.MCPTimeoutCount != 0 || attempt2Row.MCPWaitMS != wantWait ||
		attempt2Row.LaunchID != cc.Receipt.LaunchID ||
		attempt2Row.ParentLink == nil || attempt2Row.ParentLink.CallID != "C-up-1" || attempt2Row.Tags["tier"] != "e2e" {
		t.Fatalf("unexpected Attempt 2 UnitUsageRow: %+v (wantWait=%d)", *attempt2Row, wantWait)
	}
}

func findHandedClaimAndOutput(t *testing.T, stateDir string, run RunID, unitName string) (claim, outPath string) {
	t.Helper()
	j := FileJournal(stateDir)
	unlock, err := j.Lock(run)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := j.Records(run)
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if r.Kind != JournalHandedOut {
			continue
		}
		var d HandedOutData
		if json.Unmarshal(r.Data, &d) == nil && d.Name == unitName {
			claim = d.Claim
			outPath = filepath.Join(stateDir, "runs", string(run), "out", d.Output)
		}
	}
	if claim == "" || outPath == "" {
		t.Fatalf("handed_out record for unit %q not found", unitName)
	}
	return claim, outPath
}

func assertLatestLostCause(t *testing.T, stateDir string, run RunID, want string) {
	t.Helper()
	j := FileJournal(stateDir)
	unlock, err := j.Lock(run)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := j.Records(run)
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	var got string
	for _, r := range recs {
		if r.Kind != JournalAttemptLost {
			continue
		}
		var d AttemptLostData
		if json.Unmarshal(r.Data, &d) == nil {
			got = d.Cause
		}
	}
	if got != want {
		t.Fatalf("latest AttemptLostData.Cause = %q, want %q", got, want)
	}
}
