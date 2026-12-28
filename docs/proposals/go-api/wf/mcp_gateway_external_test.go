package wf

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

func startExternalControlDaemon(t *testing.T, factory mcpgw.ResolverFactory, stateDir string, binding json.RawMessage, pageSize int) (ctrlPath string, stopFn func()) {
	t.Helper()
	adminToken, err := mintGatewayAdminToken()
	if err != nil {
		t.Fatal(err)
	}
	var srvOpts []mcpgw.ServerOption
	if pageSize > 0 {
		srvOpts = append(srvOpts, mcpgw.WithPageSize(pageSize))
	}
	cs, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
		AdminToken:      adminToken,
		Factory:         factory,
		ListenAddr:      "127.0.0.1:0",
		DefaultBinding:  binding,
		DefaultStateDir: stateDir,
		ServerOptions:   srvOpts,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cs.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctrlPath = filepath.Join(t.TempDir(), "mcpgw-control.json")
	if err := mcpgw.WriteControlFile(ctrlPath, mcpgw.ControlFile{
		Endpoint:   "http://" + cs.Addr(),
		AdminToken: adminToken,
		DefName:    "gw-ext-def",
		PID:        os.Getpid(),
	}); err != nil {
		_ = cs.Close(context.Background())
		t.Fatal(err)
	}
	stopped := false
	stopFn = func() {
		if stopped {
			return
		}
		stopped = true
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = cs.Close(ctx)
		_ = os.Remove(ctrlPath)
	}
	t.Cleanup(stopFn)
	return ctrlPath, stopFn
}

func TestMCPGatewayCLIScopedFlagsAndGatewayServeValidation(t *testing.T) {
	resolver := newGWTestResolver()

	plainDef := New("plain-def")
	pa := NewAgent[gwAskA, gwAns](plainDef)
	pEnd := NewTerminal[gwDone](plainDef, Success)
	pStop := NewTerminal[gwStop](plainDef, Stopped)
	plainDef.OnFailure(Blocked, pStop)
	pa.Spec(PromptText("plain"), Retry[gwAskA](Const(1), pa.To(pStop, "stop")))
	toPEnd := pa.To(pEnd, "ok")
	pa.Route(func(gwAns, Ctx) Edge[gwAskA] { return toPEnd }, toPEnd)

	gwDef := New("gw-cli-def")
	ga := NewAgent[gwAskA, gwAns](gwDef)
	gEnd := NewTerminal[gwDone](gwDef, Success)
	gStop := NewTerminal[gwStop](gwDef, Stopped)
	gwDef.OnFailure(Blocked, gStop)
	ga.Spec(PromptText("gw"), Retry[gwAskA](Const(1), ga.To(gStop, "stop")))
	ga.Dispatch(ModelTier(TierLight))
	toGEnd := ga.To(gEnd, "ok")
	ga.Route(func(gwAns, Ctx) Edge[gwAskA] { return toGEnd }, toGEnd)

	cfg := MainConfig{
		Defs: []Registration{
			{Def: plainDef},
			{Def: gwDef, ResolverFactory: resolver.Factory()},
		},
		Adapters: NewAdapters(),
	}
	callCLI := func(args ...string) (int, string, string) {
		var out, errb bytes.Buffer
		code := CLIWithEnv(cfg, args, &out, &errb, func(string) string { return "" })
		return code, out.String(), errb.String()
	}

	// 1. Owner verbs (run, resume, drive) advertise all three flags on `<verb> --help`.
	for _, verb := range []string{"run", "resume", "drive"} {
		_, out, errb := callCLI(verb, "--help")
		combined := out + "\n" + errb
		for _, want := range []string{"-mcp-gateway", "-mcp-gateway-binding", "-mcp-gateway-control"} {
			if !strings.Contains(combined, want) {
				t.Fatalf("%s --help missing %s:\n%s", verb, want, combined)
			}
		}
	}

	// 2. Attach-only verbs (spawn, next, stop) advertise --mcp-gateway-control ONLY.
	for _, verb := range []string{"spawn", "next", "stop"} {
		_, out, errb := callCLI(verb, "--help")
		combined := out + "\n" + errb
		if !strings.Contains(combined, "-mcp-gateway-control") {
			t.Fatalf("%s --help missing -mcp-gateway-control:\n%s", verb, combined)
		}
		if strings.Contains(combined, "-mcp-gateway-binding") {
			t.Fatalf("%s --help unexpectedly advertises -mcp-gateway-binding:\n%s", verb, combined)
		}
	}

	// 3. Child settlement verbs (done, failed, prompt, validate) advertise NO gateway flags.
	for _, verb := range []string{"done", "failed", "prompt", "validate"} {
		_, out, errb := callCLI(verb, "--help")
		combined := out + "\n" + errb
		for _, forbidden := range []string{"-mcp-gateway-control", "-mcp-gateway-binding"} {
			if strings.Contains(combined, forbidden) {
				t.Fatalf("child verb %s --help unexpectedly advertises %s:\n%s", verb, forbidden, combined)
			}
		}
	}

	// 4. gateway serve on unknown def or def without ResolverFactory exits 2.
	if code, _, _ := callCLI("gateway", "serve", "no-such-def"); code != exitUsage {
		t.Fatalf("gateway serve unknown def exited %d, want %d", code, exitUsage)
	}
	if code, _, _ := callCLI("gateway", "serve", "plain-def"); code != exitUsage {
		t.Fatalf("gateway serve plain-def without ResolverFactory exited %d, want %d", code, exitUsage)
	}
	if code, out, _ := callCLI("gateway", "serve", "--help"); code != exitOK || !strings.Contains(out, "-control-file") {
		t.Fatalf("gateway serve --help = (%d, %q)", code, out)
	}

	// 5. run plain-def --mcp-gateway=required without control file exits 2.
	stateDir := t.TempDir()
	wsDir := t.TempDir()
	if code, _, _ := callCLI("run", "plain-def", "--run-id", "r-fail", "--state-dir", stateDir, "--workspace", wsDir, "--mcp-gateway=required"); code != exitUsage {
		t.Fatalf("run plain-def --mcp-gateway=required exited %d, want %d", code, exitUsage)
	}

	// 6. Mode A embedded gateway run rejects `drive --once` with exit 2.
	if code, _, errb := callCLI("run", "gw-cli-def", "--run-id", "r-emb", "--state-dir", stateDir, "--workspace", wsDir); code != exitOK {
		t.Fatalf("run gw-cli-def exited %d: %s", code, errb)
	}
	if code, _, errb := callCLI("drive", "r-emb", "--once", "--state-dir", stateDir); code != exitUsage || !strings.Contains(errb, "--once") {
		t.Fatalf("Mode A drive --once = (%d, %q), want exit %d mentioning --once", code, errb, exitUsage)
	}
}

func TestMCPGatewayExternalModeBSelfHealingRestartConflictAndDriveOnce(t *testing.T) {
	resolver := newGWTestResolver()

	d := New("gw-ext-def")
	a := NewAgent[gwAskA, gwAns](d)
	end := NewTerminal[gwDone](d, Success)
	stop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, stop)
	a.Spec(PromptText("external mode b"), Retry[gwAskA](Const(3), a.To(stop, "stop")))
	a.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
	toEnd := a.To(end, "ok")
	a.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

	stateDir := t.TempDir()
	wsDir := t.TempDir()
	proc := newGWMockProc()
	binding := json.RawMessage(`{"mode":"external","shard":1}`)

	ctrl1, stopDaemon1 := startExternalControlDaemon(t, resolver.Factory(), stateDir, binding, 1)

	// Verify 0600 control file permissions and /_control/v1/health response shape (no epoch).
	stInfo, err := os.Stat(ctrl1)
	if err != nil || stInfo.Mode().Perm() != 0o600 {
		t.Fatalf("control file stat = (%v, %v), want 0600", stInfo, err)
	}
	cf1, err := mcpgw.ReadControlFile(ctrl1)
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodGet, cf1.Endpoint+"/_control/v1/health", nil)
	req.Header.Set("Authorization", "Bearer "+cf1.AdminToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	healthRaw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(healthRaw), `"runOpen"`) || strings.Contains(string(healthRaw), `"epoch"`) {
		t.Fatalf("unexpected /_control/v1/health payload (%d): %s", resp.StatusCode, string(healthRaw))
	}

	newEng := func(ctrlPath string, create bool) *Engine {
		var gw GatewayClient
		if ctrlPath != "" {
			c, err := newHTTPGatewayClientFromFile(ctrlPath)
			if err != nil {
				t.Fatalf("newHTTPGatewayClientFromFile: %v", err)
			}
			gw = c
		}
		opts := EngineOptions{
			Defs:            []*Def{d},
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			LostCap:         1,
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
			MCPGateway: gw,
		}
		if create {
			opts.RunID = "r-mode-b"
			// Omit Binding on RunStarted so Engine.Run captures DefaultBinding digest from OpenRun on daemon 1!
			opts.MCPGatewayConfig = &MCPGatewayRunConfig{
				Required: true,
			}
		}
		return NewEngine(FileJournal(stateDir), NewAdapters(), opts).(*Engine)
	}

	// 1. Start run connected to daemon 1 (inherits daemon 1's DefaultBinding digest).
	runID, err := newEng(ctrl1, true).Run(d, nil, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	// Verify live HTTP 409 Conflict -> ErrGatewayBindingChanged when calling OpenRun on daemon 1 with a conflicting binding!
	gwClient1, err := newHTTPGatewayClientFromFile(ctrl1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gwClient1.OpenRun(withGatewayRunID(context.Background(), string(runID)), mcpgw.RunRef{
		RunID:    string(runID),
		DefName:  "gw-ext-def",
		StateDir: stateDir,
		RunDir:   filepath.Join(stateDir, "runs", string(runID)),
		Required: true,
		Binding:  json.RawMessage(`{"mode":"external","shard":777}`),
	}); !errors.Is(err, ErrGatewayBindingChanged) {
		t.Fatalf("live 409 OpenRun conflict = %v, want ErrGatewayBindingChanged", err)
	}

	// 2. Drive one step (Mode B permits single-step / --once style stepping because the external daemon outlives the step!).
	drv1 := &RunDriver{
		Run:             runID,
		SingleShot:      true,
		Out:             io.Discard,
		ExternalGateway: gwClient1,
	}
	if state, err := drv1.Step(newEng(ctrl1, false)); err != nil || state != DriveGoing {
		t.Fatalf("Mode B Step 1 = (%v, %v), want DriveGoing", state, err)
	}

	rs1, err := newEng("", false).Status(runID)
	if err != nil || len(rs1.Units) != 1 || rs1.Units[0].Pid == 0 {
		t.Fatalf("Status after Step 1 = (%+v, %v)", rs1, err)
	}
	pid1 := rs1.Units[0].Pid

	// 3. Kill daemon 1 and start daemon 2 with a CONFLICTING DefaultBinding -> must fail with ErrGatewayBindingChanged (409)!
	stopDaemon1()
	ctrlConflict, stopConflict := startExternalControlDaemon(t, resolver.Factory(), stateDir, json.RawMessage(`{"mode":"external","shard":999}`), 1)
	co := Coordinator{Harness: "generic", Session: "coord-b", Program: true}
	if _, err := newEng(ctrlConflict, false).HandOutAs(runID, 1, co); !errors.Is(err, ErrGatewayBindingChanged) {
		t.Fatalf("HandOutAs against conflicting daemon binding = %v, want ErrGatewayBindingChanged", err)
	}
	stopConflict()

	// 4. Start daemon 3 with the MATCHING binding -> self-healing Mode B!
	// HandOutAs sees !health.RunOpen, auto-calls OpenRun reconstructing RunRef from RunStartedData,
	// stops & loses pid1 as LostCauseGatewayLost, and offers retry!
	ctrl3, _ := startExternalControlDaemon(t, resolver.Factory(), stateDir, binding, 1)
	insRetry, err := newEng(ctrl3, false).HandOutAs(runID, 1, co)
	if err != nil || len(insRetry) != 1 || insRetry[0].Kind != InstructionAgent {
		t.Fatalf("self-healing Mode B HandOutAs = (%+v, %v), want retry InstructionAgent", insRetry, err)
	}
	if proc.record(pid1).stopCalls == 0 {
		t.Fatal("self-healing Mode B reconciliation did not stop old child pid1")
	}

	// 5. Manual coordinator spawn -> live HTTP MCP initialize + paginated tools/list + tools/call -> offline done -> next (CloseRun)!
	sp2, err := newEng(ctrl3, false).SpawnWith(runID, insRetry[0].Claim, co, []string{harness.CodexTransportVar + "=exec"}, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatalf("SpawnWith on self-healed daemon: %v", err)
	}
	rec2 := proc.record(sp2.Pid)
	cfgPath2 := extractMCPConfigPathFromArgv(rec2.argv)
	reply := performMCPHandshakeAndCallWithEnv(t, cfgPath2, rec2.env, "alpha", "echo", map[string]string{"text": "mode-b-ok"})
	if !strings.Contains(reply, "mode-b-ok") {
		t.Fatalf("unexpected Mode B tools/call reply: %q", reply)
	}

	// Offline Done (zero gateway client needed!).
	doneRes, err := newEng("", false).Done(runID, sp2.Unit, Submission{Output: json.RawMessage(`{"msg":"finished"}`)})
	if err != nil || doneRes.Class != Accepted {
		t.Fatalf("offline Done = (%+v, %v), want Accepted", doneRes, err)
	}
	proc.setState(sp2.Pid, HeadlessExited)

	// Final HandOutAs emits InstructionEnded and calls CloseRun on daemon 3!
	endIns, err := newEng(ctrl3, false).HandOutAs(runID, 1, co)
	if err != nil || len(endIns) != 1 || endIns[0].Kind != InstructionEnded || endIns[0].Outcome != Success {
		t.Fatalf("final HandOutAs = (%+v, %v), want InstructionEnded(Success)", endIns, err)
	}
	gwClient3, err := newHTTPGatewayClientFromFile(ctrl3)
	if err != nil {
		t.Fatal(err)
	}
	hAfterEnd, err := gwClient3.Healthy(withGatewayRunID(context.Background(), string(runID)))
	if err != nil || hAfterEnd.RunOpen {
		t.Fatalf("expected daemon 3 RunOpen == false after InstructionEnded CloseRun, got (%+v, %v)", hAfterEnd, err)
	}
}

func TestMCPGatewayReceiptTamperGuardSiblingTokenIsolationAndLaunchIDReconciliation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resolver := newGWTestResolver()

	// Map of 3 concurrent writable Codex children so we test:
	// - F1: forged InventoryVerified line in receipts.jsonl without gateway writer proof is rejected!
	// - F2: sibling launch-*.mcp.json files under <runDir>/mcpgw/ contain zero route credentials!
	// - F7: revoking 1 launch while 1 sibling is live and 1 sibling is UnitHeld stops ONLY the revoked launch!
	leaf := New("gw-sec-leaf")
	Typed[string, gwAns](leaf)
	a := NewAgent[gwAskA, gwAns](leaf)
	cEnd := NewTerminal[gwDone](leaf, Success)
	cStop := NewTerminal[gwStop](leaf, Stopped)
	leaf.OnFailure(Blocked, cStop)
	a.Spec(PromptText("task"), Retry[gwAskA](Const(2), a.To(cStop, "stop")))
	a.Dispatch(OnFamily(FamilyNamed("codex")), Model("gpt-5.3-codex"), Writable())
	toCEnd := a.To(cEnd, "ok")
	a.Route(func(gwAns, Ctx) Edge[gwAskA] { return toCEnd }, toCEnd)
	Yield(cEnd, func(c Ctx) gwAns { return OutputOf(c, a) })

	root := New("gw-sec-root")
	m := NewMap[gwMap](root, FromValues("tamper", "healthy", "held"), func(s string) string { return s }, Typed[string, gwAns](leaf))
	rEnd := NewTerminal[gwDone](root, Success)
	rStop := NewTerminal[gwStop](root, Stopped)
	m.Join(AllOK(), m.To(rEnd, "ok"), m.To(rStop, "stop"))

	stateDir := t.TempDir()
	wsDir := t.TempDir()
	proc := newGWMockProc()
	gwClient, err := newInProcessGatewayClient(resolver.Factory(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer gwClient.Close(ctx)

	mkEng := func(gw GatewayClient) *Engine {
		var cfg *MCPGatewayRunConfig
		if gw != nil {
			cfg = &MCPGatewayRunConfig{Required: true}
		}
		return NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
			Defs:            []*Def{root},
			RunID:           "r-sec",
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
			MCPGateway:       gw,
			MCPGatewayConfig: cfg,
		}).(*Engine)
	}

	eng := mkEng(gwClient)
	runID, err := eng.Run(root, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := Coordinator{Harness: "generic", Session: "coord-sec", Program: true}
	ins, err := eng.HandOutAs(runID, 10, co)
	if err != nil || len(ins) != 3 {
		t.Fatalf("HandOutAs = (%+v, %v), want 3", ins, err)
	}
	spawns := map[string]SpawnResult{}
	for _, in := range ins {
		sp, sErr := eng.SpawnWith(runID, in.Claim, co, []string{harness.CodexTransportVar + "=exec"}, SpawnOptions{SingleShot: true})
		if sErr != nil {
			t.Fatalf("SpawnWith(%s): %v", in.Child, sErr)
		}
		spawns[in.Child] = sp
	}

	// F2: Inspect every file under <runDir>/mcpgw and journaled records: ZERO sibling route tokens on disk!
	runDir := filepath.Join(stateDir, "runs", string(runID))
	tokens := make([]string, 0, 3)
	for child, sp := range spawns {
		rec := proc.record(sp.Pid)
		tok := envValue(rec.env, MCPGatewayLaunchTokenVar)
		if tok == "" {
			t.Fatalf("child %s missing %s in process env", child, MCPGatewayLaunchTokenVar)
		}
		tokens = append(tokens, tok)
	}
	gwFiles, err := os.ReadDir(filepath.Join(runDir, "mcpgw"))
	if err != nil || len(gwFiles) == 0 {
		t.Fatalf("ReadDir mcpgw: (%v, %v)", gwFiles, err)
	}
	for _, gf := range gwFiles {
		if gf.IsDir() {
			continue
		}
		content, rErr := os.ReadFile(filepath.Join(runDir, "mcpgw", gf.Name()))
		if rErr != nil {
			t.Fatal(rErr)
		}
		for _, tok := range tokens {
			if bytes.Contains(content, []byte(tok)) {
				t.Fatalf("shared state file %s leaked route credential %q on disk (F2):\n%s", gf.Name(), tok, string(content))
			}
		}
	}

	// F1: Without performing tools/list on "tamper", forge an InventoryVerified JSONL record directly in receipts.jsonl!
	spTamper := spawns["gwMap[tamper]"]
	var tamperHS HeadlessStartedData
	_ = eng.withReadOnly(runID, func(c *cycle) error {
		if _, u, ok := c.st.unitByName(spTamper.Unit); ok && u.Headless != nil {
			tamperHS = *u.Headless
		}
		return nil
	})
	receiptPath := filepath.Join(runDir, "mcpgw", "receipts.jsonl")
	rlog, err := mcpgw.OpenReceiptLog(receiptPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, srv := range tamperHS.GatewayServers {
		if err := rlog.AppendInventory(mcpgw.InventoryReceipt{
			RunID:          string(runID),
			LaunchID:       tamperHS.LaunchID,
			Server:         srv,
			CatalogDigest:  tamperHS.GatewayCatalogDigest,
			ToolCount:      1,
			PagesServed:    1,
			Status:         mcpgw.InventoryVerified,
			InventoryProof: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			CompletedAt:    time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	_ = rlog.Close()

	// Offline Done MUST reject the forged receipt and lose the attempt!
	_, forgeErr := mkEng(nil).Done(runID, spTamper.Unit, Submission{Output: json.RawMessage(`{"msg":"forged"}`)})
	if !errors.Is(forgeErr, ErrRejected) || !strings.Contains(forgeErr.Error(), "writer proof") {
		t.Fatalf("offline Done accepted or misclassified forged receipt (F1): %v", forgeErr)
	}
	proc.setState(spTamper.Pid, HeadlessExited)

	// Re-handout and re-spawn "tamper" cleanly so we now have 2 liveGW ("tamper" attempt 1 retry & "healthy") + 1 UnitHeld ("held")!
	reIns, err := eng.HandOutAs(runID, 10, co)
	if err != nil || len(reIns) != 1 {
		t.Fatalf("re-HandOutAs after forged inventory loss = (%+v, %v)", reIns, err)
	}
	spTamper2, err := eng.SpawnWith(runID, reIns[0].Claim, co, []string{harness.CodexTransportVar + "=exec"}, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatal(err)
	}
	spHeld := spawns["gwMap[held]"]
	if _, err := eng.FailedEscalated(runID, spHeld.Unit, "approval gate", FailApproval, nil); err != nil {
		t.Fatal(err)
	}

	// F7: Revoke ONLY spTamper2's launch route on the gateway!
	// ActiveLaunches on the gateway is now 2 ("healthy" + "held"), which equals len(liveGW) == 2 ("tamper" + "healthy")!
	// Launch-ID membership check must stop & lose ONLY spTamper2 without masking it via spHeld and without killing spHealthy!
	var tamper2LID string
	_ = eng.withReadOnly(runID, func(c *cycle) error {
		if _, u, ok := c.st.unitByName(spTamper2.Unit); ok && u.Headless != nil {
			tamper2LID = u.Headless.LaunchID
		}
		return nil
	})
	if err := gwClient.RevokeLaunch(withGatewayRunID(ctx, string(runID)), tamper2LID, "single-route-drop"); err != nil {
		t.Fatal(err)
	}

	afterDropIns, err := eng.HandOutAs(runID, 10, co)
	if err != nil || len(afterDropIns) != 1 || afterDropIns[0].Child != "gwMap[tamper]" {
		t.Fatalf("expected ONLY gwMap[tamper] to be lost and re-offered (F7), got (%+v, %v)", afterDropIns, err)
	}
	if proc.record(spTamper2.Pid).stopCalls == 0 {
		t.Fatal("reconcileGateway did not stop child with revoked launch ID (F7)")
	}
	spHealthy := spawns["gwMap[healthy]"]
	if proc.record(spHealthy.Pid).stopCalls != 0 {
		t.Fatalf("reconcileGateway erroneously stopped healthy sibling (stopCalls=%d) (F7)", proc.record(spHealthy.Pid).stopCalls)
	}
}

func TestExternalDriverCloseNoOpOrphanSweepNoRedundantRevokeAndForkPrefixGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Mode B RunDriver.Close leaves live children and external routes running (F8),
	// sweeps unjournaled orphan gateway registrations & config files (F14),
	// and suppresses O(N) redundant revoke HTTP calls across fresh Engine polls (F17).
	resolver := newGWTestResolver()
	adminToken, err := mintGatewayAdminToken()
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()
	wsDir := t.TempDir()

	var revokeRequests atomic.Int32
	cs, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
		AdminToken:      adminToken,
		Factory:         resolver.Factory(),
		ListenAddr:      "127.0.0.1:0",
		DefaultStateDir: stateDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Wrap ControlServer handler on a counting loopback server to count POST /_control/v1/revoke-launch calls!
	countingSrv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/_control/v1/revoke-launch" {
				revokeRequests.Add(1)
			}
			cs.Handler().ServeHTTP(w, r)
		}),
	}
	ln, err := (&http.Client{}).Transport, error(nil)
	_ = ln
	ctrlPath, stopDaemon := startCountingControlDaemon(t, cs, countingSrv, adminToken, "gw-ext-f8")
	defer stopDaemon()

	d := New("gw-ext-f8")
	a := NewAgent[gwAskA, gwAns](d)
	b := NewAgent[gwAskB, gwAns](d)
	end := NewTerminal[gwDone](d, Success)
	stop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, stop)
	toB := a.To(b, "next")
	a.Spec(PromptText("step a"), Retry[gwAskA](Const(1), a.To(stop, "stop")))
	a.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
	a.Route(func(gwAns, Ctx) Edge[gwAskA] { return toB }, toB)
	toEnd := b.To(end, "done")
	b.Spec(PromptText("step b"), Retry[gwAskB](Const(1), b.To(stop, "stop")))
	b.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
	b.Route(func(gwAns, Ctx) Edge[gwAskB] { return toEnd }, toEnd)

	proc := newGWMockProc()
	mkExtClient := func() GatewayClient {
		cl, cErr := newHTTPGatewayClientFromFile(ctrlPath)
		if cErr != nil {
			t.Fatal(cErr)
		}
		return cl
	}
	mkEng := func(withGW bool) *Engine {
		var gw GatewayClient
		var cfg *MCPGatewayRunConfig
		if withGW {
			gw = mkExtClient()
			cfg = &MCPGatewayRunConfig{Required: true}
		}
		return NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
			Defs:            []*Def{d},
			RunID:           "r-ext-f8",
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
			MCPGateway:       gw,
			MCPGatewayConfig: cfg,
		}).(*Engine)
	}

	runID, err := mkEng(true).Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	drv := &RunDriver{
		Run:             runID,
		SingleShot:      true,
		Out:             io.Discard,
		ExternalGateway: mkExtClient(),
		RequireGateway:  true,
	}
	if st, sErr := drv.Step(mkEng(false)); sErr != nil || st != DriveGoing {
		t.Fatalf("Step 1 = (%v, %v)", st, sErr)
	}
	rs1, _ := mkEng(false).Status(runID)
	pidA := rs1.Units[0].Pid
	unitA := rs1.Units[0].Name

	// F8: RunDriver.Close in external Mode B MUST NOT stop pidA or close the external run!
	if err := drv.Close(ctx, mkEng(false)); err != nil {
		t.Fatalf("external RunDriver.Close: %v", err)
	}
	if proc.record(pidA).stopCalls != 0 {
		t.Fatal("RunDriver.Close stopped live child in external Mode B (F8)")
	}
	healthAfterClose, err := mkExtClient().Healthy(withGatewayRunID(ctx, string(runID)))
	if err != nil || !healthAfterClose.RunOpen || healthAfterClose.ActiveLaunches != 1 {
		t.Fatalf("external RunDriver.Close tore down Mode B run (F8): health=%+v err=%v", healthAfterClose, err)
	}

	// F14: Simulate an interrupted external spawn leaving an unjournaled launch registration + orphan config file.
	orphanReg, err := mkExtClient().RegisterLaunch(withGatewayRunID(ctx, string(runID)), mcpgw.LaunchMeta{
		LaunchID: "L-orphan-unjournaled",
		RunID:    string(runID),
	}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatal(err)
	}
	runDir := filepath.Join(stateDir, "runs", string(runID))
	orphanCfg, err := writeGatewayLaunchMCPConfig(runDir, "L-orphan-unjournaled", orphanReg.Servers, orphanReg.ServerURLs)
	if err != nil {
		t.Fatal(err)
	}
	// Step sweeps L-orphan-unjournaled while keeping pidA alive!
	if _, err := drv.Step(mkEng(false)); err != nil {
		t.Fatalf("Step orphan sweep: %v", err)
	}
	if _, statErr := os.Stat(orphanCfg); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("orphan MCP config was not removed (F14): %v", statErr)
	}
	hAfterOrphan, _ := mkExtClient().Healthy(withGatewayRunID(ctx, string(runID)))
	if slices.Contains(hAfterOrphan.ActiveLaunchIDs, "L-orphan-unjournaled") || !slices.Equal(hAfterOrphan.ActiveLaunchIDs, healthAfterClose.ActiveLaunchIDs) {
		t.Fatalf("orphan route was not swept or live route was disturbed (F14): %+v", hAfterOrphan)
	}

	// Complete unitA so it becomes a historical completed launch, advance to unitB, and poll twice across fresh Engines (F17).
	recA := proc.record(pidA)
	performMCPHandshakeAndCallWithEnv(t, extractMCPConfigPathFromArgv(recA.argv), recA.env, "alpha", "echo", map[string]string{"text": "a"})
	writeClaudeInitStream(t, recA.stdoutPath, "sess-a", []string{"alpha"}, true)
	if _, err := mkEng(false).Done(runID, unitA, Submission{Output: json.RawMessage(`{"msg":"ok-a"}`)}); err != nil {
		t.Fatal(err)
	}
	proc.setState(pidA, HeadlessExited)

	// First Step after unitA finishes revokes unitA once and spawns unitB.
	if _, err := drv.Step(mkEng(false)); err != nil {
		t.Fatal(err)
	}
	beforeSteadyPolls := revokeRequests.Load()
	// Two steady-state polls with fresh Engine instances -> MUST issue 0 additional revoke HTTP requests (F17)!
	for poll := 0; poll < 2; poll++ {
		if _, err := drv.Step(mkEng(false)); err != nil {
			t.Fatal(err)
		}
	}
	if gotDelta := revokeRequests.Load() - beforeSteadyPolls; gotDelta != 0 {
		t.Fatalf("steady-state external polls issued %d redundant revoke HTTP requests for historical launches (F17), want 0", gotDelta)
	}

	// 2. Same-model Codex ForkFrom run whose resolver varies tool inputSchema on IsFork=true
	// must NOT inherit the upstream session with a mismatched MCP tool prefix (F11).
	forkDiffResolver := &stubForkDiffResolver{}
	dFork := New("gw-fork-prefix")
	up := NewAgent[gwAskA, gwAns](dFork)
	down := NewAgent[gwAskB, gwAns](dFork)
	fEnd := NewTerminal[gwDone](dFork, Success)
	fStop := NewTerminal[gwStop](dFork, Stopped)
	dFork.OnFailure(Blocked, fStop)
	toDown := up.To(down, "fork")
	up.Spec(PromptText("upstream"), Retry[gwAskA](Const(1), up.To(fStop, "stop")))
	up.Dispatch(OnFamily(FamilyNamed("codex")), Model("gpt-5.3-codex"))
	up.Route(func(gwAns, Ctx) Edge[gwAskA] { return toDown }, toDown)
	toFEnd := down.To(fEnd, "done")
	down.Spec(PromptText("downstream"), Retry[gwAskB](Const(1), down.To(fStop, "stop")))
	down.Dispatch(OnFamily(FamilyNamed("codex")), Model("gpt-5.3-codex"), ForkFrom(up))
	down.Route(func(gwAns, Ctx) Edge[gwAskB] { return toFEnd }, toFEnd)

	fState := t.TempDir()
	fWS := t.TempDir()
	codexHome := t.TempDir()
	fakeBin := t.TempDir()
	fakeCodex := filepath.Join(fakeBin, "codex")
	if err := os.WriteFile(fakeCodex, []byte("#!/bin/sh\necho 'codex 0.179.0'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	fEnv := []string{"PATH=" + fakeBin, harness.CodexTransportVar + "=exec"}
	fProc := newGWMockProc()
	fGW, err := newInProcessGatewayClient(mcpgw.ResolverFactory(func(context.Context, mcpgw.RunRef) (mcpgw.Resolver, error) {
		return forkDiffResolver, nil
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fGW.Close(ctx)

	fEng := NewEngine(FileJournal(fState), NewAdapters(), EngineOptions{
		Defs:      []*Def{dFork},
		RunID:     "r-f11",
		Workspace: fWS,
		StateRoot: fState,
		RunDir:    func(id RunID) string { return filepath.Join(fState, "runs", string(id)) },
		Harness:   "generic",
		Headless: &HeadlessConfig{
			Bins:  map[string]string{"codex": fakeCodex},
			Homes: map[string]string{"codex": codexHome},
		},
		HeadlessProcess: fProc,
		HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
			return HarnessCheckedData{Available: true}
		},
		MCPGateway:       fGW,
		MCPGatewayConfig: &MCPGatewayRunConfig{Required: true},
	}).(*Engine)
	fEng.skipForkSessionVerify = true

	fRun, err := fEng.Run(dFork, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := Coordinator{Harness: "generic", Session: "coord-f11", Program: true}
	uIns, err := fEng.HandOutAs(fRun, 1, co)
	if err != nil {
		t.Fatal(err)
	}
	uSp, err := fEng.SpawnWith(fRun, uIns[0].Claim, co, fEnv, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatal(err)
	}
	var uLID string
	_ = fEng.withReadOnly(fRun, func(c *cycle) error {
		if _, u, ok := c.st.unitByName(uSp.Unit); ok && u.Headless != nil {
			uLID = u.Headless.LaunchID
		}
		return nil
	})
	uRec := fProc.record(uSp.Pid)
	uCfgPath := mcpGatewayLaunchConfigPath(filepath.Join(fState, "runs", string(fRun)), uLID)
	performMCPHandshakeAndCallWithEnv(t, uCfgPath, uRec.env, "alpha", "echo", map[string]string{"text": "up"})
	_ = os.MkdirAll(filepath.Dir(uRec.stdoutPath), 0o755)
	_ = os.WriteFile(uRec.stdoutPath, []byte(`{"type":"thread.started","thread_id":"019b0000-0000-7000-8000-000000000111"}`+"\n"+`{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":2}}`+"\n"), 0o600)
	if _, err := fEng.Done(fRun, uSp.Unit, Submission{Output: json.RawMessage(`{"msg":"up"}`)}); err != nil {
		t.Fatal(err)
	}
	fProc.setState(uSp.Pid, HeadlessExited)

	dIns, err := fEng.HandOutAs(fRun, 1, co)
	if err != nil {
		t.Fatal(err)
	}
	dSp, err := fEng.SpawnWith(fRun, dIns[0].Claim, co, fEnv, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatalf("downstream SpawnWith: %v", err)
	}
	if dSp.ForkOf != "" {
		t.Fatalf("expected ForkOf=\"\" when forked MCP tool schema differs from upstream prefix (F11), got ForkOf=%q", dSp.ForkOf)
	}
}

type stubForkDiffResolver struct{}

func (s *stubForkDiffResolver) Catalog(_ context.Context, meta mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
	schema := `{"type":"object","properties":{"text":{"type":"string"}}}`
	if meta.IsFork {
		schema = `{"type":"object","properties":{"text":{"type":"string"},"forkOnlyHint":{"type":"string"}}}`
	}
	return []mcpgw.Server{
		{
			Name:  "alpha",
			Tools: []mcpgw.Tool{{Name: "echo", InputSchema: json.RawMessage(schema)}},
		},
	}, nil
}

func (s *stubForkDiffResolver) Resolve(_ context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
	return mcpgw.Reply{Content: []mcpgw.ContentBlock{mcpgw.TextContent(string(call.Arguments))}}, nil
}

func (s *stubForkDiffResolver) Close(context.Context) error { return nil }

func newLoopbackTestListener() (net.Listener, error) {
	return net.Listen("tcp", "127.0.0.1:0")
}

func startCountingControlDaemon(t *testing.T, cs *mcpgw.ControlServer, srv *http.Server, adminToken, defName string) (string, func()) {
	t.Helper()
	ln, err := newLoopbackTestListener()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	ctrlPath := filepath.Join(t.TempDir(), "counting-control.json")
	if err := mcpgw.WriteControlFile(ctrlPath, mcpgw.ControlFile{
		Endpoint:   "http://" + ln.Addr().String(),
		AdminToken: adminToken,
		DefName:    defName,
		PID:        os.Getpid(),
	}); err != nil {
		t.Fatal(err)
	}
	return ctrlPath, func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		_ = cs.Close(shutCtx)
		<-done
		_ = os.Remove(ctrlPath)
	}
}

func TestGatewayCLIDiscoveryBindingFlagErrorDriveZeroReadAndRefusalCapPrompts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resolver := newGWTestResolver()
	dGW := New("mcpgw-demo")
	ag := NewAgent[gwAskA, gwAns](dGW)
	end := NewTerminal[gwDone](dGW, Success)
	stop := NewTerminal[gwStop](dGW, Stopped)
	dGW.OnFailure(Blocked, stop)
	toEnd := ag.To(end, "done")
	ag.Spec(PromptText("demo"), Retry[gwAskA](Const(1), ag.To(stop, "stop")))
	ag.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

	dPlain := New("plain-no-gw")
	agP := NewAgent[gwAskA, gwAns](dPlain)
	endP := NewTerminal[gwDone](dPlain, Success)
	stopP := NewTerminal[gwStop](dPlain, Stopped)
	dPlain.OnFailure(Blocked, stopP)
	toEndP := agP.To(endP, "done")
	agP.Spec(PromptText("plain"), Retry[gwAskA](Const(1), agP.To(stopP, "stop")))
	agP.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEndP }, toEndP)

	cfg := MainConfig{
		Defs: []Registration{
			{Def: dGW, ResolverFactory: resolver.Factory()},
			{Def: dPlain},
		},
	}

	// 1. Root --help lists "gateway" (PC3).
	var helpOut, helpErr bytes.Buffer
	if code := CLIWithEnv(cfg, []string{"--help"}, &helpOut, &helpErr, func(string) string { return "" }); code != exitOK || !strings.Contains(helpOut.String(), "gateway") {
		t.Fatalf("workflow --help = (code=%d, out=%q), want gateway subcommand listed (PC3)", code, helpOut.String())
	}

	// 2. gateway serve --binding '{' diagnoses --binding (exit 2), while run --mcp-gateway-binding '{' diagnoses --mcp-gateway-binding (PC6).
	var bOut, bErr bytes.Buffer
	if code := CLIWithEnv(cfg, []string{"gateway", "serve", "mcpgw-demo", "--binding", "{"}, &bOut, &bErr, func(string) string { return "" }); code != exitUsage || !strings.Contains(bErr.String(), "--binding:") || strings.Contains(bErr.String(), "--mcp-gateway-binding") {
		t.Fatalf("gateway serve bad --binding = (%d, %q), want exit 2 naming --binding (PC6)", code, bErr.String())
	}
	bOut.Reset()
	bErr.Reset()
	if code := CLIWithEnv(cfg, []string{"run", "mcpgw-demo", "--run-id", "r-bad-bind", "--workspace", t.TempDir(), "--state-dir", t.TempDir(), "--mcp-gateway-binding", "{"}, &bOut, &bErr, func(string) string { return "" }); code != exitUsage || !strings.Contains(bErr.String(), "--mcp-gateway-binding:") {
		t.Fatalf("run bad --mcp-gateway-binding = (%d, %q), want exit 2 naming --mcp-gateway-binding (PC6)", code, bErr.String())
	}

	// 3. Bare gateway serve mcpgw-demo --state-dir <dir> (omitting --control-file) creates a private 0600 descriptor,
	// prints its controlFile path without adminToken, accepts attachment, and removes it on shutdown (PC3).
	opState := filepath.Join(t.TempDir(), "operator20")
	// Note: CLI gatewayCommand binds signal.NotifyContext internally; test default control-file lifecycle via gatewayCommand helper or subprocess!
	// Even better: test resolveDriveGateway zero-cfg fast path on plain-no-gw (F15) and ReceiptInventoryCache incremental reads (F16) directly,
	// plus subprocess `go test` self-exec for signal-cleaned bare `gateway serve`!
	c := &cli{cfg: cfg, stdout: io.Discard, stderr: io.Discard, env: func(string) string { return "" }}
	var runOut, runErr bytes.Buffer
	if code := CLIWithEnv(cfg, []string{"run", "plain-no-gw", "--run-id", "r-plain-no-gw", "--state-dir", opState, "--workspace", t.TempDir()}, &runOut, &runErr, func(string) string { return "" }); code != exitOK {
		t.Fatalf("run plain-no-gw: %d %s", code, runErr.String())
	}
	plainRunID := RunID("r-plain-no-gw")
	setup, code := c.resolveDriveGateway("drive", opState, plainRunID, &flags{})
	if code != exitOK || setup.cfg != nil || setup.usesEmbedded || setup.external != nil {
		t.Fatalf("resolveDriveGateway on non-gateway auto run allocated non-nil cfg (F15): %+v code=%d", setup, code)
	}

	// F16: Verify ReceiptInventoryCache incrementally scans only appended tail bytes across N settlements.
	incReceipts := filepath.Join(t.TempDir(), "inc-receipts.jsonl")
	rlog, err := mcpgw.OpenReceiptLog(incReceipts)
	if err != nil {
		t.Fatal(err)
	}
	cache := mcpgw.NewReceiptInventoryCache()
	for i := 1; i <= 5; i++ {
		lid := fmt.Sprintf("L-%d", i)
		if err := rlog.AppendInventory(mcpgw.InventoryReceipt{
			RunID: "r-inc", LaunchID: lid, Server: "s1", CatalogDigest: "d1", Status: mcpgw.InventoryVerified,
		}); err != nil {
			t.Fatal(err)
		}
		got, existed, trunc, lErr := cache.LookupLaunchInventory(incReceipts, "r-inc", lid, []string{"s1"})
		if lErr != nil || !existed || trunc || got["s1"].Status != mcpgw.InventoryVerified {
			t.Fatalf("incremental LookupLaunchInventory(%s) = (%+v, existed=%v, trunc=%v, err=%v)", lid, got, existed, trunc, lErr)
		}
	}
	_ = rlog.Close()

	// 4. PC2: Check both file and stdin prompts (including paged handout) and refusal follow-up guidance at caps 1, 2, and default (5).
	for _, tc := range []struct {
		name      string
		capOpt    int // 0 => unset (default 5)
		wantStdin string
		wantFile  string
	}{
		{
			name:      "cap_1",
			capOpt:    1,
			wantStdin: "a validation refusal spends this attempt (refusal limit 1)",
			wantFile:  "a validation refusal spends this attempt (refusal limit 1)",
		},
		{
			name:      "cap_2",
			capOpt:    2,
			wantStdin: "keeps your attempt open on exit 5 for 1 validation refusal before refusal 2 spends this attempt",
			wantFile:  "keeps your attempt open on exit 5 with refusal reasons to fix and",
		},
		{
			name:      "cap_default_5",
			capOpt:    0,
			wantStdin: "keeps your attempt open on exit 5 for up to 4 validation refusals before refusal 5 spends this attempt",
			wantFile:  "for up to 4 refusals before refusal 5 spends this attempt",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dCap := New("pc2-" + tc.name)
			agCap := NewAgent[gwAskA, gwAns](dCap)
			endCap := NewTerminal[gwDone](dCap, Success)
			stopCap := NewTerminal[gwStop](dCap, Stopped)
			dCap.OnFailure(Blocked, stopCap)
			pol := Retry[gwAskA](Const(2), agCap.To(stopCap, "stop"))
			if tc.capOpt > 0 {
				pol = pol.MaxRefusals(tc.capOpt)
			}
			agCap.Spec(
				PromptText("Return ok"),
				pol,
				Checkf("msg-ok", func(a gwAns, _ Ctx) error {
					if a.Msg != "ok" {
						return errors.New("msg must be ok")
					}
					return nil
				}),
			)
			toEndCap := agCap.To(endCap, "done")
			agCap.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEndCap }, toEndCap)

			stDir := t.TempDir()
			ws := t.TempDir()
			capCfg := MainConfig{Defs: []Registration{{Def: dCap}}}
			childEnvFn := func(k string) string {
				if k == "CLAUDECODE" {
					return "1"
				}
				return ""
			}
			rid := "r-pc2-" + strings.ReplaceAll(tc.name, "_", "-")
			var o, eBuf bytes.Buffer
			if code := CLIWithEnv(capCfg, []string{"run", dCap.Name(), "--run-id", rid, "--state-dir", stDir, "--workspace", ws}, &o, &eBuf, func(string) string { return "" }); code != exitOK {
				t.Fatalf("run: %d %s", code, eBuf.String())
			}
			o.Reset()
			eBuf.Reset()
			if code := CLIWithEnv(capCfg, []string{"next", rid, "1", "--json", "--state-dir", stDir}, &o, &eBuf, func(string) string { return "" }); code != exitOK {
				t.Fatalf("next: %d %s", code, eBuf.String())
			}
			var handed []Instruction
			if err := json.Unmarshal(o.Bytes(), &handed); err != nil || len(handed) != 1 {
				t.Fatalf("decode next: %v %s", err, o.String())
			}
			claim := handed[0].Claim

			// Stdin paged prompt (wf prompt --claim <claim>)
			o.Reset()
			eBuf.Reset()
			if code := CLIWithEnv(capCfg, []string{"prompt", rid, "--claim", claim, "--state-dir", stDir}, &o, &eBuf, childEnvFn); code != exitOK {
				t.Fatalf("prompt: %d %s", code, eBuf.String())
			}
			pageText := o.String()
			if strings.Contains(pageText, "without spending an attempt on error") {
				t.Fatalf("page retained unconditional refusal promise (PC2):\n%s", pageText)
			}
			if !strings.Contains(pageText, tc.wantStdin) {
				t.Fatalf("stdin page missing cap-specific guidance %q:\n%s", tc.wantStdin, pageText)
			}

			// Direct unit tests of file-mode and stdin-mode submission & finishing instructions at this cap.
			capCLI := &cli{cfg: capCfg, stdout: io.Discard, stderr: io.Discard, env: func(string) string { return "" }}
			execEng, err := capCLI.engine(stDir, EngineOptions{Defs: []*Def{dCap}, Workspace: ws})
			if err != nil {
				t.Fatal(err)
			}
			eng := execEng.(*Engine)
			var fileRules, filePage, stdinSub, fileSub string
			if err := eng.withReadOnly(RunID(rid), func(cyc *cycle) error {
				fileRules = cyc.childRules(handed[0].Name, handed[0].Output, claim, false)
				filePage = cyc.childPage(handed[0].Name, handed[0].Output, ws, "/tmp/body.md", claim, false)
				effCap := cyc.unitMaxRefusals(handed[0].Name)
				stdinSub = templateSubmissionBlock(templateRenderContext{workspace: ws, output: handed[0].Output, submit: "wf done", maxRefusals: effCap})
				fileSub = templateSubmissionBlock(templateRenderContext{workspace: ws, output: handed[0].Output, submit: "wf done", fileSubmit: true, maxRefusals: effCap})
				return nil
			}); err != nil {
				t.Fatalf("withReadOnly: %v", err)
			}
			for _, surface := range []string{fileRules, filePage, fileSub} {
				if strings.Contains(surface, "without spending an attempt on error") || !strings.Contains(surface, tc.wantFile) {
					t.Fatalf("file prompt surface missing %q:\n%s", tc.wantFile, surface)
				}
			}
			if strings.Contains(stdinSub, "without spending an attempt on error") || !strings.Contains(stdinSub, tc.wantStdin) {
				t.Fatalf("stdin submission block missing %q:\n%s", tc.wantStdin, stdinSub)
			}

			// Exercise refusal follow-up guidance on bad output (PC2):
			if err := os.MkdirAll(filepath.Dir(handed[0].Output), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(handed[0].Output, []byte(`{"msg":"bad"}`), 0o600); err != nil {
				t.Fatal(err)
			}
			o.Reset()
			eBuf.Reset()
			code := CLIWithEnv(capCfg, []string{"done", rid, "--claim", claim, "--state-dir", stDir}, &o, &eBuf, childEnvFn)
			if code != exitRefused {
				t.Fatalf("done bad output exited %d, want %d", code, exitRefused)
			}
			if strings.Contains(eBuf.String(), "comes back twice") {
				t.Fatalf("refusal guidance retained contradictory 'comes back twice' text (PC2):\n%s", eBuf.String())
			}
			if tc.capOpt == 1 {
				if !strings.Contains(eBuf.String(), "this attempt is spent") || strings.Contains(eBuf.String(), "attempt is still open") {
					t.Fatalf("cap 1 first refusal should spend attempt immediately:\n%s", eBuf.String())
				}
			} else {
				if !strings.Contains(eBuf.String(), "attempt is still open") || !strings.Contains(eBuf.String(), "while your attempt is still open") {
					t.Fatalf("open refusal missing open-attempt conditional guidance:\n%s", eBuf.String())
				}
			}
		})
	}
	_ = ctx
}

func TestBareGatewayServeDefaultControlFileDiscoveryAndSignalCleanup(t *testing.T) {
	if os.Getenv("WF_TEST_BARE_GATEWAY_SERVE") == "1" {
		resolver := newGWTestResolver()
		dGW := New("mcpgw-demo")
		ag := NewAgent[gwAskA, gwAns](dGW)
		end := NewTerminal[gwDone](dGW, Success)
		stop := NewTerminal[gwStop](dGW, Stopped)
		dGW.OnFailure(Blocked, stop)
		toEnd := ag.To(end, "done")
		ag.Spec(PromptText("demo"), Retry[gwAskA](Const(1), ag.To(stop, "stop")))
		ag.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

		cfg := MainConfig{
			Defs: []Registration{{Def: dGW, ResolverFactory: resolver.Factory()}},
		}
		stateDir := os.Getenv("WF_TEST_BARE_STATE_DIR")
		os.Exit(CLI(cfg, []string{"gateway", "serve", "mcpgw-demo", "--state-dir", stateDir}, os.Stdout, os.Stderr))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	opState := filepath.Join(t.TempDir(), "operator20")
	runtimeRoot := filepath.Join(t.TempDir(), "xdg-runtime")
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestBareGatewayServeDefaultControlFileDiscoveryAndSignalCleanup$")
	cmd.Env = append(os.Environ(),
		"WF_TEST_BARE_GATEWAY_SERVE=1",
		"WF_TEST_BARE_STATE_DIR="+opState,
		"XDG_RUNTIME_DIR="+runtimeRoot,
	)
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	line, err := bufio.NewReader(stdoutPipe).ReadBytes('\n')
	if err != nil {
		t.Fatalf("read gateway serve startup JSON: %v (stderr=%s)", err, stderrBuf.String())
	}
	if bytes.Contains(line, []byte("adminToken")) {
		t.Fatalf("gateway serve startup JSON leaked adminToken (PC3): %s", string(line))
	}
	var startup struct {
		Endpoint    string `json:"endpoint"`
		ControlFile string `json:"controlFile"`
		DefName     string `json:"defName"`
		PID         int    `json:"pid"`
	}
	if err := json.Unmarshal(line, &startup); err != nil {
		t.Fatalf("decode gateway serve startup JSON %q: %v", string(line), err)
	}
	if startup.ControlFile == "" {
		t.Fatalf("expected non-empty default controlFile, got %+v", startup)
	}
	if pathIsInside(startup.ControlFile, opState) {
		t.Fatalf("default controlFile %s must NOT live inside stateDir %s (F1)", startup.ControlFile, opState)
	}
	wantDir := filepath.Join(runtimeRoot, "super-workflow-mcpgw")
	if !pathIsInside(startup.ControlFile, wantDir) {
		t.Fatalf("expected default controlFile %s under %s, got %+v", startup.ControlFile, wantDir, startup)
	}
	dirSt, err := os.Stat(filepath.Dir(startup.ControlFile))
	if err != nil || !dirSt.IsDir() || dirSt.Mode().Perm() != 0o700 {
		t.Fatalf("controlFile parent dir %s stat = (%v, %v), want 0700 dir", filepath.Dir(startup.ControlFile), dirSt, err)
	}
	st, err := os.Stat(startup.ControlFile)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("controlFile %s stat = (%v, %v), want 0600", startup.ControlFile, st, err)
	}

	// Also verify fallback when XDG_RUNTIME_DIR is unset or mischievously pointed inside stateDir/workspace.
	wsCheck := filepath.Join(t.TempDir(), "ws")
	for _, xdgVal := range []string{"", filepath.Join(opState, "nested-xdg"), filepath.Join(wsCheck, "ws-xdg")} {
		cCheck := &cli{
			cfg:       MainConfig{},
			workspace: wsCheck,
			env: func(k string) string {
				if k == "XDG_RUNTIME_DIR" {
					return xdgVal
				}
				return ""
			},
		}
		candPath, cErr := cCheck.defaultGatewayControlFilePath(opState, "mcpgw-demo")
		if cErr != nil {
			t.Fatalf("defaultGatewayControlFilePath(XDG=%q) = %v", xdgVal, cErr)
		}
		if pathIsInside(candPath, opState) || pathIsInside(candPath, wsCheck) {
			t.Fatalf("defaultGatewayControlFilePath(XDG=%q) = %s overlapped stateDir %s or workspace %s", xdgVal, candPath, opState, wsCheck)
		}
		pSt, pErr := os.Stat(filepath.Dir(candPath))
		if pErr != nil || !pSt.IsDir() || pSt.Mode().Perm() != 0o700 {
			t.Fatalf("defaultGatewayControlFilePath(XDG=%q) parent %s stat = (%v, %v), want 0700", xdgVal, filepath.Dir(candPath), pSt, pErr)
		}
	}

	// Verify attachment via newHTTPGatewayClientFromFile(startup.ControlFile) succeeds!
	client, err := newHTTPGatewayClientFromFile(startup.ControlFile)
	if err != nil {
		t.Fatalf("attach via default controlFile: %v", err)
	}
	if _, err := client.Healthy(ctx); err != nil {
		t.Fatalf("Healthy via default controlFile: %v", err)
	}

	// Send SIGINT and verify clean exit 0 + controlFile removal!
	if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatalf("signal SIGINT: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("gateway serve exited non-zero on SIGINT: %v (stderr=%s)", err, stderrBuf.String())
	}
	if _, err := os.Stat(startup.ControlFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected default controlFile %s to be removed on SIGINT, got err=%v", startup.ControlFile, err)
	}
}

func TestMCPGatewayOrphanSweepPreservesLiveMCPNoneCodexLaunchDirUntilExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resolver := newGWTestResolver()
	d := New("gw-mcpnone-codex")
	noneUnit := NewAgent[gwAskA, gwAns](d)
	gwUnit := NewAgent[gwAskB, gwAns](d)
	end := NewTerminal[gwDone](d, Success)
	stop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, stop)

	toGW := noneUnit.To(gwUnit, "next")
	noneUnit.Spec(PromptText("mcp-none codex task"), Retry[gwAskA](Const(1), noneUnit.To(stop, "stop")))
	noneUnit.Dispatch(OnFamily(FamilyNamed("codex")), Model("gpt-5.3-codex"), MCPNone())
	noneUnit.Route(func(gwAns, Ctx) Edge[gwAskA] { return toGW }, toGW)

	toEnd := gwUnit.To(end, "done")
	gwUnit.Spec(PromptText("gw task"), Retry[gwAskB](Const(1), gwUnit.To(stop, "stop")))
	gwUnit.Dispatch(OnFamily(FamilyNamed("codex")), Model("gpt-5.3-codex"))
	gwUnit.Route(func(gwAns, Ctx) Edge[gwAskB] { return toEnd }, toEnd)

	stateDir := t.TempDir()
	wsDir := t.TempDir()
	codexHome := t.TempDir()
	if err := os.WriteFile(filepath.Join(codexHome, "auth.json"), []byte(`{"token":"demo"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	fakeBin := t.TempDir()
	fakeCodex := filepath.Join(fakeBin, "codex")
	if err := os.WriteFile(fakeCodex, []byte("#!/bin/sh\necho 'codex 0.179.0'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	env := []string{"PATH=" + fakeBin, harness.CodexTransportVar + "=exec"}
	proc := newGWMockProc()
	gwClient, err := newInProcessGatewayClient(resolver.Factory(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer gwClient.Close(ctx)

	eng := NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
		Defs:      []*Def{d},
		RunID:     "r-mcpnone-sweep",
		Workspace: wsDir,
		StateRoot: stateDir,
		RunDir:    func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
		Harness:   "generic",
		Headless: &HeadlessConfig{
			Bins:  map[string]string{"codex": fakeCodex},
			Homes: map[string]string{"codex": codexHome},
		},
		HeadlessProcess: proc,
		HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
			return HarnessCheckedData{Available: true}
		},
		MCPGateway:       gwClient,
		MCPGatewayConfig: &MCPGatewayRunConfig{Required: true},
	}).(*Engine)

	runID, err := eng.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := Coordinator{Harness: "generic", Session: "coord-mcpnone", Program: true}
	ins, err := eng.HandOutAs(runID, 1, co)
	if err != nil || len(ins) != 1 {
		t.Fatalf("HandOutAs = (%+v, %v)", ins, err)
	}
	sp, err := eng.SpawnWith(runID, ins[0].Claim, co, env, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatalf("SpawnWith MCPNone codex: %v", err)
	}

	var hs HeadlessStartedData
	_ = eng.withReadOnly(runID, func(c *cycle) error {
		if _, u, ok := c.st.unitByName(sp.Unit); ok && u.Headless != nil {
			hs = *u.Headless
		}
		return nil
	})
	if hs.LaunchID != "" || hs.LaunchDirID == "" {
		t.Fatalf("expected LaunchID=\"\" and non-empty LaunchDirID for MCPNone child, got LaunchID=%q LaunchDirID=%q", hs.LaunchID, hs.LaunchDirID)
	}

	runDir := filepath.Join(stateDir, "runs", string(runID))
	liveLaunchDir := mcpGatewayLaunchDir(runDir, hs.LaunchDirID)
	if st, err := os.Stat(filepath.Join(liveLaunchDir, "codex-home")); err != nil || !st.IsDir() {
		t.Fatalf("expected isolated codex-home under %s: (%v, %v)", liveLaunchDir, st, err)
	}

	// Plant a genuinely unreferenced orphan launch directory alongside the live MCPNone directory.
	orphanDir := mcpGatewayLaunchDir(runDir, "L-unjournaled-orphan")
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Trigger reconcileGateway while MCPNone child is live (HeadlessRunning):
	// orphanDir MUST be swept, while liveLaunchDir MUST survive!
	if _, err := eng.HandOutAs(runID, 1, co); err != nil {
		t.Fatalf("HandOutAs during live MCPNone child: %v", err)
	}
	if _, err := os.Stat(orphanDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected true orphan dir %s to be removed, got err=%v", orphanDir, err)
	}
	if st, err := os.Stat(filepath.Join(liveLaunchDir, "codex-home")); err != nil || !st.IsDir() {
		t.Fatalf("reconcileGateway deleted live MCPNone Codex launch dir %s while child was running (F3): %v", liveLaunchDir, err)
	}

	// Settle the MCPNone unit via Done while its OS process is STILL HeadlessRunning (flushing/exiting):
	// reconcileGateway while handing out gwUnit must STILL preserve liveLaunchDir until HeadlessExited!
	rec := proc.record(sp.Pid)
	_ = os.MkdirAll(filepath.Dir(rec.stdoutPath), 0o755)
	_ = os.WriteFile(rec.stdoutPath, []byte(`{"type":"thread.started","thread_id":"019b0000-0000-7000-8000-000000000222"}`+"\n"+`{"type":"turn.completed","usage":{"input_tokens":5,"output_tokens":1}}`+"\n"), 0o600)
	if _, err := eng.Done(runID, sp.Unit, Submission{Output: json.RawMessage(`{"msg":"none-ok"}`)}); err != nil {
		t.Fatalf("Done MCPNone child: %v", err)
	}
	nextIns, err := eng.HandOutAs(runID, 1, co)
	if err != nil || len(nextIns) != 1 {
		t.Fatalf("HandOutAs gwUnit = (%+v, %v)", nextIns, err)
	}
	if _, err := os.Stat(filepath.Join(liveLaunchDir, "codex-home")); err != nil {
		t.Fatalf("reconcileGateway deleted retired MCPNone launch dir %s before child reached HeadlessExited: %v", liveLaunchDir, err)
	}

	// Transition MCPNone child process to HeadlessExited -> next reconcileGateway cleans up liveLaunchDir!
	proc.setState(sp.Pid, HeadlessExited)
	if _, err := eng.HandOutAs(runID, 1, co); err != nil {
		t.Fatalf("HandOutAs after MCPNone child exit: %v", err)
	}
	if _, err := os.Stat(liveLaunchDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected exited MCPNone launch dir %s to be cleaned up, got err=%v", liveLaunchDir, err)
	}
}

func TestMCPGatewaySameModelDifferentEffortForkPrefixMismatchRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	forkDiffResolver := &stubForkDiffResolver{}
	dFork := New("gw-fork-effort-prefix")
	up := NewAgent[gwAskA, gwAns](dFork)
	down := NewAgent[gwAskB, gwAns](dFork)
	fEnd := NewTerminal[gwDone](dFork, Success)
	fStop := NewTerminal[gwStop](dFork, Stopped)
	dFork.OnFailure(Blocked, fStop)

	toDown := up.To(down, "fork")
	up.Spec(PromptText("upstream"), Retry[gwAskA](Const(1), up.To(fStop, "stop")))
	up.Dispatch(OnFamily(FamilyNamed("codex")), Model("gpt-5.3-codex"), Effort("medium"))
	up.Route(func(gwAns, Ctx) Edge[gwAskA] { return toDown }, toDown)

	toFEnd := down.To(fEnd, "done")
	down.Spec(PromptText("downstream"), Retry[gwAskB](Const(1), down.To(fStop, "stop")))
	down.Dispatch(OnFamily(FamilyNamed("codex")), Model("gpt-5.3-codex"), Effort("high"), ForkFrom(up))
	down.Route(func(gwAns, Ctx) Edge[gwAskB] { return toFEnd }, toFEnd)

	fState := t.TempDir()
	fWS := t.TempDir()
	codexHome := t.TempDir()
	fakeBin := t.TempDir()
	fakeCodex := filepath.Join(fakeBin, "codex")
	if err := os.WriteFile(fakeCodex, []byte("#!/bin/sh\necho 'codex 0.179.0'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	fEnv := []string{"PATH=" + fakeBin, harness.CodexTransportVar + "=exec"}
	fProc := newGWMockProc()
	fGW, err := newInProcessGatewayClient(mcpgw.ResolverFactory(func(context.Context, mcpgw.RunRef) (mcpgw.Resolver, error) {
		return forkDiffResolver, nil
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fGW.Close(ctx)

	fEng := NewEngine(FileJournal(fState), NewAdapters(), EngineOptions{
		Defs:      []*Def{dFork},
		RunID:     "r-f6-effort-prefix",
		Workspace: fWS,
		StateRoot: fState,
		RunDir:    func(id RunID) string { return filepath.Join(fState, "runs", string(id)) },
		Harness:   "generic",
		Headless: &HeadlessConfig{
			Bins:  map[string]string{"codex": fakeCodex},
			Homes: map[string]string{"codex": codexHome},
		},
		HeadlessProcess: fProc,
		HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
			return HarnessCheckedData{Available: true}
		},
		MCPGateway:       fGW,
		MCPGatewayConfig: &MCPGatewayRunConfig{Required: true},
	}).(*Engine)
	fEng.skipForkSessionVerify = true

	fRun, err := fEng.Run(dFork, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := Coordinator{Harness: "generic", Session: "coord-f6", Program: true}
	uIns, err := fEng.HandOutAs(fRun, 1, co)
	if err != nil {
		t.Fatal(err)
	}
	uSp, err := fEng.SpawnWith(fRun, uIns[0].Claim, co, fEnv, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatal(err)
	}
	var uLID string
	_ = fEng.withReadOnly(fRun, func(c *cycle) error {
		if _, u, ok := c.st.unitByName(uSp.Unit); ok && u.Headless != nil {
			uLID = u.Headless.LaunchID
		}
		return nil
	})
	uRec := fProc.record(uSp.Pid)
	uCfgPath := mcpGatewayLaunchConfigPath(filepath.Join(fState, "runs", string(fRun)), uLID)
	performMCPHandshakeAndCallWithEnv(t, uCfgPath, uRec.env, "alpha", "echo", map[string]string{"text": "up"})
	_ = os.MkdirAll(filepath.Dir(uRec.stdoutPath), 0o755)
	_ = os.WriteFile(uRec.stdoutPath, []byte(`{"type":"thread.started","thread_id":"019b0000-0000-7000-8000-000000000333"}`+"\n"+`{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":2}}`+"\n"), 0o600)
	if _, err := fEng.Done(fRun, uSp.Unit, Submission{Output: json.RawMessage(`{"msg":"up"}`)}); err != nil {
		t.Fatal(err)
	}
	fProc.setState(uSp.Pid, HeadlessExited)

	dIns, err := fEng.HandOutAs(fRun, 1, co)
	if err != nil {
		t.Fatal(err)
	}
	if warm := fEng.previewWarmKeys(fRun, []string{dIns[0].Claim}, co, fEnv, SpawnOptions{SingleShot: true}); len(warm) != 0 {
		t.Fatalf("previewWarmKeys unexpectedly predicted upstream fork on mismatched MCP prefix across efforts (F6): %+v", warm)
	}
	dSp, err := fEng.SpawnWith(fRun, dIns[0].Claim, co, fEnv, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatalf("downstream SpawnWith: %v", err)
	}
	if dSp.ForkOf != "" {
		t.Fatalf("expected ForkOf=\"\" when same-model different-effort ForkFrom has mismatched MCP tool prefix (F6), got ForkOf=%q", dSp.ForkOf)
	}
	sawPrefixSkip := false
	_ = fEng.withReadOnly(fRun, func(c *cycle) error {
		for _, dg := range c.st.degraded {
			if dg.Unit == dSp.Unit && dg.Kind == DegradedForkSkipped && strings.Contains(dg.Cause, "MCP tool prefix differs") {
				sawPrefixSkip = true
			}
		}
		return nil
	})
	if !sawPrefixSkip {
		t.Fatal("expected DegradedForkSkipped naming MCP tool prefix mismatch for same-model different-effort ForkFrom")
	}
}

func TestMCPGatewayStage2ReceiptsIsolationBindingRedactionAndNeutralNaming(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	wsDir := t.TempDir()
	privateReceiptsDir := filepath.Join(t.TempDir(), "private-receipts")
	neutralCfgDir := filepath.Join(t.TempDir(), "neutral-rpc-cfg")
	resolver := newGWTestResolver()

	var observedBindings []string
	var bindMu sync.Mutex
	wrappedFactory := mcpgw.ResolverFactory(func(ctx context.Context, ref mcpgw.RunRef) (mcpgw.Resolver, error) {
		bindMu.Lock()
		observedBindings = append(observedBindings, string(ref.Binding))
		bindMu.Unlock()
		return resolver.Factory().OpenRun(ctx, ref)
	})

	d := New("gw-stage2-privacy")
	ag := NewAgent[gwAskA, gwAns](d)
	end := NewTerminal[gwDone](d, Success)
	stop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, stop)
	ag.Spec(PromptText("call echo"), Retry[gwAskA](Const(3), ag.To(stop, "stop")))
	ag.Dispatch(OnFamily(FamilyNamed("codex")), Model("gpt-5.2-codex"))
	toEnd := ag.To(end, "done")
	ag.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

	proc := newGWMockProc()
	secretBinding := json.RawMessage(`{"secretToken":"do-not-write-to-journal"}`)

	mkEngine := func(gwCfg *MCPGatewayRunConfig, receiptsDir string) *Engine {
		return NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
			Defs:            []*Def{d},
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
			MCPGatewayConfig:      gwCfg,
			MCPGatewayReceiptsDir: receiptsDir,
		}).(*Engine)
	}

	startCfg := &MCPGatewayRunConfig{
		Required:               true,
		Binding:                secretBinding,
		OmitBindingFromJournal: true,
		ReceiptsDir:            privateReceiptsDir,
		InventoryProofMode:     0o640,
		TokenEnvVar:            "NEUTRAL_RPC_TOKEN",
		LaunchConfigDir:        neutralCfgDir,
		LaunchConfigPrefix:     "rpc-",
	}
	runID, err := mkEngine(startCfg, privateReceiptsDir).Run(d, nil, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	// 1. Journal (both folded records and raw run.db bytes) contains zero plaintext binding secret,
	// while recording BindingOmitted + BindingDigest.
	rawRecs, err := mkEngine(nil, "").readRecords(runID)
	if err != nil {
		t.Fatalf("readRecords: %v", err)
	}
	marshaledRecs, _ := json.Marshal(rawRecs)
	if bytes.Contains(marshaledRecs, []byte("secretToken")) || bytes.Contains(marshaledRecs, []byte("do-not-write-to-journal")) {
		t.Fatalf("plaintext binding leaked into journal records:\n%s", string(marshaledRecs))
	}
	if dbBytes, rerr := os.ReadFile(filepath.Join(stateDir, "runs", string(runID), "run.db")); rerr == nil {
		if bytes.Contains(dbBytes, []byte("do-not-write-to-journal")) {
			t.Fatal("plaintext binding leaked into run.db")
		}
	}
	started := mkEngine(nil, "").peekRunStarted(runID)
	if started == nil || started.MCPGateway == nil || !started.MCPGateway.BindingOmitted || len(started.MCPGateway.Binding) != 0 || started.MCPGateway.BindingDigest == "" {
		t.Fatalf("unexpected RunStartedData.MCPGateway: %+v", started)
	}

	// 2. Reopening via RunDriver without matching binding fails closed with ErrGatewayBindingChanged;
	// supplying wrong binding also fails closed.
	drvMissing := &RunDriver{
		Run:             runID,
		Coordinator:     Coordinator{Program: true},
		SingleShot:      true,
		Out:             io.Discard,
		ResolverFactory: wrappedFactory,
		RequireGateway:  true,
	}
	if _, err := drvMissing.Step(mkEngine(nil, privateReceiptsDir)); !errors.Is(err, ErrGatewayBindingChanged) {
		t.Fatalf("RunDriver.Step without omitted binding = %v, want ErrGatewayBindingChanged", err)
	}
	drvWrong := &RunDriver{
		Run:             runID,
		Coordinator:     Coordinator{Program: true},
		SingleShot:      true,
		Out:             io.Discard,
		ResolverFactory: wrappedFactory,
		RequireGateway:  true,
		GatewayBinding:  json.RawMessage(`{"secretToken":"wrong"}`),
	}
	if _, err := drvWrong.Step(mkEngine(nil, privateReceiptsDir)); !errors.Is(err, ErrGatewayBindingChanged) {
		t.Fatalf("RunDriver.Step with wrong binding = %v, want ErrGatewayBindingChanged", err)
	}

	// 3. Supplying the matching binding succeeds, forwards binding to ResolverFactory.OpenRun,
	// writes neutral config <neutralCfgDir>/rpc-<launchID>.mcp.json, binds NEUTRAL_RPC_TOKEN,
	// and adds Codex shell_environment_policy.exclude.
	drv := &RunDriver{
		Run:                       runID,
		Coordinator:               Coordinator{Program: true},
		Environ:                   []string{harness.CodexTransportVar + "=exec", "NEUTRAL_RPC_TOKEN=stale-ambient"},
		SingleShot:                true,
		Out:                       io.Discard,
		ResolverFactory:           wrappedFactory,
		RequireGateway:            true,
		GatewayBinding:            secretBinding,
		GatewayReceiptsDir:        privateReceiptsDir,
		GatewayInventoryProofMode: 0o640,
		GatewayTokenEnvVar:        "NEUTRAL_RPC_TOKEN",
		GatewayLaunchConfigDir:    neutralCfgDir,
		GatewayLaunchConfigPrefix: "rpc-",
	}
	t.Cleanup(func() { _ = drv.Close(context.Background(), mkEngine(nil, privateReceiptsDir)) })

	st, err := drv.Step(mkEngine(nil, privateReceiptsDir))
	if err != nil || st != DriveGoing {
		t.Fatalf("RunDriver.Step with matching binding = (%v, %v), want DriveGoing", st, err)
	}
	bindMu.Lock()
	gotBindings := slices.Clone(observedBindings)
	bindMu.Unlock()
	if len(gotBindings) == 0 || !strings.Contains(gotBindings[0], "do-not-write-to-journal") {
		t.Fatalf("ResolverFactory.OpenRun did not receive restored binding: %v", gotBindings)
	}

	statusSnap, err := mkEngine(nil, "").Status(runID)
	if err != nil || len(statusSnap.Units) != 1 {
		t.Fatalf("Status = (%+v, %v)", statusSnap, err)
	}
	unit := statusSnap.Units[0]
	var launchID string
	_ = mkEngine(nil, "").withReadOnly(runID, func(c *cycle) error {
		if _, u, ok := c.st.unitByName(unit.Name); ok && u.Headless != nil {
			launchID = u.Headless.LaunchID
		}
		return nil
	})
	rec := proc.record(unit.Pid)
	cfgPath := mcpGatewayLaunchConfigPathAt(neutralCfgDir, "rpc-", launchID)
	if filepath.Dir(cfgPath) != filepath.Clean(neutralCfgDir) || !strings.HasPrefix(filepath.Base(cfgPath), "rpc-Lc") {
		t.Fatalf("expected neutral launch config path under %s with prefix rpc-, got %q", neutralCfgDir, cfgPath)
	}
	joinedArgv := strings.Join(rec.argv, " ")
	if !strings.Contains(joinedArgv, `shell_environment_policy.exclude=["NEUTRAL_RPC_TOKEN", "WF_MCP_HDR_ALPHA_0"]`) {
		t.Fatalf("expected Codex shell_environment_policy.exclude for NEUTRAL_RPC_TOKEN, got:\n%s", joinedArgv)
	}
	tokVal := envValue(rec.env, "NEUTRAL_RPC_TOKEN")
	if tokVal == "" || tokVal == "stale-ambient" {
		t.Fatalf("expected fresh minted NEUTRAL_RPC_TOKEN in child env, got %q", tokVal)
	}
	if envValue(rec.env, MCPGatewayLaunchTokenVar) != "" {
		t.Fatalf("unexpected default %s set alongside custom TokenEnvVar", MCPGatewayLaunchTokenVar)
	}

	// Perform MCP tools/list + tools/call using custom NEUTRAL_RPC_TOKEN env var.
	rawCfg, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", cfgPath, err)
	}
	if !bytes.Contains(rawCfg, []byte("${NEUTRAL_RPC_TOKEN}")) || bytes.Contains(rawCfg, []byte(MCPGatewayLaunchTokenVar)) {
		t.Fatalf("launch config did not use ${NEUTRAL_RPC_TOKEN}:\n%s", string(rawCfg))
	}
	var parsedDoc gatewayMCPConfigDoc
	if err := json.Unmarshal(rawCfg, &parsedDoc); err != nil {
		t.Fatalf("Unmarshal launch config: %v", err)
	}
	srvURL := parsedDoc.MCPServers["alpha"].URL
	authHdr := "Bearer " + tokVal
	client := &http.Client{Timeout: 5 * time.Second}
	doAuthRPC := func(id int, method string, params any) {
		body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
		req, _ := http.NewRequest(http.MethodPost, srvURL, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", authHdr)
		resp, doErr := client.Do(req)
		if doErr != nil {
			t.Fatalf("%s: %v", method, doErr)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			rawResp, _ := io.ReadAll(resp.Body)
			t.Fatalf("%s HTTP %d: %s", method, resp.StatusCode, string(rawResp))
		}
	}
	doAuthRPC(1, "tools/list", map[string]any{})
	doAuthRPC(2, "tools/call", map[string]any{"name": "echo", "arguments": map[string]any{"text": "isolated-ok"}})

	_ = os.MkdirAll(filepath.Dir(rec.stdoutPath), 0o755)
	_ = os.WriteFile(rec.stdoutPath, []byte(strings.Join([]string{
		`{"type":"thread.started","thread_id":"019b0000-0000-7000-8000-000000000999"}`,
		`{"type":"item.completed","item":{"id":"call_1","type":"mcp_tool_call","server":"alpha","tool":"echo","arguments":{"text":"isolated-ok"},"result":{"content":[{"type":"text","text":"echo:{\"text\":\"isolated-ok\"}"}]},"error":null,"status":"completed"}}`,
		`{"type":"turn.completed","usage":{"input_tokens":20,"output_tokens":5}}`,
	}, "\n")+"\n"), 0o600)

	// 4. Zero receipts.jsonl exists under stateDir; even with privateReceiptsDir chmod 0000,
	// offline child Done succeeds via <runDir>/mcpgw/inventory/<launchID>.json + GET /_live!
	inStateReceipts := filepath.Join(stateDir, "runs", string(runID), "mcpgw", "receipts.jsonl")
	if _, err := os.Stat(inStateReceipts); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected zero receipts.jsonl inside stateDir, stat err = %v", err)
	}
	if os.Geteuid() != 0 {
		if err := os.Chmod(privateReceiptsDir, 0o000); err != nil {
			t.Fatalf("Chmod 0000 privateReceiptsDir: %v", err)
		}
	}
	doneRes, doneErr := mkEngine(nil, "").Done(runID, unit.Name, Submission{Output: json.RawMessage(`{"msg":"settled"}`)})
	_ = os.Chmod(privateReceiptsDir, 0o700)
	if doneErr != nil || doneRes.Class != Accepted {
		t.Fatalf("offline child Done without receipts access = (%+v, %v), want Accepted", doneRes, doneErr)
	}
	proc.setState(unit.Pid, HeadlessExited)

	stEnd, err := drv.Step(mkEngine(nil, privateReceiptsDir))
	if err != nil || stEnd != DriveSucceeded {
		t.Fatalf("final RunDriver.Step = (%v, %v), want DriveSucceeded", stEnd, err)
	}
	_ = drv.Close(context.Background(), mkEngine(nil, privateReceiptsDir))

	// Neutral launch config file is cleaned up on exit!
	if _, err := os.Stat(cfgPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected neutral launch config %s to be removed after settlement, stat err = %v", cfgPath, err)
	}

	// 5. Usage and MCPTelemetry locate privateReceiptsDir via MCPGatewayReceiptsDir.
	telWithoutDir, err := mkEngine(nil, "").MCPTelemetry(runID)
	if err != nil {
		t.Fatalf("MCPTelemetry(no receipts dir): %v", err)
	}
	if telWithoutDir.TelemetryComplete {
		t.Fatalf("expected TelemetryComplete=false without private receipts dir, got %+v", telWithoutDir)
	}
	telWithDir, err := mkEngine(nil, privateReceiptsDir).MCPTelemetry(runID)
	if err != nil {
		t.Fatalf("MCPTelemetry(with privateReceiptsDir): %v", err)
	}
	if !telWithDir.TelemetryComplete || telWithDir.Summary.TotalCalls != 1 || telWithDir.Calls[0].DeliveryState != DeliveryReceived {
		t.Fatalf("MCPTelemetry(with privateReceiptsDir) = %+v, want TelemetryComplete=true with 1 received call", telWithDir)
	}
	usageRep, err := mkEngine(nil, privateReceiptsDir).Usage(runID)
	if err != nil || len(usageRep.Units) != 1 || usageRep.Units[0].MCPCallCount != 1 {
		t.Fatalf("Usage(with privateReceiptsDir) = (%+v, %v), want MCPCallCount=1", usageRep, err)
	}
}

func TestMCPGatewayStage2DoneFailsClosedAcrossGatewayCrashRestartAndRevoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stateDir := filepath.Join(t.TempDir(), "state")
	wsDir := t.TempDir()
	privateReceiptsDir := filepath.Join(t.TempDir(), "private-receipts")
	resolver := newGWTestResolver()

	d := New("gw-stage2-liveloss")
	ag := NewAgent[gwAskA, gwAns](d)
	end := NewTerminal[gwDone](d, Success)
	stop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, stop)
	ag.Spec(PromptText("call echo"), Retry[gwAskA](Const(3), ag.To(stop, "stop")))
	ag.Dispatch(OnFamily(FamilyNamed("codex")), Model("gpt-5.2-codex"))
	toEnd := ag.To(end, "done")
	ag.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

	proc := newGWMockProc()
	startDaemonAt := func(listenAddr string) (string, *mcpgw.ControlServer) {
		adminTok, err := mintGatewayAdminToken()
		if err != nil {
			t.Fatal(err)
		}
		cs, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
			AdminToken:      adminTok,
			Factory:         resolver.Factory(),
			ListenAddr:      listenAddr,
			DefaultStateDir: stateDir,
			ReceiptsDir:     privateReceiptsDir,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := cs.Start(ctx); err != nil {
			t.Fatal(err)
		}
		ctrlPath := filepath.Join(t.TempDir(), "control.json")
		if err := mcpgw.WriteControlFile(ctrlPath, mcpgw.ControlFile{
			Endpoint:   "http://" + cs.Addr(),
			AdminToken: adminTok,
			DefName:    d.Name(),
		}); err != nil {
			t.Fatal(err)
		}
		return ctrlPath, cs
	}

	mkEng := func(ctrlPath string, startRun bool) *Engine {
		var gw GatewayClient
		if ctrlPath != "" {
			var err error
			gw, err = newHTTPGatewayClientFromFile(ctrlPath)
			if err != nil {
				t.Fatal(err)
			}
		}
		var gwCfg *MCPGatewayRunConfig
		if startRun {
			gwCfg = &MCPGatewayRunConfig{Required: true, ReceiptsDir: privateReceiptsDir}
		}
		return NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
			Defs:            []*Def{d},
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			LostCap:         1, // LostCap=1 proves LostCauseGatewayLost on wf done is exempt from LostCap!
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
			MCPGateway:            gw,
			MCPGatewayConfig:      gwCfg,
			MCPGatewayReceiptsDir: privateReceiptsDir,
		}).(*Engine)
	}

	ctrl1, cs1 := startDaemonAt("127.0.0.1:0")
	addr1 := cs1.Addr()
	t.Cleanup(func() { _ = cs1.Close(context.Background()) })

	runID, err := mkEng(ctrl1, true).Run(d, nil, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	co := Coordinator{Harness: "generic", Session: "coord-live", Program: true}

	spawnAndVerifyInventory := func(ctrlPath string) (SpawnResult, string) {
		ins, herr := mkEng(ctrlPath, false).HandOutAs(runID, 1, co)
		if herr != nil || len(ins) != 1 || ins[0].Kind != InstructionAgent {
			t.Fatalf("HandOutAs = (%+v, %v), want 1 InstructionAgent", ins, herr)
		}
		sp, serr := mkEng(ctrlPath, false).SpawnWith(runID, ins[0].Claim, co, []string{harness.CodexTransportVar + "=exec"}, SpawnOptions{SingleShot: true})
		if serr != nil {
			t.Fatalf("SpawnWith: %v", serr)
		}
		var lid string
		_ = mkEng("", false).withReadOnly(runID, func(c *cycle) error {
			if _, u, ok := c.st.unitByName(sp.Unit); ok && u.Headless != nil {
				lid = u.Headless.LaunchID
			}
			return nil
		})
		rec := proc.record(sp.Pid)
		cfgPath := mcpGatewayLaunchConfigPath(filepath.Join(stateDir, "runs", string(runID)), lid)
		performMCPHandshakeAndCallWithEnv(t, cfgPath, rec.env, "alpha", "echo", map[string]string{"text": sp.Unit})
		_ = os.MkdirAll(filepath.Dir(rec.stdoutPath), 0o755)
		_ = os.WriteFile(rec.stdoutPath, []byte(`{"type":"thread.started","thread_id":"019b0000-0000-7000-8000-000000000777"}`+"\n"+`{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":2}}`+"\n"), 0o600)
		return sp, lid
	}

	// Case 1: Attempt 1 completes tools/list + tools/call, then gateway crashes (simulated unrevoked proof + closed listener)!
	sp1, lid1 := spawnAndVerifyInventory(ctrl1)
	runDir := filepath.Join(stateDir, "runs", string(runID))
	invPath1, _ := mcpgw.InventoryProofPath(filepath.Join(runDir, "mcpgw", "inventory"), lid1)
	unrevokedSnapshot1, err := os.ReadFile(invPath1)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", invPath1, err)
	}
	_ = cs1.Close(ctx)
	// Restore unrevoked proof file to simulate SIGKILL crash where no revoke marker was written.
	if err := os.WriteFile(invPath1, unrevokedSnapshot1, 0o600); err != nil {
		t.Fatalf("restore unrevoked proof: %v", err)
	}

	if _, err := mkEng("", false).Done(runID, sp1.Unit, Submission{Output: json.RawMessage(`{"msg":"across-crash"}`)}); !errors.Is(err, ErrRejected) {
		t.Fatalf("Done across crashed gateway = %v, want ErrRejected", err)
	}
	proc.setState(sp1.Pid, HeadlessExited)

	// Case 2: Attempt 2 runs on daemon 2; daemon 2 crashes and daemon 3 restarts on the EXACT SAME host:port (new InstanceID)
	// with unrevoked proof on disk -> offline Done refuses due to InstanceID mismatch on GET /_live!
	ctrl2, cs2 := startDaemonAt("127.0.0.1:0")
	addr2 := cs2.Addr()
	t.Cleanup(func() { _ = cs2.Close(context.Background()) })

	sp2, lid2 := spawnAndVerifyInventory(ctrl2)
	invPath2, _ := mcpgw.InventoryProofPath(filepath.Join(runDir, "mcpgw", "inventory"), lid2)
	unrevokedSnapshot2, err := os.ReadFile(invPath2)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", invPath2, err)
	}
	_ = cs2.Close(ctx)
	if err := os.WriteFile(invPath2, unrevokedSnapshot2, 0o600); err != nil {
		t.Fatalf("restore unrevoked proof 2: %v", err)
	}

	// Rebind daemon 3 on addr2 (falling back to addr1 or ephemeral only if OS port raced, though same port exercises exact InstanceID mismatch).
	listenTarget := addr2
	ctrl3, cs3 := func() (string, *mcpgw.ControlServer) {
		adminTok, _ := mintGatewayAdminToken()
		cs, cerr := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
			AdminToken:      adminTok,
			Factory:         resolver.Factory(),
			ListenAddr:      listenTarget,
			DefaultStateDir: stateDir,
			ReceiptsDir:     privateReceiptsDir,
		})
		if cerr == nil && cs.Start(ctx) == nil {
			cp := filepath.Join(t.TempDir(), "control3.json")
			_ = mcpgw.WriteControlFile(cp, mcpgw.ControlFile{Endpoint: "http://" + cs.Addr(), AdminToken: adminTok, DefName: d.Name()})
			return cp, cs
		}
		_ = addr1
		return startDaemonAt("127.0.0.1:0")
	}()
	t.Cleanup(func() { _ = cs3.Close(context.Background()) })

	if _, err := mkEng("", false).Done(runID, sp2.Unit, Submission{Output: json.RawMessage(`{"msg":"across-restart"}`)}); !errors.Is(err, ErrRejected) {
		t.Fatalf("Done across restarted gateway = %v, want ErrRejected", err)
	}
	proc.setState(sp2.Pid, HeadlessExited)

	// Case 3: Attempt 3 runs on daemon 3; launch is explicitly revoked while daemon 3 stays healthy -> offline Done refuses!
	sp3, lid3 := spawnAndVerifyInventory(ctrl3)
	gw3, err := newHTTPGatewayClientFromFile(ctrl3)
	if err != nil {
		t.Fatal(err)
	}
	if err := gw3.RevokeLaunch(withGatewayRunID(ctx, string(runID)), lid3, "manual revoke"); err != nil {
		t.Fatalf("RevokeLaunch: %v", err)
	}
	if _, err := mkEng("", false).Done(runID, sp3.Unit, Submission{Output: json.RawMessage(`{"msg":"after-revoke"}`)}); !errors.Is(err, ErrRejected) {
		t.Fatalf("Done after RevokeLaunch = %v, want ErrRejected", err)
	}
	proc.setState(sp3.Pid, HeadlessExited)

	// Attempt 4 (still within LostCap=1 because all 3 prior losses were LostCauseGatewayLost!) succeeds cleanly on healthy daemon 3!
	sp4, _ := spawnAndVerifyInventory(ctrl3)
	doneRes, err := mkEng("", false).Done(runID, sp4.Unit, Submission{Output: json.RawMessage(`{"msg":"healthy-finish"}`)})
	if err != nil || doneRes.Class != Accepted {
		t.Fatalf("Done on healthy daemon 3 = (%+v, %v), want Accepted", doneRes, err)
	}
	proc.setState(sp4.Pid, HeadlessExited)

	tel, err := mkEng("", false).MCPTelemetry(runID)
	if err != nil {
		t.Fatalf("MCPTelemetry: %v", err)
	}
	if !tel.GatewayLost {
		t.Fatalf("expected MCPTelemetryReport.GatewayLost=true after mid-attempt gateway losses, got %+v", tel)
	}
}
