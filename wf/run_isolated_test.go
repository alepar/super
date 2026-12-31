package wf

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alepar/super/harness"
	"github.com/alepar/super/mcpgw"
)

type (
	isoCalcStep struct{}
	isoGateStep struct{}
	isoAgent    struct{}
	isoMapStep  struct{}
	isoDoneStep struct{}
	isoStopStep struct{}
)

type isoValueOut struct {
	Summary  string  `json:"summary"`
	Artifact RunPath `json:"artifact"`
	Count    int     `json:"count"`
}

type isoDecodedOut struct {
	Summary  string `json:"summary"`
	Artifact string `json:"artifact"`
	Count    int    `json:"count"`
}

func TestRunIsolatedValidationDisjointStateRootEnvScrubbingAndNoGatewayInheritance(t *testing.T) {
	d := New("iso-val")
	c := NewCompute[isoCalcStep, int](d, func(Ctx) (int, error) { return 42, nil })
	end := NewTerminal[isoDoneStep](d, Success)
	c.ThenTo(end, "done")

	tmp := t.TempDir()
	parentRoot := filepath.Join(tmp, "parent-state")

	// 1. Nil Def and empty StateRoot rejected.
	if _, err := RunIsolated[int](context.Background(), IsolatedRunConfig{StateRoot: filepath.Join(tmp, "s1")}); !errors.Is(err, ErrRejected) {
		t.Fatalf("nil Def err = %v, want ErrRejected", err)
	}
	if _, err := RunIsolated[int](context.Background(), IsolatedRunConfig{Def: d}); !errors.Is(err, ErrRejected) {
		t.Fatalf("empty StateRoot err = %v, want ErrRejected", err)
	}

	// 2. Overlapping ParentStateRoot (equal, child, or ancestor) rejected.
	for _, badRoot := range []string{
		parentRoot,
		filepath.Join(parentRoot, "nested", "sub"),
		tmp,
	} {
		if _, err := RunIsolated[int](context.Background(), IsolatedRunConfig{
			Def:             d,
			Workspace:       tmp,
			StateRoot:       badRoot,
			ParentStateRoot: parentRoot,
		}); !errors.Is(err, ErrRejected) {
			t.Fatalf("overlapping ParentStateRoot (%s vs %s) err = %v, want ErrRejected", badRoot, parentRoot, err)
		}
	}

	// 3. Overlapping ambient SUPER_WF_STATE_DIR rejected.
	if _, err := RunIsolated[int](context.Background(), IsolatedRunConfig{
		Def:       d,
		Workspace: tmp,
		StateRoot: filepath.Join(parentRoot, "child"),
		Environ:   []string{"SUPER_WF_STATE_DIR=" + parentRoot},
	}); !errors.Is(err, ErrRejected) {
		t.Fatalf("overlapping SUPER_WF_STATE_DIR err = %v, want ErrRejected", err)
	}

	// 4. RequireGateway without ResolverFactory fails closed.
	if _, err := RunIsolated[int](context.Background(), IsolatedRunConfig{
		Def:            d,
		Workspace:      tmp,
		StateRoot:      filepath.Join(tmp, "iso-req"),
		RequireGateway: true,
	}); !errors.Is(err, ErrGatewayBindingChanged) {
		t.Fatalf("RequireGateway without ResolverFactory err = %v, want ErrGatewayBindingChanged", err)
	}

	// 5. Environment scrubbing removes workflow vars, MCPGatewayControlVar, SUPER_WF_STATE_DIR, and harness identity vars.
	dirtyEnv := []string{
		"PATH=/usr/bin",
		harness.ParentVar + "=claude:parent-sess",
		harness.ClaimVar + "=claim-123",
		harness.HandleVar + "=wf-0123456789abcdef",
		harness.SettleFileVar + "=/tmp/settled",
		MCPGatewayControlVar + "=/tmp/parent-ctrl.json",
		"SUPER_WF_STATE_DIR=" + parentRoot,
		"CLAUDECODE=1",
		"CLAUDE_CODE_SESSION_ID=sess-1",
		"CODEX_THREAD_ID=thread-1",
		"HERDR_THREADS_CHILD=1",
		"HERDR_THREADS_CONTINUITY_KEY=parent-key",
		"KEEP_ME= intact",
	}
	clean := scrubbedIsolatedEnviron(dirtyEnv)
	for _, stripped := range []string{
		harness.ParentVar,
		harness.ClaimVar,
		harness.HandleVar,
		harness.SettleFileVar,
		MCPGatewayControlVar,
		"SUPER_WF_STATE_DIR",
		"CLAUDECODE",
		"CLAUDE_CODE_SESSION_ID",
		"CODEX_THREAD_ID",
		"HERDR_THREADS_CONTINUITY_KEY",
	} {
		if got := envValue(clean, stripped); got != "" {
			t.Fatalf("scrubbedIsolatedEnviron failed to strip %s=%q", stripped, got)
		}
	}
	if got := envValue(clean, "HERDR_THREADS_CHILD"); got != "1" {
		t.Fatalf("scrubbedIsolatedEnviron lost HERDR_THREADS_CHILD: %q", got)
	}
	if got := envValue(clean, "KEEP_ME"); got != " intact" {
		t.Fatalf("scrubbedIsolatedEnviron lost KEEP_ME: %q", got)
	}

	// 6. No recursive gateway inheritance: isolated run with parent SUPER_WF_MCP_GATEWAY_CONTROL in Environ
	// and nil ResolverFactory records MCPGateway == nil in RunStartedData!
	isoRoot := filepath.Join(tmp, "iso-no-inherit")
	res, err := RunIsolated[int](context.Background(), IsolatedRunConfig{
		Def:             d,
		Workspace:       tmp,
		StateRoot:       isoRoot,
		ParentStateRoot: parentRoot,
		Environ:         dirtyEnv,
		Poll:            10 * time.Millisecond,
	})
	if err != nil || res.Outcome != Success {
		t.Fatalf("RunIsolated = (%+v, %v)", res, err)
	}
	j := FileJournal(isoRoot)
	unlock, err := j.Lock(res.RunID)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := j.Records(res.RunID)
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	started, err := firstStarted(recs)
	if err != nil {
		t.Fatal(err)
	}
	if started.MCPGateway != nil {
		t.Fatalf("isolated run unexpectedly inherited MCPGateway config: %+v", started.MCPGateway)
	}
}

func TestRunIsolatedInsideMCPGatewayResolverComputeAndParallelAgents(t *testing.T) {
	wsDir := t.TempDir()
	outerState := filepath.Join(t.TempDir(), "outer-state")
	innerBase := filepath.Join(t.TempDir(), "inner-states")

	// Inner sub-workflow 1: Compute workflow writing a run-scoped artifact and yielding isoValueOut (exercises DecodeRunValue!).
	computeSubDef := New("sub-compute")
	Typed[struct{}, isoValueOut](computeSubDef)
	calc := NewCompute[isoCalcStep, isoValueOut](computeSubDef, func(c Ctx) (isoValueOut, error) {
		return isoValueOut{
			Summary:  "computed-in-subrun",
			Artifact: RunPath("records/sub-note.txt"),
			Count:    2,
		}, nil
	})
	cDone := NewTerminal[isoDoneStep](computeSubDef, Success)
	calc.ThenTo(cDone, "done")
	Yield(cDone, func(c Ctx) isoValueOut { return ComputedOf(c, calc) })

	// Inner sub-workflow 2: Parallel Map of headless Agent units (with NO gateway inheritance!).
	seatDef := New("sub-agent-seat")
	Typed[string, gwAns](seatDef)
	sa := NewAgent[isoAgent, gwAns](seatDef)
	sDone := NewTerminal[isoDoneStep](seatDef, Success)
	sStop := NewTerminal[isoStopStep](seatDef, Stopped)
	seatDef.OnFailure(Blocked, sStop)
	sa.Spec(PromptText("parallel seat"), Retry[isoAgent](Const(1), sa.To(sStop, "stop")))
	sa.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
	toSDone := sa.To(sDone, "ok")
	sa.Route(func(gwAns, Ctx) Edge[isoAgent] { return toSDone }, toSDone)
	Yield(sDone, func(c Ctx) gwAns { return OutputOf(c, sa) })

	agentSubDef := New("sub-parallel-agents")
	Typed[struct{}, int](agentSubDef)
	sm := NewMap[isoMapStep](agentSubDef, FromValues("a", "b"), func(s string) string { return s }, Typed[string, gwAns](seatDef))
	aDone := NewTerminal[isoDoneStep](agentSubDef, Success)
	aStop := NewTerminal[isoStopStep](agentSubDef, Stopped)
	sm.Join(AllOK(), sm.To(aDone, "ok"), sm.To(aStop, "stop"))
	Yield(aDone, func(c Ctx) int { return len(Joined(c, sm).Items) })

	// Inner mock process automatically settles each spawned inner headless unit via FileJournal Engine!
	innerAgentState := filepath.Join(innerBase, "agents")
	innerProc := newGWMockProc()
	var innerEnvViolations atomic.Int32
	innerProc.onStart = func(rec *gwLaunchRecord) error {
		if envValue(rec.env, MCPGatewayControlVar) != "" || envValue(rec.env, harness.ParentVar) == "" {
			// Note: childEnv sets SUPER_WF_PARENT=generic:wf-<claim> for the inner run's own child, NOT outer parent!
			if envValue(rec.env, MCPGatewayControlVar) != "" {
				innerEnvViolations.Add(1)
			}
		}
		claim := envValue(rec.env, harness.ClaimVar)
		go func(pid int, claimTok, outPath string) {
			writeClaudeInitStream(t, outPath, "inner-sess", nil, true)
			eng := NewEngine(FileJournal(innerAgentState), NewAdapters(), EngineOptions{
				Defs:      []*Def{agentSubDef},
				Workspace: wsDir,
				StateRoot: innerAgentState,
				RunDir:    func(id RunID) string { return filepath.Join(innerAgentState, "runs", string(id)) },
			}).(*Engine)
			entries, _ := os.ReadDir(filepath.Join(innerAgentState, "runs"))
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
					_, _ = eng.Done(rid, unitName, Submission{Output: json.RawMessage(`{"msg":"seat-ok"}`)})
					innerProc.setState(pid, HeadlessExited)
					return
				}
			}
		}(rec.pid, claim, rec.stdoutPath)
		return nil
	}

	// Outer gateway resolver runs BOTH isolated sub-workflows inside Resolve!
	outerResolver := newGWTestResolver()
	outerResolver.servers = []mcpgw.Server{
		{
			Name:    "subwf",
			Version: "1.0.0",
			Tools: []mcpgw.Tool{
				{
					Name:        "run_both",
					Description: "runs compute and parallel-agent isolated sub-workflows",
					InputSchema: json.RawMessage(`{"type":"object"}`),
				},
			},
		},
	}
	outerResolver.resolveFn = func(ctx context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
		link := &mcpgw.RunLink{
			RunID:    call.Launch.RunID,
			LaunchID: call.Launch.LaunchID,
			CallID:   call.CallID,
			Server:   call.Server,
			Tool:     call.Tool,
		}
		compRes, err := RunIsolated[isoDecodedOut](ctx, IsolatedRunConfig{
			Def:             computeSubDef,
			Registration:    &Registration{Def: computeSubDef},
			Workspace:       wsDir,
			StateRoot:       filepath.Join(innerBase, "compute"),
			ParentStateRoot: outerState,
			Poll:            10 * time.Millisecond,
			ParentLink:      link,
			Tags:            map[string]string{"kind": "compute"},
			Out:             io.Discard,
		})
		if err != nil {
			return mcpgw.Reply{}, err
		}
		if !compRes.HasValue || !filepath.IsAbs(compRes.Value.Artifact) {
			return mcpgw.Reply{}, errors.New("DecodeRunValue did not resolve RunPath to absolute path")
		}

		agRes, err := RunIsolated[int](ctx, IsolatedRunConfig{
			Def:             agentSubDef,
			Workspace:       wsDir,
			StateRoot:       innerAgentState,
			ParentStateRoot: outerState,
			HeadlessProcess: innerProc,
			Poll:            10 * time.Millisecond,
			ParentLink:      link,
			Tags:            map[string]string{"kind": "agents"},
			Out:             io.Discard,
		})
		if err != nil {
			return mcpgw.Reply{}, err
		}

		payload, _ := json.Marshal(map[string]any{
			"summary":  compRes.Value.Summary,
			"artifact": compRes.Value.Artifact,
			"seats":    agRes.Value,
		})
		return mcpgw.Reply{
			Content:      []mcpgw.ContentBlock{mcpgw.TextContent(string(payload))},
			Completeness: mcpgw.CompletenessComplete,
		}, nil
	}

	// Outer workflow calls subwf/run_both through Mode A RunDriver!
	outerDef := New("outer-wf")
	oa := NewAgent[gwAskA, gwAns](outerDef)
	oEnd := NewTerminal[gwDone](outerDef, Success)
	oStop := NewTerminal[gwStop](outerDef, Stopped)
	outerDef.OnFailure(Blocked, oStop)
	oa.Spec(PromptText("invoke subwf"), Retry[gwAskA](Const(1), oa.To(oStop, "stop")))
	oa.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
	toOEnd := oa.To(oEnd, "ok")
	oa.Route(func(gwAns, Ctx) Edge[gwAskA] { return toOEnd }, toOEnd)

	outerProc := newGWMockProc()
	mkOuterEng := func(create bool) *Engine {
		opts := EngineOptions{
			Defs:            []*Def{outerDef},
			Workspace:       wsDir,
			StateRoot:       outerState,
			RunDir:          func(id RunID) string { return filepath.Join(outerState, "runs", string(id)) },
			Harness:         "generic",
			HeadlessProcess: outerProc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
		}
		if create {
			opts.RunID = "r-outer"
			opts.MCPGatewayConfig = &MCPGatewayRunConfig{Required: true}
		}
		return NewEngine(FileJournal(outerState), NewAdapters(), opts).(*Engine)
	}

	outerRun, err := mkOuterEng(true).Run(outerDef, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	drv := &RunDriver{
		Run:             outerRun,
		SingleShot:      true,
		Out:             io.Discard,
		ResolverFactory: outerResolver.Factory(),
		RequireGateway:  true,
	}
	defer func() { _ = drv.Close(context.Background(), mkOuterEng(false)) }()

	if st, err := drv.Step(mkOuterEng(false)); err != nil || st != DriveGoing {
		t.Fatalf("outer Step 1 = (%v, %v)", st, err)
	}
	rs, err := mkOuterEng(false).Status(outerRun)
	if err != nil || len(rs.Units) != 1 {
		t.Fatalf("outer Status = (%+v, %v)", rs, err)
	}
	outerRec := outerProc.record(rs.Units[0].Pid)
	replyText := performMCPHandshakeAndCallWithEnv(t, extractMCPConfigPathFromArgv(outerRec.argv), outerRec.env, "subwf", "run_both", map[string]any{})
	if !strings.Contains(replyText, `"summary":"computed-in-subrun"`) || !strings.Contains(replyText, `"seats":2`) {
		t.Fatalf("unexpected subwf reply: %s", replyText)
	}
	if innerEnvViolations.Load() != 0 {
		t.Fatal("inner isolated child env leaked MCPGatewayControlVar")
	}

	if _, err := mkOuterEng(false).Done(outerRun, rs.Units[0].Name, Submission{Output: json.RawMessage(`{"msg":"outer-done"}`)}); err != nil {
		t.Fatal(err)
	}
	outerProc.setState(rs.Units[0].Pid, HeadlessExited)
	if st, err := drv.Step(mkOuterEng(false)); err != nil || st != DriveSucceeded {
		t.Fatalf("outer Step 2 = (%v, %v), want DriveSucceeded", st, err)
	}

	// Verify ParentLink and Tags were journaled in the inner agent sub-run's RunStartedData!
	entries, err := os.ReadDir(filepath.Join(innerAgentState, "runs"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("inner agent runs = (%v, %v)", entries, err)
	}
	innerRunID, _ := ParseRunID(entries[0].Name())
	ij := FileJournal(innerAgentState)
	unl, err := ij.Lock(innerRunID)
	if err != nil {
		t.Fatal(err)
	}
	irecs, err := ij.Records(innerRunID)
	unl()
	if err != nil {
		t.Fatal(err)
	}
	istarted, err := firstStarted(irecs)
	if err != nil {
		t.Fatal(err)
	}
	if istarted.ParentLink == nil || istarted.ParentLink.RunID != string(outerRun) || istarted.Tags["kind"] != "agents" {
		t.Fatalf("inner RunStartedData missing ParentLink/Tags: %+v", istarted)
	}
}

func TestRunIsolatedOnPauseKeepsGatewayAliveErrIsolatedPausedAndCancelTeardown(t *testing.T) {
	t.Run("ErrIsolatedPaused when OnPause is nil and OnPause continuation keeps embedded listener alive", func(t *testing.T) {
		resolver := newGWTestResolver()

		// Gate -> Gateway-backed Agent -> Done!
		// Proves that when DrivePaused fires at Gate, OnPause runs while the embedded Mode A
		// listener stays alive, and the subsequent Agent step connects to that live listener!
		d := New("iso-pause-gw")
		choices := NewEnum(d, "iso-choice", "go", "abort")
		gate := NewGate[isoGateStep](d, "Proceed with isolated agent?", choices, Reserved)
		ag := NewAgent[isoAgent, gwAns](d)
		end := NewTerminal[isoDoneStep](d, Success)
		stop := NewTerminal[isoStopStep](d, Stopped)
		d.OnFailure(Blocked, stop)
		gate.Answers(On("go", gate.To(ag, "go")), On("abort", gate.To(stop, "abort")))
		ag.Spec(PromptText("after gate"), Retry[isoAgent](Const(1), ag.To(stop, "stop")))
		ag.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
		toEnd := ag.To(end, "done")
		ag.Route(func(gwAns, Ctx) Edge[isoAgent] { return toEnd }, toEnd)

		wsDir := t.TempDir()

		// Case A: OnPause == nil -> stops run and returns ErrIsolatedPaused.
		pausedState := filepath.Join(t.TempDir(), "paused-nil")
		resNil, err := RunIsolated[struct{}](context.Background(), IsolatedRunConfig{
			Def:             d,
			Workspace:       wsDir,
			StateRoot:       pausedState,
			ResolverFactory: resolver.Factory(),
			RequireGateway:  true,
			Poll:            10 * time.Millisecond,
		})
		if !errors.Is(err, ErrIsolatedPaused) {
			t.Fatalf("RunIsolated(OnPause=nil) err = %v, want ErrIsolatedPaused", err)
		}
		checkEng := NewEngine(FileJournal(pausedState), NewAdapters(), EngineOptions{Defs: []*Def{d}, StateRoot: pausedState}).(*Engine)
		if st, serr := checkEng.Status(resNil.RunID); serr != nil || !st.Stopped {
			t.Fatalf("expected isolated run to be Stopped after ErrIsolatedPaused, got (%+v, %v)", st, serr)
		}

		// Case B: BeforeGate (Agent) -> Gate -> AfterGate (Agent) -> Done!
		// Proves listener continuity across DrivePaused (F24): BeforeGate establishes
		// the embedded listener host:port, OnPause verifies that exact TCP listener is
		// still open and accepting connections while paused (with zero Close calls),
		// and AfterGate connects to the identical host:port without a second OpenRun!
		type isoBeforeGate struct{}
		dCont := New("iso-pause-gw-continuity")
		choicesCont := NewEnum(dCont, "iso-cont-choice", "go", "abort")
		beforeAg := NewAgent[isoBeforeGate, gwAns](dCont)
		gateCont := NewGate[isoGateStep](dCont, "Proceed after first agent?", choicesCont, Reserved)
		afterAg := NewAgent[isoAgent, gwAns](dCont)
		endCont := NewTerminal[isoDoneStep](dCont, Success)
		stopCont := NewTerminal[isoStopStep](dCont, Stopped)
		dCont.OnFailure(Blocked, stopCont)

		toGate := beforeAg.To(gateCont, "ask")
		beforeAg.Spec(PromptText("before gate"), Retry[isoBeforeGate](Const(1), beforeAg.To(stopCont, "stop")))
		beforeAg.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
		beforeAg.Route(func(gwAns, Ctx) Edge[isoBeforeGate] { return toGate }, toGate)

		gateCont.Answers(On("go", gateCont.To(afterAg, "go")), On("abort", gateCont.To(stopCont, "abort")))

		toEndCont := afterAg.To(endCont, "done")
		afterAg.Spec(PromptText("after gate"), Retry[isoAgent](Const(1), afterAg.To(stopCont, "stop")))
		afterAg.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
		afterAg.Route(func(gwAns, Ctx) Edge[isoAgent] { return toEndCont }, toEndCont)

		var openRunCount atomic.Int32
		var closeResolverCount atomic.Int32
		baseFactory := resolver.Factory()
		countingFactory := mcpgw.ResolverFactory(func(ctx context.Context, ref mcpgw.RunRef) (mcpgw.Resolver, error) {
			openRunCount.Add(1)
			inner, err := baseFactory.OpenRun(ctx, ref)
			if err != nil {
				return nil, err
			}
			return &closeCountingResolver{Resolver: inner, closes: &closeResolverCount}, nil
		})

		var addrMu sync.Mutex
		var observedURLs []string

		contState := filepath.Join(t.TempDir(), "paused-cont")
		proc := newGWMockProc()
		proc.onStart = func(rec *gwLaunchRecord) error {
			cfgPath := extractMCPConfigPathFromArgv(rec.argv)
			rawCfg, rErr := os.ReadFile(cfgPath)
			if rErr != nil {
				return rErr
			}
			var doc gatewayMCPConfigDoc
			if uErr := json.Unmarshal(rawCfg, &doc); uErr != nil {
				return uErr
			}
			addrMu.Lock()
			observedURLs = append(observedURLs, doc.MCPServers["alpha"].URL)
			addrMu.Unlock()

			claim := envValue(rec.env, harness.ClaimVar)
			recEnv := slices.Clone(rec.env)
			go func(pid int, cpath, claimTok, outPath string, envSnap []string) {
				performMCPHandshakeAndCallWithEnv(t, cpath, envSnap, "alpha", "echo", map[string]string{"text": "step"})
				writeClaudeInitStream(t, outPath, fmt.Sprintf("pause-sess-%d", pid), []string{"alpha"}, true)
				eng := NewEngine(FileJournal(contState), NewAdapters(), EngineOptions{
					Defs:      []*Def{dCont},
					Workspace: wsDir,
					StateRoot: contState,
					RunDir:    func(id RunID) string { return filepath.Join(contState, "runs", string(id)) },
				}).(*Engine)
				entries, _ := os.ReadDir(filepath.Join(contState, "runs"))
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
						_, _ = eng.Done(rid, unitName, Submission{Output: json.RawMessage(`{"msg":"ok"}`)})
						proc.setState(pid, HeadlessExited)
						return
					}
				}
			}(rec.pid, cfgPath, claim, rec.stdoutPath, recEnv)
			return nil
		}

		resCont, err := RunIsolated[struct{}](context.Background(), IsolatedRunConfig{
			Def:             dCont,
			Workspace:       wsDir,
			StateRoot:       contState,
			HeadlessProcess: proc,
			ResolverFactory: countingFactory,
			RequireGateway:  true,
			Poll:            10 * time.Millisecond,
			OnPause: func(_ context.Context, pauses []DrivePause) error {
				if len(pauses) == 0 {
					return errors.New("empty pauses")
				}
				if got := closeResolverCount.Load(); got != 0 {
					return fmt.Errorf("embedded resolver closed during DrivePaused (closes=%d)", got)
				}
				addrMu.Lock()
				var firstURL string
				if len(observedURLs) > 0 {
					firstURL = observedURLs[0]
				}
				addrMu.Unlock()
				if firstURL == "" {
					return errors.New("missing pre-pause gateway URL")
				}
				// Probe the pre-pause embedded listener while paused: must answer 401 Unauthorized (still bound!).
				probeClient := &http.Client{Timeout: 2 * time.Second}
				resp, pErr := probeClient.Post(firstURL, "application/json", strings.NewReader(`{}`))
				if pErr != nil {
					return fmt.Errorf("embedded gateway listener unreachable during DrivePaused (%s): %w", firstURL, pErr)
				}
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusUnauthorized {
					return fmt.Errorf("expected 401 from live embedded listener during pause, got %d", resp.StatusCode)
				}

				ansEng := NewEngine(FileJournal(contState), NewAdapters(), EngineOptions{
					Defs:      []*Def{dCont},
					Workspace: wsDir,
					StateRoot: contState,
				}).(*Engine)
				entries, err := os.ReadDir(filepath.Join(contState, "runs"))
				if err != nil || len(entries) != 1 {
					return errors.New("missing run dir")
				}
				rid, err := ParseRunID(entries[0].Name())
				if err != nil {
					return err
				}
				return ansEng.Answer(rid, pauses[0].State, "go")
			},
		})
		if err != nil || resCont.Outcome != Success {
			t.Fatalf("RunIsolated(OnPause=answer) = (%+v, %v), want Success", resCont, err)
		}
		addrMu.Lock()
		gotURLs := slices.Clone(observedURLs)
		addrMu.Unlock()
		if len(gotURLs) != 2 || gotURLs[0] == "" || gotURLs[0] != gotURLs[1] {
			t.Fatalf("expected identical embedded listener URL across DrivePaused, got %v", gotURLs)
		}
		if got := openRunCount.Load(); got != 1 {
			t.Fatalf("OpenRun count across DrivePaused = %d, want 1", got)
		}
		if got := closeResolverCount.Load(); got != 1 {
			t.Fatalf("Resolver.Close count after RunIsolated completion = %d, want 1", got)
		}
	})

	t.Run("context cancellation tears down live gateway child and stops run", func(t *testing.T) {
		resolver := newGWTestResolver()
		d := New("iso-cancel")
		ag := NewAgent[isoAgent, gwAns](d)
		end := NewTerminal[isoDoneStep](d, Success)
		stop := NewTerminal[isoStopStep](d, Stopped)
		d.OnFailure(Blocked, stop)
		ag.Spec(PromptText("hang until cancel"), Retry[isoAgent](Const(1), ag.To(stop, "stop")))
		ag.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
		toEnd := ag.To(end, "done")
		ag.Route(func(gwAns, Ctx) Edge[isoAgent] { return toEnd }, toEnd)

		cancelState := filepath.Join(t.TempDir(), "cancel-state")
		wsDir := t.TempDir()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var startedPid atomic.Int32
		var startedCfg atomic.Value
		proc := newGWMockProc()
		proc.onStart = func(rec *gwLaunchRecord) error {
			startedPid.Store(int32(rec.pid))
			startedCfg.Store(extractMCPConfigPathFromArgv(rec.argv))
			// Cancel context as soon as child starts!
			go func() {
				cancel()
			}()
			return nil
		}

		res, err := RunIsolated[struct{}](ctx, IsolatedRunConfig{
			Def:                 d,
			Workspace:           wsDir,
			StateRoot:           cancelState,
			HeadlessProcess:     proc,
			ResolverFactory:     resolver.Factory(),
			RequireGateway:      true,
			Poll:                10 * time.Millisecond,
			GatewayDrainTimeout: 2 * time.Second,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("RunIsolated(canceled) err = %v, want context.Canceled", err)
		}
		pid := int(startedPid.Load())
		if pid == 0 || proc.record(pid).stopCalls == 0 {
			t.Fatalf("expected canceled isolated run to stop child pid=%d", pid)
		}
		if cfgPath, _ := startedCfg.Load().(string); cfgPath != "" {
			if _, statErr := os.Stat(cfgPath); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("expected 0600 MCP config %s to be cleaned up on cancel, err=%v", cfgPath, statErr)
			}
		}
		checkEng := NewEngine(FileJournal(cancelState), NewAdapters(), EngineOptions{Defs: []*Def{d}, StateRoot: cancelState}).(*Engine)
		if st, serr := checkEng.Status(res.RunID); serr != nil || !st.Stopped {
			t.Fatalf("expected canceled isolated run to be Stopped, got (%+v, %v)", st, serr)
		}
		if res.Usage.Run != res.RunID {
			t.Fatalf("expected best-effort Usage populated on canceled RunIsolated exit, got Run=%q want %q", res.Usage.Run, res.RunID)
		}
	})

	t.Run("Budget stop, best-effort Usage on pause/stop, and ResumeRunID + ResumeStopped continuation", func(t *testing.T) {
		type isoStep1 struct{}
		type isoStep2 struct{}
		d := New("iso-budget-resume")
		s1 := NewAgent[isoStep1, gwAns](d)
		s2 := NewAgent[isoStep2, gwAns](d)
		end := NewTerminal[isoDoneStep](d, Success)
		stop := NewTerminal[isoStopStep](d, Stopped)
		d.OnFailure(Blocked, stop)

		toS2 := s1.To(s2, "next")
		s1.Spec(PromptText("step 1"), Retry[isoStep1](Const(1), s1.To(stop, "stop")))
		s1.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
		s1.Route(func(gwAns, Ctx) Edge[isoStep1] { return toS2 }, toS2)

		toEnd := s2.To(end, "done")
		s2.Spec(PromptText("step 2"), Retry[isoStep2](Const(1), s2.To(stop, "stop")))
		s2.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
		s2.Route(func(gwAns, Ctx) Edge[isoStep2] { return toEnd }, toEnd)

		budgetState := filepath.Join(t.TempDir(), "budget-resume-state")
		wsDir := t.TempDir()
		proc := newGWMockProc()
		proc.onStart = func(rec *gwLaunchRecord) error {
			claim := envValue(rec.env, harness.ClaimVar)
			go func(pid int, claimTok, outPath string) {
				writeClaudeInitStream(t, outPath, fmt.Sprintf("budget-sess-%d", pid), nil, false)
				eng := NewEngine(FileJournal(budgetState), NewAdapters(), EngineOptions{
					Defs:      []*Def{d},
					Workspace: wsDir,
					StateRoot: budgetState,
					RunDir:    func(id RunID) string { return filepath.Join(budgetState, "runs", string(id)) },
				}).(*Engine)
				entries, _ := os.ReadDir(filepath.Join(budgetState, "runs"))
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
						_, _ = eng.Done(rid, unitName, Submission{
							Output: json.RawMessage(`{"msg":"ok"}`),
							Tokens: 100,
						})
						proc.setState(pid, HeadlessExited)
						return
					}
				}
			}(rec.pid, claim, rec.stdoutPath)
			return nil
		}

		// 1. Run with Budget{Turns: 1}: step 1 settles (1 turn spent), then run stops on budget before step 2
		// (surfacing as DrivePaused / ErrIsolatedPaused with best-effort Usage populated!).
		firstBudget := RunBudget{Turns: 1}
		res1, err := RunIsolated[struct{}](context.Background(), IsolatedRunConfig{
			Def:             d,
			Workspace:       wsDir,
			StateRoot:       budgetState,
			Budget:          &firstBudget,
			HeadlessProcess: proc,
			Poll:            10 * time.Millisecond,
		})
		if !errors.Is(err, ErrIsolatedPaused) {
			t.Fatalf("RunIsolated(Turns=1) err = %v, want ErrIsolatedPaused on budget stop", err)
		}
		if res1.Usage.Run != res1.RunID || res1.Usage.Total.UnitCount != 1 {
			t.Fatalf("res1.Usage on paused/stopped exit = %+v, want Run=%s and UnitCount=1", res1.Usage, res1.RunID)
		}

		// 2. Resume the stopped run in-place via ResumeRunID + ResumeStopped + raised Budget{Turns: 5}!
		raisedBudget := RunBudget{Turns: 5}
		res2, err := RunIsolated[struct{}](context.Background(), IsolatedRunConfig{
			Def:             d,
			Workspace:       wsDir,
			StateRoot:       budgetState,
			Budget:          &raisedBudget,
			ResumeRunID:     res1.RunID,
			ResumeStopped:   true,
			HeadlessProcess: proc,
			Poll:            10 * time.Millisecond,
		})
		if err != nil || res2.Outcome != Success {
			t.Fatalf("RunIsolated(ResumeStopped) = (%+v, %v), want Success", res2, err)
		}
		if res2.RunID != res1.RunID || res2.Usage.Total.UnitCount != 2 {
			t.Fatalf("res2 = (RunID=%s, UnitCount=%d), want (%s, 2)", res2.RunID, res2.Usage.Total.UnitCount, res1.RunID)
		}
	})
}

type closeCountingResolver struct {
	mcpgw.Resolver
	closes *atomic.Int32
}

func (r *closeCountingResolver) Close(ctx context.Context) error {
	r.closes.Add(1)
	return r.Resolver.Close(ctx)
}
