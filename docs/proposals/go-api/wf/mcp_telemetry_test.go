package wf_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
	"github.com/alepar/super-workflow/docs/proposals/go-api/wf"
)

type (
	mcpTelAskStep struct{}
	mcpTelEndStep struct{}
)

func newMCPTelTestDef() *wf.Def {
	d := wf.New("mcp-telemetry-test")
	ask := wf.NewAgent[mcpTelAskStep, string](d)
	end := wf.NewTerminal[mcpTelEndStep](d, wf.Success)
	done := ask.To(end, "done")
	ask.Spec(wf.PromptText("call mcp tools"), wf.Retry(wf.Const(1), done))
	ask.Route(func(string, wf.Ctx) wf.Edge[mcpTelAskStep] { return done }, done)
	return d
}

func mustMCPArgsDigest(t *testing.T, raw string) string {
	t.Helper()
	d, err := form.CanonicalMCPArgsDigest(json.RawMessage(raw))
	if err != nil {
		t.Fatalf("CanonicalMCPArgsDigest(%s): %v", raw, err)
	}
	return d
}

func mustTelJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal(%T): %v", v, err)
	}
	return b
}

func writeSyntheticJournal(t *testing.T, stateDir string, run wf.RunID, recs []wf.JournalRecord) *wf.Engine {
	t.Helper()
	d := newMCPTelTestDef()
	j := wf.FileJournal(stateDir)
	unlock, err := j.Lock(run)
	if err != nil {
		t.Fatalf("Lock(%s): %v", run, err)
	}
	for i := range recs {
		recs[i].Seq = int64(i + 1)
		recs[i].Run = run
		if err := j.Append(recs[i]); err != nil {
			unlock()
			t.Fatalf("Append seq %d: %v", i+1, err)
		}
	}
	unlock()
	return wf.NewEngine(wf.FileJournal(stateDir), wf.NewAdapters(), wf.EngineOptions{
		Defs:      []*wf.Def{d},
		StateRoot: stateDir,
	}).(*wf.Engine)
}

func runReceiptsPath(stateDir string, run wf.RunID) string {
	return filepath.Join(stateDir, "runs", string(run), "mcpgw", "receipts.jsonl")
}

func writeReceiptRecords(t *testing.T, path string, recs []mcpgw.ReceiptRecord) {
	t.Helper()
	rl, err := mcpgw.OpenReceiptLog(path)
	if err != nil {
		t.Fatalf("OpenReceiptLog: %v", err)
	}
	for i, r := range recs {
		if err := rl.Append(r); err != nil {
			_ = rl.Close()
			t.Fatalf("Append receipt %d: %v", i, err)
		}
	}
	if err := rl.Close(); err != nil {
		t.Fatalf("Close receipt log: %v", err)
	}
}

func TestMCPTelemetryEmptyMissingCorruptAndTruncatedReceipts(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 26, 15, 0, 0, 0, time.UTC)

	t.Run("unknown_run_returns_ErrUnknownRun", func(t *testing.T) {
		t.Parallel()
		stateDir := t.TempDir()
		eng := wf.NewEngine(wf.FileJournal(stateDir), wf.NewAdapters(), wf.EngineOptions{
			Defs:      []*wf.Def{newMCPTelTestDef()},
			StateRoot: stateDir,
		}).(*wf.Engine)
		if _, err := eng.MCPTelemetry("no-such-run"); !errors.Is(err, wf.ErrUnknownRun) {
			t.Fatalf("MCPTelemetry(unknown) err = %v, want ErrUnknownRun", err)
		}
	})

	t.Run("non_gateway_run_without_receipts_is_complete", func(t *testing.T) {
		t.Parallel()
		stateDir := t.TempDir()
		const run wf.RunID = "r-nogw"
		eng := writeSyntheticJournal(t, stateDir, run, []wf.JournalRecord{
			{Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
		})
		rep, err := eng.MCPTelemetry(run)
		if err != nil {
			t.Fatalf("MCPTelemetry: %v", err)
		}
		if rep.Run != run || !rep.TelemetryComplete || len(rep.IncompleteReasons) != 0 || len(rep.Calls) != 0 || len(rep.Inventories) != 0 {
			t.Fatalf("unexpected non-gateway report: %+v", rep)
		}
	})

	t.Run("gateway_launch_missing_receipts_marks_incomplete", func(t *testing.T) {
		t.Parallel()
		stateDir := t.TempDir()
		const run wf.RunID = "r-missing-receipts"
		eng := writeSyntheticJournal(t, stateDir, run, []wf.JournalRecord{
			{Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
			{Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name:           "mcpTelAskStep#1",
				Harness:        "codex",
				Out:            filepath.Join(stateDir, "out.jsonl"),
				LaunchID:       "L1",
				GatewayServers: []string{"gw"},
			})},
		})
		rep, err := eng.MCPTelemetry(run)
		if err != nil {
			t.Fatalf("MCPTelemetry: %v", err)
		}
		if rep.TelemetryComplete || len(rep.IncompleteReasons) == 0 {
			t.Fatalf("expected TelemetryComplete=false when receipts.jsonl missing, got %+v", rep)
		}
	})

	t.Run("corrupt_committed_receipt_line_marks_incomplete", func(t *testing.T) {
		t.Parallel()
		stateDir := t.TempDir()
		const run wf.RunID = "r-corrupt-receipts"
		eng := writeSyntheticJournal(t, stateDir, run, []wf.JournalRecord{
			{Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
		})
		rPath := runReceiptsPath(stateDir, run)
		if err := os.MkdirAll(filepath.Dir(rPath), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(rPath, []byte("{not-json}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		rep, err := eng.MCPTelemetry(run)
		if err != nil {
			t.Fatalf("MCPTelemetry: %v", err)
		}
		if rep.TelemetryComplete || len(rep.IncompleteReasons) == 0 {
			t.Fatalf("expected TelemetryComplete=false on corrupt receipts line, got %+v", rep)
		}
	})

	t.Run("truncated_receipts_marks_incomplete_without_mutating_file_and_correlates_committed_lines", func(t *testing.T) {
		t.Parallel()
		stateDir := t.TempDir()
		const run wf.RunID = "r-trunc-receipts"
		outPath := filepath.Join(stateDir, "codex.stdout")
		argsD := mustMCPArgsDigest(t, `{"q":"alpha"}`)
		codexStream := strings.Join([]string{
			`{"type":"thread.started","thread_id":"th-1"}`,
			`{"type":"item.started","item":{"id":"it_1","type":"mcp_tool_call","server":"gw","tool":"lookup","arguments":{"q":"alpha"},"status":"in_progress"}}`,
			`{"type":"item.completed","item":{"id":"it_1","type":"mcp_tool_call","server":"gw","tool":"lookup","arguments":{"q":"alpha"},"result":{"content":[{"type":"text","text":"found"}]},"error":null,"status":"completed"}}`,
		}, "\n") + "\n"
		if err := os.WriteFile(outPath, []byte(codexStream), 0o600); err != nil {
			t.Fatal(err)
		}

		eng := writeSyntheticJournal(t, stateDir, run, []wf.JournalRecord{
			{Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
			{Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name:           "mcpTelAskStep#1",
				Harness:        "codex",
				Pid:            101,
				Out:            outPath,
				LaunchID:       "L1",
				GatewayServers: []string{"gw"},
			})},
			{Kind: wf.JournalSubmitted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(10 * time.Second), Data: mustTelJSON(t, wf.SubmittedData{Token: "t1"})},
		})

		rPath := runReceiptsPath(stateDir, run)
		writeReceiptRecords(t, rPath, []mcpgw.ReceiptRecord{
			{
				Kind: mcpgw.ReceiptKindInventory,
				At:   base.Add(2 * time.Second),
				Inventory: &mcpgw.InventoryReceipt{
					RunID:         string(run),
					LaunchID:      "L1",
					Server:        "gw",
					CatalogDigest: "cat-1",
					ToolCount:     3,
					PagesServed:   1,
					Status:        mcpgw.InventoryIncomplete,
					UpdatedAt:     base.Add(2 * time.Second),
				},
			},
			{
				Kind: mcpgw.ReceiptKindInventory,
				At:   base.Add(3 * time.Second),
				Inventory: &mcpgw.InventoryReceipt{
					RunID:         string(run),
					LaunchID:      "L1",
					Server:        "gw",
					CatalogDigest: "cat-1",
					ToolCount:     3,
					PagesServed:   2,
					Status:        mcpgw.InventoryVerified,
					CompletedAt:   base.Add(3 * time.Second),
				},
			},
			{
				Kind: mcpgw.ReceiptKindCall,
				At:   base.Add(5 * time.Second),
				Call: &mcpgw.CallReceipt{
					CallID:      "C1",
					RunID:       string(run),
					LaunchID:    "L1",
					Server:      "gw",
					Tool:        "lookup",
					ArgsDigest:  argsD,
					Status:      mcpgw.CallStatusOK,
					StartedAt:   base.Add(4 * time.Second),
					CompletedAt: base.Add(5 * time.Second),
					DurationMS:  1000,
				},
			},
		})
		// Append torn uncommitted trailing bytes with no terminating newline.
		f, err := os.OpenFile(rPath, os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString(`{"kind":"call","call":{"callId":"C2_torn"`); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		beforeBytes, err := os.ReadFile(rPath)
		if err != nil {
			t.Fatal(err)
		}

		rep, err := eng.MCPTelemetry(run)
		if err != nil {
			t.Fatalf("MCPTelemetry: %v", err)
		}
		afterBytes, err := os.ReadFile(rPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(beforeBytes, afterBytes) {
			t.Fatal("MCPTelemetry mutated torn receipts.jsonl on disk")
		}
		if rep.TelemetryComplete {
			t.Fatalf("expected TelemetryComplete=false on truncated receipts.jsonl, got %+v", rep)
		}
		if !slices.ContainsFunc(rep.IncompleteReasons, func(s string) bool { return strings.Contains(s, "truncated") }) {
			t.Fatalf("expected truncated reason in IncompleteReasons, got %v", rep.IncompleteReasons)
		}
		if len(rep.Inventories) != 1 || rep.Inventories[0].Status != mcpgw.InventoryVerified || rep.Inventories[0].PagesServed != 2 {
			t.Fatalf("Inventories = %+v, want latest InventoryVerified (pages=2)", rep.Inventories)
		}
		if len(rep.Calls) != 1 || rep.Calls[0].Receipt.CallID != "C1" || rep.Calls[0].DeliveryState != wf.DeliveryReceived || rep.Calls[0].StreamCallID != "it_1" {
			t.Fatalf("Calls = %+v, want C1 correlated as DeliveryReceived", rep.Calls)
		}
	})
}

func TestMCPTelemetryClaudeDottedAndDoubleUnderscoreServersAndDualHeadlessStartedDedup(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 26, 16, 0, 0, 0, time.UTC)

	for _, includeInit := range []bool{true, false} {
		name := "with_system_init"
		if !includeInit {
			name = "without_system_init_via_gateway_servers_reverse_map"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stateDir := t.TempDir()
			const run wf.RunID = "r-claude-servers"
			outPath := filepath.Join(stateDir, "claude.stdout")

			argsPing := mustMCPArgsDigest(t, `{"x":1}`)
			argsV2 := mustMCPArgsDigest(t, `{}`)
			argsCombo := mustMCPArgsDigest(t, `{"id":"item-9"}`)

			var lines []string
			if includeInit {
				lines = append(lines, `{"type":"system","subtype":"init","session_id":"s-cl","mcp_servers":[{"name":"my.server","status":"connected"},{"name":"srv__v2","status":"connected"},{"name":"my__srv.v2","status":"connected"}],"tools":["Read","mcp__my_server__ping","mcp__srv__v2__check_status","mcp__my__srv_v2__fetch__item"]}`)
			}
			lines = append(lines,
				`{"type":"assistant","message":{"role":"assistant","content":[{"type":"tool_use","id":"tu_dot","name":"mcp__my_server__ping","input":{"x":1}},{"type":"tool_use","id":"tu_dunder","name":"mcp__srv__v2__check_status","input":{}},{"type":"tool_use","id":"tu_combo","name":"mcp__my__srv_v2__fetch__item","input":{"id":"item-9"}}],"stop_reason":"tool_use"}}`,
				`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_dot","content":"pong"},{"type":"tool_result","tool_use_id":"tu_dunder","is_error":true,"content":"denied"},{"type":"tool_result","tool_use_id":"tu_combo","content":"ok-9"}]}}`,
				`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed"}`,
			)
			if err := os.WriteFile(outPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}

			// Emit dual JournalHeadlessStarted records for L1: Pid=0 pre-launch, then Pid=2222 post-start.
			eng := writeSyntheticJournal(t, stateDir, run, []wf.JournalRecord{
				{Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
				{Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
					Name:     "mcpTelAskStep#1",
					Harness:  "claude",
					Pid:      0,
					Out:      outPath,
					LaunchID: "L1",
				})},
				{Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(1500 * time.Millisecond), Data: mustTelJSON(t, wf.HeadlessStartedData{
					Name:                 "mcpTelAskStep#1",
					Harness:              "claude",
					Pid:                  2222,
					Session:              "s-cl",
					Out:                  outPath,
					LaunchID:             "L1",
					GatewayCatalogDigest: "cat-cl",
					GatewayServers:       []string{"my.server", "srv__v2", "my__srv.v2"},
				})},
				{Kind: wf.JournalSubmitted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(20 * time.Second), Data: mustTelJSON(t, wf.SubmittedData{Token: "t1"})},
				{Kind: wf.JournalAccepted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(20 * time.Second), Data: mustTelJSON(t, wf.AcceptedData{})},
			})

			writeReceiptRecords(t, runReceiptsPath(stateDir, run), []mcpgw.ReceiptRecord{
				{
					Kind: mcpgw.ReceiptKindCall,
					At:   base.Add(3 * time.Second),
					Call: &mcpgw.CallReceipt{
						CallID:      "C-dot",
						LaunchID:    "L1",
						Server:      "my.server",
						Tool:        "ping",
						ArgsDigest:  argsPing,
						Status:      mcpgw.CallStatusOK,
						StartedAt:   base.Add(2 * time.Second),
						CompletedAt: base.Add(3 * time.Second),
					},
				},
				{
					Kind: mcpgw.ReceiptKindCall,
					At:   base.Add(5 * time.Second),
					Call: &mcpgw.CallReceipt{
						CallID:      "C-dunder",
						LaunchID:    "L1",
						Server:      "srv__v2",
						Tool:        "check_status",
						ArgsDigest:  argsV2,
						Status:      mcpgw.CallStatusToolError,
						IsError:     true,
						StartedAt:   base.Add(4 * time.Second),
						CompletedAt: base.Add(5 * time.Second),
					},
				},
				{
					Kind: mcpgw.ReceiptKindCall,
					At:   base.Add(7 * time.Second),
					Call: &mcpgw.CallReceipt{
						CallID:      "C-combo",
						LaunchID:    "L1",
						Server:      "my__srv.v2",
						Tool:        "fetch__item",
						ArgsDigest:  argsCombo,
						Status:      mcpgw.CallStatusOK,
						StartedAt:   base.Add(6 * time.Second),
						CompletedAt: base.Add(7 * time.Second),
					},
				},
			})

			rep, err := eng.MCPTelemetry(run)
			if err != nil {
				t.Fatalf("MCPTelemetry: %v", err)
			}
			if !rep.TelemetryComplete || len(rep.IncompleteReasons) != 0 {
				t.Fatalf("expected TelemetryComplete=true, got %+v", rep)
			}
			// Dual JournalHeadlessStarted for L1 must be deduplicated: 3 calls total, never 6.
			if len(rep.Calls) != 3 || rep.Summary.TotalCalls != 3 {
				t.Fatalf("Calls len = %d (summary=%+v), want 3 deduplicated calls", len(rep.Calls), rep.Summary)
			}
			wantStates := []struct {
				callID   string
				streamID string
				state    wf.ClientDeliveryState
			}{
				{"C-dot", "tu_dot", wf.DeliveryReceived},
				{"C-dunder", "tu_dunder", wf.DeliveryErrored},
				{"C-combo", "tu_combo", wf.DeliveryReceived},
			}
			for i, w := range wantStates {
				got := rep.Calls[i]
				if got.Receipt.CallID != w.callID || got.StreamCallID != w.streamID || got.DeliveryState != w.state || got.Harness != "claude" {
					t.Fatalf("call[%d] = %+v, want callID=%s streamID=%s state=%s harness=claude", i, got, w.callID, w.streamID, w.state)
				}
			}
		})
	}
}

func TestMCPTelemetrySeedCommitAtTimeoutVsErroredAndRecoveryLinkage(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 26, 17, 0, 0, 0, time.UTC)
	stateDir := t.TempDir()
	const run wf.RunID = "r-timeout-recovery"

	seedOut := filepath.Join(stateDir, "seed.stdout")
	workerOut := filepath.Join(stateDir, "worker.stdout")

	argsSeed := mustMCPArgsDigest(t, `{"probe":1}`)
	argsSeedLate := mustMCPArgsDigest(t, `{"probe":2}`)
	argsSrvTO := mustMCPArgsDigest(t, `{"mode":"server-timeout-200"}`)
	argsSrvCancel := mustMCPArgsDigest(t, `{"mode":"server-cancel-200"}`)
	argsRetry := mustMCPArgsDigest(t, `{"query":"flaky"}`)
	argsPostCommitRetry := mustMCPArgsDigest(t, `{"query":"slow-then-fast"}`)
	argsMissing := mustMCPArgsDigest(t, `{"query":"dropped-before-commit"}`)

	seedStream := strings.Join([]string{
		`{"type":"thread.started","thread_id":"seed-s1"}`,
		`{"type":"item.completed","item":{"id":"seed_it_1","type":"mcp_tool_call","server":"gw","tool":"mut","arguments":{"probe":1},"result":{"content":[{"type":"text","text":"tool execution disabled during seed initialization"}]},"error":null,"status":"failed"}}`,
		`{"type":"item.started","item":{"id":"seed_it_2","type":"mcp_tool_call","server":"gw","tool":"mut","arguments":{"probe":2},"status":"in_progress"}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(seedOut, []byte(seedStream), 0o600); err != nil {
		t.Fatal(err)
	}

	// Worker stream:
	// - it_srv_to: server-side CallStatusTimedOut returned HTTP 200 isError:true before commit -> client recorded status:"failed" ("error") -> DeliveryErrored!
	// - it_srv_cancel: server-side CallStatusCancelled returned HTTP 200 isError:true before commit -> client recorded status:"failed" ("error") -> DeliveryErrored!
	// - C-retry-1 (CallStatusTimedOut, no stream entry) followed by C-retry-2 (CallStatusOK, it_retry_ok status:"completed") -> C-retry-1 is DeliveryTimedOut with RecoveredByCallID="C-retry-2", C-retry-2 is DeliveryReceived!
	// - C-post-1 (started at +12s, completed AFTER commitAt at +35s, left it_post_1 in_progress) followed by C-post-2 (started at +14s, completed BEFORE commitAt at +15s, it_post_2 completed) -> C-post-1 is DeliveryTimedOut with RecoveredByCallID="C-post-2"!
	// - C-missing (CallStatusOK before commitAt, it_missing left in_progress) -> DeliveryMissingBeforeCommit!
	workerStream := strings.Join([]string{
		`{"type":"thread.started","thread_id":"worker-s1"}`,
		`{"type":"item.completed","item":{"id":"it_srv_to","type":"mcp_tool_call","server":"gw","tool":"work","arguments":{"mode":"server-timeout-200"},"result":{"content":[{"type":"text","text":"tool temporarily unavailable"}]},"error":null,"status":"failed"}}`,
		`{"type":"item.completed","item":{"id":"it_srv_cancel","type":"mcp_tool_call","server":"gw","tool":"work","arguments":{"mode":"server-cancel-200"},"result":{"content":[{"type":"text","text":"tool temporarily unavailable"}]},"error":null,"status":"failed"}}`,
		`{"type":"item.completed","item":{"id":"it_retry_ok","type":"mcp_tool_call","server":"gw","tool":"search","arguments":{"query":"flaky"},"result":{"content":[{"type":"text","text":"recovered"}]},"error":null,"status":"completed"}}`,
		`{"type":"item.started","item":{"id":"it_post_1","type":"mcp_tool_call","server":"gw","tool":"search","arguments":{"query":"slow-then-fast"},"status":"in_progress"}}`,
		`{"type":"item.completed","item":{"id":"it_post_2","type":"mcp_tool_call","server":"gw","tool":"search","arguments":{"query":"slow-then-fast"},"result":{"content":[{"type":"text","text":"fast-ok"}]},"error":null,"status":"completed"}}`,
		`{"type":"item.started","item":{"id":"it_missing","type":"mcp_tool_call","server":"gw","tool":"search","arguments":{"query":"dropped-before-commit"},"status":"in_progress"}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(workerOut, []byte(workerStream), 0o600); err != nil {
		t.Fatal(err)
	}

	seedCommitAt := base.Add(5 * time.Second)
	workerCommitAt := base.Add(30 * time.Second)

	eng := writeSyntheticJournal(t, stateDir, run, []wf.JournalRecord{
		{Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
		{Kind: wf.JournalHeadlessSeeded, At: base.Add(time.Second), Data: mustTelJSON(t, wf.HeadlessSeedData{
			Harness:        "codex",
			Reserved:       true,
			Out:            seedOut,
			LaunchID:       "L-seed",
			GatewayServers: []string{"gw"},
		})},
		{Kind: wf.JournalHeadlessSeeded, At: seedCommitAt, Data: mustTelJSON(t, wf.HeadlessSeedData{
			Harness:        "codex",
			Session:        "seed-s1",
			Reserved:       false,
			OK:             true,
			Out:            seedOut,
			LaunchID:       "L-seed",
			GatewayServers: []string{"gw"},
		})},
		{Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(6 * time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
			Name:           "mcpTelAskStep#1",
			Harness:        "codex",
			Pid:            3333,
			Session:        "worker-s1",
			Out:            workerOut,
			LaunchID:       "L-work",
			GatewayServers: []string{"gw"},
		})},
		{Kind: wf.JournalSubmitted, State: "mcpTelAskStep", Attempt: 1, At: workerCommitAt, Data: mustTelJSON(t, wf.SubmittedData{Token: "t1"})},
	})

	writeReceiptRecords(t, runReceiptsPath(stateDir, run), []mcpgw.ReceiptRecord{
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(3 * time.Second),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-seed-pre",
				LaunchID:    "L-seed",
				Server:      "gw",
				Tool:        "mut",
				ArgsDigest:  argsSeed,
				Status:      mcpgw.CallStatusDenied,
				IsError:     true,
				StartedAt:   base.Add(2 * time.Second),
				CompletedAt: base.Add(3 * time.Second),
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(6 * time.Second),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-seed-post",
				LaunchID:    "L-seed",
				Server:      "gw",
				Tool:        "mut",
				ArgsDigest:  argsSeedLate,
				Status:      mcpgw.CallStatusOK,
				StartedAt:   base.Add(4 * time.Second),
				CompletedAt: base.Add(6 * time.Second), // > seedCommitAt (+5s)
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(8 * time.Second),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-srv-to",
				LaunchID:    "L-work",
				Server:      "gw",
				Tool:        "work",
				ArgsDigest:  argsSrvTO,
				Status:      mcpgw.CallStatusTimedOut,
				IsError:     true,
				StartedAt:   base.Add(7 * time.Second),
				CompletedAt: base.Add(8 * time.Second), // <= workerCommitAt (+30s)
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(9 * time.Second),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-srv-cancel",
				LaunchID:    "L-work",
				Server:      "gw",
				Tool:        "work",
				ArgsDigest:  argsSrvCancel,
				Status:      mcpgw.CallStatusCancelled,
				IsError:     true,
				StartedAt:   base.Add(8500 * time.Millisecond),
				CompletedAt: base.Add(9 * time.Second), // <= workerCommitAt (+30s)
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(10 * time.Second),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-retry-1",
				LaunchID:    "L-work",
				Server:      "gw",
				Tool:        "search",
				ArgsDigest:  argsRetry,
				Status:      mcpgw.CallStatusTimedOut,
				IsError:     true,
				StartedAt:   base.Add(9500 * time.Millisecond),
				CompletedAt: base.Add(10 * time.Second),
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(11 * time.Second),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-retry-2",
				LaunchID:    "L-work",
				Server:      "gw",
				Tool:        "search",
				ArgsDigest:  argsRetry,
				Status:      mcpgw.CallStatusOK,
				StartedAt:   base.Add(10500 * time.Millisecond),
				CompletedAt: base.Add(11 * time.Second),
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(35 * time.Second),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-post-1",
				LaunchID:    "L-work",
				Server:      "gw",
				Tool:        "search",
				ArgsDigest:  argsPostCommitRetry,
				Status:      mcpgw.CallStatusOK,
				StartedAt:   base.Add(12 * time.Second),
				CompletedAt: base.Add(35 * time.Second), // > workerCommitAt (+30s)
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(15 * time.Second),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-post-2",
				LaunchID:    "L-work",
				Server:      "gw",
				Tool:        "search",
				ArgsDigest:  argsPostCommitRetry,
				Status:      mcpgw.CallStatusOK,
				StartedAt:   base.Add(14 * time.Second),
				CompletedAt: base.Add(15 * time.Second), // <= workerCommitAt (+30s)
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(20 * time.Second),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-missing",
				LaunchID:    "L-work",
				Server:      "gw",
				Tool:        "search",
				ArgsDigest:  argsMissing,
				Status:      mcpgw.CallStatusOK,
				StartedAt:   base.Add(19 * time.Second),
				CompletedAt: base.Add(20 * time.Second),
			},
		},
	})

	rep, err := eng.MCPTelemetry(run)
	if err != nil {
		t.Fatalf("MCPTelemetry: %v", err)
	}
	if !rep.TelemetryComplete || len(rep.IncompleteReasons) != 0 {
		t.Fatalf("expected TelemetryComplete=true, got %+v", rep)
	}

	byID := map[string]wf.CorrelatedMCPCall{}
	for _, c := range rep.Calls {
		byID[c.Receipt.CallID] = c
	}

	if got := byID["C-seed-pre"]; got.DeliveryState != wf.DeliveryErrored || got.StreamCallID != "seed_it_1" {
		t.Fatalf("C-seed-pre = %+v, want DeliveryErrored", got)
	}
	if got := byID["C-seed-post"]; got.DeliveryState != wf.DeliveryTimedOut || got.StreamCallID != "seed_it_2" {
		t.Fatalf("C-seed-post = %+v, want DeliveryTimedOut (after seed commitAt)", got)
	}
	if got := byID["C-srv-to"]; got.DeliveryState != wf.DeliveryErrored || got.StreamCallID != "it_srv_to" || got.RecoveredByCallID != "" {
		t.Fatalf("C-srv-to (pre-commit HTTP 200 timeout reply) = %+v, want DeliveryErrored", got)
	}
	if got := byID["C-srv-cancel"]; got.DeliveryState != wf.DeliveryErrored || got.StreamCallID != "it_srv_cancel" {
		t.Fatalf("C-srv-cancel (pre-commit HTTP 200 cancel reply) = %+v, want DeliveryErrored", got)
	}
	if got := byID["C-retry-1"]; got.DeliveryState != wf.DeliveryTimedOut || got.RecoveredByCallID != "C-retry-2" {
		t.Fatalf("C-retry-1 = %+v, want DeliveryTimedOut with RecoveredByCallID=C-retry-2", got)
	}
	if got := byID["C-retry-2"]; got.DeliveryState != wf.DeliveryReceived || got.StreamCallID != "it_retry_ok" {
		t.Fatalf("C-retry-2 = %+v, want DeliveryReceived", got)
	}
	if got := byID["C-post-1"]; got.DeliveryState != wf.DeliveryTimedOut || got.RecoveredByCallID != "C-post-2" || got.StreamCallID != "it_post_1" {
		t.Fatalf("C-post-1 = %+v, want DeliveryTimedOut with RecoveredByCallID=C-post-2", got)
	}
	if got := byID["C-post-2"]; got.DeliveryState != wf.DeliveryReceived || got.StreamCallID != "it_post_2" {
		t.Fatalf("C-post-2 = %+v, want DeliveryReceived", got)
	}
	if got := byID["C-missing"]; got.DeliveryState != wf.DeliveryMissingBeforeCommit || got.StreamCallID != "it_missing" {
		t.Fatalf("C-missing = %+v, want DeliveryMissingBeforeCommit", got)
	}
	if rep.Summary.TotalCalls != 9 || rep.Summary.RecoveredCount != 2 {
		t.Fatalf("Summary = %+v, want TotalCalls=9 RecoveredCount=2", rep.Summary)
	}

	rendered := wf.RenderMCPTelemetry(rep)
	for _, wantSub := range []string{"Run: r-timeout-recovery", "Telemetry complete: true", "Recovered calls: 2", "C-retry-1", "C-retry-2", "timed_out", "received"} {
		if !strings.Contains(rendered, wantSub) {
			t.Fatalf("RenderMCPTelemetry missing %q:\n%s", wantSub, rendered)
		}
	}
}

func TestMCPTelemetryUnobservableStreamsAndAmbiguousDuplicates(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
	argsD := mustMCPArgsDigest(t, `{"k":"dup"}`)

	t.Run("missing_truncated_and_empty_streams_mark_unobservable", func(t *testing.T) {
		t.Parallel()
		stateDir := t.TempDir()
		const run wf.RunID = "r-bad-streams"

		missingOut := filepath.Join(stateDir, "missing.stdout")
		emptyOut := filepath.Join(stateDir, "empty.stdout")
		truncOut := filepath.Join(stateDir, "trunc.stdout")
		if err := os.WriteFile(emptyOut, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(truncOut, []byte("{\"type\":\"thread.started\",\"thread_id\":\"t1\"}\n{\"type\":\"item.completed\",\"item\":"), 0o600); err != nil {
			t.Fatal(err)
		}

		eng := writeSyntheticJournal(t, stateDir, run, []wf.JournalRecord{
			{Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
			{Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name: "mcpTelAskStep#1", Harness: "codex", Pid: 11, Out: missingOut, LaunchID: "L-missing",
			})},
			{Kind: wf.JournalAttemptLost, State: "mcpTelAskStep", Attempt: 1, At: base.Add(3 * time.Second), Data: mustTelJSON(t, wf.AttemptLostData{Name: "mcpTelAskStep#1"})},
			{Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 2, At: base.Add(4 * time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name: "mcpTelAskStep#2", Harness: "codex", Pid: 12, Out: emptyOut, LaunchID: "L-empty",
			})},
			{Kind: wf.JournalAttemptLost, State: "mcpTelAskStep", Attempt: 2, At: base.Add(6 * time.Second), Data: mustTelJSON(t, wf.AttemptLostData{Name: "mcpTelAskStep#2"})},
			{Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 3, At: base.Add(7 * time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name: "mcpTelAskStep#3", Harness: "codex", Pid: 13, Out: truncOut, LaunchID: "L-trunc",
			})},
		})

		writeReceiptRecords(t, runReceiptsPath(stateDir, run), []mcpgw.ReceiptRecord{
			{Kind: mcpgw.ReceiptKindCall, At: base.Add(2 * time.Second), Call: &mcpgw.CallReceipt{
				CallID: "C-m", LaunchID: "L-missing", Server: "gw", Tool: "t", ArgsDigest: argsD, Status: mcpgw.CallStatusOK, StartedAt: base.Add(time.Second), CompletedAt: base.Add(2 * time.Second),
			}},
			{Kind: mcpgw.ReceiptKindCall, At: base.Add(5 * time.Second), Call: &mcpgw.CallReceipt{
				CallID: "C-e", LaunchID: "L-empty", Server: "gw", Tool: "t", ArgsDigest: argsD, Status: mcpgw.CallStatusOK, StartedAt: base.Add(4 * time.Second), CompletedAt: base.Add(5 * time.Second),
			}},
			{Kind: mcpgw.ReceiptKindCall, At: base.Add(8 * time.Second), Call: &mcpgw.CallReceipt{
				CallID: "C-t", LaunchID: "L-trunc", Server: "gw", Tool: "t", ArgsDigest: argsD, Status: mcpgw.CallStatusOK, StartedAt: base.Add(7 * time.Second), CompletedAt: base.Add(8 * time.Second),
			}},
		})

		rep, err := eng.MCPTelemetry(run)
		if err != nil {
			t.Fatalf("MCPTelemetry: %v", err)
		}
		if rep.TelemetryComplete || len(rep.IncompleteReasons) < 3 {
			t.Fatalf("expected TelemetryComplete=false with 3 reasons, got %+v", rep)
		}
		for _, c := range rep.Calls {
			if c.DeliveryState != wf.DeliveryUnobservable || c.UnobservableReason == "" {
				t.Fatalf("expected DeliveryUnobservable with reason, got %+v", c)
			}
		}
	})

	t.Run("ambiguous_duplicate_call_counts_mark_unobservable_and_incomplete", func(t *testing.T) {
		t.Parallel()
		stateDir := t.TempDir()
		const run wf.RunID = "r-ambiguous-dups"
		outPath := filepath.Join(stateDir, "codex.stdout")

		// Only 1 stream entry for (gw, t, argsD), while receipts.jsonl has 2 CallStatusOK receipts before commit.
		stream := strings.Join([]string{
			`{"type":"thread.started","thread_id":"t1"}`,
			`{"type":"item.completed","item":{"id":"it_only_1","type":"mcp_tool_call","server":"gw","tool":"t","arguments":{"k":"dup"},"result":{"content":[{"type":"text","text":"ok"}]},"error":null,"status":"completed"}}`,
		}, "\n") + "\n"
		if err := os.WriteFile(outPath, []byte(stream), 0o600); err != nil {
			t.Fatal(err)
		}

		eng := writeSyntheticJournal(t, stateDir, run, []wf.JournalRecord{
			{Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
			{Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name: "mcpTelAskStep#1", Harness: "codex", Pid: 21, Out: outPath, LaunchID: "L1", GatewayServers: []string{"gw"},
			})},
			{Kind: wf.JournalSubmitted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(10 * time.Second), Data: mustTelJSON(t, wf.SubmittedData{Token: "t1"})},
		})

		writeReceiptRecords(t, runReceiptsPath(stateDir, run), []mcpgw.ReceiptRecord{
			{Kind: mcpgw.ReceiptKindCall, At: base.Add(3 * time.Second), Call: &mcpgw.CallReceipt{
				CallID: "C1", LaunchID: "L1", Server: "gw", Tool: "t", ArgsDigest: argsD, Status: mcpgw.CallStatusOK, StartedAt: base.Add(2 * time.Second), CompletedAt: base.Add(3 * time.Second),
			}},
			{Kind: mcpgw.ReceiptKindCall, At: base.Add(5 * time.Second), Call: &mcpgw.CallReceipt{
				CallID: "C2", LaunchID: "L1", Server: "gw", Tool: "t", ArgsDigest: argsD, Status: mcpgw.CallStatusOK, StartedAt: base.Add(4 * time.Second), CompletedAt: base.Add(5 * time.Second),
			}},
		})

		rep, err := eng.MCPTelemetry(run)
		if err != nil {
			t.Fatalf("MCPTelemetry: %v", err)
		}
		if !rep.TelemetryComplete || len(rep.IncompleteReasons) != 0 {
			t.Fatalf("expected TelemetryComplete=true with empty IncompleteReasons on intact stream & receipts with ambiguous duplicate call counts (O15), got %+v", rep)
		}
		if len(rep.Calls) != 2 {
			t.Fatalf("Calls len = %d, want 2", len(rep.Calls))
		}
		for _, c := range rep.Calls {
			if c.DeliveryState != wf.DeliveryUnobservable || c.UnobservableReason != "ambiguous duplicate call correlation" {
				t.Fatalf("expected ambiguous duplicate DeliveryUnobservable, got %+v", c)
			}
		}
	})

	t.Run("in_progress_timeout_followed_by_zero_arg_retry_correlates_and_recovers", func(t *testing.T) {
		t.Parallel()
		stateDir := t.TempDir()
		const run wf.RunID = "r-inprog-zeroarg"
		outPath := filepath.Join(stateDir, "claude.stdout")

		stream := strings.Join([]string{
			`{"type":"system","subtype":"init","session_id":"s1","mcp_servers":[{"name":"gw","status":"connected"}],"tools":["mcp__gw__ping"]}`,
			`{"type":"assistant","message":{"role":"assistant","content":[{"type":"tool_use","id":"tu_to","name":"mcp__gw__ping","input":{}}],"stop_reason":"tool_use"}}`,
			`{"type":"assistant","message":{"role":"assistant","content":[{"type":"tool_use","id":"tu_ok","name":"mcp__gw__ping","input":{}}],"stop_reason":"tool_use"}}`,
			`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_ok","content":"pong"}]}}`,
			`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed"}`,
		}, "\n") + "\n"
		if err := os.WriteFile(outPath, []byte(stream), 0o600); err != nil {
			t.Fatal(err)
		}

		eng := writeSyntheticJournal(t, stateDir, run, []wf.JournalRecord{
			{Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
			{Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name: "mcpTelAskStep#1", Harness: "claude", Pid: 31, Out: outPath, LaunchID: "L1", GatewayServers: []string{"gw"},
			})},
			{Kind: wf.JournalSubmitted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(10 * time.Second), Data: mustTelJSON(t, wf.SubmittedData{Token: "t1"})},
		})

		// Omit ArgsDigest on receipts to verify empty-to-{} normalization against stream {}.
		writeReceiptRecords(t, runReceiptsPath(stateDir, run), []mcpgw.ReceiptRecord{
			{Kind: mcpgw.ReceiptKindCall, At: base.Add(3 * time.Second), Call: &mcpgw.CallReceipt{
				CallID: "C-to", LaunchID: "L1", Server: "gw", Tool: "ping", Status: mcpgw.CallStatusTimedOut, IsError: true, StartedAt: base.Add(2 * time.Second), CompletedAt: base.Add(3 * time.Second),
			}},
			{Kind: mcpgw.ReceiptKindCall, At: base.Add(5 * time.Second), Call: &mcpgw.CallReceipt{
				CallID: "C-ok", LaunchID: "L1", Server: "gw", Tool: "ping", Status: mcpgw.CallStatusOK, StartedAt: base.Add(4 * time.Second), CompletedAt: base.Add(5 * time.Second),
			}},
		})

		rep, err := eng.MCPTelemetry(run)
		if err != nil {
			t.Fatalf("MCPTelemetry: %v", err)
		}
		if !rep.TelemetryComplete || len(rep.Calls) != 2 {
			t.Fatalf("unexpected report: %+v", rep)
		}
		if rep.Calls[0].DeliveryState != wf.DeliveryTimedOut || rep.Calls[0].StreamCallID != "tu_to" || rep.Calls[0].StreamStatus != "in_progress" || rep.Calls[0].RecoveredByCallID != "C-ok" {
			t.Fatalf("Calls[0] = %+v, want DeliveryTimedOut (tu_to in_progress) recovered by C-ok", rep.Calls[0])
		}
		if rep.Calls[1].DeliveryState != wf.DeliveryReceived || rep.Calls[1].StreamCallID != "tu_ok" {
			t.Fatalf("Calls[1] = %+v, want DeliveryReceived (tu_ok)", rep.Calls[1])
		}
	})
}

func TestMCPTelemetryRedactedDigestsAndGatewayLost(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)

	stateDir := t.TempDir()
	privateReceiptsDir := t.TempDir()
	const run wf.RunID = "r-redacted-and-lost"

	outLost := filepath.Join(stateDir, "lost.stdout")
	outClean := filepath.Join(stateDir, "clean.stdout")
	stream := strings.Join([]string{
		`{"type":"thread.started","thread_id":"t-red"}`,
		`{"type":"item.completed","item":{"id":"it_1","type":"mcp_tool_call","server":"gw","tool":"search","arguments":{"query":"non-empty-arg"},"result":{"content":[{"type":"text","text":"found"}]},"error":null,"status":"completed"}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(outLost, []byte(stream), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outClean, []byte(stream), 0o600); err != nil {
		t.Fatal(err)
	}

	inst1, _ := mcpgw.MintToken()
	inst2, _ := mcpgw.MintToken()

	j := wf.FileJournal(stateDir)
	recs := []wf.JournalRecord{
		{Seq: 1, Run: run, Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
		{Seq: 2, Run: run, Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
			Name: "mcpTelAskStep#1", Harness: "codex", Pid: 41, Out: outLost, LaunchID: "L-lost", GatewayServers: []string{"gw"}, GatewayInstanceID: inst1,
		})},
		{Seq: 3, Run: run, Kind: wf.JournalSubmitted, State: "mcpTelAskStep", Attempt: 1, At: base.Add(10 * time.Second), Data: mustTelJSON(t, wf.SubmittedData{Token: "t1"})},
		{Seq: 4, Run: run, Kind: wf.JournalHeadlessStarted, State: "mcpTelAskStep", Attempt: 2, At: base.Add(11 * time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
			Name: "mcpTelAskStep#2", Harness: "codex", Pid: 42, Out: outClean, LaunchID: "L-clean", GatewayServers: []string{"gw"}, GatewayInstanceID: inst2,
		})},
		{Seq: 5, Run: run, Kind: wf.JournalSubmitted, State: "mcpTelAskStep", Attempt: 2, At: base.Add(20 * time.Second), Data: mustTelJSON(t, wf.SubmittedData{Token: "t2"})},
	}
	unlock, err := j.Lock(run)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if err := j.Append(r); err != nil {
			unlock()
			t.Fatal(err)
		}
	}
	unlock()

	privLogPath := filepath.Join(privateReceiptsDir, string(run), "receipts.jsonl")
	rlog, err := mcpgw.OpenReceiptLogAnchored(privateReceiptsDir, privLogPath)
	if err != nil {
		t.Fatal(err)
	}
	// Redacted CallReceipts have ArgsDigest == "" and ReplyDigest == "" while stream had {"query":"non-empty-arg"}.
	if err := rlog.AppendCall(mcpgw.CallReceipt{
		CallID:      "C-lost",
		RunID:       string(run),
		LaunchID:    "L-lost",
		Server:      "gw",
		Tool:        "search",
		ArgsDigest:  "",
		ReplyDigest: "",
		Status:      mcpgw.CallStatusOK,
		StartedAt:   base.Add(2 * time.Second),
		CompletedAt: base.Add(3 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	// Pre-commit non-GC revocation marks L-lost as GatewayLost.
	if err := rlog.AppendLaunchEvent(mcpgw.LaunchEventReceipt{
		RunID:      string(run),
		LaunchID:   "L-lost",
		InstanceID: inst1,
		Event:      "revoked",
		Reason:     "control server closed",
		At:         base.Add(5 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := rlog.AppendCall(mcpgw.CallReceipt{
		CallID:      "C-clean",
		RunID:       string(run),
		LaunchID:    "L-clean",
		Server:      "gw",
		Tool:        "search",
		ArgsDigest:  "",
		ReplyDigest: "",
		Status:      mcpgw.CallStatusOK,
		StartedAt:   base.Add(12 * time.Second),
		CompletedAt: base.Add(13 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	// Normal post-settlement GC revocation ("unreferenced launch cleanup") must NOT mark L-clean as GatewayLost.
	if err := rlog.AppendLaunchEvent(mcpgw.LaunchEventReceipt{
		RunID:      string(run),
		LaunchID:   "L-clean",
		InstanceID: inst2,
		Event:      "revoked",
		Reason:     "unreferenced launch cleanup",
		At:         base.Add(25 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := rlog.Close(); err != nil {
		t.Fatal(err)
	}

	eng := wf.NewEngine(j, wf.NewAdapters(), wf.EngineOptions{
		StateRoot:             stateDir,
		MCPGatewayReceiptsDir: privateReceiptsDir,
	}).(*wf.Engine)

	rep, err := eng.MCPTelemetry(run)
	if err != nil {
		t.Fatalf("MCPTelemetry: %v", err)
	}
	if !rep.TelemetryComplete || !rep.GatewayLost || len(rep.Calls) != 2 {
		t.Fatalf("unexpected report: %+v", rep)
	}
	if rep.Calls[0].DeliveryState != wf.DeliveryReceived || !rep.Calls[0].GatewayLost {
		t.Fatalf("Calls[0] = %+v, want DeliveryReceived with GatewayLost=true", rep.Calls[0])
	}
	if rep.Calls[1].DeliveryState != wf.DeliveryReceived || rep.Calls[1].GatewayLost {
		t.Fatalf("Calls[1] = %+v, want DeliveryReceived with GatewayLost=false", rep.Calls[1])
	}
	rendered := wf.RenderMCPTelemetry(rep)
	if !strings.Contains(rendered, "Gateway lost: true") {
		t.Fatalf("RenderMCPTelemetry missing 'Gateway lost: true':\n%s", rendered)
	}
}

func TestMCPTelemetryRejectsSymlinkedStdoutAndSymlinkedRunDir(t *testing.T) {
	base := time.Date(2026, 6, 15, 13, 0, 0, 0, time.UTC)
	stateDir := t.TempDir()
	journalDir := t.TempDir()
	outsideDir := t.TempDir()
	privateReceiptsDir := t.TempDir()
	const run wf.RunID = "r-sym-telem"

	// Plant a valid Claude stream OUTSIDE stateDir and symlink the launch's stdout inside stateDir to it.
	outsideStream := filepath.Join(outsideDir, "outside.stdout")
	stream := strings.Join([]string{
		`{"type":"system","subtype":"init","session_id":"s1","mcp_servers":[{"name":"gw","status":"connected"}]}`,
		`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_1","name":"mcp__gw__search","input":{"q":"x"}}]}}`,
		`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"ok","is_error":false}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(outsideStream, []byte(stream), 0o600); err != nil {
		t.Fatal(err)
	}
	logDir := filepath.Join(stateDir, "child-logs", string(run))
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatal(err)
	}
	symStdout := filepath.Join(logDir, "wf-c1.stdout")
	if err := os.Symlink(outsideStream, symStdout); err != nil {
		t.Fatal(err)
	}

	j := wf.FileJournal(journalDir)
	recs := []wf.JournalRecord{
		{Seq: 1, Run: run, Kind: wf.JournalRunStarted, At: base, Data: mustTelJSON(t, wf.RunStartedData{Def: "mcp-telemetry-test", Version: 1})},
		{Seq: 2, Run: run, Kind: wf.JournalHeadlessStarted, Instance: "root", State: "mcpTelAskStep", Attempt: 1, At: base.Add(time.Second), Data: mustTelJSON(t, wf.HeadlessStartedData{
			Name:           "mcpTelAskStep#1",
			LaunchID:       "L-sym-out",
			Pid:            501,
			Harness:        "claude",
			Out:            symStdout,
			GatewayServers: []string{"gw"},
		})},
		{Seq: 3, Run: run, Kind: wf.JournalSubmitted, Instance: "root", State: "mcpTelAskStep", Attempt: 1, At: base.Add(5 * time.Second), Data: mustTelJSON(t, wf.SubmittedData{Token: "t1"})},
	}
	unlock, err := j.Lock(run)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if err := j.Append(r); err != nil {
			unlock()
			t.Fatal(err)
		}
	}
	unlock()

	rlogPath := filepath.Join(privateReceiptsDir, string(run), "receipts.jsonl")
	rlog, err := mcpgw.OpenReceiptLogAnchored(privateReceiptsDir, rlogPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := rlog.AppendCall(mcpgw.CallReceipt{
		CallID:      "C-sym-1",
		RunID:       string(run),
		LaunchID:    "L-sym-out",
		Server:      "gw",
		Tool:        "search",
		Status:      mcpgw.CallStatusOK,
		StartedAt:   base.Add(2 * time.Second),
		CompletedAt: base.Add(3 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := rlog.Close(); err != nil {
		t.Fatal(err)
	}

	runDirFn := func(id wf.RunID) string { return filepath.Join(stateDir, "runs", string(id)) }
	eng := wf.NewEngine(j, wf.NewAdapters(), wf.EngineOptions{
		StateRoot:             stateDir,
		RunDir:                runDirFn,
		MCPGatewayReceiptsDir: privateReceiptsDir,
	}).(*wf.Engine)

	rep, err := eng.MCPTelemetry(run)
	if err != nil {
		t.Fatalf("MCPTelemetry(symlinked stdout): %v", err)
	}
	if rep.TelemetryComplete || len(rep.Calls) != 1 || rep.Calls[0].DeliveryState != wf.DeliveryUnobservable || !strings.Contains(rep.Calls[0].UnobservableReason, "unreadable") {
		t.Fatalf("expected symlinked stdout to be rejected as unobservable, got %+v", rep)
	}

	// Replace <stateDir>/runs/<run> with a symlink to outsideDir and check legacy receipts + inventory proof rejection.
	if err := os.MkdirAll(filepath.Join(stateDir, "runs"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(outsideDir, "mcpgw"), 0o700); err != nil {
		t.Fatal(err)
	}
	outsideReceipts := filepath.Join(outsideDir, "mcpgw", "receipts.jsonl")
	outsideLog, err := mcpgw.OpenReceiptLog(outsideReceipts)
	if err != nil {
		t.Fatal(err)
	}
	_ = outsideLog.Close()
	if err := os.Symlink(outsideDir, filepath.Join(stateDir, "runs", string(run))); err != nil {
		t.Fatal(err)
	}

	engLegacy := wf.NewEngine(j, wf.NewAdapters(), wf.EngineOptions{
		StateRoot: stateDir,
		RunDir:    runDirFn,
	}).(*wf.Engine)
	repLegacy, err := engLegacy.MCPTelemetry(run)
	if err != nil {
		t.Fatalf("MCPTelemetry(symlinked runDir): %v", err)
	}
	if repLegacy.TelemetryComplete || !slices.ContainsFunc(repLegacy.IncompleteReasons, func(s string) bool { return strings.Contains(s, "unsafe path") }) {
		t.Fatalf("expected symlinked <stateRoot>/runs/<run> to be rejected with unsafe path, got %+v", repLegacy)
	}
}
