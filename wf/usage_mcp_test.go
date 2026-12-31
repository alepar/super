package wf_test

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	hn "github.com/alepar/super/harness"
	"github.com/alepar/super/mcpgw"
	"github.com/alepar/super/wf"
)

func TestComputeMCPWaitMSIntervalUnion(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	if got := wf.ComputeMCPWaitMS(nil); got != 0 {
		t.Fatalf("ComputeMCPWaitMS(nil) = %d, want 0", got)
	}

	// Spec §10.2 worked example: two 500ms calls overlapping by 300ms ([0ms, 500ms] and [200ms, 700ms]) -> 700ms.
	specOverlap := []mcpgw.CallReceipt{
		{CallID: "C1", StartedAt: base, CompletedAt: base.Add(500 * time.Millisecond)},
		{CallID: "C2", StartedAt: base.Add(200 * time.Millisecond), CompletedAt: base.Add(700 * time.Millisecond)},
	}
	if got := wf.ComputeMCPWaitMS(specOverlap); got != 700 {
		t.Fatalf("500ms + 500ms with 300ms overlap ComputeMCPWaitMS = %d, want 700", got)
	}

	// Unsorted intervals with nested, touching, disjoint, zero-length, negative, and zero-timestamp calls.
	complexReceipts := []mcpgw.CallReceipt{
		// Disjoint later interval [2000ms, 2350ms] -> 350ms
		{CallID: "C5", StartedAt: base.Add(2000 * time.Millisecond), CompletedAt: base.Add(2350 * time.Millisecond)},
		// Contained nested interval [100ms, 300ms] inside [0ms, 500ms]
		{CallID: "C2", StartedAt: base.Add(100 * time.Millisecond), CompletedAt: base.Add(300 * time.Millisecond)},
		// Base interval [0ms, 500ms]
		{CallID: "C1", StartedAt: base, CompletedAt: base.Add(500 * time.Millisecond)},
		// Touching interval [500ms, 750ms] -> merges with [0ms, 500ms] into [0ms, 750ms] -> 750ms
		{CallID: "C3", StartedAt: base.Add(500 * time.Millisecond), CompletedAt: base.Add(750 * time.Millisecond)},
		// Zero duration (CompletedAt == StartedAt) -> skipped
		{CallID: "C6", StartedAt: base.Add(3000 * time.Millisecond), CompletedAt: base.Add(3000 * time.Millisecond)},
		// Negative duration (CompletedAt < StartedAt) -> skipped
		{CallID: "C7", StartedAt: base.Add(4000 * time.Millisecond), CompletedAt: base.Add(3900 * time.Millisecond)},
		// Zero StartedAt -> skipped
		{CallID: "C8", CompletedAt: base.Add(5000 * time.Millisecond)},
		// Zero CompletedAt -> skipped
		{CallID: "C9", StartedAt: base.Add(5000 * time.Millisecond)},
	}
	if got := wf.ComputeMCPWaitMS(complexReceipts); got != 1100 {
		t.Fatalf("complexReceipts ComputeMCPWaitMS = %d, want 1100 (750 + 350)", got)
	}
}

func TestUsageLinkageParentLinkTagsAndMultiLaunchResumedAggregation(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 26, 19, 0, 0, 0, time.UTC)
	stateDir := t.TempDir()
	const run wf.RunID = "r-multi-launch-usage"

	d := newMCPTelTestDef()

	seedOut := filepath.Join(stateDir, "seed.stdout")
	l1Out := filepath.Join(stateDir, "launch1.stdout")
	l2Out := filepath.Join(stateDir, "launch2.stdout")

	// Codex per-launch stdout streams for L1 (100 input, 40 output) and L2 (60 input, 30 output).
	for _, tc := range []struct {
		path    string
		session string
		inTok   int
		outTok  int
	}{
		{seedOut, "seed-sess-1", 50, 10},
		{l1Out, "worker-sess-1", 100, 40},
		{l2Out, "worker-sess-1", 160, 70},
	} {
		stream := strings.Join([]string{
			`{"type":"thread.started","thread_id":"` + tc.session + `"}`,
			`{"type":"turn.completed","usage":{"input_tokens":` + strconv.Itoa(tc.inTok) + `,"cached_input_tokens":0,"output_tokens":` + strconv.Itoa(tc.outTok) + `}}`,
		}, "\n") + "\n"
		if err := os.WriteFile(tc.path, []byte(stream), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	parentLink := &mcpgw.RunLink{
		RunID:    "parent-run-42",
		DefName:  "outer-def",
		Unit:     "Outer#1",
		Instance: "Map[a]",
		State:    "Outer",
		Attempt:  1,
		LaunchID: "L-parent",
		CallID:   "C-parent-7",
		Server:   "subwf",
		Tool:     "delegate",
	}
	tags := map[string]string{
		"env":   "test",
		"suite": "usage-mcp",
	}

	const testCatDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	l1ID, l1Seed, err := mcpgw.MintCommittedLaunch(testCatDigest, []string{"gw"})
	if err != nil {
		t.Fatal(err)
	}
	l1Proof, err := mcpgw.DeriveServerInventoryProof(l1Seed, "gw")
	if err != nil {
		t.Fatal(err)
	}
	l2ID, l2Seed, err := mcpgw.MintCommittedLaunch(testCatDigest, []string{"gw"})
	if err != nil {
		t.Fatal(err)
	}
	l2Proof, err := mcpgw.DeriveServerInventoryProof(l2Seed, "gw")
	if err != nil {
		t.Fatal(err)
	}

	// Write receipts for seed ("L-seed"), initial launch (l1ID), and in-place resumed launch (l2ID) of mcpTelAskStep#1.
	// - L-seed: 1 denied call [100ms, 150ms] -> 50ms wait, 1 call, 0 timeouts
	// - L1: 2 overlapping calls [0ms, 500ms] (timed_out) and [200ms, 700ms] (ok) -> 700ms wait, 2 calls, 1 timeout
	// - L2: 2 overlapping calls [2000ms, 2400ms] (ok) and [2200ms, 2500ms] (ok) -> 500ms wait, 2 calls, 0 timeouts
	// Combined across mcpTelAskStep#1's launches [l1ID, l2ID]: 4 calls, 1 timeout, 700+500 = 1200ms wait!
	writeReceiptRecords(t, runReceiptsPath(stateDir, run), []mcpgw.ReceiptRecord{
		{
			Kind: mcpgw.ReceiptKindInventory,
			At:   base.Add(90 * time.Millisecond),
			Inventory: &mcpgw.InventoryReceipt{
				RunID:       string(run),
				LaunchID:    "L-seed",
				Server:      "gw",
				Status:      mcpgw.InventoryVerified,
				ToolCount:   2,
				PagesServed: 1,
				CompletedAt: base.Add(90 * time.Millisecond),
			},
		},
		{
			Kind: mcpgw.ReceiptKindInventory,
			At:   base.Add(395 * time.Millisecond),
			Inventory: &mcpgw.InventoryReceipt{
				RunID:          string(run),
				LaunchID:       l1ID,
				Server:         "gw",
				CatalogDigest:  testCatDigest,
				InventoryProof: l1Proof,
				Status:         mcpgw.InventoryVerified,
				ToolCount:      2,
				PagesServed:    1,
				CompletedAt:    base.Add(395 * time.Millisecond),
			},
		},
		{
			Kind: mcpgw.ReceiptKindInventory,
			At:   base.Add(1450 * time.Millisecond),
			Inventory: &mcpgw.InventoryReceipt{
				RunID:          string(run),
				LaunchID:       l2ID,
				Server:         "gw",
				CatalogDigest:  testCatDigest,
				InventoryProof: l2Proof,
				Status:         mcpgw.InventoryVerified,
				ToolCount:      2,
				PagesServed:    1,
				CompletedAt:    base.Add(1450 * time.Millisecond),
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(150 * time.Millisecond),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-seed-1",
				LaunchID:    "L-seed",
				Server:      "gw",
				Tool:        "ping",
				Status:      mcpgw.CallStatusDenied,
				IsError:     true,
				StartedAt:   base.Add(100 * time.Millisecond),
				CompletedAt: base.Add(150 * time.Millisecond),
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(500 * time.Millisecond),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-L1-1",
				LaunchID:    l1ID,
				Server:      "gw",
				Tool:        "work",
				Status:      mcpgw.CallStatusTimedOut,
				IsError:     true,
				StartedAt:   base,
				CompletedAt: base.Add(500 * time.Millisecond),
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(700 * time.Millisecond),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-L1-2",
				LaunchID:    l1ID,
				Server:      "gw",
				Tool:        "work",
				Status:      mcpgw.CallStatusOK,
				StartedAt:   base.Add(200 * time.Millisecond),
				CompletedAt: base.Add(700 * time.Millisecond),
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(2400 * time.Millisecond),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-L2-1",
				LaunchID:    l2ID,
				Server:      "gw",
				Tool:        "finish",
				Status:      mcpgw.CallStatusOK,
				StartedAt:   base.Add(2000 * time.Millisecond),
				CompletedAt: base.Add(2400 * time.Millisecond),
			},
		},
		{
			Kind: mcpgw.ReceiptKindCall,
			At:   base.Add(2500 * time.Millisecond),
			Call: &mcpgw.CallReceipt{
				CallID:      "C-L2-2",
				LaunchID:    l2ID,
				Server:      "gw",
				Tool:        "finish",
				Status:      mcpgw.CallStatusOK,
				StartedAt:   base.Add(2200 * time.Millisecond),
				CompletedAt: base.Add(2500 * time.Millisecond),
			},
		},
	})

	seedUsage := hn.Usage{
		InputTokens:  50,
		OutputTokens: 10,
		TotalTokens:  60,
		Harness:      "codex",
		Model:        "gpt-5.4",
	}
	l1Accum := hn.Usage{
		InputTokens:   100,
		OutputTokens:  40,
		TotalTokens:   140,
		UnpricedTurns: 1,
		Harness:       "codex",
		Model:         "gpt-5.4",
	}

	// Build full SQLite journal exercising:
	// - RunStartedData with ParentLink & Tags
	// - HeadlessSeedData (Reserved:true then Reserved:false) with LaunchID="L-seed"
	// - Initial launch L1 (dual JournalHeadlessStarted Pid:0 then Pid>0)
	// - RecoveryOffered -> RecoveryAnswered(resume) -> resumed hand-out -> Launch L2 (ResumeOf="worker-sess-1", dual JournalHeadlessStarted Pid:0 then Pid>0)
	// - Engine settlement harvesting UnitUsageSnapshot across L1 + L2!
	j := wf.FileJournal(stateDir)
	unlock, err := j.Lock(run)
	if err != nil {
		t.Fatal(err)
	}
	recs := []wf.JournalRecord{
		{
			Kind: wf.JournalRunStarted,
			At:   base,
			Data: mustTelJSON(t, wf.RunStartedData{
				Def:        d.Name(),
				Version:    1,
				ParentLink: parentLink,
				Tags:       tags,
			}),
		},
		{
			Kind: wf.JournalHeadlessSeeded,
			At:   base.Add(50 * time.Millisecond),
			Data: mustTelJSON(t, wf.HeadlessSeedData{
				Harness:        "codex",
				Model:          "gpt-5.4",
				Reserved:       true,
				Out:            seedOut,
				LaunchID:       "L-seed",
				GatewayServers: []string{"gw"},
			}),
		},
		{
			Kind: wf.JournalHeadlessSeeded,
			At:   base.Add(200 * time.Millisecond),
			Data: mustTelJSON(t, wf.HeadlessSeedData{
				Harness:        "codex",
				Model:          "gpt-5.4",
				Session:        "seed-sess-1",
				Reserved:       false,
				OK:             true,
				Out:            seedOut,
				Usage:          &seedUsage,
				LaunchID:       "L-seed",
				GatewayServers: []string{"gw"},
			}),
		},
		{
			Kind:    wf.JournalInstructionIssued,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(300 * time.Millisecond),
			Data: mustTelJSON(t, wf.InstructionIssuedData{
				Token:  "tok-1",
				Prompt: "call mcp tools",
				Submit: "done",
			}),
		},
		{
			Kind:    wf.JournalHandedOut,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(350 * time.Millisecond),
			Data: mustTelJSON(t, wf.HandedOutData{
				Name:    "mcpTelAskStep#1",
				Token:   "tok-1",
				Claim:   "claim-1",
				Harness: "claude",
				Session: "coord-1",
				Spawn:   &wf.HandOutSpawn{Harness: "codex", Model: "gpt-5.4"},
			}),
		},
		{
			Kind:    wf.JournalHeadlessStarted,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(360 * time.Millisecond),
			Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name:       "mcpTelAskStep#1",
				Claim:      "claim-1",
				Harness:    "codex",
				Model:      "gpt-5.4",
				Pid:        0,
				Out:        l1Out,
				SingleShot: true,
				LaunchID:   l1ID,
			}),
		},
		{
			Kind:    wf.JournalAttemptStarted,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(370 * time.Millisecond),
			Data: mustTelJSON(t, wf.AttemptStartedData{
				Name:    "mcpTelAskStep#1",
				Harness: "codex",
				Session: "coord-1",
				Agent:   "worker-sess-1",
			}),
		},
		{
			Kind:    wf.JournalPromptFetched,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(380 * time.Millisecond),
			Data: mustTelJSON(t, wf.PromptFetchedData{
				Name:  "mcpTelAskStep#1",
				Claim: "claim-1",
				Whole: true,
			}),
		},
		{
			Kind:    wf.JournalHeadlessStarted,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(390 * time.Millisecond),
			Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name:                 "mcpTelAskStep#1",
				Claim:                "claim-1",
				Harness:              "codex",
				Model:                "gpt-5.4",
				Session:              "worker-sess-1",
				Pid:                  1001,
				Out:                  l1Out,
				SingleShot:           true,
				LaunchID:             l1ID,
				GatewayCatalogDigest: testCatDigest,
				GatewayServers:       []string{"gw"},
			}),
		},
		{
			Kind:    wf.JournalRecoveryOffered,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(1000 * time.Millisecond),
			Data: mustTelJSON(t, wf.RecoveryOfferedData{
				Unit:          "mcpTelAskStep#1",
				Cause:         "headless ended without done",
				Headless:      "codex",
				Ended:         "turn-ended",
				ResumeSession: "worker-sess-1",
			}),
		},
		{
			Kind:    wf.JournalRecoveryAnswered,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(1100 * time.Millisecond),
			Data: mustTelJSON(t, wf.RecoveryAnsweredData{
				Unit:       "mcpTelAskStep#1",
				Choice:     wf.RecoveryResume,
				ResumeText: "continue and submit",
			}),
		},
		{
			Kind:    wf.JournalHandedOut,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(1200 * time.Millisecond),
			Data: mustTelJSON(t, wf.HandedOutData{
				Name:    "mcpTelAskStep#1",
				Token:   "tok-1",
				Claim:   "claim-2",
				Harness: "claude",
				Session: "coord-1",
				Spawn:   &wf.HandOutSpawn{Harness: "codex", Model: "gpt-5.4"},
			}),
		},
		{
			Kind:    wf.JournalHeadlessStarted,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(1300 * time.Millisecond),
			Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name:              "mcpTelAskStep#1",
				Claim:             "claim-2",
				Harness:           "codex",
				Model:             "gpt-5.4",
				Session:           "worker-sess-1",
				ResumeOf:          "worker-sess-1",
				ResumeBaseline:    &l1Accum,
				ResumeAccumulated: &l1Accum,
				Pid:               0,
				Out:               l2Out,
				SingleShot:        true,
				LaunchID:          l2ID,
			}),
		},
		{
			Kind:    wf.JournalHeadlessStarted,
			State:   "mcpTelAskStep",
			Attempt: 1,
			At:      base.Add(1400 * time.Millisecond),
			Data: mustTelJSON(t, wf.HeadlessStartedData{
				Name:                 "mcpTelAskStep#1",
				Claim:                "claim-2",
				Harness:              "codex",
				Model:                "gpt-5.4",
				Session:              "worker-sess-1",
				ResumeOf:             "worker-sess-1",
				ResumeBaseline:       &l1Accum,
				ResumeAccumulated:    &l1Accum,
				Pid:                  1002,
				Out:                  l2Out,
				SingleShot:           true,
				LaunchID:             l2ID,
				GatewayCatalogDigest: testCatDigest,
				GatewayServers:       []string{"gw"},
			}),
		},
	}
	defHash := d.Hash()
	for i := range recs {
		recs[i].Seq = int64(i + 1)
		recs[i].Run = run
		recs[i].DefHash = defHash
		if err := j.Append(recs[i]); err != nil {
			unlock()
			t.Fatalf("Append seq %d: %v", i+1, err)
		}
	}
	unlock()

	// Settle the resumed unit through Engine.Submit (which runs captureUnitUsageWithPartial,
	// writes state_cache under foldcheck, and records UnitUsageSnapshot!).
	eng := wf.NewEngine(wf.FileJournal(stateDir), wf.NewAdapters(), wf.EngineOptions{
		Defs:            []*wf.Def{d},
		StateRoot:       stateDir,
		HeadlessProcess: exitedMCPHeadlessProc{},
		Clock:           func() time.Time { return base.Add(3 * time.Second) },
	}).(*wf.Engine)

	subRes, err := eng.Submit(run, wf.Submission{Token: "tok-1", Output: []byte(`"completed"`)})
	if err != nil || subRes.Class != wf.Accepted {
		t.Fatalf("Submit = (%+v, %v), want Accepted", subRes, err)
	}

	// Reopen a fresh Engine over SQLite run.db so state_cache decode + foldcheck run!
	reopened := wf.NewEngine(wf.FileJournal(stateDir), wf.NewAdapters(), wf.EngineOptions{
		Defs:            []*wf.Def{d},
		StateRoot:       stateDir,
		HeadlessProcess: exitedMCPHeadlessProc{},
	}).(*wf.Engine)

	rep, err := reopened.Usage(run)
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	if !reflect.DeepEqual(rep.ParentLink, parentLink) {
		t.Fatalf("rep.ParentLink = %+v, want %+v", rep.ParentLink, parentLink)
	}
	if !reflect.DeepEqual(rep.Tags, tags) {
		t.Fatalf("rep.Tags = %+v, want %+v", rep.Tags, tags)
	}

	if len(rep.Units) != 2 {
		t.Fatalf("rep.Units len = %d, want 2 (seed + worker): %+v", len(rep.Units), rep.Units)
	}

	seedRow := rep.Units[0]
	if seedRow.UnitName != "seed:seed-sess-1" || seedRow.LaunchID != "L-seed" || !slices.Equal(seedRow.LaunchIDs, []string{"L-seed"}) {
		t.Fatalf("seedRow launch identity = %+v", seedRow)
	}
	if seedRow.MCPCallCount != 1 || seedRow.MCPTimeoutCount != 0 || seedRow.MCPWaitMS != 50 {
		t.Fatalf("seedRow MCP stats = (calls=%d, timeouts=%d, waitMS=%d), want (1, 0, 50)",
			seedRow.MCPCallCount, seedRow.MCPTimeoutCount, seedRow.MCPWaitMS)
	}
	if !reflect.DeepEqual(seedRow.ParentLink, parentLink) || !reflect.DeepEqual(seedRow.Tags, tags) {
		t.Fatalf("seedRow ParentLink/Tags = (%+v, %+v)", seedRow.ParentLink, seedRow.Tags)
	}

	workRow := rep.Units[1]
	if workRow.UnitName != "mcpTelAskStep#1" || workRow.Attempt != 1 {
		t.Fatalf("workRow identity = %+v", workRow)
	}
	if workRow.LaunchID != l2ID || !slices.Equal(workRow.LaunchIDs, []string{l1ID, l2ID}) {
		t.Fatalf("workRow LaunchID=%q LaunchIDs=%v, want %s and [%s %s]", workRow.LaunchID, workRow.LaunchIDs, l2ID, l1ID, l2ID)
	}
	if workRow.InputTokens != 160 || workRow.OutputTokens != 70 || workRow.TotalTokens != 230 {
		t.Fatalf("workRow tokens = (in=%d, out=%d, total=%d), want (160, 70, 230)",
			workRow.InputTokens, workRow.OutputTokens, workRow.TotalTokens)
	}
	if workRow.MCPCallCount != 4 || workRow.MCPTimeoutCount != 1 || workRow.MCPWaitMS != 1200 {
		t.Fatalf("workRow MCP stats = (calls=%d, timeouts=%d, waitMS=%d), want (4, 1, 1200)",
			workRow.MCPCallCount, workRow.MCPTimeoutCount, workRow.MCPWaitMS)
	}
	if !reflect.DeepEqual(workRow.ParentLink, parentLink) || !reflect.DeepEqual(workRow.Tags, tags) {
		t.Fatalf("workRow ParentLink/Tags = (%+v, %+v)", workRow.ParentLink, workRow.Tags)
	}

	// Verify defensive cloning of ParentLink and Tags on returned UsageReport.
	rep.ParentLink.CallID = "mutated"
	rep.Tags["env"] = "mutated"
	workRow.Tags["suite"] = "mutated"
	rep2, err := reopened.Usage(run)
	if err != nil {
		t.Fatalf("second Usage: %v", err)
	}
	if rep2.ParentLink.CallID != "C-parent-7" || rep2.Tags["env"] != "test" || rep2.Units[1].Tags["suite"] != "usage-mcp" {
		t.Fatalf("mutating returned UsageReport leaked into engine state: %+v", rep2)
	}

	// Verify UsageSince(run, 3) (after seed seq=3) preserves ParentLink/Tags and multi-launch MCP aggregation on the worker unit.
	repSince, err := reopened.UsageSince(run, 3)
	if err != nil {
		t.Fatalf("UsageSince(3): %v", err)
	}
	if !reflect.DeepEqual(repSince.ParentLink, parentLink) || !reflect.DeepEqual(repSince.Tags, tags) {
		t.Fatalf("UsageSince ParentLink/Tags = (%+v, %+v)", repSince.ParentLink, repSince.Tags)
	}
	if len(repSince.Units) != 1 || repSince.Units[0].UnitName != "mcpTelAskStep#1" ||
		repSince.Units[0].MCPCallCount != 4 || repSince.Units[0].MCPTimeoutCount != 1 || repSince.Units[0].MCPWaitMS != 1200 {
		t.Fatalf("UsageSince(3) Units = %+v, want worker row with 4 calls / 1 timeout / 1200ms wait", repSince.Units)
	}

	// Verify dynamic enrichment when a late post-settlement receipt is appended to receipts.jsonl.
	rl, err := mcpgw.OpenReceiptLog(runReceiptsPath(stateDir, run))
	if err != nil {
		t.Fatal(err)
	}
	if err := rl.AppendCall(mcpgw.CallReceipt{
		CallID:      "C-L2-late",
		LaunchID:    l2ID,
		Server:      "gw",
		Tool:        "finish",
		Status:      mcpgw.CallStatusTimedOut,
		IsError:     true,
		StartedAt:   base.Add(2450 * time.Millisecond), // overlaps [2200ms, 2500ms] by 50ms -> adds 150ms -> 1350ms total
		CompletedAt: base.Add(2650 * time.Millisecond),
	}); err != nil {
		_ = rl.Close()
		t.Fatal(err)
	}
	if err := rl.Close(); err != nil {
		t.Fatal(err)
	}
	repEnriched, err := reopened.Usage(run)
	if err != nil {
		t.Fatalf("Usage after late receipt: %v", err)
	}
	enrichedWork := repEnriched.Units[1]
	if enrichedWork.MCPCallCount != 5 || enrichedWork.MCPTimeoutCount != 2 || enrichedWork.MCPWaitMS != 1350 {
		t.Fatalf("enrichedWork MCP stats = (calls=%d, timeouts=%d, waitMS=%d), want (5, 2, 1350)",
			enrichedWork.MCPCallCount, enrichedWork.MCPTimeoutCount, enrichedWork.MCPWaitMS)
	}

	// Verify snapshotted MCP stats survive even if receipts.jsonl is later removed.
	if err := os.Remove(runReceiptsPath(stateDir, run)); err != nil {
		t.Fatal(err)
	}
	repAfterRemove, err := reopened.Usage(run)
	if err != nil {
		t.Fatalf("Usage after removing receipts.jsonl: %v", err)
	}
	afterWork := repAfterRemove.Units[1]
	if afterWork.LaunchID != l2ID || !slices.Equal(afterWork.LaunchIDs, []string{l1ID, l2ID}) ||
		afterWork.MCPCallCount != 4 || afterWork.MCPTimeoutCount != 1 || afterWork.MCPWaitMS != 1200 {
		t.Fatalf("snapshotted UnitUsageSnapshot MCP stats lost after receipts removal: %+v", afterWork)
	}
}

type exitedMCPHeadlessProc struct{}

func (exitedMCPHeadlessProc) Start([]string, []string, string, string, string, string, string) (int, uint64, error) {
	return 1, 1, nil
}
func (exitedMCPHeadlessProc) State(wf.HeadlessStartedData) wf.HeadlessState { return wf.HeadlessExited }
func (exitedMCPHeadlessProc) Stop(wf.HeadlessStartedData) error             { return nil }
func (exitedMCPHeadlessProc) Sandboxed() string                             { return "" }
func (exitedMCPHeadlessProc) CanMessage(wf.HeadlessStartedData) bool        { return false }
func (exitedMCPHeadlessProc) SendMessage(context.Context, wf.HeadlessStartedData, hn.DriveMessage) (hn.DriveMessageAck, error) {
	return hn.DriveMessageAck{OK: false, Code: "unsupported"}, nil
}
