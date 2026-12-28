package mcpgw

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/internal/safefs"
)

type faultInjectFile struct {
	*os.File
	mu           sync.Mutex
	failWrite    bool
	partialBytes int
	failSync     bool
}

func (f *faultInjectFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	failW := f.failWrite
	partial := f.partialBytes
	f.mu.Unlock()

	if failW {
		if partial > 0 && partial < len(p) {
			n, _ := f.File.Write(p[:partial])
			return n, errors.New("simulated ENOSPC partial write")
		}
		return 0, errors.New("simulated write failure")
	}
	return f.File.Write(p)
}

func (f *faultInjectFile) Sync() error {
	f.mu.Lock()
	failS := f.failSync
	f.mu.Unlock()
	if failS {
		return errors.New("simulated fsync failure")
	}
	return f.File.Sync()
}

func TestReceiptLogMissingEmptyAndNormalRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mcpgw", "receipts.jsonl")

	recs, existed, truncated, err := ReadReceiptLog(path)
	if err != nil || existed || truncated || len(recs) != 0 {
		t.Fatalf("missing ReadReceiptLog = (%d, existed=%v, trunc=%v, err=%v)", len(recs), existed, truncated, err)
	}

	log, err := OpenReceiptLog(path)
	if err != nil {
		t.Fatalf("OpenReceiptLog = %v", err)
	}
	if log.TruncatedOnOpen() {
		t.Fatal("fresh log reported TruncatedOnOpen")
	}

	// Empty existing file.
	recs, existed, truncated, err = ReadReceiptLog(path)
	if err != nil || !existed || truncated || len(recs) != 0 {
		t.Fatalf("empty ReadReceiptLog = (%d, existed=%v, trunc=%v, err=%v)", len(recs), existed, truncated, err)
	}

	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	hooks := log.Hooks()
	if err := hooks.OnInventory(InventoryReceipt{
		RunID:         "run-1",
		LaunchID:      "L1",
		Server:        "github",
		CatalogDigest: "abcd",
		ToolCount:     2,
		PagesServed:   1,
		Status:        InventoryVerified,
		CompletedAt:   now,
	}); err != nil {
		t.Fatalf("OnInventory = %v", err)
	}
	if err := hooks.OnCallComplete(CallReceipt{
		CallID:      "C1",
		RunID:       "run-1",
		LaunchID:    "L1",
		Server:      "github",
		Tool:        "get_issue",
		ArgsDigest:  "1234",
		Status:      CallStatusOK,
		StartedAt:   now,
		CompletedAt: now.Add(25 * time.Millisecond),
		DurationMS:  25,
	}); err != nil {
		t.Fatalf("OnCallComplete = %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}

	recs, existed, truncated, err = ReadReceiptLog(path)
	if err != nil || !existed || truncated || len(recs) != 2 {
		t.Fatalf("ReadReceiptLog = (%d, existed=%v, trunc=%v, err=%v)", len(recs), existed, truncated, err)
	}
	if recs[0].Kind != ReceiptKindInventory || recs[0].Inventory == nil || recs[0].Inventory.Server != "github" {
		t.Fatalf("recs[0] = %+v", recs[0])
	}
	if recs[1].Kind != ReceiptKindCall || recs[1].Call == nil || recs[1].Call.CallID != "C1" {
		t.Fatalf("recs[1] = %+v", recs[1])
	}
}

func TestReceiptLogTornTailReadAndStartupTruncation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "receipts.jsonl")

	// Case 1: file contains only a torn first line with no newline.
	if err := os.WriteFile(path, []byte(`{"kind":"call","call":{"callId":"C0"`), 0o600); err != nil {
		t.Fatal(err)
	}
	recs, existed, truncated, err := ReadReceiptLog(path)
	if err != nil || !existed || !truncated || len(recs) != 0 {
		t.Fatalf("single torn line ReadReceiptLog = (%d, existed=%v, trunc=%v, err=%v)", len(recs), existed, truncated, err)
	}

	log, err := OpenReceiptLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if !log.TruncatedOnOpen() {
		t.Fatal("expected TruncatedOnOpen on torn first line")
	}
	if err := log.AppendCall(CallReceipt{CallID: "C1", LaunchID: "L1", Server: "gw", Tool: "ping", Status: CallStatusOK}); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	// Case 2: append torn trailing bytes after a valid committed line.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte(`{"kind":"inventory","inventory":{"launchId":"L2"`)); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// ReadReceiptLog must not modify disk, must return C1, and must report truncated=true.
	recs, existed, truncated, err = ReadReceiptLog(path)
	if err != nil || !existed || !truncated || len(recs) != 1 || recs[0].Call.CallID != "C1" {
		t.Fatalf("ReadReceiptLog with torn tail = (%+v, existed=%v, trunc=%v, err=%v)", recs, existed, truncated, err)
	}

	// Reopening via OpenReceiptLog must truncate the torn tail so C2 lands cleanly on line 2.
	log2, err := OpenReceiptLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if !log2.TruncatedOnOpen() {
		t.Fatal("expected TruncatedOnOpen on torn second line")
	}
	if err := log2.AppendCall(CallReceipt{CallID: "C2", LaunchID: "L2", Server: "gw", Tool: "pong", Status: CallStatusOK}); err != nil {
		t.Fatal(err)
	}
	if err := log2.Close(); err != nil {
		t.Fatal(err)
	}

	recs, existed, truncated, err = ReadReceiptLog(path)
	if err != nil || !existed || truncated || len(recs) != 2 {
		t.Fatalf("post-recovery ReadReceiptLog = (%d, existed=%v, trunc=%v, err=%v)", len(recs), existed, truncated, err)
	}
	if recs[0].Call.CallID != "C1" || recs[1].Call.CallID != "C2" {
		t.Fatalf("recovered records = %+v", recs)
	}
}

func TestReceiptLogRollbackOnPartialWriteAndSyncError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "receipts.jsonl")
	rawFile, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	ff := &faultInjectFile{File: rawFile}
	log, err := newReceiptLogFromFile(path, ff)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	if err := log.AppendCall(CallReceipt{CallID: "C1", LaunchID: "L1", Server: "gw", Tool: "t1", Status: CallStatusOK}); err != nil {
		t.Fatal(err)
	}
	committedSize := log.offset

	// Inject a mid-line partial write failure (19 bytes written then ENOSPC).
	ff.mu.Lock()
	ff.failWrite = true
	ff.partialBytes = 19
	ff.mu.Unlock()

	if err := log.AppendCall(CallReceipt{CallID: "C2", LaunchID: "L1", Server: "gw", Tool: "t2", Status: CallStatusOK}); err == nil {
		t.Fatal("expected partial write error")
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != committedSize {
		t.Fatalf("file size after partial-write rollback = %d, want %d", info.Size(), committedSize)
	}

	// Inject a Sync failure after full write: must also roll back to committedSize.
	ff.mu.Lock()
	ff.failWrite = false
	ff.failSync = true
	ff.mu.Unlock()

	if err := log.AppendCall(CallReceipt{CallID: "C2", LaunchID: "L1", Server: "gw", Tool: "t2", Status: CallStatusOK}); err == nil {
		t.Fatal("expected sync failure")
	}

	ff.mu.Lock()
	ff.failSync = false
	ff.mu.Unlock()

	info, err = os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != committedSize {
		t.Fatalf("file size after sync-failure rollback = %d, want %d", info.Size(), committedSize)
	}

	// Subsequent healthy append must write valid JSONL cleanly at committedSize.
	if err := log.AppendCall(CallReceipt{CallID: "C3", LaunchID: "L1", Server: "gw", Tool: "t3", Status: CallStatusOK}); err != nil {
		t.Fatalf("healthy append after rollback = %v", err)
	}

	recs, existed, truncated, err := ReadReceiptLog(path)
	if err != nil || !existed || truncated || len(recs) != 2 {
		t.Fatalf("ReadReceiptLog after rollback = (%d, existed=%v, trunc=%v, err=%v)", len(recs), existed, truncated, err)
	}
	if recs[0].Call.CallID != "C1" || recs[1].Call.CallID != "C3" {
		t.Fatalf("records = %+v, want [C1, C3]", recs)
	}
}

func TestReceiptLogCorruptCommittedLineFailsClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "corrupt.jsonl")

	for _, badContent := range []string{
		"not-json\n",
		`{"kind":"unknown"}` + "\n",
		`{"kind":"call"}` + "\n",
		`{"kind":"call","at":"2026-12-26T00:00:00Z","call":{"callId":"C1","launchId":"L1","server":"s","tool":"t","status":"ok"}}{"extra":1}` + "\n",
	} {
		if err := os.WriteFile(path, []byte(badContent), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := ReadReceiptLog(path); err == nil {
			t.Errorf("ReadReceiptLog accepted corrupt committed line: %q", badContent)
		}
	}
}

func TestReceiptLogConcurrentAppends(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "concurrent.jsonl")
	log, err := OpenReceiptLog(path)
	if err != nil {
		t.Fatal(err)
	}

	const workers = 8
	const perWorker = 10
	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				if err := log.AppendCall(CallReceipt{
					CallID:   "C",
					LaunchID: "L1",
					Server:   "gw",
					Tool:     "ping",
					Status:   CallStatusOK,
				}); err != nil {
					errCh <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent AppendCall = %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	recs, existed, truncated, err := ReadReceiptLog(path)
	if err != nil || !existed || truncated || len(recs) != workers*perWorker {
		t.Fatalf("concurrent ReadReceiptLog = (%d, existed=%v, trunc=%v, err=%v), want %d", len(recs), existed, truncated, err, workers*perWorker)
	}
}

func TestLookupLaunchInventoryPerLaunchIndexO1WithoutScanningHistory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mcpgw", "receipts.jsonl")
	log, err := OpenReceiptLog(path)
	if err != nil {
		t.Fatalf("OpenReceiptLog: %v", err)
	}

	// Append historical inventory and call lines before L-target.
	for i := 0; i < 40; i++ {
		lid := "L-hist-" + string(rune('a'+(i%26)))
		if err := log.AppendInventory(InventoryReceipt{
			RunID:         "r-o1",
			LaunchID:      lid,
			Server:        "alpha",
			CatalogDigest: "d-hist",
			ToolCount:     3,
			PagesServed:   1,
			Status:        InventoryVerified,
		}); err != nil {
			t.Fatal(err)
		}
		if err := log.AppendCall(CallReceipt{
			CallID:   "C-hist",
			RunID:    "r-o1",
			LaunchID: lid,
			Server:   "alpha",
			Tool:     "echo",
			Status:   CallStatusOK,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Record status transition (Incomplete -> Verified) and a second server on L-target.
	if err := log.AppendInventory(InventoryReceipt{
		RunID:         "r-o1",
		LaunchID:      "L-target",
		Server:        "alpha",
		CatalogDigest: "d-target",
		ToolCount:     4,
		PagesServed:   1,
		Status:        InventoryIncomplete,
	}); err != nil {
		t.Fatal(err)
	}
	if err := log.AppendInventory(InventoryReceipt{
		RunID:          "r-o1",
		LaunchID:       "L-target",
		Server:         "alpha",
		CatalogDigest:  "d-target",
		ToolCount:      4,
		PagesServed:    2,
		Status:         InventoryVerified,
		InventoryProof: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
	}); err != nil {
		t.Fatal(err)
	}
	if err := log.AppendInventory(InventoryReceipt{
		RunID:          "r-o1",
		LaunchID:       "L-target",
		Server:         "beta",
		CatalogDigest:  "d-target",
		ToolCount:      1,
		PagesServed:    1,
		Status:         InventoryVerified,
		InventoryProof: "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
	}); err != nil {
		t.Fatal(err)
	}

	// Append trailing CallReceipts after L-target's inventory lines.
	for i := 0; i < 20; i++ {
		if err := log.AppendCall(CallReceipt{
			CallID:   "C-tail",
			RunID:    "r-o1",
			LaunchID: "L-target",
			Server:   "alpha",
			Tool:     "echo",
			Status:   CallStatusOK,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	idxPath, ok := launchInventoryIndexPath(path, "L-target")
	if !ok {
		t.Fatal("launchInventoryIndexPath returned false for L-target")
	}
	idxStat, err := os.Stat(idxPath)
	if err != nil || idxStat.Mode().Perm() != 0o600 {
		t.Fatalf("per-launch index %s stat = (%v, %v), want 0600", idxPath, idxStat, err)
	}

	// Save clean receipts.jsonl copy, then corrupt byte 4..12 of line 1 (historical L-hist-a)
	// while keeping file size and L-target's committed anchor line intact.
	cleanBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	corruptHead := make([]byte, len(cleanBytes))
	copy(corruptHead, cleanBytes)
	copy(corruptHead[2:10], []byte("CORRUPT!"))
	if err := os.WriteFile(path, corruptHead, 0o600); err != nil {
		t.Fatal(err)
	}

	// A brand-new ReceiptInventoryCache (simulating a short-lived `wf done` subprocess)
	// must read L-target.inventory.json in O(1) without scanning line 1 of receipts.jsonl!
	freshSubprocCache := NewReceiptInventoryCache()
	got, existed, trunc, err := freshSubprocCache.LookupLaunchInventory(path, "r-o1", "L-target", []string{"alpha", "beta"})
	if err != nil || !existed || trunc {
		t.Fatalf("fresh LookupLaunchInventory scanned historical lines instead of O(1) index: got=(%+v, existed=%v, trunc=%v, err=%v)", got, existed, trunc, err)
	}
	if got["alpha"].Status != InventoryVerified || got["alpha"].PagesServed != 2 || got["beta"].Status != InventoryVerified {
		t.Fatalf("unexpected indexed inventory for L-target: %+v", got)
	}

	// Removing L-target.inventory.json forces fallback to scanning receipts.jsonl:
	// - fails closed on corruptHead (proving corruptHead really would have failed any full scan!),
	// - succeeds cleanly once cleanBytes is restored.
	if err := os.Remove(idxPath); err != nil {
		t.Fatal(err)
	}
	if _, _, _, scanErr := NewReceiptInventoryCache().LookupLaunchInventory(path, "r-o1", "L-target", []string{"alpha", "beta"}); scanErr == nil {
		t.Fatal("expected fallback scan without index file to detect corrupted line 1")
	}
	if err := os.WriteFile(path, cleanBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	gotFallback, existedFB, truncFB, errFB := NewReceiptInventoryCache().LookupLaunchInventory(path, "r-o1", "L-target", []string{"alpha", "beta"})
	if errFB != nil || !existedFB || truncFB || gotFallback["alpha"].Status != InventoryVerified || gotFallback["beta"].Status != InventoryVerified {
		t.Fatalf("fallback LookupLaunchInventory without index = (%+v, existed=%v, trunc=%v, err=%v)", gotFallback, existedFB, truncFB, errFB)
	}
}

func TestInventoryProofStoreAndLaunchEventReceipts(t *testing.T) {
	runDir := filepath.Join(t.TempDir(), "run-1")
	invDir := filepath.Join(runDir, "mcpgw", "inventory")
	store, err := NewInventoryProofStore(runDir, invDir, 0o640)
	if err != nil {
		t.Fatalf("NewInventoryProofStore: %v", err)
	}

	instID, err := MintToken()
	if err != nil {
		t.Fatalf("MintToken inst: %v", err)
	}
	digest := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	launchID, seed, err := MintCommittedLaunch(digest, []string{"alpha", "beta"})
	if err != nil {
		t.Fatalf("MintCommittedLaunch: %v", err)
	}
	proofAlpha, _ := DeriveServerInventoryProof(seed, "alpha")
	proofBeta, _ := DeriveServerInventoryProof(seed, "beta")

	if err := store.RecordInventory(InventoryReceipt{
		RunID:          "run-1",
		LaunchID:       launchID,
		Server:         "alpha",
		CatalogDigest:  digest,
		ToolCount:      2,
		PagesServed:    1,
		Status:         InventoryVerified,
		InventoryProof: proofAlpha,
	}, instID); err != nil {
		t.Fatalf("RecordInventory alpha: %v", err)
	}
	if err := store.RecordInventory(InventoryReceipt{
		RunID:          "run-1",
		LaunchID:       launchID,
		Server:         "beta",
		CatalogDigest:  digest,
		ToolCount:      1,
		PagesServed:    1,
		Status:         InventoryVerified,
		InventoryProof: proofBeta,
	}, instID); err != nil {
		t.Fatalf("RecordInventory beta: %v", err)
	}

	doc, found, err := ReadLaunchInventoryProof(runDir, invDir, launchID)
	if err != nil || !found {
		t.Fatalf("ReadLaunchInventoryProof = (%+v, found=%v, err=%v)", doc, found, err)
	}
	if doc.InstanceID != instID || doc.Revoked || len(doc.Servers) != 2 {
		t.Fatalf("unexpected LaunchInventoryProofDoc: %+v", doc)
	}
	proofs := map[string]string{
		"alpha": doc.Servers["alpha"].InventoryProof,
		"beta":  doc.Servers["beta"].InventoryProof,
	}
	if !VerifyCommittedInventoryProofs(launchID, digest, []string{"alpha", "beta"}, proofs) {
		t.Fatal("VerifyCommittedInventoryProofs returned false")
	}

	proofFilePath, ok := InventoryProofPath(invDir, launchID)
	if !ok {
		t.Fatal("InventoryProofPath returned false")
	}
	rawProof, err := os.ReadFile(proofFilePath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", proofFilePath, err)
	}
	if bytes.Contains(rawProof, []byte("unavailableCause")) || bytes.Contains(rawProof, []byte("argsDigest")) {
		t.Fatalf("public inventory proof leaked call fields: %s", string(rawProof))
	}

	if err := store.RecordRevoked("run-1", launchID, instID, "graceful close", time.Now().UTC()); err != nil {
		t.Fatalf("RecordRevoked: %v", err)
	}
	docAfter, found, err := ReadLaunchInventoryProof(runDir, invDir, launchID)
	if err != nil || !found || !docAfter.Revoked || docAfter.RevokeReason != "graceful close" {
		t.Fatalf("ReadLaunchInventoryProof after revoke = (%+v, found=%v, err=%v)", docAfter, found, err)
	}

	// LaunchEventReceipt round-trips through OpenReceiptLogAnchored / ReadReceiptLogAnchored.
	privDir := filepath.Join(t.TempDir(), "private-receipts")
	logPath := filepath.Join(privDir, "run-1", "receipts.jsonl")
	rlog, err := OpenReceiptLogAnchored(privDir, logPath)
	if err != nil {
		t.Fatalf("OpenReceiptLogAnchored: %v", err)
	}
	if err := rlog.AppendLaunchEvent(LaunchEventReceipt{
		RunID:      "run-1",
		LaunchID:   launchID,
		InstanceID: instID,
		Event:      "revoked",
		Reason:     "graceful close",
	}); err != nil {
		t.Fatalf("AppendLaunchEvent: %v", err)
	}
	if err := rlog.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	recs, existed, trunc, err := ReadReceiptLogAnchored(privDir, logPath)
	if err != nil || !existed || trunc || len(recs) != 1 || recs[0].Kind != ReceiptKindLaunchEvent || recs[0].LaunchEvent == nil || recs[0].LaunchEvent.Reason != "graceful close" {
		t.Fatalf("ReadReceiptLogAnchored = (%+v, existed=%v, trunc=%v, err=%v)", recs, existed, trunc, err)
	}
}

func TestInventoryProofStoreRollbackAndAnchoredRunDirSymlink(t *testing.T) {
	stateDir := t.TempDir()
	outsideDir := t.TempDir()

	// 1. Symlinked <stateDir>/runs/<runID> is rejected when anchored on stateDir.
	if err := os.MkdirAll(filepath.Join(stateDir, "runs"), 0o700); err != nil {
		t.Fatal(err)
	}
	symRunDir := filepath.Join(stateDir, "runs", "run-sym")
	if err := os.Symlink(outsideDir, symRunDir); err != nil {
		t.Fatal(err)
	}
	symInvDir := filepath.Join(symRunDir, "mcpgw", "inventory")
	symStore, err := NewInventoryProofStore(stateDir, symInvDir, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := symStore.RecordInventory(InventoryReceipt{
		RunID:         "run-sym",
		LaunchID:      "L-sym",
		Server:        "alpha",
		CatalogDigest: "sha256:" + strings.Repeat("a", 64),
		Status:        InventoryVerified,
	}, "gw-1"); !errors.Is(err, safefs.ErrUnsafePath) {
		t.Fatalf("RecordInventory through symlinked runDir = %v, want ErrUnsafePath", err)
	}
	if _, _, err := ReadLaunchInventoryProof(stateDir, symInvDir, "L-sym"); !errors.Is(err, safefs.ErrUnsafePath) {
		t.Fatalf("ReadLaunchInventoryProof through symlinked runDir = %v, want ErrUnsafePath", err)
	}
	cache := NewReceiptInventoryCache()
	if _, _, _, err := cache.LookupLaunchInventoryAnchored(stateDir, filepath.Join(symRunDir, "mcpgw", "receipts.jsonl"), "run-sym", "L-sym", []string{"alpha"}); !errors.Is(err, safefs.ErrUnsafePath) {
		t.Fatalf("LookupLaunchInventoryAnchored through symlinked runDir = %v, want ErrUnsafePath", err)
	}

	// 2. RecordRevoked rolls back cached s.docs[launchID] mutation if writeDocLocked fails.
	realRunDir := filepath.Join(stateDir, "runs", "run-real")
	realInvDir := filepath.Join(realRunDir, "mcpgw", "inventory")
	store, err := NewInventoryProofStore(stateDir, realInvDir, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	digest := "sha256:" + strings.Repeat("b", 64)
	if err := store.RecordInventory(InventoryReceipt{
		RunID:         "run-real",
		LaunchID:      "L-rb",
		Server:        "alpha",
		CatalogDigest: digest,
		ToolCount:     1,
		PagesServed:   1,
		Status:        InventoryVerified,
	}, "gw-1"); err != nil {
		t.Fatalf("initial RecordInventory: %v", err)
	}

	// Replace realInvDir with a symlink so RecordRevoked's writeDocLocked fails.
	movedInvDir := filepath.Join(stateDir, "moved-inv")
	if err := os.Rename(realInvDir, movedInvDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, realInvDir); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordRevoked("run-real", "L-rb", "gw-1", "failed revoke", time.Now().UTC()); !errors.Is(err, safefs.ErrUnsafePath) {
		t.Fatalf("RecordRevoked over symlink = %v, want ErrUnsafePath", err)
	}

	// Restore realInvDir and update inventory: rolled-back cache must NOT persist Revoked=true.
	if err := os.Remove(realInvDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(movedInvDir, realInvDir); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordInventory(InventoryReceipt{
		RunID:         "run-real",
		LaunchID:      "L-rb",
		Server:        "beta",
		CatalogDigest: digest,
		ToolCount:     2,
		PagesServed:   1,
		Status:        InventoryVerified,
	}, "gw-1"); err != nil {
		t.Fatalf("post-rollback RecordInventory: %v", err)
	}
	doc, found, err := ReadLaunchInventoryProof(stateDir, realInvDir, "L-rb")
	if err != nil || !found || doc.Revoked || doc.RevokeReason != "" || !doc.RevokedAt.IsZero() || len(doc.Servers) != 2 {
		t.Fatalf("doc after failed RecordRevoked rollback = (%+v, found=%v, err=%v), want unrevoked with 2 servers", doc, found, err)
	}
}
