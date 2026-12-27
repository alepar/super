package fsstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw/fsstore"
)

func TestFSStoreValidationQuarantineAndAntiResurrection(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "store")

	store, err := fsstore.Open(root)
	if err != nil {
		t.Fatalf("fsstore.Open: %v", err)
	}

	badNamespaces := []string{"", ".", "..", "../escape", "UpperCase", "a/b", "-leading"}
	for _, ns := range badNamespaces {
		if _, _, err := store.Lookup(ctx, ns, "k1"); !errors.Is(err, mcpgw.ErrStoreInvalidKey) {
			t.Errorf("Lookup(%q, k1) = %v, want ErrStoreInvalidKey", ns, err)
		}
		if err := store.Put(ctx, ns, "k1", mcpgw.StoreEntry{Digest: "d1"}); !errors.Is(err, mcpgw.ErrStoreInvalidKey) {
			t.Errorf("Put(%q, k1) = %v, want ErrStoreInvalidKey", ns, err)
		}
		if err := store.Revoke(ctx, ns, "k1", "bad"); !errors.Is(err, mcpgw.ErrStoreInvalidKey) {
			t.Errorf("Revoke(%q, k1) = %v, want ErrStoreInvalidKey", ns, err)
		}
	}

	badKeys := []string{"", string([]byte{0xff, 0xfe})}
	for _, k := range badKeys {
		if _, _, err := store.Lookup(ctx, "snapshots", k); !errors.Is(err, mcpgw.ErrStoreInvalidKey) {
			t.Errorf("Lookup(snapshots, %q) = %v, want ErrStoreInvalidKey", k, err)
		}
	}

	// Empty digest or mismatched entry.Key / entry.Namespace -> ErrStoreInvalidKey.
	if err := store.Put(ctx, "snapshots", "k1", mcpgw.StoreEntry{}); !errors.Is(err, mcpgw.ErrStoreInvalidKey) {
		t.Fatalf("Put empty digest = %v, want ErrStoreInvalidKey", err)
	}
	if err := store.Put(ctx, "snapshots", "k1", mcpgw.StoreEntry{Key: "other", Digest: "d1"}); !errors.Is(err, mcpgw.ErrStoreInvalidKey) {
		t.Fatalf("Put mismatched entry.Key = %v, want ErrStoreInvalidKey", err)
	}

	// Arbitrary UTF-8 keys containing path/URL special characters work via SHA-256 content addressing.
	specialKey := "../weird/key:with?chars#and%2Fspaces & UPPER"
	if _, ok, err := store.Lookup(ctx, "snapshots", specialKey); err != nil || ok {
		t.Fatalf("cold Lookup = (ok=%v, err=%v)", ok, err)
	}

	p1 := json.RawMessage(`{"v":1}`)
	d1, _ := mcpgw.CanonicalJSONDigest(p1)
	if err := store.Put(ctx, "snapshots", specialKey, mcpgw.StoreEntry{
		Digest:  d1,
		Payload: p1,
		Meta:    map[string]string{"source": "unit"},
	}); err != nil {
		t.Fatalf("Put p1: %v", err)
	}
	// Idempotent Put with identical digest succeeds without quarantining.
	if err := store.Put(ctx, "snapshots", specialKey, mcpgw.StoreEntry{
		Digest:  d1,
		Payload: p1,
	}); err != nil {
		t.Fatalf("idempotent Put: %v", err)
	}

	// Fresh Store handle performs O(1) lookup with zero startup scan.
	store2, err := fsstore.Open(root)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	got, ok, err := store2.Lookup(ctx, "snapshots", specialKey)
	if err != nil || !ok || got.Digest != d1 || got.Key != specialKey || got.Meta["source"] != "unit" {
		t.Fatalf("warm Lookup = (%+v, ok=%v, err=%v)", got, ok, err)
	}

	// Conflicting digest -> ErrStoreConflict + O_EXCL quarantine file, preserving active record.
	p2 := json.RawMessage(`{"v":2}`)
	d2, _ := mcpgw.CanonicalJSONDigest(p2)
	if err := store2.Put(ctx, "snapshots", specialKey, mcpgw.StoreEntry{
		Digest:  d2,
		Payload: p2,
	}); !errors.Is(err, mcpgw.ErrStoreConflict) {
		t.Fatalf("conflicting Put = %v, want ErrStoreConflict", err)
	}
	qDir := filepath.Join(root, "snapshots", "quarantine")
	qFiles, err := os.ReadDir(qDir)
	if err != nil || len(qFiles) != 1 {
		t.Fatalf("quarantine files = (%d, %v), want 1", len(qFiles), err)
	}

	// Revoke -> Lookup misses, LookupRaw reports tombstone + revokeReason,
	// and subsequent Put (even with matching digest d1!) returns ErrStoreConflict (no silent resurrection).
	if err := store2.Revoke(ctx, "snapshots", specialKey, "stale-fixture"); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if _, ok, err := store2.Lookup(ctx, "snapshots", specialKey); err != nil || ok {
		t.Fatalf("Lookup after Revoke = (ok=%v, err=%v), want miss", ok, err)
	}
	rawEntry, ok, err := store2.LookupRaw(ctx, "snapshots", specialKey)
	if err != nil || !ok || !rawEntry.Revoked || rawEntry.Meta["revokeReason"] != "stale-fixture" {
		t.Fatalf("LookupRaw after Revoke = (%+v, ok=%v, err=%v)", rawEntry, ok, err)
	}
	if err := store2.Put(ctx, "snapshots", specialKey, mcpgw.StoreEntry{
		Digest:  d1,
		Payload: p1,
	}); !errors.Is(err, mcpgw.ErrStoreConflict) {
		t.Fatalf("Put after Revoke = %v, want ErrStoreConflict", err)
	}
	qFiles, err = os.ReadDir(qDir)
	if err != nil || len(qFiles) != 2 {
		t.Fatalf("quarantine files after anti-resurrection = (%d, %v), want 2", len(qFiles), err)
	}

	// Pre-revoking a never-written key creates a tombstone that also blocks future Put resurrection.
	if err := store2.Revoke(ctx, "snapshots", "pre-revoked-key", "preemptive"); err != nil {
		t.Fatalf("preemptive Revoke: %v", err)
	}
	if err := store2.Put(ctx, "snapshots", "pre-revoked-key", mcpgw.StoreEntry{
		Digest:  d1,
		Payload: p1,
	}); !errors.Is(err, mcpgw.ErrStoreConflict) {
		t.Fatalf("Put on pre-revoked key = %v, want ErrStoreConflict", err)
	}
}

func TestFSStoreMultiProcessHelper(t *testing.T) {
	root := os.Getenv("FSSTORE_MP_ROOT")
	if root == "" {
		return
	}
	workerID := os.Getenv("FSSTORE_MP_WORKER")
	mode := os.Getenv("FSSTORE_MP_MODE")

	store, err := fsstore.Open(root)
	if err != nil {
		t.Fatalf("helper Open: %v", err)
	}
	ctx := context.Background()

	switch mode {
	case "conflict":
		payload := json.RawMessage(fmt.Sprintf(`{"worker":%q}`, workerID))
		digest, err := mcpgw.CanonicalJSONDigest(payload)
		if err != nil {
			t.Fatalf("digest: %v", err)
		}
		err = store.Put(ctx, "mp-ns", "shared-conflict-key", mcpgw.StoreEntry{
			Digest:  digest,
			Payload: payload,
		})
		if err != nil && !errors.Is(err, mcpgw.ErrStoreConflict) {
			t.Fatalf("unexpected Put error in worker %s: %v", workerID, err)
		}
	case "revoke-race":
		if workerID == "0" {
			if err := store.Revoke(ctx, "mp-ns", "revoked-key", "mp-revoke"); err != nil {
				t.Fatalf("helper Revoke: %v", err)
			}
			return
		}
		payload := json.RawMessage(`{"same":"value"}`)
		digest, _ := mcpgw.CanonicalJSONDigest(payload)
		err := store.Put(ctx, "mp-ns", "revoked-key", mcpgw.StoreEntry{
			Digest:  digest,
			Payload: payload,
		})
		if err != nil && !errors.Is(err, mcpgw.ErrStoreConflict) {
			t.Fatalf("unexpected Put error in revoke-race worker %s: %v", workerID, err)
		}
	default:
		t.Fatalf("unknown FSSTORE_MP_MODE %q", mode)
	}
}

func TestFSStoreMultiProcessFlockAndQuarantineUniqueness(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "mp-store")
	const workers = 6

	runWorkers := func(mode string) {
		var wg sync.WaitGroup
		errs := make(chan error, workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				cmd := exec.Command(os.Args[0], "-test.run=^TestFSStoreMultiProcessHelper$")
				cmd.Env = append(os.Environ(),
					"FSSTORE_MP_ROOT="+root,
					fmt.Sprintf("FSSTORE_MP_WORKER=%d", id),
					"FSSTORE_MP_MODE="+mode,
				)
				if out, err := cmd.CombinedOutput(); err != nil {
					errs <- fmt.Errorf("worker %d (%s) failed: %w\n%s", id, mode, err, string(out))
				}
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
	}

	// 1. 6 separate OS processes race distinct digests on the same key:
	// exactly 1 wins the active entry and 5 write distinct O_EXCL quarantine files.
	runWorkers("conflict")

	store, err := fsstore.Open(root)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	winner, ok, err := store.Lookup(ctx, "mp-ns", "shared-conflict-key")
	if err != nil || !ok || winner.Digest == "" {
		t.Fatalf("winner Lookup = (%+v, ok=%v, err=%v)", winner, ok, err)
	}
	qFiles, err := os.ReadDir(filepath.Join(root, "mp-ns", "quarantine"))
	if err != nil || len(qFiles) != workers-1 {
		t.Fatalf("quarantine count = %d (err=%v), want %d", len(qFiles), err, workers-1)
	}
	for _, qf := range qFiles {
		raw, err := os.ReadFile(filepath.Join(root, "mp-ns", "quarantine", qf.Name()))
		if err != nil {
			t.Fatalf("read quarantine file %s: %v", qf.Name(), err)
		}
		var qe mcpgw.StoreEntry
		if err := json.Unmarshal(raw, &qe); err != nil {
			t.Fatalf("corrupt JSON in quarantine file %s: %v", qf.Name(), err)
		}
	}

	// 2. Multi-process Revoke + Put race: after worker 0 revokes (and even if another
	// worker ran before/after), a final Revoke guarantees the key cannot remain live
	// and all JSON files remain untorn.
	runWorkers("revoke-race")
	rawRev, ok, err := store.LookupRaw(ctx, "mp-ns", "revoked-key")
	if err != nil || !ok {
		t.Fatalf("LookupRaw(revoked-key) = (%+v, ok=%v, err=%v)", rawRev, ok, err)
	}
	if !rawRev.Revoked {
		t.Fatalf("expected revoked-key to stay revoked (no silent resurrection across processes), got %+v", rawRev)
	}
	if _, live, err := store.Lookup(ctx, "mp-ns", "revoked-key"); err != nil || live {
		t.Fatalf("Lookup(revoked-key) = (live=%v, err=%v), want miss", live, err)
	}
}
