package fsstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw/fsstore"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw/storetest"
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

func TestFSStoreConformance(t *testing.T) {
	storetest.RunConformance(t, func(t *testing.T) mcpgw.Store {
		s, err := fsstore.Open(filepath.Join(t.TempDir(), "conf"))
		if err != nil {
			t.Fatalf("fsstore.Open: %v", err)
		}
		return s
	})
	storetest.RunPersistentConformance(t, func(t *testing.T, root string) mcpgw.Store {
		s, err := fsstore.Open(root)
		if err != nil {
			t.Fatalf("fsstore.Open(%s): %v", root, err)
		}
		return s
	})
}

func TestFSStoreLegacyReadCorruptionAndDigestModes(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "modes")

	store, err := fsstore.Open(root)
	if err != nil {
		t.Fatalf("fsstore.Open: %v", err)
	}

	// 1. Exact on-disk encoding preserves HTML characters unescaped in metadata and exact bytes in payload.
	htmlPayload := json.RawMessage("{\n  \"expr\": \"a < b && c > d\"\n}")
	htmlDigest, err := mcpgw.CanonicalJSONDigest(htmlPayload)
	if err != nil {
		t.Fatalf("CanonicalJSONDigest: %v", err)
	}
	if err := store.Put(ctx, "exact", "html-key", mcpgw.StoreEntry{
		Digest:  htmlDigest,
		Payload: htmlPayload,
		Meta:    map[string]string{"note": "<tag>&val</tag>"},
	}); err != nil {
		t.Fatalf("Put html-key: %v", err)
	}
	sum := sha256.Sum256([]byte("html-key"))
	hexKey := hex.EncodeToString(sum[:])
	entryPath := filepath.Join(root, "exact", hexKey[:2], hexKey+".json")
	onDisk, err := os.ReadFile(entryPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", entryPath, err)
	}
	if strings.Contains(string(onDisk), `\u003c`) || !strings.Contains(string(onDisk), `<tag>&val</tag>`) {
		t.Fatalf("expected SetEscapeHTML(false) on disk, got %s", string(onDisk))
	}

	// 2. Legacy entry file without payloadB64 loads cleanly and verifies digest.
	legacyKey := "legacy-key"
	legacySum := sha256.Sum256([]byte(legacyKey))
	legacyHex := hex.EncodeToString(legacySum[:])
	legacyDir := filepath.Join(root, "exact", legacyHex[:2])
	if err := os.MkdirAll(legacyDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	legacyPayload := json.RawMessage(`{"legacy":true}`)
	legacyDigest, _ := mcpgw.CanonicalJSONDigest(legacyPayload)
	legacyRaw := fmt.Sprintf(`{"namespace":"exact","key":%q,"digest":%q,"payload":%s}`+"\n", legacyKey, legacyDigest, string(legacyPayload))
	legacyPath := filepath.Join(legacyDir, legacyHex+".json")
	if err := os.WriteFile(legacyPath, []byte(legacyRaw), 0o600); err != nil {
		t.Fatalf("WriteFile legacy: %v", err)
	}
	gotLegacy, ok, err := store.Lookup(ctx, "exact", legacyKey)
	if err != nil || !ok || string(gotLegacy.Payload) != string(legacyPayload) {
		t.Fatalf("Lookup legacy = (%+v, ok=%v, err=%v)", gotLegacy, ok, err)
	}

	// 3. On-disk payload corruption triggers ErrStoreDigestMismatch on Lookup and LookupRaw.
	corruptRaw := fmt.Sprintf(`{"namespace":"exact","key":%q,"digest":%q,"payload":{"legacy":false}}`+"\n", legacyKey, legacyDigest)
	if err := os.WriteFile(legacyPath, []byte(corruptRaw), 0o600); err != nil {
		t.Fatalf("WriteFile corrupt: %v", err)
	}
	if _, _, err := store.Lookup(ctx, "exact", legacyKey); !errors.Is(err, mcpgw.ErrStoreDigestMismatch) {
		t.Fatalf("Lookup corrupt = %v, want ErrStoreDigestMismatch", err)
	}
	if _, _, err := store.LookupRaw(ctx, "exact", legacyKey); !errors.Is(err, mcpgw.ErrStoreDigestMismatch) {
		t.Fatalf("LookupRaw corrupt = %v, want ErrStoreDigestMismatch", err)
	}

	// 4. RawSHA256Digest verifies exact byte SHA-256 rather than canonical JSON equivalence.
	rawRoot := filepath.Join(t.TempDir(), "raw-sha")
	rawStore, err := fsstore.Open(rawRoot, fsstore.WithDigestFunc(fsstore.RawSHA256Digest))
	if err != nil {
		t.Fatalf("Open RawSHA256Digest: %v", err)
	}
	exactBytes := []byte("  {\"b\": 1, \"a\": 2}\n")
	rawDigest, _ := fsstore.RawSHA256Digest(exactBytes)
	canonDigest, _ := mcpgw.CanonicalJSONDigest(exactBytes)
	if err := rawStore.Put(ctx, "raw", "k1", mcpgw.StoreEntry{
		Digest:  canonDigest,
		Payload: exactBytes,
	}); !errors.Is(err, mcpgw.ErrStoreDigestMismatch) {
		t.Fatalf("RawSHA256Digest Put with canonical digest = %v, want ErrStoreDigestMismatch", err)
	}
	if err := rawStore.Put(ctx, "raw", "k1", mcpgw.StoreEntry{
		Digest:  rawDigest,
		Payload: exactBytes,
	}); err != nil {
		t.Fatalf("RawSHA256Digest Put = %v", err)
	}
	gotRaw, ok, err := rawStore.Lookup(ctx, "raw", "k1")
	if err != nil || !ok || !bytes.Equal(gotRaw.Payload, exactBytes) {
		t.Fatalf("RawSHA256Digest Lookup = (%q, ok=%v, err=%v)", string(gotRaw.Payload), ok, err)
	}

	// 5. OpaqueDigest accepts caller-supplied opaque version tags without payload hashing.
	opaqueRoot := filepath.Join(t.TempDir(), "opaque")
	opaqueStore, err := fsstore.Open(opaqueRoot, fsstore.WithDigestFunc(fsstore.OpaqueDigest))
	if err != nil {
		t.Fatalf("Open OpaqueDigest: %v", err)
	}
	if err := opaqueStore.Put(ctx, "opaque", "k1", mcpgw.StoreEntry{
		Digest:  "etag-v1",
		Payload: []byte(`{"ok":true}`),
	}); err != nil {
		t.Fatalf("OpaqueDigest Put = %v", err)
	}
	gotOpaque, ok, err := opaqueStore.Lookup(ctx, "opaque", "k1")
	if err != nil || !ok || gotOpaque.Digest != "etag-v1" {
		t.Fatalf("OpaqueDigest Lookup = (%+v, ok=%v, err=%v)", gotOpaque, ok, err)
	}
}

func TestFSStoreLeaseContentionRenewalExpiryAndCrashRecovery(t *testing.T) {
	if os.Getenv("FSSTORE_CRASH_LEASE_HELPER") == "1" {
		root := os.Getenv("FSSTORE_CRASH_LEASE_ROOT")
		ready := os.Getenv("FSSTORE_CRASH_LEASE_READY")
		s, err := fsstore.Open(root)
		if err != nil {
			os.Exit(2)
		}
		_, err = s.AcquireLease(context.Background(), "leases", "crash-key", 30*time.Second)
		if err != nil {
			os.Exit(3)
		}
		_ = os.WriteFile(ready, []byte("ok"), 0o600)
		time.Sleep(100 * time.Millisecond)
		os.Exit(1) // Leave fd open at process death so kernel releases flock immediately.
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	root := filepath.Join(t.TempDir(), "leases")
	s1, err := fsstore.Open(root)
	if err != nil {
		t.Fatalf("Open s1: %v", err)
	}
	s2, err := fsstore.Open(root)
	if err != nil {
		t.Fatalf("Open s2: %v", err)
	}

	// 1. Exclusive contention + renewal + release.
	l1, err := s1.AcquireLease(ctx, "leases", "k1", 500*time.Millisecond)
	if err != nil || l1.Owner() == "" {
		t.Fatalf("AcquireLease l1: %v", err)
	}
	if _, ok, err := s2.TryAcquireLease(ctx, "leases", "k1", 500*time.Millisecond); err != nil || ok {
		t.Fatalf("TryAcquireLease while held = (ok=%v, err=%v), want false", ok, err)
	}
	prevExp := l1.ExpiresAt()
	time.Sleep(15 * time.Millisecond)
	if err := l1.Renew(time.Second); err != nil || !l1.ExpiresAt().After(prevExp) {
		t.Fatalf("Renew l1 = %v (exp %v vs %v)", err, l1.ExpiresAt(), prevExp)
	}
	if err := l1.Release(); err != nil {
		t.Fatalf("Release l1: %v", err)
	}
	if err := l1.Release(); err != nil {
		t.Fatalf("idempotent second Release l1: %v", err)
	}
	if err := l1.Renew(time.Second); !errors.Is(err, fsstore.ErrLeaseExpired) {
		t.Fatalf("Renew after Release = %v, want ErrLeaseExpired", err)
	}

	// 2. Hung-but-alive TTL expiration replacement fences the stale holder.
	hungLease, err := s1.AcquireLease(ctx, "leases", "ttl-key", 60*time.Millisecond)
	if err != nil {
		t.Fatalf("AcquireLease hungLease: %v", err)
	}
	defer func() { _ = hungLease.Release() }()
	time.Sleep(90 * time.Millisecond)

	reclaimed, ok, err := s2.TryAcquireLease(ctx, "leases", "ttl-key", time.Second)
	if err != nil || !ok {
		t.Fatalf("TryAcquireLease after TTL expiry = (ok=%v, err=%v), want true", ok, err)
	}
	// Stale hungLease cannot Renew or unlink the replacement lease's file.
	if err := hungLease.Renew(time.Second); !errors.Is(err, fsstore.ErrLeaseExpired) {
		t.Fatalf("stale hungLease.Renew = %v, want ErrLeaseExpired", err)
	}
	_ = hungLease.Release()
	if err := reclaimed.Renew(time.Second); err != nil {
		t.Fatalf("reclaimed.Renew after stale Release = %v, want nil", err)
	}
	if err := reclaimed.Release(); err != nil {
		t.Fatalf("reclaimed.Release: %v", err)
	}

	// 3. Subprocess crash recovery via kernel flock release well before 30s TTL.
	readyPath := filepath.Join(t.TempDir(), "crash-ready")
	cmd := exec.Command(os.Args[0], "-test.run=^TestFSStoreLeaseContentionRenewalExpiryAndCrashRecovery$")
	cmd.Env = append(os.Environ(),
		"FSSTORE_CRASH_LEASE_HELPER=1",
		"FSSTORE_CRASH_LEASE_ROOT="+root,
		"FSSTORE_CRASH_LEASE_READY="+readyPath,
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("Start helper: %v", err)
	}
	for {
		if _, err := os.Stat(readyPath); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("timed out waiting for crash helper lease")
		}
		time.Sleep(10 * time.Millisecond)
	}
	start := time.Now()
	recovered, err := s2.AcquireLease(ctx, "leases", "crash-key", time.Second)
	_ = cmd.Wait()
	if err != nil {
		t.Fatalf("AcquireLease after helper crash: %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("AcquireLease after crash took %v, expected immediate flock release", time.Since(start))
	}
	_ = recovered.Release()
}
