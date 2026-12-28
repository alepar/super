// Package fsstore provides an optional multi-process-safe, SHA-256 content-addressed
// filesystem implementation of mcpgw.Store using syscall.Flock and atomic renames.
// It has zero dependencies on wf or harness.
package fsstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

const numStripes = 64

// DigestFunc computes the expected StoreEntry.Digest for non-empty payload bytes.
type DigestFunc func(payload []byte) (string, error)

// CanonicalJSONDigest computes the canonical SHA-256 JSON digest via mcpgw.CanonicalJSONDigest.
// This is the default DigestFunc used by Open.
func CanonicalJSONDigest(payload []byte) (string, error) {
	return mcpgw.CanonicalJSONDigest(json.RawMessage(payload))
}

// RawSHA256Digest computes the lowercase hex SHA-256 digest over exact payload bytes.
func RawSHA256Digest(payload []byte) (string, error) {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

// OpaqueDigest disables payload digest verification when passed to WithDigestFunc.
var OpaqueDigest DigestFunc

type storeConfig struct {
	digestFn DigestFunc
}

// Option configures a Store opened via Open.
type Option func(*storeConfig)

// WithDigestFunc configures the payload digest verification function used on Put
// and Lookup/LookupRaw when len(entry.Payload) > 0. Pass OpaqueDigest (or nil)
// to disable payload digest verification.
func WithDigestFunc(fn DigestFunc) Option {
	return func(cfg *storeConfig) {
		cfg.digestFn = fn
	}
}

// Store persists content-addressed mcpgw.StoreEntry records on disk without
// startup directory scans, preserving exact payload bytes via base64 framing.
// Revoked keys leave permanent anti-resurrection tombstones; replacing a
// revoked answer uses a versioned namespace (e.g. "ns-v2") or a generation-
// tagged key.
type Store struct {
	root     string
	digestFn DigestFunc
	stripes  [numStripes]sync.Mutex
}

var _ mcpgw.Store = (*Store)(nil)

// Open initializes a Store rooted at rootDir (creating rootDir 0700 if absent)
// with zero startup directory scanning. By default, non-empty payloads are
// verified against CanonicalJSONDigest on both Put and Lookup.
func Open(rootDir string, opts ...Option) (*Store, error) {
	if rootDir == "" {
		return nil, errors.New("fsstore: empty root directory")
	}
	cfg := storeConfig{
		digestFn: CanonicalJSONDigest,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	clean := filepath.Clean(rootDir)
	if err := os.MkdirAll(clean, 0o700); err != nil {
		return nil, err
	}
	return &Store{
		root:     clean,
		digestFn: cfg.digestFn,
	}, nil
}

func validateNamespaceAndKey(namespace, key string) error {
	if err := form.CheckMCPStoreNamespace(namespace); err != nil {
		return fmt.Errorf("%w: %w", mcpgw.ErrStoreInvalidKey, err)
	}
	if key == "" || !utf8.ValidString(key) {
		return fmt.Errorf("%w: invalid key", mcpgw.ErrStoreInvalidKey)
	}
	return nil
}

func hashKey(key string) (sum [32]byte, hexKey string, shard string) {
	sum = sha256.Sum256([]byte(key))
	hexKey = hex.EncodeToString(sum[:])
	shard = hexKey[:2]
	return sum, hexKey, shard
}

func (s *Store) pathsFor(namespace, hexKey, shard string) (shardDir, entryPath, lockPath, quarantineDir string) {
	nsDir := filepath.Join(s.root, namespace)
	shardDir = filepath.Join(nsDir, shard)
	entryPath = filepath.Join(shardDir, hexKey+".json")
	lockPath = filepath.Join(shardDir, hexKey+".lock")
	quarantineDir = filepath.Join(nsDir, "quarantine")
	return shardDir, entryPath, lockPath, quarantineDir
}

func cloneStoreEntry(e mcpgw.StoreEntry) mcpgw.StoreEntry {
	cp := e
	cp.Payload = slices.Clone(e.Payload)
	cp.Meta = maps.Clone(e.Meta)
	return cp
}

func (s *Store) withKeyLock(shardDir, lockPath string, stripeIdx uint8, fn func() error) error {
	mu := &s.stripes[int(stripeIdx)%numStripes]
	mu.Lock()
	defer mu.Unlock()

	if err := os.MkdirAll(shardDir, 0o700); err != nil {
		return err
	}
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lf.Close()

	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer func() {
		_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
	}()
	return fn()
}

type diskStoreEntry struct {
	Namespace  string            `json:"namespace,omitempty"`
	Key        string            `json:"key,omitempty"`
	Digest     string            `json:"digest"`
	PayloadB64 string            `json:"payloadB64,omitempty"`
	Payload    json.RawMessage   `json:"payload,omitempty"` // legacy read fallback only; never populated on write
	CreatedAt  time.Time         `json:"createdAt,omitzero"`
	Revoked    bool              `json:"revoked,omitempty"`
	RevokedAt  time.Time         `json:"revokedAt,omitzero"`
	Meta       map[string]string `json:"meta,omitempty"`
}

func marshalDiskStoreEntry(entry mcpgw.StoreEntry) ([]byte, error) {
	disk := diskStoreEntry{
		Namespace: entry.Namespace,
		Key:       entry.Key,
		Digest:    entry.Digest,
		CreatedAt: entry.CreatedAt,
		Revoked:   entry.Revoked,
		RevokedAt: entry.RevokedAt,
		Meta:      entry.Meta,
	}
	if len(entry.Payload) > 0 {
		disk.PayloadB64 = base64.StdEncoding.EncodeToString(entry.Payload)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(disk); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (s *Store) verifyEntryDigest(entry mcpgw.StoreEntry) error {
	if s.digestFn == nil || len(entry.Payload) == 0 {
		return nil
	}
	want, err := s.digestFn(entry.Payload)
	if err != nil {
		return fmt.Errorf("%w: %w", mcpgw.ErrStoreDigestMismatch, err)
	}
	if subtle.ConstantTimeCompare([]byte(entry.Digest), []byte(want)) != 1 {
		return fmt.Errorf("%w: got %q, want %q", mcpgw.ErrStoreDigestMismatch, entry.Digest, want)
	}
	return nil
}

func readEntryFile(path string) (mcpgw.StoreEntry, bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return mcpgw.StoreEntry{}, false, nil
		}
		return mcpgw.StoreEntry{}, false, err
	}
	var disk diskStoreEntry
	if err := json.Unmarshal(raw, &disk); err != nil {
		return mcpgw.StoreEntry{}, false, fmt.Errorf("fsstore: decode %s: %w", path, err)
	}
	var payload json.RawMessage
	if disk.PayloadB64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(disk.PayloadB64)
		if err != nil {
			return mcpgw.StoreEntry{}, false, fmt.Errorf("fsstore: decode payloadB64 in %s: %w", path, err)
		}
		payload = json.RawMessage(decoded)
	} else if len(disk.Payload) > 0 {
		payload = slices.Clone(disk.Payload)
	}
	entry := mcpgw.StoreEntry{
		Namespace: disk.Namespace,
		Key:       disk.Key,
		Digest:    disk.Digest,
		Payload:   payload,
		CreatedAt: disk.CreatedAt,
		Revoked:   disk.Revoked,
		RevokedAt: disk.RevokedAt,
		Meta:      disk.Meta,
	}
	return entry, true, nil
}

func writeAtomicEntry(shardDir, entryPath string, entry mcpgw.StoreEntry) error {
	raw, err := marshalDiskStoreEntry(entry)
	if err != nil {
		return err
	}

	tmp, err := os.CreateTemp(shardDir, ".entry-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, entryPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func writeQuarantineExcl(quarantineDir, hexKey string, entry mcpgw.StoreEntry) error {
	if err := os.MkdirAll(quarantineDir, 0o700); err != nil {
		return err
	}
	raw, err := marshalDiskStoreEntry(entry)
	if err != nil {
		return err
	}

	for attempt := 0; attempt < 32; attempt++ {
		var nonce [8]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return err
		}
		ts := strconv.FormatInt(time.Now().UTC().UnixNano(), 10)
		name := hexKey + "-" + ts + "-" + hex.EncodeToString(nonce[:]) + ".json"
		qPath := filepath.Join(quarantineDir, name)
		f, err := os.OpenFile(qPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			if errors.Is(err, os.ErrExist) {
				continue
			}
			return err
		}
		_, writeErr := f.Write(raw)
		syncErr := f.Sync()
		closeErr := f.Close()
		if writeErr != nil {
			_ = os.Remove(qPath)
			return writeErr
		}
		if syncErr != nil {
			_ = os.Remove(qPath)
			return syncErr
		}
		return closeErr
	}
	return errors.New("fsstore: exhausted quarantine O_EXCL attempts")
}

// Lookup performs an O(1) read of (namespace, key), returning (StoreEntry{}, false, nil)
// when the key is absent or has been revoked.
func (s *Store) Lookup(ctx context.Context, namespace, key string) (mcpgw.StoreEntry, bool, error) {
	entry, found, err := s.LookupRaw(ctx, namespace, key)
	if err != nil || !found || entry.Revoked {
		return mcpgw.StoreEntry{}, false, err
	}
	return entry, true, nil
}

// LookupRaw performs an O(1) read of (namespace, key), returning revoked
// tombstone entries explicitly when present on disk.
func (s *Store) LookupRaw(ctx context.Context, namespace, key string) (mcpgw.StoreEntry, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return mcpgw.StoreEntry{}, false, ctx.Err()
	}
	if err := validateNamespaceAndKey(namespace, key); err != nil {
		return mcpgw.StoreEntry{}, false, err
	}
	_, hexKey, shard := hashKey(key)
	_, entryPath, _, _ := s.pathsFor(namespace, hexKey, shard)

	entry, found, err := readEntryFile(entryPath)
	if err != nil || !found {
		return mcpgw.StoreEntry{}, false, err
	}
	if entry.Key != key {
		return mcpgw.StoreEntry{}, false, fmt.Errorf("%w: stored key mismatch", mcpgw.ErrStoreConflict)
	}
	if !entry.Revoked {
		if err := s.verifyEntryDigest(entry); err != nil {
			return mcpgw.StoreEntry{}, false, err
		}
	}
	return cloneStoreEntry(entry), true, nil
}

// Put atomically stores entry under (namespace, key).
//   - If an unrevoked entry with the identical Digest already exists, Put succeeds idempotently.
//   - If a revoked entry exists (even with the same Digest) or an unrevoked entry
//     with a different Digest exists, Put records the attempted entry under
//     <root>/<namespace>/quarantine/ using O_EXCL without overwriting the active
//     record and returns mcpgw.ErrStoreConflict.
func (s *Store) Put(ctx context.Context, namespace, key string, entry mcpgw.StoreEntry) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if err := validateNamespaceAndKey(namespace, key); err != nil {
		return err
	}
	if entry.Namespace != "" && entry.Namespace != namespace {
		return fmt.Errorf("%w: entry namespace %q != %q", mcpgw.ErrStoreInvalidKey, entry.Namespace, namespace)
	}
	if entry.Key != "" && entry.Key != key {
		return fmt.Errorf("%w: entry key %q != %q", mcpgw.ErrStoreInvalidKey, entry.Key, key)
	}
	if entry.Digest == "" {
		return fmt.Errorf("%w: empty entry digest", mcpgw.ErrStoreInvalidKey)
	}
	if err := s.verifyEntryDigest(entry); err != nil {
		return err
	}

	toWrite := cloneStoreEntry(entry)
	toWrite.Namespace = namespace
	toWrite.Key = key
	toWrite.Revoked = false
	toWrite.RevokedAt = time.Time{}
	if toWrite.CreatedAt.IsZero() {
		toWrite.CreatedAt = time.Now().UTC()
	}

	sum, hexKey, shard := hashKey(key)
	shardDir, entryPath, lockPath, quarantineDir := s.pathsFor(namespace, hexKey, shard)

	return s.withKeyLock(shardDir, lockPath, sum[0], func() error {
		existing, found, err := readEntryFile(entryPath)
		if err != nil {
			return err
		}
		if found {
			if existing.Key != key || existing.Revoked || existing.Digest != toWrite.Digest {
				if qErr := writeQuarantineExcl(quarantineDir, hexKey, toWrite); qErr != nil {
					return qErr
				}
				return mcpgw.ErrStoreConflict
			}
			return nil
		}
		return writeAtomicEntry(shardDir, entryPath, toWrite)
	})
}

// Revoke atomically marks (namespace, key) as revoked with reason so subsequent
// Lookup calls miss and subsequent Put calls refuse silent resurrection with
// mcpgw.ErrStoreConflict. Tombstones are permanent anti-resurrection guards; to
// replace a revoked answer, write under a new versioned namespace (e.g. "ns-v2")
// or a generation-versioned key.
func (s *Store) Revoke(ctx context.Context, namespace, key, reason string) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if err := validateNamespaceAndKey(namespace, key); err != nil {
		return err
	}

	sum, hexKey, shard := hashKey(key)
	shardDir, entryPath, lockPath, _ := s.pathsFor(namespace, hexKey, shard)

	return s.withKeyLock(shardDir, lockPath, sum[0], func() error {
		existing, found, err := readEntryFile(entryPath)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		var updated mcpgw.StoreEntry
		if found {
			updated = cloneStoreEntry(existing)
		} else {
			updated = mcpgw.StoreEntry{
				Namespace: namespace,
				Key:       key,
				CreatedAt: now,
			}
		}
		updated.Namespace = namespace
		updated.Key = key
		updated.Revoked = true
		updated.RevokedAt = now
		if updated.Meta == nil {
			updated.Meta = make(map[string]string, 1)
		}
		if reason != "" {
			updated.Meta["revokeReason"] = reason
		}
		return writeAtomicEntry(shardDir, entryPath, updated)
	})
}
