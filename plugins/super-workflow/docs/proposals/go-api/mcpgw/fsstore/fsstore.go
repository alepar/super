// Package fsstore provides an optional multi-process-safe, SHA-256 content-addressed
// filesystem implementation of mcpgw.Store using syscall.Flock and atomic renames.
// It has zero dependencies on wf or harness.
package fsstore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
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

// Store persists content-addressed mcpgw.StoreEntry records on disk without
// startup directory scans.
type Store struct {
	root    string
	stripes [numStripes]sync.Mutex
}

var _ mcpgw.Store = (*Store)(nil)

// Open initializes a Store rooted at rootDir (creating rootDir 0700 if absent)
// with zero startup directory scanning.
func Open(rootDir string) (*Store, error) {
	if rootDir == "" {
		return nil, errors.New("fsstore: empty root directory")
	}
	clean := filepath.Clean(rootDir)
	if err := os.MkdirAll(clean, 0o700); err != nil {
		return nil, err
	}
	return &Store{root: clean}, nil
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

func readEntryFile(path string) (mcpgw.StoreEntry, bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return mcpgw.StoreEntry{}, false, nil
		}
		return mcpgw.StoreEntry{}, false, err
	}
	var entry mcpgw.StoreEntry
	if err := json.Unmarshal(raw, &entry); err != nil {
		return mcpgw.StoreEntry{}, false, fmt.Errorf("fsstore: decode %s: %w", path, err)
	}
	return entry, true, nil
}

func writeAtomicEntry(shardDir, entryPath string, entry mcpgw.StoreEntry) error {
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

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
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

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
// mcpgw.ErrStoreConflict.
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
