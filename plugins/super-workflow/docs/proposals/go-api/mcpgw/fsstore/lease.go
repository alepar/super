package fsstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

const defaultAcquireLeasePoll = 25 * time.Millisecond

// ErrLeaseExpired indicates a lease was already released or superseded after TTL expiration.
var ErrLeaseExpired = errors.New("fsstore: lease expired or released")

var _ mcpgw.LeaseStore = (*Store)(nil)

type diskLeaseMeta struct {
	Owner      string    `json:"owner"`
	PID        int       `json:"pid"`
	AcquiredAt time.Time `json:"acquiredAt"`
	ExpiresAt  time.Time `json:"expiresAt"`
}

// Lease holds an open, exclusively flocked per-key lease file descriptor so an
// abrupt process crash (SIGKILL, OOM, os.Exit) immediately releases the OS lock
// for waiting peers, while ExpiresAt bounds hung-but-alive holders.
type Lease struct {
	store      *Store
	shardDir   string
	lockPath   string
	leasePath  string
	stripeIdx  uint8
	owner      string
	acquiredAt time.Time

	mu        sync.Mutex
	f         *os.File
	expiresAt time.Time
	released  bool
}

var _ mcpgw.LeaseHandle = (*Lease)(nil)

func (s *Store) leasePathFor(namespace, hexKey, shard string) string {
	return filepath.Join(s.root, namespace, shard, hexKey+".lease")
}

func mintLeaseOwner() (string, error) {
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func writeLeaseMeta(f *os.File, meta diskLeaseMeta) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(meta); err != nil {
		return err
	}
	if err := f.Truncate(0); err != nil {
		return err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		return err
	}
	return f.Sync()
}

func readLeaseMeta(f *os.File) (diskLeaseMeta, bool) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return diskLeaseMeta{}, false
	}
	raw, err := io.ReadAll(io.LimitReader(f, 64<<10))
	if err != nil || len(bytes.TrimSpace(raw)) == 0 {
		return diskLeaseMeta{}, false
	}
	var meta diskLeaseMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return diskLeaseMeta{}, false
	}
	return meta, true
}

func isFlockWouldBlock(err error) bool {
	return errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN)
}

func (s *Store) tryAcquireConcreteLease(ctx context.Context, namespace, key string, ttl time.Duration) (*Lease, bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	if err := validateNamespaceAndKey(namespace, key); err != nil {
		return nil, false, err
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	owner, err := mintLeaseOwner()
	if err != nil {
		return nil, false, err
	}

	sum, hexKey, shard := hashKey(key)
	shardDir, _, lockPath, _ := s.pathsFor(namespace, hexKey, shard)
	leasePath := s.leasePathFor(namespace, hexKey, shard)

	var acquired *Lease
	err = s.withKeyLock(shardDir, lockPath, sum[0], func() error {
		lf, openErr := os.OpenFile(leasePath, os.O_CREATE|os.O_RDWR, 0o600)
		if openErr != nil {
			return openErr
		}
		now := time.Now().UTC()
		flockErr := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if flockErr == nil {
			expires := now.Add(ttl)
			meta := diskLeaseMeta{
				Owner:      owner,
				PID:        os.Getpid(),
				AcquiredAt: now,
				ExpiresAt:  expires,
			}
			if wErr := writeLeaseMeta(lf, meta); wErr != nil {
				_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
				_ = lf.Close()
				return wErr
			}
			runtime.KeepAlive(lf)
			acquired = &Lease{
				store:      s,
				shardDir:   shardDir,
				lockPath:   lockPath,
				leasePath:  leasePath,
				stripeIdx:  sum[0],
				owner:      owner,
				acquiredAt: now,
				f:          lf,
				expiresAt:  expires,
			}
			return nil
		}
		if !isFlockWouldBlock(flockErr) {
			_ = lf.Close()
			return flockErr
		}

		// Another live fd holds flock on this inode; check whether its TTL has expired.
		meta, ok := readLeaseMeta(lf)
		_ = lf.Close()
		if !ok || meta.ExpiresAt.IsZero() || now.Before(meta.ExpiresAt) {
			return nil
		}

		// Hung-but-alive holder exceeded ExpiresAt: atomically replace the lease
		// inode with a freshly locked file under withKeyLock.
		tmp, tmpErr := os.CreateTemp(shardDir, ".lease-*.tmp")
		if tmpErr != nil {
			return tmpErr
		}
		tmpPath := tmp.Name()
		cleanupTmp := true
		defer func() {
			if cleanupTmp {
				_ = tmp.Close()
				_ = os.Remove(tmpPath)
			}
		}()
		if err := tmp.Chmod(0o600); err != nil {
			return err
		}
		if err := syscall.Flock(int(tmp.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			return err
		}
		expires := now.Add(ttl)
		newMeta := diskLeaseMeta{
			Owner:      owner,
			PID:        os.Getpid(),
			AcquiredAt: now,
			ExpiresAt:  expires,
		}
		if err := writeLeaseMeta(tmp, newMeta); err != nil {
			_ = syscall.Flock(int(tmp.Fd()), syscall.LOCK_UN)
			return err
		}
		if err := os.Rename(tmpPath, leasePath); err != nil {
			_ = syscall.Flock(int(tmp.Fd()), syscall.LOCK_UN)
			return err
		}
		cleanupTmp = false
		runtime.KeepAlive(tmp)
		acquired = &Lease{
			store:      s,
			shardDir:   shardDir,
			lockPath:   lockPath,
			leasePath:  leasePath,
			stripeIdx:  sum[0],
			owner:      owner,
			acquiredAt: now,
			f:          tmp,
			expiresAt:  expires,
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return acquired, acquired != nil, nil
}

// TryAcquireLease attempts a non-blocking cross-process exclusive lease on
// (namespace, key) for ttl, reclaiming immediately if a prior holder crashed
// (kernel flock released) or exceeded its TTL without renewal.
func (s *Store) TryAcquireLease(ctx context.Context, namespace, key string, ttl time.Duration) (mcpgw.LeaseHandle, bool, error) {
	lease, ok, err := s.tryAcquireConcreteLease(ctx, namespace, key, ttl)
	if err != nil || !ok {
		return nil, false, err
	}
	return lease, true, nil
}

// AcquireLease blocks until an exclusive cross-process lease on (namespace, key)
// is acquired or ctx is cancelled.
func (s *Store) AcquireLease(ctx context.Context, namespace, key string, ttl time.Duration) (*Lease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	poll := defaultAcquireLeasePoll
	if ttl > 0 && ttl/4 < poll {
		poll = max(time.Millisecond, ttl/4)
	}
	for {
		lease, ok, err := s.tryAcquireConcreteLease(ctx, namespace, key, ttl)
		if err != nil {
			return nil, err
		}
		if ok {
			return lease, nil
		}
		t := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-t.C:
		}
	}
}

// Owner returns the cryptographic token minted for this lease holder.
func (l *Lease) Owner() string {
	if l == nil {
		return ""
	}
	return l.owner
}

// ExpiresAt returns the lease's current UTC expiration timestamp.
func (l *Lease) ExpiresAt() time.Time {
	if l == nil {
		return time.Time{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.expiresAt
}

// Renew extends the lease expiration by ttl from now, returning ErrLeaseExpired
// if the lease has already been released or was superseded after TTL expiration.
func (l *Lease) Renew(ttl time.Duration) error {
	if l == nil {
		return ErrLeaseExpired
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released || l.f == nil {
		return ErrLeaseExpired
	}
	return l.store.withKeyLock(l.shardDir, l.lockPath, l.stripeIdx, func() error {
		fInfo, err := l.f.Stat()
		if err != nil {
			return ErrLeaseExpired
		}
		pInfo, err := os.Stat(l.leasePath)
		if err != nil || !os.SameFile(fInfo, pInfo) {
			return ErrLeaseExpired
		}
		now := time.Now().UTC()
		nextExp := now.Add(ttl)
		meta := diskLeaseMeta{
			Owner:      l.owner,
			PID:        os.Getpid(),
			AcquiredAt: l.acquiredAt,
			ExpiresAt:  nextExp,
		}
		if err := writeLeaseMeta(l.f, meta); err != nil {
			return err
		}
		runtime.KeepAlive(l.f)
		l.expiresAt = nextExp
		return nil
	})
}

// Release removes the active lease file (if still owned by this lease inode),
// unlocks the kernel flock, and closes the descriptor. Repeated calls return nil.
func (l *Lease) Release() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	if l.released || l.f == nil {
		l.mu.Unlock()
		return nil
	}
	l.released = true
	f := l.f
	l.f = nil
	l.mu.Unlock()

	var unlinkErr error
	_ = l.store.withKeyLock(l.shardDir, l.lockPath, l.stripeIdx, func() error {
		fInfo, err1 := f.Stat()
		pInfo, err2 := os.Stat(l.leasePath)
		if err1 == nil && err2 == nil && os.SameFile(fInfo, pInfo) {
			if rmErr := os.Remove(l.leasePath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				unlinkErr = rmErr
			}
		}
		return nil
	})
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	closeErr := f.Close()
	if unlinkErr != nil {
		return unlinkErr
	}
	return closeErr
}
