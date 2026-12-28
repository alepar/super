package wf

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"

	"github.com/alepar/super-workflow/docs/proposals/go-api/internal/safefs"
)

// Per-intent liveness locks (sw-sojf).
//
// Owns: distinguishing an external effect or inline command actively running
// outside the per-run lock from one whose process died before recording its
// effect_result. The owning process takes an exclusive flock on
// <run dir>/effects/<intent-seq>.lock while holding the run lock, releases the
// run lock during ApplyAt, and drops (and removes) the intent lock only after
// committing effect_result under the run lock. Because Go sets O_CLOEXEC on
// os.OpenFile and kernel flock works across PID namespaces on both Linux and
// macOS, a crash releases the lock immediately without PID inspection.
// Does not: replace the per-run lock or serialize two different intents.
// Extend by: nothing; applyAs owns acquisition and intentInFlight owns probing.

// lockSuspender is a journal whose held run lock can be released around slow
// external work (applyAs) and taken back into the same lease afterwards.
type lockSuspender interface {
	suspendLock(run RunID) (resume func() error, err error)
}

func intentLockPath(runDir string, seq int64) string {
	return filepath.Join(runDir, "effects", strconv.FormatInt(seq, 10)+".lock")
}

// acquireIntentLock takes an exclusive non-blocking flock on seq's intent lock
// file under runDir. Callers pass remove=true to release only after the
// intent's result has been committed (or the intent is no longer open) under
// the run lock; passing remove=false (e.g. when re-acquiring the run lock
// fails) drops the flock without unlinking so probes observe an unlocked file.
func acquireIntentLock(runDir string, seq int64) (release func(remove bool), err error) {
	p := intentLockPath(runDir, seq)
	dir, base, err := safefs.OpenParent(runDir, p, true, 0o755)
	if err != nil {
		return nil, err
	}
	f, err := dir.OpenFileNoFollow(base, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		_ = dir.Close()
		return nil, fmt.Errorf("intent %d lock: %w", seq, err)
	}
	released := false
	return func(remove bool) {
		if released {
			return
		}
		released = true
		if remove {
			_ = dir.Remove(base)
		}
		_ = f.Close()
		_ = dir.Close()
	}, nil
}

// intentLockHeld reports whether another open file description currently holds
// the exclusive flock on seq's intent lock file under runDir. Absent files and
// unlocked files (e.g. after the owning process died) return false.
func intentLockHeld(runDir string, seq int64) bool {
	if runDir == "" || seq <= 0 {
		return false
	}
	f, err := safefs.OpenFileNoFollow(runDir, intentLockPath(runDir, seq), os.O_RDWR, 0, 0)
	if err != nil {
		return false
	}
	defer f.Close()
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	return errors.Is(err, syscall.EWOULDBLOCK)
}

// removeStaleIntentLock best-effort removes an unlocked intent lock file once
// crash recovery or settlement has closed seq under the run lock.
func removeStaleIntentLock(runDir string, seq int64) {
	if runDir == "" || seq <= 0 {
		return
	}
	_ = safefs.Remove(runDir, intentLockPath(runDir, seq))
}

func (c *cycle) intentInFlight(seq int64) bool {
	return intentLockHeld(c.resultDir(), seq)
}
