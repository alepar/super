// Package safefs provides root-anchored, no-follow filesystem operations for
// directories shared with sandboxed child processes.
package safefs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// ErrUnsafePath is returned when a path escapes its root, traverses a symlink
// below the root, or resolves to a non-regular file where a regular file is
// required.
var ErrUnsafePath = errors.New("unsafe path")

// ErrNotRealDir wraps ErrUnsafePath when a directory component below the root
// is a symlink or non-directory.
var ErrNotRealDir = fmt.Errorf("%w: not a real directory", ErrUnsafePath)

// ErrUnsupported is returned on platforms without openat-family syscalls.
var ErrUnsupported = errors.New("safefs: unsupported platform")

// Dir is an open, verified directory descriptor anchored beneath a trusted
// root. All methods operate strictly on single-component child names via *at
// syscalls without following symlinks.
type Dir struct {
	fd   int
	path string // diagnostic only; never passed to syscalls
}

// Path returns the diagnostic path associated with d when it was opened.
func (d *Dir) Path() string {
	if d == nil {
		return ""
	}
	return d.path
}

func validSingleName(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == '/' || c == filepath.Separator || c == 0 {
			return false
		}
	}
	return true
}

func splitRelComponents(rel string) ([]string, error) {
	if rel == "." {
		return nil, nil
	}
	if !filepath.IsLocal(rel) {
		return nil, ErrUnsafePath
	}
	var parts []string
	start := 0
	for i := 0; i <= len(rel); i++ {
		if i == len(rel) || rel[i] == filepath.Separator || rel[i] == '/' {
			part := rel[start:i]
			if !validSingleName(part) {
				return nil, ErrUnsafePath
			}
			parts = append(parts, part)
			start = i + 1
		}
	}
	return parts, nil
}

func relDepth(rel string) int {
	if rel == "." {
		return 0
	}
	n := 1
	for i := 0; i < len(rel); i++ {
		if rel[i] == filepath.Separator || rel[i] == '/' {
			n++
		}
	}
	return n
}

// resolveExistingPrefix resolves symlinks only on path and its existing
// ancestors, preserving any missing tail components without touching the
// filesystem below path.
func resolveExistingPrefix(path string) (string, error) {
	cur := filepath.Clean(path)
	var missing []string
	for {
		if _, err := os.Lstat(cur); err == nil {
			resolved, err := filepath.EvalSymlinks(cur)
			if err != nil {
				return "", err
			}
			for i := len(missing) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, missing[i])
			}
			return resolved, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		base := filepath.Base(cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", fmt.Errorf("no existing ancestor for %s", path)
		}
		missing = append(missing, base)
		cur = parent
	}
}

// relUnderRoot computes the trusted root path to open and the single-component
// traversal steps from that root to target. It never resolves symlinks on
// target or any component below root.
func relUnderRoot(root, target string) (openRoot string, parts []string, err error) {
	if root == "" || target == "" {
		return "", nil, fmt.Errorf("empty root or target: %w", ErrUnsafePath)
	}
	cRoot := filepath.Clean(root)
	cTarget := filepath.Clean(target)
	if filepath.IsAbs(cRoot) == filepath.IsAbs(cTarget) {
		if rel, rerr := filepath.Rel(cRoot, cTarget); rerr == nil && filepath.IsLocal(rel) {
			parts, err = splitRelComponents(rel)
			if err != nil {
				return "", nil, fmt.Errorf("%s: %w", target, err)
			}
			return cRoot, parts, nil
		}
	}
	absRoot, err := filepath.Abs(cRoot)
	if err != nil {
		return "", nil, err
	}
	absTarget, err := filepath.Abs(cTarget)
	if err != nil {
		return "", nil, err
	}
	if rel, rerr := filepath.Rel(absRoot, absTarget); rerr == nil && filepath.IsLocal(rel) {
		parts, err = splitRelComponents(rel)
		if err != nil {
			return "", nil, fmt.Errorf("%s: %w", target, err)
		}
		return absRoot, parts, nil
	}
	// Allow root itself (or an ancestor above root) to be a symlink when target
	// already carries the resolved prefix of root, without ever resolving target.
	if realRoot, rerr := resolveExistingPrefix(absRoot); rerr == nil && realRoot != absRoot {
		if rel, rerr := filepath.Rel(realRoot, absTarget); rerr == nil && filepath.IsLocal(rel) {
			parts, err = splitRelComponents(rel)
			if err != nil {
				return "", nil, fmt.Errorf("%s: %w", target, err)
			}
			return realRoot, parts, nil
		}
	}
	return "", nil, fmt.Errorf("%s is not under %s: %w", target, root, ErrUnsafePath)
}

// ensureRootDir ensures root itself exists as a directory (following root if
// root itself is a symlink, including a symlink to a not-yet-created target
// directory).
func ensureRootDir(root string, dirPerm os.FileMode) error {
	if dirPerm == 0 {
		dirPerm = 0o755
	}
	err := os.MkdirAll(root, dirPerm)
	if err == nil {
		return nil
	}
	fi, lerr := os.Lstat(root)
	if lerr != nil || fi.Mode()&os.ModeSymlink == 0 {
		return err
	}
	linkTarget, rerr := os.Readlink(root)
	if rerr != nil {
		return err
	}
	if !filepath.IsAbs(linkTarget) {
		linkTarget = filepath.Join(filepath.Dir(root), linkTarget)
	}
	return os.MkdirAll(linkTarget, dirPerm)
}

// AnchorRoot picks the outermost candidate root that strictly contains target,
// maximizing no-follow traversal coverage across intermediate directories.
// When a candidate root is a symlink, only the root prefix is resolved (never
// target). If no candidate root matches, filepath.Dir(target) is returned so
// final-component protections still apply unconditionally.
func AnchorRoot(target string, roots ...string) string {
	cTarget := filepath.Clean(target)
	best := ""
	bestDepth := -1
	consider := func(candidate, rel string) {
		d := relDepth(rel)
		if d <= 0 {
			return
		}
		if d > bestDepth {
			best = candidate
			bestDepth = d
		}
	}

	var absTarget string
	var absTargetErr error
	getAbsTarget := func() (string, bool) {
		if absTarget == "" && absTargetErr == nil {
			absTarget, absTargetErr = filepath.Abs(cTarget)
		}
		return absTarget, absTargetErr == nil
	}

	for _, r := range roots {
		if r == "" {
			continue
		}
		cRoot := filepath.Clean(r)
		if filepath.IsAbs(cRoot) == filepath.IsAbs(cTarget) {
			if rel, err := filepath.Rel(cRoot, cTarget); err == nil && rel != "." && filepath.IsLocal(rel) {
				consider(cRoot, rel)
				continue
			}
		}
		absRoot, err := filepath.Abs(cRoot)
		if err != nil {
			continue
		}
		at, ok := getAbsTarget()
		if !ok {
			continue
		}
		if rel, err := filepath.Rel(absRoot, at); err == nil && rel != "." && filepath.IsLocal(rel) {
			consider(absRoot, rel)
		}
	}
	if best != "" {
		return best
	}

	if at, ok := getAbsTarget(); ok {
		for _, r := range roots {
			if r == "" {
				continue
			}
			absRoot, err := filepath.Abs(filepath.Clean(r))
			if err != nil {
				continue
			}
			realRoot, err := resolveExistingPrefix(absRoot)
			if err != nil {
				continue
			}
			if rel, err := filepath.Rel(realRoot, at); err == nil && rel != "." && filepath.IsLocal(rel) {
				consider(realRoot, rel)
			}
		}
	}
	if best != "" {
		return best
	}
	return filepath.Dir(cTarget)
}

// OpenParent opens target's parent directory beneath root without following any
// symlinks below root, and returns the open parent Dir plus target's single-
// component base name.
func OpenParent(root, target string, create bool, dirPerm os.FileMode) (*Dir, string, error) {
	_, parts, err := relUnderRoot(root, target)
	if err != nil {
		return nil, "", err
	}
	if len(parts) == 0 {
		return nil, "", fmt.Errorf("%s: %w", target, ErrUnsafePath)
	}
	base := parts[len(parts)-1]
	if !validSingleName(base) {
		return nil, "", fmt.Errorf("%s: %w", target, ErrUnsafePath)
	}
	parent := filepath.Dir(filepath.Clean(target))
	d, err := OpenDir(root, parent, create, dirPerm)
	if err != nil {
		return nil, "", err
	}
	return d, base, nil
}

// MkdirAll creates dir beneath root one component at a time without following
// symlinks below root.
func MkdirAll(root, dir string, dirPerm os.FileMode) error {
	d, err := OpenDir(root, dir, true, dirPerm)
	if err != nil {
		return err
	}
	return d.Close()
}

// WriteFileAtomic atomically writes data to target beneath root, replacing any
// existing file or symlink at target without following symlinks.
func WriteFileAtomic(root, target string, data []byte, perm, dirPerm os.FileMode, syncFile bool) error {
	d, base, err := OpenParent(root, target, true, dirPerm)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.WriteFileAtomic(base, data, perm, syncFile)
}

// ForceWriteFileAtomic is WriteFileAtomic that also removes an obstructing
// directory at target (without following symlinks inside it) before renaming.
func ForceWriteFileAtomic(root, target string, data []byte, perm, dirPerm os.FileMode, syncFile bool) error {
	d, base, err := OpenParent(root, target, true, dirPerm)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.ForceWriteFileAtomic(base, data, perm, syncFile)
}

// ClaimFileAtomic atomically links a new regular file holding data at target
// beneath root if and only if no entry exists at target yet.
func ClaimFileAtomic(root, target string, data []byte, perm, dirPerm os.FileMode, syncFile bool) (bool, error) {
	d, base, err := OpenParent(root, target, true, dirPerm)
	if err != nil {
		return false, err
	}
	defer d.Close()
	return d.ClaimFileAtomic(base, data, perm, syncFile)
}

// OpenFileNoFollow opens a regular file at target beneath root without
// following symlinks below root and without blocking on FIFOs.
func OpenFileNoFollow(root, target string, flags int, perm, dirPerm os.FileMode) (*os.File, error) {
	create := flags&os.O_CREATE != 0
	d, base, err := OpenParent(root, target, create, dirPerm)
	if err != nil {
		return nil, err
	}
	defer d.Close()
	return d.OpenFileNoFollow(base, flags, perm)
}

// ReadFileNoFollow reads a regular file at target beneath root without
// following symlinks below root.
func ReadFileNoFollow(root, target string) ([]byte, error) {
	d, base, err := OpenParent(root, target, false, 0)
	if err != nil {
		return nil, err
	}
	defer d.Close()
	return d.ReadFileNoFollow(base)
}

// LstatRegular checks target beneath root without following symlinks and
// reports ok=true iff target exists and is a regular file.
func LstatRegular(root, target string) (size int64, modTime time.Time, ok bool, err error) {
	d, base, err := OpenParent(root, target, false, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && !errors.Is(err, ErrUnsafePath) {
			return 0, time.Time{}, false, nil
		}
		return 0, time.Time{}, false, err
	}
	defer d.Close()
	return d.LstatRegular(base)
}

// ExistsNoFollow reports whether any directory entry (regular file, symlink,
// dangling symlink, symlink loop, directory, or special file) exists at target
// beneath root without following symlinks.
func ExistsNoFollow(root, target string) (bool, error) {
	d, base, err := OpenParent(root, target, false, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && !errors.Is(err, ErrUnsafePath) {
			return false, nil
		}
		return false, err
	}
	defer d.Close()
	return d.ExistsNoFollow(base)
}

// Remove unlinks target beneath root without following symlinks.
func Remove(root, target string) error {
	d, base, err := OpenParent(root, target, false, 0)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Remove(base)
}

// RemoveTree removes target (whether file, symlink, or directory tree) beneath
// root without following symlinks. Missing paths return nil.
func RemoveTree(root, target string) error {
	d, base, err := OpenParent(root, target, false, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && !errors.Is(err, ErrUnsafePath) {
			return nil
		}
		return err
	}
	defer d.Close()
	return d.RemoveTree(base)
}
