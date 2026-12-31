//go:build unix

package safefs

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

func isSymlinkOpenErr(err error) bool {
	return errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EMLINK)
}

func openEINTR(path string, flags int, perm uint32) (int, error) {
	for {
		fd, err := unix.Open(path, flags, perm)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return fd, err
	}
}

func openatEINTR(dirfd int, name string, flags int, perm uint32) (int, error) {
	for {
		fd, err := unix.Openat(dirfd, name, flags, perm)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return fd, err
	}
}

func mkdiratEINTR(dirfd int, name string, perm uint32) error {
	for {
		err := unix.Mkdirat(dirfd, name, perm)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func renameatEINTR(oldfd int, oldname string, newfd int, newname string) error {
	for {
		err := unix.Renameat(oldfd, oldname, newfd, newname)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func unlinkatEINTR(dirfd int, name string, flags int) error {
	for {
		err := unix.Unlinkat(dirfd, name, flags)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func linkatEINTR(oldfd int, oldname string, newfd int, newname string, flags int) error {
	for {
		err := unix.Linkat(oldfd, oldname, newfd, newname, flags)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func symlinkatEINTR(target string, newdirfd int, name string) error {
	for {
		err := unix.Symlinkat(target, newdirfd, name)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func fstatEINTR(fd int, st *unix.Stat_t) error {
	for {
		err := unix.Fstat(fd, st)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func fstatatEINTR(dirfd int, name string, st *unix.Stat_t, flags int) error {
	for {
		err := unix.Fstatat(dirfd, name, st, flags)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func fchmodEINTR(fd int, mode uint32) error {
	for {
		err := unix.Fchmod(fd, mode)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func ftruncateEINTR(fd int, length int64) error {
	for {
		err := unix.Ftruncate(fd, length)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func fsyncEINTR(fd int) error {
	for {
		err := unix.Fsync(fd)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func futimesEINTR(fd int, tv []unix.Timeval) error {
	for {
		err := unix.Futimes(fd, tv)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func utimesNanoAtEINTR(dirfd int, path string, ts []unix.Timespec, flags int) error {
	for {
		err := unix.UtimesNanoAt(dirfd, path, ts, flags)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

// OpenDir opens dir beneath root, verifying every component strictly below root
// with O_NOFOLLOW|O_DIRECTORY. Root itself may be a symlink, and ancestors
// above root are never opened or listed.
func OpenDir(root, dir string, create bool, dirPerm os.FileMode) (*Dir, error) {
	openRoot, parts, err := relUnderRoot(root, dir)
	if err != nil {
		return nil, err
	}
	if dirPerm == 0 {
		dirPerm = 0o755
	}
	if create {
		if err := ensureRootDir(openRoot, dirPerm); err != nil {
			return nil, err
		}
	}
	curFD, err := openEINTR(openRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: openRoot, Err: err}
	}
	var rootSt unix.Stat_t
	if err := fstatEINTR(curFD, &rootSt); err != nil {
		_ = unix.Close(curFD)
		return nil, &os.PathError{Op: "fstat", Path: openRoot, Err: err}
	}
	if uint32(rootSt.Mode)&unix.S_IFMT != unix.S_IFDIR {
		_ = unix.Close(curFD)
		return nil, fmt.Errorf("%s: %w", openRoot, ErrNotRealDir)
	}

	curPath := filepath.Clean(root)
	for _, part := range parts {
		curPath = filepath.Join(curPath, part)
		nextFD, err := openatEINTR(curFD, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if create && errors.Is(err, unix.ENOENT) {
			if merr := mkdiratEINTR(curFD, part, uint32(dirPerm.Perm())); merr != nil && !errors.Is(merr, unix.EEXIST) {
				_ = unix.Close(curFD)
				return nil, &os.PathError{Op: "mkdirat", Path: curPath, Err: merr}
			}
			nextFD, err = openatEINTR(curFD, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		}
		if err != nil {
			_ = unix.Close(curFD)
			if isSymlinkOpenErr(err) || errors.Is(err, unix.ENOTDIR) {
				return nil, fmt.Errorf("%s: %w", curPath, ErrNotRealDir)
			}
			return nil, &os.PathError{Op: "openat", Path: curPath, Err: err}
		}
		var st unix.Stat_t
		if err := fstatEINTR(nextFD, &st); err != nil {
			_ = unix.Close(nextFD)
			_ = unix.Close(curFD)
			return nil, &os.PathError{Op: "fstat", Path: curPath, Err: err}
		}
		if uint32(st.Mode)&unix.S_IFMT != unix.S_IFDIR {
			_ = unix.Close(nextFD)
			_ = unix.Close(curFD)
			return nil, fmt.Errorf("%s: %w", curPath, ErrNotRealDir)
		}
		_ = unix.Close(curFD)
		curFD = nextFD
	}
	return &Dir{fd: curFD, path: curPath}, nil
}

// Close releases the underlying directory descriptor. It is safe to call more
// than once.
func (d *Dir) Close() error {
	if d == nil || d.fd < 0 {
		return nil
	}
	fd := d.fd
	d.fd = -1
	return unix.Close(fd)
}

// Sync flushes the directory descriptor to storage.
func (d *Dir) Sync() error {
	if err := d.checkOpen(); err != nil {
		return err
	}
	if err := fsyncEINTR(d.fd); err != nil {
		return &os.PathError{Op: "fsync", Path: d.path, Err: err}
	}
	return nil
}

// ModTime returns the modification time of the open directory descriptor via
// fstat without performing any path lookup.
func (d *Dir) ModTime() (time.Time, error) {
	if err := d.checkOpen(); err != nil {
		return time.Time{}, err
	}
	var st unix.Stat_t
	err := fstatEINTR(d.fd, &st)
	runtime.KeepAlive(d)
	if err != nil {
		return time.Time{}, &os.PathError{Op: "fstat", Path: d.path, Err: err}
	}
	return time.Unix(int64(st.Mtim.Sec), int64(st.Mtim.Nsec)), nil
}

// Readdirnames returns the names of all entries in d by opening "." relative
// to d.fd so d.fd's directory offset is untouched and no symlinks are followed.
func (d *Dir) Readdirnames() ([]string, error) {
	if err := d.checkOpen(); err != nil {
		return nil, err
	}
	dupFD, err := openatEINTR(d.fd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	runtime.KeepAlive(d)
	if err != nil {
		return nil, &os.PathError{Op: "openat", Path: d.path, Err: err}
	}
	f := os.NewFile(uintptr(dupFD), d.path)
	defer f.Close()
	names, err := f.Readdirnames(-1)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return names, nil
}

func (d *Dir) checkOpen() error {
	if d == nil || d.fd < 0 {
		return fmt.Errorf("safefs: closed Dir: %w", os.ErrClosed)
	}
	return nil
}

func (d *Dir) checkName(name string) error {
	if err := d.checkOpen(); err != nil {
		return err
	}
	if !validSingleName(name) {
		return fmt.Errorf("%s: %w", name, ErrUnsafePath)
	}
	return nil
}

func (d *Dir) createTempWritten(name string, data []byte, perm os.FileMode, syncFile bool) (string, error) {
	prefix := name
	if len(prefix) > 100 {
		prefix = prefix[:100]
	}
	modePerm := perm.Perm()
	var tmpName string
	var fd int = -1
	for attempt := 0; attempt < 16; attempt++ {
		var rnd [8]byte
		if _, err := rand.Read(rnd[:]); err != nil {
			return "", err
		}
		cand := ".tmp-" + prefix + "-" + hex.EncodeToString(rnd[:])
		opened, err := openatEINTR(d.fd, cand, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, uint32(modePerm))
		if errors.Is(err, unix.EEXIST) || isSymlinkOpenErr(err) {
			continue
		}
		if err != nil {
			return "", &os.PathError{Op: "openat", Path: filepath.Join(d.path, cand), Err: err}
		}
		tmpName = cand
		fd = opened
		break
	}
	if fd < 0 {
		return "", fmt.Errorf("%s: exhausted temp file attempts", filepath.Join(d.path, name))
	}

	f := os.NewFile(uintptr(fd), filepath.Join(d.path, tmpName))
	if err := fchmodEINTR(int(f.Fd()), uint32(modePerm)); err != nil {
		_ = f.Close()
		_ = unlinkatEINTR(d.fd, tmpName, 0)
		return "", &os.PathError{Op: "fchmod", Path: f.Name(), Err: err}
	}
	written := 0
	for written < len(data) {
		n, err := f.Write(data[written:])
		if n > 0 {
			written += n
		}
		if err != nil {
			_ = f.Close()
			_ = unlinkatEINTR(d.fd, tmpName, 0)
			return "", err
		}
		if n == 0 {
			_ = f.Close()
			_ = unlinkatEINTR(d.fd, tmpName, 0)
			return "", io.ErrShortWrite
		}
	}
	if syncFile {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = unlinkatEINTR(d.fd, tmpName, 0)
			return "", err
		}
	}
	runtime.KeepAlive(f)
	if err := f.Close(); err != nil {
		_ = unlinkatEINTR(d.fd, tmpName, 0)
		return "", err
	}
	return tmpName, nil
}

// WriteFileAtomic writes data to a fresh O_EXCL|O_NOFOLLOW sibling in d and
// atomically renames it over name via renameat (replacing symlinks, dangling
// symlinks, and symlink loops without following them).
func (d *Dir) WriteFileAtomic(name string, data []byte, perm os.FileMode, syncFile bool) error {
	if err := d.checkName(name); err != nil {
		return err
	}
	tmpName, err := d.createTempWritten(name, data, perm, syncFile)
	if err != nil {
		return err
	}
	if err := renameatEINTR(d.fd, tmpName, d.fd, name); err != nil {
		_ = unlinkatEINTR(d.fd, tmpName, 0)
		return &os.LinkError{
			Op:  "renameat",
			Old: filepath.Join(d.path, tmpName),
			New: filepath.Join(d.path, name),
			Err: err,
		}
	}
	return nil
}

// ForceWriteFileAtomic is WriteFileAtomic that also removes an obstructing
// directory at name via RemoveTree and retries renameat once.
func (d *Dir) ForceWriteFileAtomic(name string, data []byte, perm os.FileMode, syncFile bool) error {
	if err := d.checkName(name); err != nil {
		return err
	}
	tmpName, err := d.createTempWritten(name, data, perm, syncFile)
	if err != nil {
		return err
	}
	err = renameatEINTR(d.fd, tmpName, d.fd, name)
	if err != nil && (errors.Is(err, unix.EISDIR) || errors.Is(err, unix.EEXIST) || errors.Is(err, unix.ENOTEMPTY)) {
		if rerr := removeTreeAt(d.fd, d.path, name); rerr == nil {
			err = renameatEINTR(d.fd, tmpName, d.fd, name)
		}
	}
	if err != nil {
		_ = unlinkatEINTR(d.fd, tmpName, 0)
		return &os.LinkError{
			Op:  "renameat",
			Old: filepath.Join(d.path, tmpName),
			New: filepath.Join(d.path, name),
			Err: err,
		}
	}
	return nil
}

// ClaimFileAtomic creates name holding data via linkat(..., 0) if and only if
// no entry exists at name yet. It never follows symlinks at name.
func (d *Dir) ClaimFileAtomic(name string, data []byte, perm os.FileMode, syncFile bool) (bool, error) {
	if err := d.checkName(name); err != nil {
		return false, err
	}
	tmpName, err := d.createTempWritten(name, data, perm, syncFile)
	if err != nil {
		return false, err
	}
	defer func() {
		_ = unlinkatEINTR(d.fd, tmpName, 0)
	}()
	err = linkatEINTR(d.fd, tmpName, d.fd, name, 0)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, unix.EEXIST) {
		return false, nil
	}
	return false, &os.LinkError{
		Op:  "linkat",
		Old: filepath.Join(d.path, tmpName),
		New: filepath.Join(d.path, name),
		Err: err,
	}
}

// OpenFileNoFollow opens name in d with O_NOFOLLOW|O_NONBLOCK, verifies that
// the opened descriptor is a regular file (S_IFREG), clears O_NONBLOCK unless
// explicitly requested in flags, and truncates if O_TRUNC was requested.
func (d *Dir) OpenFileNoFollow(name string, flags int, perm os.FileMode) (*os.File, error) {
	if err := d.checkName(name); err != nil {
		return nil, err
	}
	fullPath := filepath.Join(d.path, name)
	callerNonblock := flags&unix.O_NONBLOCK != 0
	wantTrunc := flags&os.O_TRUNC != 0
	openFlags := (flags &^ os.O_TRUNC) | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC

	fd, err := openatEINTR(d.fd, name, openFlags, uint32(perm.Perm()))
	if err != nil {
		if isSymlinkOpenErr(err) || errors.Is(err, unix.EISDIR) {
			return nil, fmt.Errorf("%s: %w", fullPath, ErrUnsafePath)
		}
		if errors.Is(err, unix.ENXIO) {
			// Opening a readerless FIFO for O_WRONLY|O_NONBLOCK returns ENXIO.
			var st unix.Stat_t
			if serr := fstatatEINTR(d.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW); serr == nil && uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
				return nil, fmt.Errorf("%s: %w", fullPath, ErrUnsafePath)
			}
		}
		return nil, &os.PathError{Op: "openat", Path: fullPath, Err: err}
	}

	var st unix.Stat_t
	if err := fstatEINTR(fd, &st); err != nil {
		_ = unix.Close(fd)
		return nil, &os.PathError{Op: "fstat", Path: fullPath, Err: err}
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("%s: %w", fullPath, ErrUnsafePath)
	}
	if !callerNonblock {
		if err := unix.SetNonblock(fd, false); err != nil {
			_ = unix.Close(fd)
			return nil, &os.PathError{Op: "setnonblock", Path: fullPath, Err: err}
		}
	}
	if wantTrunc {
		if err := ftruncateEINTR(fd, 0); err != nil {
			_ = unix.Close(fd)
			return nil, &os.PathError{Op: "ftruncate", Path: fullPath, Err: err}
		}
	}
	return os.NewFile(uintptr(fd), fullPath), nil
}

// Touch updates name's modification time to now (creating it if absent). If an
// unsafe non-regular entry (symlink, dangling symlink, FIFO, or directory)
// occupies name, Touch atomically replaces it with a fresh empty regular file
// without touching any symlink target.
func (d *Dir) Touch(name string, perm os.FileMode) error {
	if err := d.checkName(name); err != nil {
		return err
	}
	now := time.Now()
	f, err := d.OpenFileNoFollow(name, os.O_WRONLY|os.O_CREATE, perm)
	if err == nil {
		terr := TouchFD(f, now, now)
		cerr := f.Close()
		if terr != nil {
			return terr
		}
		return cerr
	}
	if errors.Is(err, ErrUnsafePath) {
		return d.ForceWriteFileAtomic(name, nil, perm, false)
	}
	return err
}

// TouchRegularFD updates atime/mtime on an open *os.File located at name in d,
// preserving nanosecond precision across platforms without following symlinks.
func (d *Dir) TouchRegularFD(name string, f *os.File, atime, mtime time.Time) error {
	if f == nil {
		return fmt.Errorf("safefs: nil *os.File")
	}
	defer runtime.KeepAlive(f)
	fd := int(f.Fd())
	resolvedAtime, resolvedMtime, err := resolveTouchTimes(fd, atime, mtime)
	if err != nil {
		return &os.PathError{Op: "fstat", Path: f.Name(), Err: err}
	}
	ts := []unix.Timespec{
		unix.NsecToTimespec(resolvedAtime.UnixNano()),
		unix.NsecToTimespec(resolvedMtime.UnixNano()),
	}
	if err := utimesNanoAtEINTR(unix.AT_FDCWD, "/proc/self/fd/"+strconv.Itoa(fd), ts, 0); err == nil {
		return nil
	}
	if d != nil && d.fd >= 0 && validSingleName(name) {
		var fdSt, atSt unix.Stat_t
		if fstatEINTR(fd, &fdSt) == nil &&
			fstatatEINTR(d.fd, name, &atSt, unix.AT_SYMLINK_NOFOLLOW) == nil &&
			uint32(atSt.Mode)&unix.S_IFMT == unix.S_IFREG &&
			uint64(fdSt.Dev) == uint64(atSt.Dev) &&
			fdSt.Ino == atSt.Ino {
			if err := utimesNanoAtEINTR(d.fd, name, ts, unix.AT_SYMLINK_NOFOLLOW); err == nil {
				return nil
			}
		}
	}
	tv := []unix.Timeval{
		unix.NsecToTimeval(resolvedAtime.UnixNano()),
		unix.NsecToTimeval(resolvedMtime.UnixNano()),
	}
	if err := futimesEINTR(fd, tv); err != nil {
		return &os.PathError{Op: "futimes", Path: f.Name(), Err: err}
	}
	return nil
}

// Symlink creates a symbolic link named name in d pointing to target.
func (d *Dir) Symlink(target, name string) error {
	if err := d.checkName(name); err != nil {
		return err
	}
	if err := symlinkatEINTR(target, d.fd, name); err != nil {
		return &os.LinkError{Op: "symlinkat", Old: target, New: filepath.Join(d.path, name), Err: err}
	}
	return nil
}

// Remove unlinks a non-directory entry or symlink at name in d without
// following symlinks.
func (d *Dir) Remove(name string) error {
	if err := d.checkName(name); err != nil {
		return err
	}
	if err := unlinkatEINTR(d.fd, name, 0); err != nil {
		return &os.PathError{Op: "unlinkat", Path: filepath.Join(d.path, name), Err: err}
	}
	return nil
}

// RemoveTree removes name (whether file, symlink, or directory tree) in d
// without following symlinks. Missing entries return nil.
func (d *Dir) RemoveTree(name string) error {
	if err := d.checkName(name); err != nil {
		return err
	}
	return removeTreeAt(d.fd, d.path, name)
}

func removeTreeAt(dirFD int, dirPath, name string) error {
	if !validSingleName(name) {
		return fmt.Errorf("%s: %w", name, ErrUnsafePath)
	}
	fullPath := filepath.Join(dirPath, name)
	err := unlinkatEINTR(dirFD, name, 0)
	if err == nil || errors.Is(err, unix.ENOENT) {
		return nil
	}
	if !errors.Is(err, unix.EISDIR) && !errors.Is(err, unix.EPERM) {
		return &os.PathError{Op: "unlinkat", Path: fullPath, Err: err}
	}

	subFD, err := openatEINTR(dirFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.EACCES) {
		if rerr := unlinkatEINTR(dirFD, name, unix.AT_REMOVEDIR); rerr == nil || errors.Is(rerr, unix.ENOENT) {
			return nil
		}
		_ = unix.Fchmodat(dirFD, name, 0o700, unix.AT_SYMLINK_NOFOLLOW)
		subFD, err = openatEINTR(dirFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	}
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		if isSymlinkOpenErr(err) || errors.Is(err, unix.ENOTDIR) {
			if uerr := unlinkatEINTR(dirFD, name, 0); uerr == nil || errors.Is(uerr, unix.ENOENT) {
				return nil
			}
		}
		return &os.PathError{Op: "openat", Path: fullPath, Err: err}
	}

	subFile := os.NewFile(uintptr(subFD), fullPath)
	_ = fchmodEINTR(int(subFile.Fd()), 0o700)
	names, rerr := subFile.Readdirnames(-1)
	if rerr != nil && !errors.Is(rerr, io.EOF) {
		_ = subFile.Close()
		return rerr
	}
	for _, child := range names {
		if !validSingleName(child) {
			continue
		}
		if cerr := removeTreeAt(int(subFile.Fd()), fullPath, child); cerr != nil {
			_ = subFile.Close()
			return cerr
		}
	}
	runtime.KeepAlive(subFile)
	_ = subFile.Close()

	if err := unlinkatEINTR(dirFD, name, unix.AT_REMOVEDIR); err != nil && !errors.Is(err, unix.ENOENT) {
		return &os.PathError{Op: "unlinkat", Path: fullPath, Err: err}
	}
	return nil
}

// LstatRegular stats name in d with AT_SYMLINK_NOFOLLOW and reports ok=true iff
// name exists and is a regular file (S_IFREG).
func (d *Dir) LstatRegular(name string) (size int64, modTime time.Time, ok bool, err error) {
	if err := d.checkName(name); err != nil {
		return 0, time.Time{}, false, err
	}
	var st unix.Stat_t
	err = fstatatEINTR(d.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return 0, time.Time{}, false, nil
		}
		return 0, time.Time{}, false, &os.PathError{Op: "fstatat", Path: filepath.Join(d.path, name), Err: err}
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
		return 0, time.Time{}, false, nil
	}
	return st.Size, time.Unix(int64(st.Mtim.Sec), int64(st.Mtim.Nsec)), true, nil
}

// CheckRegularOrAbsent verifies with AT_SYMLINK_NOFOLLOW that name in d is
// either absent (ENOENT) or a regular file (S_IFREG), returning ErrUnsafePath
// for symlinks, directories, FIFOs, or special files.
func (d *Dir) CheckRegularOrAbsent(name string) error {
	if err := d.checkName(name); err != nil {
		return err
	}
	var st unix.Stat_t
	err := fstatatEINTR(d.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return &os.PathError{Op: "fstatat", Path: filepath.Join(d.path, name), Err: err}
	}
	if uint32(st.Mode)&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("%s: %w", filepath.Join(d.path, name), ErrUnsafePath)
	}
	return nil
}

// ExistsNoFollow reports via AT_SYMLINK_NOFOLLOW whether any directory entry
// (regular file, symlink, dangling symlink, symlink loop, directory, or special
// file) exists at name in d.
func (d *Dir) ExistsNoFollow(name string) (bool, error) {
	if err := d.checkName(name); err != nil {
		return false, err
	}
	var st unix.Stat_t
	err := fstatatEINTR(d.fd, name, &st, unix.AT_SYMLINK_NOFOLLOW)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	return false, &os.PathError{Op: "fstatat", Path: filepath.Join(d.path, name), Err: err}
}

// ReadFileNoFollow reads a regular file at name in d without following symlinks
// or blocking on FIFOs.
func (d *Dir) ReadFileNoFollow(name string) ([]byte, error) {
	f, err := d.OpenFileNoFollow(name, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

func resolveTouchTimes(fd int, atime, mtime time.Time) (time.Time, time.Time, error) {
	if !atime.IsZero() && !mtime.IsZero() {
		return atime, mtime, nil
	}
	var st unix.Stat_t
	if err := fstatEINTR(fd, &st); err != nil {
		return time.Time{}, time.Time{}, err
	}
	if atime.IsZero() {
		atime = time.Unix(int64(st.Atim.Sec), int64(st.Atim.Nsec))
	}
	if mtime.IsZero() {
		mtime = time.Unix(int64(st.Mtim.Sec), int64(st.Mtim.Nsec))
	}
	return atime, mtime, nil
}

// TouchFD updates the access and modification times directly on an open
// *os.File descriptor with zero filesystem path lookup. A zero atime or mtime
// preserves the file's current timestamp.
func TouchFD(f *os.File, atime, mtime time.Time) error {
	if f == nil {
		return fmt.Errorf("safefs: nil *os.File")
	}
	defer runtime.KeepAlive(f)
	fd := int(f.Fd())
	resolvedAtime, resolvedMtime, err := resolveTouchTimes(fd, atime, mtime)
	if err != nil {
		return &os.PathError{Op: "fstat", Path: f.Name(), Err: err}
	}
	ts := []unix.Timespec{
		unix.NsecToTimespec(resolvedAtime.UnixNano()),
		unix.NsecToTimespec(resolvedMtime.UnixNano()),
	}
	if err := utimesNanoAtEINTR(unix.AT_FDCWD, "/proc/self/fd/"+strconv.Itoa(fd), ts, 0); err == nil {
		return nil
	}
	tv := []unix.Timeval{
		unix.NsecToTimeval(resolvedAtime.UnixNano()),
		unix.NsecToTimeval(resolvedMtime.UnixNano()),
	}
	if err := futimesEINTR(fd, tv); err != nil {
		return &os.PathError{Op: "futimes", Path: f.Name(), Err: err}
	}
	return nil
}
