//go:build !unix

package safefs

import (
	"os"
	"time"
)

func OpenDir(root, dir string, create bool, dirPerm os.FileMode) (*Dir, error) {
	return nil, ErrUnsupported
}

func (d *Dir) Close() error { return nil }

func (d *Dir) Sync() error { return ErrUnsupported }

func (d *Dir) ModTime() (time.Time, error) { return time.Time{}, ErrUnsupported }

func (d *Dir) Readdirnames() ([]string, error) { return nil, ErrUnsupported }

func (d *Dir) WriteFileAtomic(name string, data []byte, perm os.FileMode, syncFile bool) error {
	return ErrUnsupported
}

func (d *Dir) ForceWriteFileAtomic(name string, data []byte, perm os.FileMode, syncFile bool) error {
	return ErrUnsupported
}

func (d *Dir) ClaimFileAtomic(name string, data []byte, perm os.FileMode, syncFile bool) (bool, error) {
	return false, ErrUnsupported
}

func (d *Dir) OpenFileNoFollow(name string, flags int, perm os.FileMode) (*os.File, error) {
	return nil, ErrUnsupported
}

func (d *Dir) Touch(name string, perm os.FileMode) error {
	return ErrUnsupported
}

func (d *Dir) TouchRegularFD(name string, f *os.File, atime, mtime time.Time) error {
	return ErrUnsupported
}

func (d *Dir) Symlink(target, name string) error {
	return ErrUnsupported
}

func (d *Dir) Remove(name string) error {
	return ErrUnsupported
}

func (d *Dir) RemoveTree(name string) error {
	return ErrUnsupported
}

func (d *Dir) LstatRegular(name string) (int64, time.Time, bool, error) {
	return 0, time.Time{}, false, ErrUnsupported
}

func (d *Dir) CheckRegularOrAbsent(name string) error {
	return ErrUnsupported
}

func (d *Dir) ExistsNoFollow(name string) (bool, error) {
	return false, ErrUnsupported
}

func (d *Dir) ReadFileNoFollow(name string) ([]byte, error) {
	return nil, ErrUnsupported
}

func TouchFD(f *os.File, atime, mtime time.Time) error {
	return ErrUnsupported
}
