//go:build unix

package safefs_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/alepar/super/internal/safefs"
)

func makeExternalSentinel(t *testing.T) (path string, content []byte, modTime time.Time) {
	t.Helper()
	extDir := t.TempDir()
	path = filepath.Join(extDir, "sentinel.txt")
	content = []byte("IMMUTABLE_SENTINEL_CONTENT\n")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	fixed := time.Date(2025, 1, 2, 3, 4, 5, 678901234, time.UTC)
	if err := os.Chtimes(path, fixed, fixed); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return path, content, st.ModTime()
}

func assertSentinelUntouched(t *testing.T, path string, wantContent []byte, wantMod time.Time) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read sentinel %s: %v", path, err)
	}
	if !bytes.Equal(got, wantContent) {
		t.Fatalf("sentinel content modified: got %q, want %q", got, wantContent)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat sentinel %s: %v", path, err)
	}
	if !st.ModTime().Equal(wantMod) {
		t.Fatalf("sentinel mtime modified: got %v, want %v", st.ModTime(), wantMod)
	}
}

func TestWriteFileAtomicReplacesSymlinksWithoutTouchingTarget(t *testing.T) {
	sentinel, wantBytes, wantMod := makeExternalSentinel(t)
	danglingTarget := filepath.Join(t.TempDir(), "does-not-exist.txt")

	cases := []struct {
		name  string
		plant func(t *testing.T, target string)
	}{
		{
			name: "live symlink",
			plant: func(t *testing.T, target string) {
				if err := os.Symlink(sentinel, target); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "dangling symlink",
			plant: func(t *testing.T, target string) {
				if err := os.Symlink(danglingTarget, target); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "symlink loop",
			plant: func(t *testing.T, target string) {
				if err := os.Symlink(filepath.Base(target), target); err != nil {
					t.Fatal(err)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			target := filepath.Join(root, "sub", "entry.txt")
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				t.Fatal(err)
			}
			tc.plant(t, target)
			// Also plant a symlink at predictable .tmp sibling to verify random O_EXCL temp name ignores it.
			if err := os.Symlink(sentinel, target+".tmp"); err != nil {
				t.Fatal(err)
			}

			if err := safefs.WriteFileAtomic(root, target, []byte("fresh\n"), 0o600, 0o755, true); err != nil {
				t.Fatalf("WriteFileAtomic: %v", err)
			}
			assertSentinelUntouched(t, sentinel, wantBytes, wantMod)
			if _, err := os.Lstat(danglingTarget); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("dangling target was created: %v", err)
			}
			fi, err := os.Lstat(target)
			if err != nil || !fi.Mode().IsRegular() {
				t.Fatalf("target Lstat = (%v, %v), want regular file", fi, err)
			}
			got, err := os.ReadFile(target)
			if err != nil || string(got) != "fresh\n" {
				t.Fatalf("target content = %q (%v), want fresh", got, err)
			}
		})
	}
}

func TestForceWriteFileAtomicReplacesObstructingDirectorySafely(t *testing.T) {
	sentinel, wantBytes, wantMod := makeExternalSentinel(t)
	extDir := t.TempDir()
	extDirFile := filepath.Join(extDir, "keep.txt")
	if err := os.WriteFile(extDirFile, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	stopPath := filepath.Join(root, "child-logs", "r1", "wf-c1.status.stop")
	if err := os.MkdirAll(filepath.Join(stopPath, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Plant symlinks to external file and external directory inside the obstructing directory.
	if err := os.Symlink(sentinel, filepath.Join(stopPath, "link-file")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(extDir, filepath.Join(stopPath, "nested", "link-dir")); err != nil {
		t.Fatal(err)
	}
	// Make nested read-only (0500) and stopPath 0000 to verify RemoveTree still clears our own obstructing subdirectory.
	if err := os.Chmod(filepath.Join(stopPath, "nested"), 0o500); err != nil {
		t.Fatal(err)
	}
	if os.Geteuid() != 0 {
		if err := os.Chmod(stopPath, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(stopPath, 0o700) })
	}

	if err := safefs.ForceWriteFileAtomic(root, stopPath, []byte("stop\n"), 0o600, 0o755, false); err != nil {
		t.Fatalf("ForceWriteFileAtomic: %v", err)
	}
	assertSentinelUntouched(t, sentinel, wantBytes, wantMod)
	if got, err := os.ReadFile(extDirFile); err != nil || string(got) != "keep" {
		t.Fatalf("external dir file was harmed: %q, %v", got, err)
	}
	fi, err := os.Lstat(stopPath)
	if err != nil || !fi.Mode().IsRegular() {
		t.Fatalf("stopPath Lstat = (%v, %v), want regular file", fi, err)
	}
	if got, _ := os.ReadFile(stopPath); string(got) != "stop\n" {
		t.Fatalf("stopPath content = %q, want stop", got)
	}
}

func TestOpenFileNoFollowRefusesSymlinksAndFIFOsWithoutBlocking(t *testing.T) {
	sentinel, wantBytes, wantMod := makeExternalSentinel(t)
	dangling := filepath.Join(t.TempDir(), "missing.txt")

	root := t.TempDir()
	intraTarget := filepath.Join(root, "runs", "r1", "journal.jsonl")
	if err := os.MkdirAll(filepath.Dir(intraTarget), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(intraTarget, []byte("journal\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	logDir := filepath.Join(root, "child-logs", "r1")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}

	extLink := filepath.Join(logDir, "ext.stderr")
	if err := os.Symlink(sentinel, extLink); err != nil {
		t.Fatal(err)
	}
	dangLink := filepath.Join(logDir, "dang.stderr")
	if err := os.Symlink(dangling, dangLink); err != nil {
		t.Fatal(err)
	}
	intraLink := filepath.Join(logDir, "intra.stderr")
	if err := os.Symlink(filepath.Join("..", "..", "runs", "r1", "journal.jsonl"), intraLink); err != nil {
		t.Fatal(err)
	}
	fifoPath := filepath.Join(logDir, "fifo.stderr")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatal(err)
	}
	subDir := filepath.Join(logDir, "dir.stderr")
	if err := os.Mkdir(subDir, 0o755); err != nil {
		t.Fatal(err)
	}

	for _, p := range []string{extLink, dangLink, intraLink, fifoPath, subDir} {
		for _, flags := range []int{
			os.O_RDONLY,
			os.O_WRONLY | os.O_CREATE | os.O_APPEND,
			os.O_RDWR | os.O_CREATE | os.O_TRUNC,
		} {
			done := make(chan error, 1)
			go func() {
				f, err := safefs.OpenFileNoFollow(root, p, flags, 0o600, 0o755)
				if f != nil {
					_ = f.Close()
				}
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, safefs.ErrUnsafePath) {
					t.Errorf("OpenFileNoFollow(%s, 0x%x) = %v, want ErrUnsafePath", filepath.Base(p), flags, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("OpenFileNoFollow(%s, 0x%x) blocked", filepath.Base(p), flags)
			}
		}
	}

	assertSentinelUntouched(t, sentinel, wantBytes, wantMod)
	if _, err := os.Lstat(dangling); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dangling target created: %v", err)
	}
	if got, _ := os.ReadFile(intraTarget); string(got) != "journal\n" {
		t.Fatalf("intra-root target modified: %q", got)
	}
}

func TestTouchUpdatesRegularAndReplacesSymlinkSafely(t *testing.T) {
	sentinel, wantBytes, wantMod := makeExternalSentinel(t)
	dangling := filepath.Join(t.TempDir(), "missing.alive")
	root := t.TempDir()

	dir, err := safefs.OpenDir(root, root, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()

	// 1. Regular file created and mtime updated.
	if err := dir.Touch("beat.alive", 0o600); err != nil {
		t.Fatalf("Touch new regular: %v", err)
	}
	old := time.Now().Add(-10 * time.Minute)
	alivePath := filepath.Join(root, "beat.alive")
	if err := os.Chtimes(alivePath, old, old); err != nil {
		t.Fatal(err)
	}
	if err := dir.Touch("beat.alive", 0o600); err != nil {
		t.Fatalf("Touch existing regular: %v", err)
	}
	if st, err := os.Lstat(alivePath); err != nil || !st.Mode().IsRegular() || !st.ModTime().After(old) {
		t.Fatalf("Touch did not advance regular file mtime: %v, %v", st, err)
	}

	// 2. Live symlink at .alive replaced with regular file; target untouched.
	_ = os.Remove(alivePath)
	if err := os.Symlink(sentinel, alivePath); err != nil {
		t.Fatal(err)
	}
	if err := dir.Touch("beat.alive", 0o600); err != nil {
		t.Fatalf("Touch over live symlink: %v", err)
	}
	assertSentinelUntouched(t, sentinel, wantBytes, wantMod)
	if st, err := os.Lstat(alivePath); err != nil || !st.Mode().IsRegular() {
		t.Fatalf("live symlink was not replaced with regular file: %v, %v", st, err)
	}

	// 3. Dangling symlink at .alive replaced with regular file; target NOT created.
	_ = os.Remove(alivePath)
	if err := os.Symlink(dangling, alivePath); err != nil {
		t.Fatal(err)
	}
	if err := dir.Touch("beat.alive", 0o600); err != nil {
		t.Fatalf("Touch over dangling symlink: %v", err)
	}
	if _, err := os.Lstat(dangling); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dangling symlink target was created: %v", err)
	}
	if st, err := os.Lstat(alivePath); err != nil || !st.Mode().IsRegular() {
		t.Fatalf("dangling symlink was not replaced with regular file: %v, %v", st, err)
	}
}

func TestOpenDirConstraintsAndIntermediateSymlinkRejection(t *testing.T) {
	t.Run("rejects symlinked intermediate directory below root", func(t *testing.T) {
		root := t.TempDir()
		outside := t.TempDir()
		if err := os.Symlink(outside, filepath.Join(root, "child-logs")); err != nil {
			t.Fatal(err)
		}
		_, err := safefs.OpenDir(root, filepath.Join(root, "child-logs", "r1"), true, 0o755)
		if !errors.Is(err, safefs.ErrNotRealDir) || !errors.Is(err, safefs.ErrUnsafePath) {
			t.Fatalf("OpenDir over symlinked intermediate = %v, want ErrNotRealDir", err)
		}
	})

	t.Run("allows root itself to be a symlink (Constraint 1)", func(t *testing.T) {
		realRoot := filepath.Join(t.TempDir(), "real-state")
		linkRoot := filepath.Join(t.TempDir(), "linked-state")
		if err := os.Symlink(realRoot, linkRoot); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(linkRoot, "child-logs", "r1", "wf-c1.brief")
		if err := safefs.WriteFileAtomic(linkRoot, target, []byte("ok\n"), 0o600, 0o755, false); err != nil {
			t.Fatalf("WriteFileAtomic under symlinked root: %v", err)
		}
		got, err := safefs.ReadFileNoFollow(linkRoot, target)
		if err != nil || string(got) != "ok\n" {
			t.Fatalf("ReadFileNoFollow under symlinked root = %q, %v", got, err)
		}
		// Still rejects a symlink BELOW the symlinked root.
		outside := t.TempDir()
		if err := os.Symlink(outside, filepath.Join(linkRoot, "escape")); err != nil {
			t.Fatal(err)
		}
		if err := safefs.WriteFileAtomic(linkRoot, filepath.Join(linkRoot, "escape", "x"), []byte("bad"), 0o600, 0o755, false); !errors.Is(err, safefs.ErrNotRealDir) {
			t.Fatalf("WriteFileAtomic below symlinked root through inner symlink = %v, want ErrNotRealDir", err)
		}
	})

	t.Run("allows search-only 0100 ancestor above root (Constraint 2)", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses 0100 directory read restrictions")
		}
		base := t.TempDir()
		searchOnly := filepath.Join(base, "search-only")
		root := filepath.Join(searchOnly, "sub", "state")
		if err := os.MkdirAll(filepath.Dir(root), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(searchOnly, 0o100); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(searchOnly, 0o700) })

		// Sanity check: reading searchOnly directly fails with EACCES.
		if _, err := os.ReadDir(searchOnly); err == nil {
			t.Fatal("expected searchOnly 0100 directory to deny ReadDir")
		}

		target := filepath.Join(root, "runs", "r1", "data.txt")
		if err := safefs.WriteFileAtomic(root, target, []byte("under-0100\n"), 0o600, 0o755, false); err != nil {
			t.Fatalf("WriteFileAtomic under 0100 ancestor: %v", err)
		}
		got, err := safefs.ReadFileNoFollow(root, target)
		if err != nil || string(got) != "under-0100\n" {
			t.Fatalf("ReadFileNoFollow under 0100 ancestor = %q, %v", got, err)
		}
	})

	t.Run("allows relative root and target paths (Constraint 4)", func(t *testing.T) {
		base := t.TempDir()
		t.Chdir(base)

		relRoot := filepath.Join("rel", "state")
		relTarget := filepath.Join(relRoot, "runs", "r1", "note.txt")
		if err := safefs.WriteFileAtomic(relRoot, relTarget, []byte("rel-ok\n"), 0o600, 0o755, false); err != nil {
			t.Fatalf("WriteFileAtomic relative: %v", err)
		}
		got, err := safefs.ReadFileNoFollow(relRoot, relTarget)
		if err != nil || string(got) != "rel-ok\n" {
			t.Fatalf("ReadFileNoFollow relative = %q, %v", got, err)
		}
	})
}

func TestTouchFDDoesNotFollowReplacedPathSymlink(t *testing.T) {
	sentinel, wantBytes, wantMod := makeExternalSentinel(t)
	root := t.TempDir()
	streamPath := filepath.Join(root, "wf-c1.stdout")

	f, err := safefs.OpenFileNoFollow(root, streamPath, os.O_CREATE|os.O_RDWR, 0o600, 0o755)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Replace streamPath on disk with a symlink to sentinel while f remains open.
	if err := os.Remove(streamPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(sentinel, streamPath); err != nil {
		t.Fatal(err)
	}

	newTime := time.Date(2026, 6, 7, 8, 9, 10, 123456000, time.UTC)
	if err := safefs.TouchFD(f, newTime, newTime); err != nil {
		t.Fatalf("TouchFD: %v", err)
	}
	assertSentinelUntouched(t, sentinel, wantBytes, wantMod)

	st, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if !st.ModTime().Equal(newTime) {
		t.Fatalf("open fd mtime = %v, want %v", st.ModTime(), newTime)
	}
}

func TestDirReaddirnamesAndModTime(t *testing.T) {
	sentinel, wantBytes, wantMod := makeExternalSentinel(t)
	dangling := filepath.Join(t.TempDir(), "never-created.json")

	root := t.TempDir()
	ctlPath := filepath.Join(root, "child-logs", "r1", "wf-c1.status.ctl")
	dir, err := safefs.OpenDir(root, ctlPath, true, 0o700)
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}

	// Empty directory returns zero names.
	names, err := dir.Readdirnames()
	if err != nil || len(names) != 0 {
		t.Fatalf("empty Readdirnames() = (%v, %v), want ([], nil)", names, err)
	}
	mt0, err := dir.ModTime()
	if err != nil || mt0.IsZero() {
		t.Fatalf("ModTime() = (%v, %v)", mt0, err)
	}

	// Populate regular files, live symlink, dangling symlink, and subdirectory.
	if err := dir.WriteFileAtomic("req-0000000000000000001-m-0123456789abcdef.json", []byte("{}\n"), 0o600, false); err != nil {
		t.Fatal(err)
	}
	if err := dir.WriteFileAtomic("ack-m-0123456789abcdef.json", []byte("{}\n"), 0o600, false); err != nil {
		t.Fatal(err)
	}
	if err := dir.Symlink(sentinel, "planted-live"); err != nil {
		t.Fatal(err)
	}
	if err := dir.Symlink(dangling, "planted-dangling"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(ctlPath, "subdir"), 0o700); err != nil {
		t.Fatal(err)
	}

	want := []string{
		"ack-m-0123456789abcdef.json",
		"planted-dangling",
		"planted-live",
		"req-0000000000000000001-m-0123456789abcdef.json",
		"subdir",
	}

	// Repeated and concurrent calls must return the full list every time (d.fd offset untouched).
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 5 {
				got, rerr := dir.Readdirnames()
				if rerr != nil {
					t.Errorf("concurrent Readdirnames: %v", rerr)
					return
				}
				slices.Sort(got)
				if !slices.Equal(got, want) {
					t.Errorf("concurrent Readdirnames = %v, want %v", got, want)
					return
				}
			}
		}()
	}
	wg.Wait()

	assertSentinelUntouched(t, sentinel, wantBytes, wantMod)
	if _, err := os.Lstat(dangling); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dangling symlink target was created: %v", err)
	}

	if err := dir.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := dir.Readdirnames(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed Dir.Readdirnames() = %v, want os.ErrClosed", err)
	}
	if _, err := dir.ModTime(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed Dir.ModTime() = %v, want os.ErrClosed", err)
	}
}
