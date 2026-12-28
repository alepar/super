package wf

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"unicode/utf8"

	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
	"github.com/alepar/super-workflow/docs/proposals/go-api/internal/safefs"
)

// childErrLog is the file a child of claim writes its stderr to:
// <state dir>/child-logs/<run>/wf-<claim>.stderr. It is the one place that
// layout is spelled; the base name is pi's session id for the claim plus
// .stderr, which pi's launch grammar checks (a test pins the two agree).
// "" when the engine has no state dir: a library engine with no StateRoot
// records no stderr file, checks no path and creates no directory (its pi
// offers end 2>/dev/null, which pi's launch grammar refuses; the CLI always
// has a state dir).
func (c *cycle) childErrLog(claim string) string {
	if c.e.opts.StateRoot == "" {
		return ""
	}
	return filepath.Join(c.e.opts.StateRoot, "child-logs", string(c.run), "wf-"+claim+".stderr")
}

// errLogPathOK: absolute, and only letters, digits and / . _ - (the launch
// grammar's literal path).
func errLogPathOK(p string) bool {
	if !strings.HasPrefix(p, "/") {
		return false
	}
	for _, r := range p {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '/', r == '.', r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}

// ErrUnsafePath marks a path that escapes its trusted root, traverses a
// symlink below the root, or resolves to a non-regular file where a regular
// file is required.
var ErrUnsafePath = safefs.ErrUnsafePath

// errNotRealDir marks a child-log path component that is not a real
// directory (a symlink, or not a directory): the hand-out is refused.
var errNotRealDir = safefs.ErrNotRealDir

// makeChildLogDir creates dir, which lies under the state dir state, one
// component at a time below state, and requires each to be a real directory
// (O_NOFOLLOW: a symlink is refused, never followed), so the stderr file the
// child's shell writes and the engine reads stays under the state dir.
func makeChildLogDir(state, dir string) error {
	cState := filepath.Clean(state)
	cDir := filepath.Clean(dir)
	if filepath.IsAbs(cState) == filepath.IsAbs(cDir) {
		rel, err := filepath.Rel(cState, cDir)
		if err != nil || rel == "." || !filepath.IsLocal(rel) {
			return fmt.Errorf("%s is not under the state dir %s", dir, state)
		}
	} else {
		absState, err1 := filepath.Abs(cState)
		absDir, err2 := filepath.Abs(cDir)
		if err1 != nil || err2 != nil {
			return fmt.Errorf("%s is not under the state dir %s", dir, state)
		}
		rel, err := filepath.Rel(absState, absDir)
		if err != nil || rel == "." || !filepath.IsLocal(rel) {
			return fmt.Errorf("%s is not under the state dir %s", dir, state)
		}
	}
	return safefs.MkdirAll(state, dir, 0o755)
}

// makeChildTmpDir creates <state>/tmp below state (refusing a symlinked tmp
// component via makeChildLogDir) and returns its absolute path for a headless
// child's TMPDIR. StateDir is writable in every headless sandbox (read-only
// and writable), so shell heredocs (<<'EOF') and child tools never depend on /tmp.
func makeChildTmpDir(state string) (string, error) {
	absState, err := filepath.Abs(state)
	if err != nil {
		return "", err
	}
	dir := filepath.Join(absState, "tmp")
	if err := makeChildLogDir(absState, dir); err != nil {
		return "", err
	}
	return dir, nil
}

// unixSocketPathLimit returns the maximum printable byte length of a Unix
// domain socket path (sizeof(sockaddr_un.sun_path) - 1 for the trailing NUL):
// 107 on Linux (108-byte sun_path) and 103 on Darwin/BSD (104-byte sun_path).
func unixSocketPathLimit() int {
	if runtime.GOOS == "linux" {
		return 107
	}
	return 103
}

func allocateShortTmpDir(maxBytes int) (string, error) {
	const mktempReserve = len("/wf-0123456789")
	var bases []string
	if raw := os.TempDir(); raw != "" {
		if resolved, err := filepath.EvalSymlinks(raw); err == nil && filepath.IsAbs(resolved) && len(resolved)+mktempReserve <= maxBytes {
			bases = append(bases, resolved)
		}
	}
	if sysTmp, err := filepath.EvalSymlinks("/tmp"); err == nil && filepath.IsAbs(sysTmp) && len(sysTmp)+mktempReserve <= maxBytes {
		if len(bases) == 0 || bases[0] != sysTmp {
			bases = append(bases, sysTmp)
		}
	}
	if len(bases) == 0 {
		return "", fmt.Errorf("no short temporary base directory fits within %d bytes", maxBytes)
	}
	var lastErr error
	for _, base := range bases {
		dir, err := os.MkdirTemp(base, "wf-")
		if err != nil {
			lastErr = err
			continue
		}
		if len(dir) > maxBytes {
			_ = os.RemoveAll(dir)
			lastErr = fmt.Errorf("allocated %s (%d bytes) exceeds %d-byte limit", dir, len(dir), maxBytes)
			continue
		}
		return dir, nil
	}
	return "", lastErr
}

// resolveChildTmpDir resolves the TMPDIR for one headless child launch:
//   - HeadlessTmpDirInherit ("inherit"): returns ("", false, false, nil) so the
//     caller's TMPDIR is preserved untouched.
//   - Explicit absolute path: creates/verifies a real non-symlink leaf
//     directory and checks it against the harness's Unix socket path budget.
//   - Default (""): uses <stateRoot>/tmp when it fits within the harness's Unix
//     socket path budget (or when reserve <= 0), falling back to a short 0o700
//     os.MkdirTemp directory marked cleanup=true when <stateRoot>/tmp is too long.
func resolveChildTmpDir(stateRoot, cfgTmpDir string, reserve int) (dir string, setEnv bool, cleanup bool, err error) {
	if cfgTmpDir == HeadlessTmpDirInherit {
		return "", false, false, nil
	}
	osMax := unixSocketPathLimit()
	maxBytes := osMax - reserve
	if cfgTmpDir != "" {
		if err := validateHeadlessTmpDir(cfgTmpDir); err != nil {
			return "", false, false, fmt.Errorf("%w: %v", ErrRejected, err)
		}
		cleanDir := filepath.Clean(cfgTmpDir)
		if reserve > 0 && len(cleanDir) > maxBytes {
			return "", false, false, fmt.Errorf("%w: headless tmp-dir %s (%d bytes) exceeds harness socket path limit of %d bytes (OS Unix socket max %d minus %d-byte reserve)", ErrRejected, cleanDir, len(cleanDir), maxBytes, osMax, reserve)
		}
		parent := filepath.Dir(cleanDir)
		if cleanDir == parent {
			st, err := os.Lstat(cleanDir)
			if err != nil {
				return "", false, false, err
			}
			if !st.IsDir() {
				return "", false, false, fmt.Errorf("%w: headless tmp-dir %s: %w", ErrRejected, cleanDir, errNotRealDir)
			}
		} else {
			anchor := safefs.AnchorRoot(cleanDir, stateRoot)
			if anchor == parent {
				if err := os.MkdirAll(parent, 0o700); err != nil {
					return "", false, false, err
				}
			}
			if err := safefs.MkdirAll(anchor, cleanDir, 0o700); err != nil {
				if errors.Is(err, ErrUnsafePath) {
					return "", false, false, fmt.Errorf("%w: headless tmp-dir %s: %w", ErrRejected, cleanDir, err)
				}
				return "", false, false, err
			}
		}
		return cleanDir, true, false, nil
	}
	absState, err := filepath.Abs(stateRoot)
	if err != nil {
		return "", false, false, err
	}
	stateTmp := filepath.Join(absState, "tmp")
	if reserve <= 0 || len(stateTmp) <= maxBytes {
		dir, err := makeChildTmpDir(stateRoot)
		if err != nil {
			return "", false, false, err
		}
		return dir, true, false, nil
	}
	shortDir, err := allocateShortTmpDir(maxBytes)
	if err != nil {
		return "", false, false, fmt.Errorf("%w: default child TMPDIR %s (%d bytes) exceeds harness socket path limit of %d bytes (OS Unix socket max %d minus %d-byte reserve) and short fallback failed (%v); pass --headless-tmp-dir <short-dir> or --headless-tmp-dir inherit", ErrRejected, stateTmp, len(stateTmp), maxBytes, osMax, reserve, err)
	}
	return shortDir, true, true, nil
}

// Limits of the stderr excerpt a not-started offer quotes: its lines, the
// bytes of each, and the bytes read from the end of the file.
const (
	errLogExcerptLines = 3
	errLogExcerptBytes = 200
	errLogTailBytes    = 4 << 10
)

// errLogExcerpt is the last non-empty lines (at most 3) of the stderr file at
// path, each one line with its control characters escaped (escapeControl)
// and then cut to at most 200 bytes, cut ones ending in "…"; nil when the
// file is missing, empty, not a regular file, a symlink, or in a directory
// that is a symlink. Only the last errLogTailBytes are read (errLogTail).
func errLogExcerpt(path string, roots ...string) []string {
	if path == "" {
		return nil
	}
	hasRoot := false
	for _, r := range roots {
		if r != "" {
			hasRoot = true
			break
		}
	}
	if !hasRoot {
		if st, err := os.Lstat(filepath.Dir(path)); err != nil || !st.IsDir() {
			return nil
		}
	}
	b, ok := errLogTail(path, errLogTailBytes, roots...)
	if !ok {
		return nil
	}
	var lines []string
	for _, l := range strings.Split(string(b), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			lines = append(lines, l)
		}
	}
	if len(lines) > errLogExcerptLines {
		lines = lines[len(lines)-errLogExcerptLines:]
	}
	for i, l := range lines {
		lines[i] = cutLine(escapeControl(l), errLogExcerptBytes)
	}
	return lines
}

// errLogTail is at most the last limit bytes of the regular file at path,
// opened without following symlinks (O_NOFOLLOW) and without blocking on a
// FIFO; when the read starts inside the file, the partial first line is
// dropped. false when the file cannot be opened or is not a regular file.
func errLogTail(path string, limit int64, roots ...string) ([]byte, bool) {
	root := safefs.AnchorRoot(path, roots...)
	f, err := safefs.OpenFileNoFollow(root, path, os.O_RDONLY, 0, 0)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() {
		return nil, false
	}
	off := max(0, st.Size()-limit)
	b := make([]byte, st.Size()-off)
	n, err := f.ReadAt(b, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, false
	}
	b = b[:n]
	if off > 0 {
		if i := bytes.IndexByte(b, '\n'); i >= 0 {
			b = b[i+1:]
		}
	}
	return b, true
}

// escapeControl is s with every control character (C0, DEL and C1, ESC
// among them) and every invalid UTF-8 byte written as a visible escape
// (\x1b, \u009b), so a quoted stderr line cannot drive the terminal or the
// layout of the text it is printed in.
func escapeControl(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		r, n := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && n == 1:
			fmt.Fprintf(&b, "\\x%02x", s[i])
		case r < 0x20 || r == 0x7f:
			fmt.Fprintf(&b, "\\x%02x", r)
		case r >= 0x80 && r < 0xa0:
			fmt.Fprintf(&b, "\\u%04x", r)
		default:
			b.WriteString(s[i : i+n])
		}
		i += n
	}
	return b.String()
}

// cutLine is l if it fits max bytes, else its longest whole-rune prefix that,
// with the 3-byte "…", fits.
func cutLine(l string, max int) string {
	const ell = "…"
	if len(l) <= max {
		return l
	}
	n := max - len(ell)
	for n > 0 && !utf8.RuneStart(l[n]) {
		n--
	}
	return l[:n] + ell
}

// startLogOf returns a's Coordinator().StartLog renderer, or nil.
func startLogOf(a harness.Adapter) func(string) string {
	return a.Coordinator().StartLog
}
