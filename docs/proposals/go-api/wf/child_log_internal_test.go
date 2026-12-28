package wf

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
)

func TestChildErrLogLayout(t *testing.T) {
	c := &cycle{e: &Engine{opts: EngineOptions{StateRoot: "/s"}}, run: "r1"}
	if got, want := c.childErrLog("0a1b"), "/s/child-logs/r1/wf-0a1b.stderr"; got != want {
		t.Errorf("childErrLog = %q, want %q", got, want)
	}
	c = &cycle{e: &Engine{}, run: "r1"}
	if got := c.childErrLog("0a1b"); got != "" {
		t.Errorf("childErrLog with no state root = %q, want empty", got)
	}
}

func TestChildErrLogMatchesPiSessionID(t *testing.T) {
	const claim = "0a1b2c3d4e5f6071"
	c := &cycle{e: &Engine{opts: EngineOptions{StateRoot: "/s"}}, run: "r1"}
	line := harness.For("pi").SpawnLine(harness.Spawn{Brief: "b", Claim: claim, ErrLog: "/x/y.stderr"})
	m := regexp.MustCompile(`--session-id (\S+)`).FindStringSubmatch(line)
	if m == nil {
		t.Fatalf("no --session-id in %q", line)
	}
	if got, want := filepath.Base(c.childErrLog(claim)), m[1]+".stderr"; got != want {
		t.Errorf("helper base name = %q, pi's session id plus .stderr = %q", got, want)
	}
}

func TestErrLogPathOK(t *testing.T) {
	for p, want := range map[string]bool{
		"/s/child-logs/r/wf-0a.stderr": true,
		"/s s/child-logs/r/x.stderr":   false,
		"rel/x.stderr":                 false,
		"/s/$x":                        false,
		"/s/'x":                        false,
		"/s/é":                         false,
		"":                             false,
	} {
		if got := errLogPathOK(p); got != want {
			t.Errorf("errLogPathOK(%q) = %v, want %v", p, got, want)
		}
	}
}

func TestErrLogExcerpt(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	long := strings.Repeat("x", 250)
	got := errLogExcerpt(write("a", "line1\n\nline2\n"+long+"\n   \nline4\n"))
	if len(got) != 3 || got[0] != "line2" || got[2] != "line4" {
		t.Fatalf("excerpt = %q, want line2, a cut line, line4", got)
	}
	if want := strings.Repeat("x", 197) + "…"; got[1] != want || len(got[1]) != 200 {
		t.Errorf("cut line = %q (%d bytes), want 197 x and …", got[1], len(got[1]))
	}
	if got := errLogExcerpt(write("empty", "")); got != nil {
		t.Errorf("empty file excerpt = %q, want nil", got)
	}
	if got := errLogExcerpt(write("blank", "\n  \n")); got != nil {
		t.Errorf("blank-lines file excerpt = %q, want nil", got)
	}
	if got := errLogExcerpt(filepath.Join(dir, "missing")); got != nil {
		t.Errorf("missing file excerpt = %q, want nil", got)
	}
	// Multi-byte runes at the cut are never split, at every offset.
	for pad := 0; pad < 4; pad++ {
		l := strings.Repeat("x", 190+pad) + strings.Repeat("é", 20)
		cut := errLogExcerpt(write("m", l+"\n"))
		if len(cut) != 1 || len(cut[0]) > 200 || !utf8.ValidString(cut[0]) || !strings.HasSuffix(cut[0], "…") {
			t.Errorf("pad %d: excerpt %q (%d bytes), want valid UTF-8 of at most 200 bytes ending in …", pad, cut, len(cut[0]))
		}
	}
}

// The adapter's launch matching takes the recorded ErrLog: a child whose
// launch wrote stderr to another directory does not resolve, the exact one
// does.
func TestResolveWithRecordedErrLog(t *testing.T) {
	const claim, coord = "0a1b2c3d4e5f6071", "coord"
	kid := "wf-" + claim
	root := t.TempDir()
	at := time.Now().Add(-time.Minute).UTC()
	recorded := "/s/child-logs/r1/wf-" + claim + ".stderr"
	elsewhere := "/elsewhere/child-logs/r1/wf-" + claim + ".stderr"
	brief := "wf prompt --claim " + claim + "\n"
	pi := harness.For("pi")
	cmd := func(errLog string) map[string]any {
		return map[string]any{"type": "message", "timestamp": at.Add(10 * time.Second).Format(time.RFC3339Nano), "message": map[string]any{"role": "assistant", "stopReason": "toolUse", "content": []any{
			map[string]any{"type": "toolCall", "name": "bash", "arguments": map[string]any{"command": pi.SpawnLine(harness.Spawn{Brief: brief, Claim: claim, ErrLog: errLog})}}}}}
	}
	kick := func(text string) map[string]any {
		return map[string]any{"type": "message", "message": map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": text}}}}
	}
	session := func(id string, created time.Time, rs ...map[string]any) {
		lines := []string{`{"type":"session","version":3,"id":"` + id + `","timestamp":"` + created.Format(time.RFC3339Nano) + `","cwd":"/work"}`}
		for _, r := range rs {
			if _, ok := r["timestamp"]; !ok {
				r["timestamp"] = created.Format(time.RFC3339Nano)
			}
			b, _ := json.Marshal(r)
			lines = append(lines, string(b))
		}
		p := filepath.Join(root, "sessions", "--work--", "2026-11-19T00-00-00-000Z_"+id+".jsonl")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	session(coord, at, kick("run the workflow"), cmd(elsewhere))
	session(kid, at.Add(11*time.Second), kick(brief))
	// A wanted child of the same claim resolves only with the recorded path.
	w := harness.Want{Token: claim, After: at, ErrLog: recorded}
	if _, ok := pi.Transcripts().Resolve(root, coord, []harness.Want{w})[w]; ok {
		t.Error("Resolve found a child launched with another stderr directory")
	}
	w.ErrLog = elsewhere
	if _, ok := pi.Transcripts().Resolve(root, coord, []harness.Want{w})[w]; !ok {
		t.Error("Resolve did not find the child launched with the recorded stderr path")
	}
}

// The excerpt follows no link: a symlinked stderr file, a file in a
// symlinked directory and a FIFO give no excerpt (and the FIFO no hang).
func TestErrLogExcerptFollowsNoLink(t *testing.T) {
	dir := t.TempDir()
	secret := filepath.Join(dir, "secret")
	if err := os.WriteFile(secret, []byte("secret line\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	logs := filepath.Join(dir, "logs")
	if err := os.Mkdir(logs, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(logs, "wf-a.stderr")
	if err := os.Symlink(secret, link); err != nil {
		t.Fatal(err)
	}
	if got := errLogExcerpt(link); got != nil {
		t.Errorf("a symlinked stderr file was followed: %q", got)
	}
	real := filepath.Join(dir, "real")
	if err := os.Mkdir(real, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(real, "wf-b.stderr"), []byte("hidden\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(dir, "linked")); err != nil {
		t.Fatal(err)
	}
	if got := errLogExcerpt(filepath.Join(dir, "linked", "wf-b.stderr")); got != nil {
		t.Errorf("a file in a symlinked directory was read: %q", got)
	}
	fifo := filepath.Join(logs, "wf-c.stderr")
	if err := syscall.Mkfifo(fifo, 0o644); err != nil {
		t.Fatal(err)
	}
	if got := errLogExcerpt(fifo); got != nil {
		t.Errorf("a FIFO gave an excerpt: %q", got)
	}
}

// Only the tail of a large stderr file is read, and the partial line it
// starts inside is dropped.
func TestErrLogTailIsBounded(t *testing.T) {
	p := filepath.Join(t.TempDir(), "big")
	body := "HEAD-MARK\n" + strings.Repeat("filler line\n", 100000) + "almost\nlast\n"
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	b, ok := errLogTail(p, errLogTailBytes)
	if !ok || len(b) > errLogTailBytes || len(b) == 0 {
		t.Fatalf("errLogTail = %d bytes, %v; want at most %d", len(b), ok, errLogTailBytes)
	}
	if strings.Contains(string(b), "HEAD-MARK") || !strings.HasPrefix(string(b), "filler line\n") || !strings.HasSuffix(string(b), "almost\nlast\n") {
		t.Errorf("errLogTail = %q...%q, want whole lines up to the end", string(b)[:24], string(b)[len(b)-24:])
	}
	if got := errLogExcerpt(p); len(got) != 3 || got[2] != "last" || got[1] != "almost" {
		t.Errorf("excerpt of a large file = %q", got)
	}
	small := filepath.Join(t.TempDir(), "small")
	if err := os.WriteFile(small, []byte("one\ntwo"), 0o644); err != nil {
		t.Fatal(err)
	}
	if b, ok := errLogTail(small, errLogTailBytes); !ok || string(b) != "one\ntwo" {
		t.Errorf("a file under the limit = %q, %v; want it whole", b, ok)
	}
}

func TestEscapeControl(t *testing.T) {
	in := "a\x1b[31mb\x07\x7f\u009bc\xffd\té"
	want := `a\x1b[31mb\x07\x7f\u009bc\xffd\x09é`
	if got := escapeControl(in); got != want {
		t.Errorf("escapeControl(%q) = %q, want %q", in, got, want)
	}
	p := filepath.Join(t.TempDir(), "esc")
	if err := os.WriteFile(p, []byte("\x1b[2Jcleared\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := errLogExcerpt(p); len(got) != 1 || got[0] != `\x1b[2Jcleared` {
		t.Errorf("excerpt = %q, want the escape written out", got)
	}
}

func TestMakeChildLogDirRefusesALink(t *testing.T) {
	state := t.TempDir()
	if err := makeChildLogDir(state, filepath.Join(state, "child-logs", "r1")); err != nil {
		t.Fatalf("a fresh child log dir: %v", err)
	}
	if err := makeChildLogDir(state, filepath.Join(state, "child-logs", "r1")); err != nil {
		t.Fatalf("an existing child log dir: %v", err)
	}
	elsewhere := t.TempDir()
	if err := os.Symlink(elsewhere, filepath.Join(state, "child-logs", "r2")); err != nil {
		t.Fatal(err)
	}
	if err := makeChildLogDir(state, filepath.Join(state, "child-logs", "r2")); !errors.Is(err, errNotRealDir) {
		t.Errorf("a symlinked run dir = %v, want errNotRealDir", err)
	}
	if err := os.WriteFile(filepath.Join(state, "child-logs", "r3"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := makeChildLogDir(state, filepath.Join(state, "child-logs", "r3")); !errors.Is(err, errNotRealDir) {
		t.Errorf("a file in the dir's place = %v, want errNotRealDir", err)
	}
	if err := makeChildLogDir(state, "/elsewhere/child-logs/r1"); err == nil {
		t.Error("a dir outside the state dir was accepted")
	}
}

func TestMakeChildTmpDir(t *testing.T) {
	base := t.TempDir()
	t.Chdir(base)

	// Relative state path resolves to an absolute <state>/tmp and is idempotent.
	dir, err := makeChildTmpDir("rel-state")
	if err != nil {
		t.Fatalf("makeChildTmpDir(rel-state): %v", err)
	}
	want := filepath.Join(base, "rel-state", "tmp")
	if !filepath.IsAbs(dir) || dir != want {
		t.Fatalf("makeChildTmpDir(rel-state) = %q, want %q", dir, want)
	}
	st, err := os.Lstat(dir)
	if err != nil || !st.IsDir() {
		t.Fatalf("Lstat(%q) = %v, %v; want real directory", dir, st, err)
	}
	if again, err := makeChildTmpDir("rel-state"); err != nil || again != dir {
		t.Fatalf("second makeChildTmpDir = (%q, %v), want (%q, nil)", again, err, dir)
	}

	// A symlinked <state>/tmp is refused with errNotRealDir.
	linkedState := t.TempDir()
	elsewhere := t.TempDir()
	if err := os.Symlink(elsewhere, filepath.Join(linkedState, "tmp")); err != nil {
		t.Fatal(err)
	}
	if _, err := makeChildTmpDir(linkedState); !errors.Is(err, errNotRealDir) {
		t.Errorf("symlinked tmp: got %v, want errNotRealDir", err)
	}

	// A regular file at <state>/tmp is refused with errNotRealDir.
	fileState := t.TempDir()
	if err := os.WriteFile(filepath.Join(fileState, "tmp"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := makeChildTmpDir(fileState); !errors.Is(err, errNotRealDir) {
		t.Errorf("regular file tmp: got %v, want errNotRealDir", err)
	}
}

func TestResolveChildTmpDir(t *testing.T) {
	const claudeReserve = 35
	maxClaudeBytes := unixSocketPathLimit() - claudeReserve

	// 1. "inherit" leaves caller TMPDIR untouched and creates no <state>/tmp.
	inhState := t.TempDir()
	dir, setEnv, cleanup, err := resolveChildTmpDir(inhState, HeadlessTmpDirInherit, claudeReserve)
	if err != nil || dir != "" || setEnv || cleanup {
		t.Fatalf("resolveChildTmpDir(inherit) = (%q, %v, %v, %v), want (\"\", false, false, nil)", dir, setEnv, cleanup, err)
	}
	if _, statErr := os.Lstat(filepath.Join(inhState, "tmp")); !os.IsNotExist(statErr) {
		t.Fatalf("inherit unexpectedly created <state>/tmp: %v", statErr)
	}

	// 2. Short StateRoot within socket budget uses <state>/tmp without cleanup.
	shortBase, err := os.MkdirTemp("/tmp", "wfs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(shortBase) })
	if len(filepath.Join(shortBase, "tmp")) <= maxClaudeBytes {
		gotDir, gotSet, gotClean, err := resolveChildTmpDir(shortBase, "", claudeReserve)
		if err != nil {
			t.Fatalf("resolveChildTmpDir(short state): %v", err)
		}
		want := filepath.Join(shortBase, "tmp")
		if gotDir != want || !gotSet || gotClean {
			t.Fatalf("resolveChildTmpDir(short state) = (%q, %v, %v), want (%q, true, false)", gotDir, gotSet, gotClean, want)
		}
	}

	// 3. Deep StateRoot exceeding Claude's socket budget allocates a short 0o700 fallback dir; reserve=0 keeps <state>/tmp.
	deepState := filepath.Join(t.TempDir(), strings.Repeat("deep-state-segment-", 6))
	if err := os.MkdirAll(deepState, 0o755); err != nil {
		t.Fatal(err)
	}
	// Even when the parent process's TMPDIR is also overly long, fallback succeeds via /tmp.
	t.Setenv("TMPDIR", filepath.Join(deepState, "ambient-long-tmp"))
	if err := os.MkdirAll(os.Getenv("TMPDIR"), 0o755); err != nil {
		t.Fatal(err)
	}

	shortFallback, setFallback, cleanFallback, err := resolveChildTmpDir(deepState, "", claudeReserve)
	if err != nil {
		t.Fatalf("resolveChildTmpDir(deep, claudeReserve): %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(shortFallback) })
	if !setFallback || !cleanFallback {
		t.Fatalf("fallback flags = (setEnv=%v, cleanup=%v), want (true, true)", setFallback, cleanFallback)
	}
	if len(shortFallback) > maxClaudeBytes {
		t.Fatalf("shortFallback %q (%d bytes) exceeds maxClaudeBytes %d", shortFallback, len(shortFallback), maxClaudeBytes)
	}
	st, err := os.Lstat(shortFallback)
	if err != nil || !st.IsDir() || st.Mode().Perm() != 0o700 {
		t.Fatalf("shortFallback Lstat = (%v, %v), want real 0o700 directory", st, err)
	}

	codexDir, codexSet, codexClean, err := resolveChildTmpDir(deepState, "", 0)
	if err != nil {
		t.Fatalf("resolveChildTmpDir(deep, reserve=0): %v", err)
	}
	if codexDir != filepath.Join(deepState, "tmp") || !codexSet || codexClean {
		t.Fatalf("resolveChildTmpDir(deep, reserve=0) = (%q, %v, %v), want (%q, true, false)", codexDir, codexSet, codexClean, filepath.Join(deepState, "tmp"))
	}

	// 4. Explicit absolute path: creates/validates real leaf dir, refuses symlink leaf, refuses > maxBytes when reserve > 0.
	explicitDir := filepath.Join(shortBase, "custom")
	gotExp, expSet, expClean, err := resolveChildTmpDir(deepState, explicitDir, claudeReserve)
	if err != nil || gotExp != explicitDir || !expSet || expClean {
		t.Fatalf("resolveChildTmpDir(explicit short) = (%q, %v, %v, %v), want (%q, true, false, nil)", gotExp, expSet, expClean, err, explicitDir)
	}
	if st, err := os.Lstat(explicitDir); err != nil || !st.IsDir() {
		t.Fatalf("explicitDir Lstat = %v, %v", st, err)
	}

	symlinkLeaf := filepath.Join(shortBase, "linked")
	if err := os.Symlink(explicitDir, symlinkLeaf); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := resolveChildTmpDir(deepState, symlinkLeaf, claudeReserve); !errors.Is(err, ErrRejected) || !errors.Is(err, errNotRealDir) {
		t.Fatalf("symlink explicit tmp-dir = %v, want ErrRejected + errNotRealDir", err)
	}

	tooLongExplicit := filepath.Join(deepState, "explicit-too-long")
	_, _, _, err = resolveChildTmpDir(deepState, tooLongExplicit, claudeReserve)
	if !errors.Is(err, ErrRejected) || !strings.Contains(err.Error(), tooLongExplicit) {
		t.Fatalf("too-long explicit tmp-dir for claude = %v, want ErrRejected naming path", err)
	}
	// With reserve == 0 (Codex), the same explicit long path is accepted.
	if gotLong, setLong, cleanLong, err := resolveChildTmpDir(deepState, tooLongExplicit, 0); err != nil || gotLong != tooLongExplicit || !setLong || cleanLong {
		t.Fatalf("long explicit tmp-dir for reserve=0 = (%q, %v, %v, %v), want (%q, true, false, nil)", gotLong, setLong, cleanLong, err, tooLongExplicit)
	}

	// 5. Symlinked intermediate directory beneath stateRoot is refused O_NOFOLLOW without creating outside target.
	outsideTarget := t.TempDir()
	linkedParent := filepath.Join(shortBase, "linked-sub")
	if err := os.Symlink(outsideTarget, linkedParent); err != nil {
		t.Fatal(err)
	}
	escapedTmp := filepath.Join(linkedParent, "escaped-leaf")
	if _, _, _, err := resolveChildTmpDir(shortBase, escapedTmp, 0); !errors.Is(err, ErrRejected) || !errors.Is(err, errNotRealDir) {
		t.Fatalf("symlinked intermediate dir under stateRoot = %v, want ErrRejected + errNotRealDir", err)
	}
	if _, statErr := os.Lstat(filepath.Join(outsideTarget, "escaped-leaf")); !os.IsNotExist(statErr) {
		t.Fatalf("symlinked intermediate dir created leaf outside stateRoot: %v", statErr)
	}
}
