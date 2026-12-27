package mcpgw

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
)

const (
	// ReceiptKindInventory identifies an InventoryReceipt line in receipts.jsonl.
	ReceiptKindInventory = "inventory"
	// ReceiptKindCall identifies a CallReceipt line in receipts.jsonl.
	ReceiptKindCall = "call"
)

// ReceiptRecord is one append-only JSONL record in <runDir>/mcpgw/receipts.jsonl.
type ReceiptRecord struct {
	Kind      string            `json:"kind"` // "inventory" | "call"
	At        time.Time         `json:"at"`
	Inventory *InventoryReceipt `json:"inventory,omitempty"`
	Call      *CallReceipt      `json:"call,omitempty"`
}

func (r ReceiptRecord) validate() error {
	switch r.Kind {
	case ReceiptKindInventory:
		if r.Inventory == nil || r.Call != nil {
			return errors.New("mcpgw: inventory receipt record requires non-nil inventory and nil call")
		}
		return nil
	case ReceiptKindCall:
		if r.Call == nil || r.Inventory != nil {
			return errors.New("mcpgw: call receipt record requires non-nil call and nil inventory")
		}
		return nil
	default:
		return fmt.Errorf("mcpgw: unknown receipt record kind %q", r.Kind)
	}
}

type receiptFile interface {
	io.ReadWriteSeeker
	io.Closer
	Truncate(size int64) error
	Sync() error
}

// ReceiptLog is a mutex-serialized, crash-durable, torn-line-safe JSONL writer
// for gateway inventory and call receipts.
type ReceiptLog struct {
	mu                sync.Mutex
	path              string
	f                 receiptFile
	offset            int64
	truncatedOnOpen   bool
	launchInventories map[string]map[string]map[string]InventoryReceipt
}

type launchInventoryIndexDoc struct {
	LaunchID   string                                 `json:"launchId"`
	LogOffset  int64                                  `json:"logOffset"`
	LineOffset int64                                  `json:"lineOffset"`
	LineLen    int                                    `json:"lineLen"`
	LineSHA256 string                                 `json:"lineSha256"`
	ByRun      map[string]map[string]InventoryReceipt `json:"byRun,omitempty"`
}

func launchInventoryIndexPath(receiptLogPath, launchID string) (string, bool) {
	if receiptLogPath == "" || !form.IsSafeSinglePathSegment(launchID) {
		return "", false
	}
	return filepath.Join(filepath.Dir(filepath.Clean(receiptLogPath)), "launches", launchID+".inventory.json"), true
}

func recordLaunchInventoryInMap(dst map[string]map[string]map[string]InventoryReceipt, inv InventoryReceipt) {
	if inv.LaunchID == "" || inv.Server == "" {
		return
	}
	byRun := dst[inv.LaunchID]
	if byRun == nil {
		byRun = make(map[string]map[string]InventoryReceipt)
		dst[inv.LaunchID] = byRun
	}
	bySrv := byRun[inv.RunID]
	if bySrv == nil {
		bySrv = make(map[string]InventoryReceipt)
		byRun[inv.RunID] = bySrv
	}
	bySrv[inv.Server] = inv
}

func writeLaunchInventoryIndex(receiptLogPath, launchID string, lineOffset int64, lineLen int, logOffset int64, lineSHA256 string, byRun map[string]map[string]InventoryReceipt) {
	idxPath, ok := launchInventoryIndexPath(receiptLogPath, launchID)
	if !ok {
		return
	}
	launchesDir := filepath.Dir(idxPath)
	if err := os.MkdirAll(launchesDir, 0o700); err != nil {
		_ = os.Remove(idxPath)
		return
	}
	clonedByRun := make(map[string]map[string]InventoryReceipt, len(byRun))
	for rID, bySrv := range byRun {
		clonedByRun[rID] = maps.Clone(bySrv)
	}
	raw, err := json.Marshal(launchInventoryIndexDoc{
		LaunchID:   launchID,
		LogOffset:  logOffset,
		LineOffset: lineOffset,
		LineLen:    lineLen,
		LineSHA256: lineSHA256,
		ByRun:      clonedByRun,
	})
	if err != nil {
		_ = os.Remove(idxPath)
		return
	}
	raw = append(raw, '\n')

	tmp, err := os.CreateTemp(launchesDir, ".inv-"+launchID+"-*.tmp")
	if err != nil {
		_ = os.Remove(idxPath)
		return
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
		_ = os.Remove(idxPath)
		return
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(idxPath)
		return
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(idxPath)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(idxPath)
		return
	}
	if err := os.Rename(tmpPath, idxPath); err != nil {
		_ = os.Remove(idxPath)
		return
	}
	cleanup = false
}

func committedPrefixEnd(data []byte) int64 {
	for i := len(data) - 1; i >= 0; i-- {
		if data[i] == '\n' {
			return int64(i + 1)
		}
	}
	return 0
}

// OpenReceiptLog opens or creates path (0600, creating parent directories 0700),
// truncating and fsyncing any uncommitted trailing bytes after the last newline
// left by an interrupted prior writer.
func OpenReceiptLog(path string) (*ReceiptLog, error) {
	if path == "" {
		return nil, errors.New("mcpgw: empty receipt log path")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	log, err := newReceiptLogFromFile(path, f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return log, nil
}

func newReceiptLogFromFile(path string, f receiptFile) (*ReceiptLog, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	committedEnd := committedPrefixEnd(data)
	truncated := false
	if int64(len(data)) > committedEnd {
		if err := f.Truncate(committedEnd); err != nil {
			return nil, err
		}
		if err := f.Sync(); err != nil {
			return nil, err
		}
		truncated = true
	}
	if _, err := f.Seek(committedEnd, io.SeekStart); err != nil {
		return nil, err
	}
	invByLaunch := make(map[string]map[string]map[string]InventoryReceipt)
	if committedEnd > 0 {
		_, _ = parseCommittedReceiptLines(data[:committedEnd], 0, func(rec ReceiptRecord) {
			if rec.Kind == ReceiptKindInventory && rec.Inventory != nil {
				recordLaunchInventoryInMap(invByLaunch, *rec.Inventory)
			}
		})
	}
	return &ReceiptLog{
		path:              path,
		f:                 f,
		offset:            committedEnd,
		truncatedOnOpen:   truncated,
		launchInventories: invByLaunch,
	}, nil
}

// Path returns the filesystem path of the receipt log.
func (l *ReceiptLog) Path() string {
	return l.path
}

// TruncatedOnOpen reports whether OpenReceiptLog truncated an uncommitted
// torn trailing line at startup.
func (l *ReceiptLog) TruncatedOnOpen() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.truncatedOnOpen
}

// Append validates, marshals, writes, and fsyncs rec as one newline-terminated
// JSONL line. If writing or syncing fails partway through, Append truncates and
// seeks the file back to the pre-write committed offset before returning the error.
func (l *ReceiptLog) Append(rec ReceiptRecord) error {
	if err := rec.validate(); err != nil {
		return err
	}
	if rec.At.IsZero() {
		rec.At = time.Now().UTC()
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	line := make([]byte, len(raw)+1)
	copy(line, raw)
	line[len(raw)] = '\n'

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return errors.New("mcpgw: receipt log is closed")
	}

	preOffset := l.offset
	if _, err := l.f.Seek(preOffset, io.SeekStart); err != nil {
		return err
	}
	if err := writeAllAndSync(l.f, line); err != nil {
		_ = l.f.Truncate(preOffset)
		_, _ = l.f.Seek(preOffset, io.SeekStart)
		_ = l.f.Sync()
		return err
	}
	l.offset = preOffset + int64(len(line))
	if rec.Kind == ReceiptKindInventory && rec.Inventory != nil {
		if l.launchInventories == nil {
			l.launchInventories = make(map[string]map[string]map[string]InventoryReceipt)
		}
		recordLaunchInventoryInMap(l.launchInventories, *rec.Inventory)
		lineSum := sha256.Sum256(line)
		writeLaunchInventoryIndex(
			l.path,
			rec.Inventory.LaunchID,
			preOffset,
			len(line),
			l.offset,
			hex.EncodeToString(lineSum[:]),
			l.launchInventories[rec.Inventory.LaunchID],
		)
	}
	return nil
}

func writeAllAndSync(f receiptFile, buf []byte) error {
	written := 0
	for written < len(buf) {
		n, err := f.Write(buf[written:])
		if n > 0 {
			written += n
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return f.Sync()
}

// AppendInventory appends an InventoryReceipt record to l.
func (l *ReceiptLog) AppendInventory(r InventoryReceipt) error {
	at := r.CompletedAt
	if at.IsZero() {
		at = r.UpdatedAt
	}
	cp := r
	return l.Append(ReceiptRecord{
		Kind:      ReceiptKindInventory,
		At:        at,
		Inventory: &cp,
	})
}

// AppendCall appends a CallReceipt record to l.
func (l *ReceiptLog) AppendCall(r CallReceipt) error {
	at := r.CompletedAt
	if at.IsZero() {
		at = r.StartedAt
	}
	cp := r
	return l.Append(ReceiptRecord{
		Kind: ReceiptKindCall,
		At:   at,
		Call: &cp,
	})
}

// Hooks returns a Hooks struct wired to persist inventory and call receipts to l.
func (l *ReceiptLog) Hooks() Hooks {
	return Hooks{
		OnInventory:    l.AppendInventory,
		OnCallComplete: l.AppendCall,
	}
}

// Close flushes and closes the underlying file. Repeated Close calls return nil.
func (l *ReceiptLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return nil
	}
	f := l.f
	l.f = nil
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// ReadReceiptLog reads committed newline-terminated ReceiptRecords from path
// without mutating the file on disk.
//
//   - When path does not exist, returns (nil, false, false, nil).
//   - When path has uncommitted trailing bytes after the last '\n' (or no '\n'
//     at all in a non-empty file), parses all committed lines and returns
//     truncated=true with err=nil.
//   - When any committed non-empty line is malformed JSON or an invalid
//     ReceiptRecord, returns a non-nil err.
func ReadReceiptLog(path string) (records []ReceiptRecord, existed bool, truncated bool, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, false, nil
		}
		return nil, false, false, err
	}
	if len(data) == 0 {
		return nil, true, false, nil
	}

	committedEnd := int(committedPrefixEnd(data))
	if committedEnd == 0 {
		return nil, true, true, nil
	}
	if committedEnd < len(data) {
		truncated = true
	}

	committed := data[:committedEnd]
	lineStart := 0
	lineNum := 0
	for i := 0; i < len(committed); i++ {
		if committed[i] != '\n' {
			continue
		}
		lineNum++
		line := committed[lineStart:i]
		lineStart = i + 1
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if len(line) == 0 {
			continue
		}
		if _, err := form.CanonicalJSON(json.RawMessage(line)); err != nil {
			return nil, true, truncated, fmt.Errorf("mcpgw: decode receipt line %d: %w", lineNum, err)
		}
		var rec ReceiptRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, true, truncated, fmt.Errorf("mcpgw: decode receipt line %d: %w", lineNum, err)
		}
		if err := rec.validate(); err != nil {
			return nil, true, truncated, fmt.Errorf("line %d: %w", lineNum, err)
		}
		records = append(records, rec)
	}
	return records, true, truncated, nil
}

const receiptAnchorMaxBytes int64 = 256

type receiptLaunchServerKey struct {
	runID    string
	launchID string
	server   string
}

type cachedInventoryFile struct {
	offset    int64
	lineCount int
	modTime   time.Time
	anchorLen int64
	anchorSum [32]byte
	latest    map[receiptLaunchServerKey]InventoryReceipt
}

// ReceiptInventoryCache incrementally scans append-only receipts.jsonl files
// and indexes the latest InventoryReceipt per (RunID, LaunchID, Server) so
// repeated launch settlements do not reparse historical lines.
type ReceiptInventoryCache struct {
	mu    sync.Mutex
	files map[string]*cachedInventoryFile
}

// NewReceiptInventoryCache constructs an empty incremental receipt inventory cache.
func NewReceiptInventoryCache() *ReceiptInventoryCache {
	return &ReceiptInventoryCache{
		files: make(map[string]*cachedInventoryFile),
	}
}

func parseCommittedReceiptLines(committed []byte, baseLine int, onRecord func(ReceiptRecord)) (int, error) {
	lineStart := 0
	lineNum := baseLine
	for i := 0; i < len(committed); i++ {
		if committed[i] != '\n' {
			continue
		}
		lineNum++
		line := committed[lineStart:i]
		lineStart = i + 1
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if len(line) == 0 {
			continue
		}
		if _, err := form.CanonicalJSON(json.RawMessage(line)); err != nil {
			return lineNum, fmt.Errorf("mcpgw: decode receipt line %d: %w", lineNum, err)
		}
		var rec ReceiptRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return lineNum, fmt.Errorf("mcpgw: decode receipt line %d: %w", lineNum, err)
		}
		if err := rec.validate(); err != nil {
			return lineNum, fmt.Errorf("line %d: %w", lineNum, err)
		}
		onRecord(rec)
	}
	return lineNum, nil
}

func tryLookupLaunchInventoryIndex(f *os.File, size int64, cleanPath, runID, launchID string, servers []string) (map[string]InventoryReceipt, bool, bool) {
	idxPath, ok := launchInventoryIndexPath(cleanPath, launchID)
	if !ok {
		return nil, false, false
	}
	rawIdx, err := os.ReadFile(idxPath)
	if err != nil {
		return nil, false, false
	}
	var doc launchInventoryIndexDoc
	if err := json.Unmarshal(rawIdx, &doc); err != nil {
		return nil, false, false
	}
	if doc.LaunchID != launchID ||
		doc.LineOffset < 0 ||
		doc.LineLen <= 0 ||
		doc.LineOffset+int64(doc.LineLen) != doc.LogOffset ||
		doc.LogOffset <= 0 ||
		doc.LogOffset > size ||
		!isLowerHex64(doc.LineSHA256) {
		return nil, false, false
	}
	lineBuf := make([]byte, doc.LineLen)
	if _, err := f.ReadAt(lineBuf, doc.LineOffset); err != nil {
		return nil, false, false
	}
	sum := sha256.Sum256(lineBuf)
	if hex.EncodeToString(sum[:]) != doc.LineSHA256 {
		return nil, false, false
	}

	truncated := lineBuf[len(lineBuf)-1] != '\n'
	if size > doc.LogOffset {
		var last [1]byte
		if _, err := f.ReadAt(last[:], size-1); err != nil {
			return nil, false, false
		}
		truncated = last[0] != '\n'
	}

	if len(servers) == 0 {
		return nil, truncated, true
	}
	out := make(map[string]InventoryReceipt, len(servers))
	bySrv := doc.ByRun[runID]
	var fallbackBySrv map[string]InventoryReceipt
	if runID != "" {
		fallbackBySrv = doc.ByRun[""]
	}
	for _, srv := range servers {
		if inv, found := bySrv[srv]; found {
			out[srv] = inv
			continue
		}
		if inv, found := fallbackBySrv[srv]; found {
			out[srv] = inv
		}
	}
	return out, truncated, true
}

// LookupLaunchInventory reads the O(1) per-launch inventory index written by
// ReceiptLog when present (falling back to incrementally scanning newly appended
// bytes in path) and returns the latest committed InventoryReceipt per server in
// servers for (runID, launchID), along with existed/truncated/error flags matching
// ReadReceiptLog.
func (c *ReceiptInventoryCache) LookupLaunchInventory(path, runID, launchID string, servers []string) (latest map[string]InventoryReceipt, existed bool, truncated bool, err error) {
	cleanPath := filepath.Clean(path)
	f, openErr := os.Open(cleanPath)
	if openErr != nil {
		if errors.Is(openErr, os.ErrNotExist) {
			c.mu.Lock()
			delete(c.files, cleanPath)
			c.mu.Unlock()
			return nil, false, false, nil
		}
		return nil, false, false, openErr
	}
	defer f.Close()

	st, statErr := f.Stat()
	if statErr != nil {
		return nil, false, false, statErr
	}
	size := st.Size()
	modTime := st.ModTime()
	if size == 0 {
		c.mu.Lock()
		c.files[cleanPath] = &cachedInventoryFile{
			modTime: modTime,
			latest:  make(map[receiptLaunchServerKey]InventoryReceipt),
		}
		c.mu.Unlock()
		return nil, true, false, nil
	}

	c.mu.Lock()
	entry := c.files[cleanPath]
	if entry != nil && entry.offset > 0 && size == entry.offset && modTime.Equal(entry.modTime) {
		snap := snapshotLaunchInventoryLocked(entry, runID, launchID, servers)
		c.mu.Unlock()
		return snap, true, false, nil
	}
	c.mu.Unlock()

	if idxOut, idxTrunc, ok := tryLookupLaunchInventoryIndex(f, size, cleanPath, runID, launchID, servers); ok {
		return idxOut, true, idxTrunc, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	entry = c.files[cleanPath]
	canAppendScan := false
	if entry != nil && entry.offset > 0 && size >= entry.offset {
		if size == entry.offset && modTime.Equal(entry.modTime) {
			return snapshotLaunchInventoryLocked(entry, runID, launchID, servers), true, false, nil
		}
		if entry.anchorLen > 0 && entry.offset >= entry.anchorLen {
			anchorBuf := make([]byte, entry.anchorLen)
			if _, rErr := f.ReadAt(anchorBuf, entry.offset-entry.anchorLen); rErr == nil {
				if sha256.Sum256(anchorBuf) == entry.anchorSum && size > entry.offset {
					canAppendScan = true
				}
			}
		}
	}

	var startOffset int64
	var baseLine int
	var targetMap map[receiptLaunchServerKey]InventoryReceipt
	if canAppendScan {
		startOffset = entry.offset
		baseLine = entry.lineCount
		targetMap = entry.latest
	} else {
		startOffset = 0
		baseLine = 0
		targetMap = make(map[receiptLaunchServerKey]InventoryReceipt)
	}

	if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
		return nil, false, false, err
	}
	delta, err := io.ReadAll(f)
	if err != nil {
		return nil, false, false, err
	}

	if len(delta) == 0 {
		// Size matched offset after anchor/modTime check on full rescan.
		c.files[cleanPath] = &cachedInventoryFile{
			offset:    startOffset,
			lineCount: baseLine,
			modTime:   modTime,
			latest:    targetMap,
		}
		return snapshotLaunchInventoryLocked(c.files[cleanPath], runID, launchID, servers), true, false, nil
	}

	committedDeltaEnd := int(committedPrefixEnd(delta))
	if committedDeltaEnd == 0 {
		if startOffset == 0 {
			delete(c.files, cleanPath)
			return nil, true, true, nil
		}
		return snapshotLaunchInventoryLocked(entry, runID, launchID, servers), true, true, nil
	}
	if committedDeltaEnd < len(delta) {
		truncated = true
	}

	committed := delta[:committedDeltaEnd]
	var staged []InventoryReceipt
	newLineCount, parseErr := parseCommittedReceiptLines(committed, baseLine, func(rec ReceiptRecord) {
		if rec.Kind == ReceiptKindInventory && rec.Inventory != nil {
			staged = append(staged, *rec.Inventory)
		}
	})
	if parseErr != nil {
		delete(c.files, cleanPath)
		return nil, true, truncated, parseErr
	}

	for _, inv := range staged {
		key := receiptLaunchServerKey{
			runID:    inv.RunID,
			launchID: inv.LaunchID,
			server:   inv.Server,
		}
		targetMap[key] = inv
	}

	newOffset := startOffset + int64(committedDeltaEnd)
	anchorLen := min(newOffset, receiptAnchorMaxBytes)
	var anchorSum [32]byte
	if anchorLen > 0 {
		if int64(len(committed)) >= anchorLen {
			anchorSum = sha256.Sum256(committed[int64(len(committed))-anchorLen:])
		} else {
			anchorBuf := make([]byte, anchorLen)
			if _, rErr := f.ReadAt(anchorBuf, newOffset-anchorLen); rErr == nil {
				anchorSum = sha256.Sum256(anchorBuf)
			} else {
				anchorLen = 0
			}
		}
	}

	updated := &cachedInventoryFile{
		offset:    newOffset,
		lineCount: newLineCount,
		modTime:   modTime,
		anchorLen: anchorLen,
		anchorSum: anchorSum,
		latest:    targetMap,
	}
	c.files[cleanPath] = updated
	return snapshotLaunchInventoryLocked(updated, runID, launchID, servers), true, truncated, nil
}

func snapshotLaunchInventoryLocked(entry *cachedInventoryFile, runID, launchID string, servers []string) map[string]InventoryReceipt {
	if entry == nil || len(servers) == 0 {
		return nil
	}
	out := make(map[string]InventoryReceipt, len(servers))
	for _, srv := range servers {
		if inv, ok := entry.latest[receiptLaunchServerKey{runID: runID, launchID: launchID, server: srv}]; ok {
			out[srv] = inv
			continue
		}
		if runID != "" {
			if inv, ok := entry.latest[receiptLaunchServerKey{runID: "", launchID: launchID, server: srv}]; ok {
				out[srv] = inv
			}
		}
	}
	return out
}
