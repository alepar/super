package harness

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/alepar/super/form"
	"github.com/alepar/super/internal/safefs"
)

// CodexTransportVar selects the headless Codex transport: "auto" (default:
// probes `codex app-server --help` and falls back to `codex exec --json` when
// unavailable or when `--headless-profile` is set), "app-server", or "exec".
const CodexTransportVar = "SUPER_WF_CODEX_TRANSPORT"

const (
	codexDriverKindAppServer = "codex-app-server-v2"
	codexProbeCacheMax       = 64
	codexRPCMaxLineBytes     = 32 << 20 // 32 MiB safety bound per JSON-RPC frame
	codexRPCInitTimeout      = 15 * time.Second
	codexRPCThreadTimeout    = 30 * time.Second
	codexMCPSettleDefault    = 30 * time.Second
	codexMCPSettlePoll       = 200 * time.Millisecond
	codexMCPMaxPages         = 64
	codexRPCUnsubTimeout     = 2 * time.Second
	codexEarlySettlePoll     = 10 * time.Millisecond
	codexMCPInlineLimit      = 256 << 10 // 256 KiB per raw MCP field before atomic trace spill
)

// codexEarlySettleTimeout bounds how long driveCodexAppServer waits for
// turn/completed after sending turn/interrupt on an observed .settled marker
// (a var: a test seam).
var codexEarlySettleTimeout = 5 * time.Second

var codexTimingMu sync.Mutex

// codexMessageInterruptTimeout bounds how long driveCodexAppServer waits for
// turn/completed and interrupted command draining after sending turn/interrupt
// for a live --interrupt message (a var: a test seam).
var codexMessageInterruptTimeout = 10 * time.Second

// codexProcessDrainPoll bounds the polling interval while awaiting background
// terminal removal and OS command-process exit after turn/interrupt (a var: a
// test seam).
var codexProcessDrainPoll = 20 * time.Millisecond

// SetCodexInterruptDrainTimingForTest overrides the live --interrupt command
// drain timeout and poll interval for tests, returning a restore function.
func SetCodexInterruptDrainTimingForTest(timeout, poll time.Duration) func() {
	codexTimingMu.Lock()
	prevTimeout := codexMessageInterruptTimeout
	prevPoll := codexProcessDrainPoll
	if timeout > 0 {
		codexMessageInterruptTimeout = timeout
	}
	if poll > 0 {
		codexProcessDrainPoll = poll
	}
	codexTimingMu.Unlock()
	return func() {
		codexTimingMu.Lock()
		codexMessageInterruptTimeout = prevTimeout
		codexProcessDrainPoll = prevPoll
		codexTimingMu.Unlock()
	}
}

func codexInterruptDrainTiming() (timeout, poll time.Duration) {
	codexTimingMu.Lock()
	defer codexTimingMu.Unlock()
	return codexMessageInterruptTimeout, codexProcessDrainPoll
}

// codexRPCLiveTurnTimeout bounds how long live handleLiveMessage waits for a
// turn/start or turn/steer JSON-RPC response after writing the message to
// ChildStdin (a var: a test seam).
var codexRPCLiveTurnTimeout = codexRPCThreadTimeout

// SetCodexLiveTurnTimeoutForTest overrides the live turn/start and turn/steer
// RPC response timeout for tests, returning a restore function.
func SetCodexLiveTurnTimeoutForTest(timeout time.Duration) func() {
	codexTimingMu.Lock()
	prev := codexRPCLiveTurnTimeout
	if timeout > 0 {
		codexRPCLiveTurnTimeout = timeout
	}
	codexTimingMu.Unlock()
	return func() {
		codexTimingMu.Lock()
		codexRPCLiveTurnTimeout = prev
		codexTimingMu.Unlock()
	}
}

func codexLiveTurnTimeout() time.Duration {
	codexTimingMu.Lock()
	defer codexTimingMu.Unlock()
	return codexRPCLiveTurnTimeout
}

// codexSteerDrainTimeout bounds how long driveCodexAppServer waits for a
// racing turn/completed notification before falling back to turn/start when
// turn/steer returns an error (a var: a test seam).
var codexSteerDrainTimeout = 500 * time.Millisecond

var errCodexChildEnded = errors.New("codex app-server closed stdout")

func codexLiveMessageErrCode(err error, ctx context.Context) string {
	if ctx.Err() != nil ||
		errors.Is(err, errCodexChildEnded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, os.ErrClosed) ||
		errors.Is(err, syscall.EPIPE) {
		return "ended"
	}
	return "rpc_error"
}

// codexDeltaTouchInterval debounces mtime touches on the stream file when
// model streaming deltas arrive without emitting a normalized JSONL event
// (a var: a test seam).
var codexDeltaTouchInterval = 5 * time.Second

type codexAppServerProbeKey struct {
	bin   string
	mtime int64
	size  int64
}

var (
	codexAppServerProbeMu    sync.Mutex
	codexAppServerProbeCache = map[codexAppServerProbeKey]bool{}
)

// ResetCodexAppServerProbeCache clears the in-process `codex app-server --help`
// capability cache (used in tests).
func ResetCodexAppServerProbeCache() {
	codexAppServerProbeMu.Lock()
	clear(codexAppServerProbeCache)
	codexAppServerProbeMu.Unlock()
}

func probeCodexAppServer(ctx LaunchContext, fallbackBin string) bool {
	if ctx.RunCheck == nil {
		return false
	}
	exe := cmp.Or(ctx.Bin, fallbackBin, "codex")
	var key codexAppServerProbeKey
	cacheable := false
	if st, err := os.Stat(exe); err == nil {
		key = codexAppServerProbeKey{
			bin:   exe,
			mtime: st.ModTime().UnixNano(),
			size:  st.Size(),
		}
		cacheable = true
		codexAppServerProbeMu.Lock()
		if ok, hit := codexAppServerProbeCache[key]; hit {
			codexAppServerProbeMu.Unlock()
			return ok
		}
		codexAppServerProbeMu.Unlock()
	}
	out, exit := ctx.RunCheck([]string{exe, "app-server", "--help"}, ctx.Env, ctx.Dir)
	supported := exit == 0 && bytes.Contains(out, []byte("--stdio"))
	if cacheable {
		codexAppServerProbeMu.Lock()
		if len(codexAppServerProbeCache) >= codexProbeCacheMax {
			clear(codexAppServerProbeCache)
		}
		codexAppServerProbeCache[key] = supported
		codexAppServerProbeMu.Unlock()
	}
	return supported
}

func selectCodexTransport(ctx LaunchContext, req HeadlessSpawn, bin string) (bool, error) {
	raw := strings.ToLower(strings.TrimSpace(envSliceValue(ctx.Env, CodexTransportVar)))
	switch raw {
	case "exec":
		return false, nil
	case "app-server":
		if req.Profile != "" {
			return false, errors.New("codex app-server does not support --headless-profile; unset SUPER_WF_CODEX_TRANSPORT or use exec")
		}
		return true, nil
	case "", "auto":
		if req.Profile != "" || ctx.NoDriver || ctx.RunCheck == nil {
			return false, nil
		}
		return probeCodexAppServer(ctx, bin), nil
	default:
		return false, fmt.Errorf("invalid %s=%q (want: auto, app-server, exec)", CodexTransportVar, raw)
	}
}

type codexSandboxPolicy struct {
	Type          string   `json:"type"`
	WritableRoots []string `json:"writableRoots,omitempty"`
	NetworkAccess *bool    `json:"networkAccess,omitempty"`
}

type codexAppServerConfig struct {
	Mode              string              `json:"mode"` // "start" | "fork" | "resume"
	ThreadID          string              `json:"threadId,omitempty"`
	Ephemeral         bool                `json:"ephemeral,omitempty"`
	Model             string              `json:"model,omitempty"`
	Effort            string              `json:"effort,omitempty"`
	Cwd               string              `json:"cwd,omitempty"`
	SandboxMode       string              `json:"sandboxMode,omitempty"`
	SandboxPolicy     *codexSandboxPolicy `json:"sandboxPolicy,omitempty"`
	MCPStartupTimeout time.Duration       `json:"mcpStartupTimeout,omitempty"`
	TraceDir          string              `json:"traceDir,omitempty"`
	EarlySettle       bool                `json:"earlySettle,omitempty"`
}

func codexBoolPtr(v bool) *bool { return &v }

func normalizeCodexDirPath(p string) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return ""
	}
	if filepath.IsAbs(trimmed) {
		return filepath.Clean(trimmed)
	}
	if abs, err := filepath.Abs(trimmed); err == nil {
		return abs
	}
	return filepath.Clean(trimmed)
}

func uniqueCodexRoots(paths ...string) []string {
	var out []string
	for _, p := range paths {
		clean := normalizeCodexDirPath(p)
		if clean != "" && !slices.Contains(out, clean) {
			out = append(out, clean)
		}
	}
	return out
}

func buildCodexAppServerConfig(req HeadlessSpawn) codexAppServerConfig {
	cfg := codexAppServerConfig{
		Model:             req.Model,
		Effort:            req.Effort,
		MCPStartupTimeout: req.MCPStartupTimeout,
		TraceDir:          normalizeCodexDirPath(req.TraceDir),
		EarlySettle:       req.Mode != LaunchBridgeSeed && req.SettledPath != "",
	}
	switch req.Mode {
	case LaunchResume:
		cfg.Mode = "resume"
		cfg.ThreadID = req.ParentSession
	case LaunchFork:
		cfg.Mode = "fork"
		cfg.ThreadID = req.ParentSession
		cfg.Ephemeral = req.Ephemeral
	case LaunchBridgeSeed:
		if req.ParentSession != "" {
			cfg.Mode = "fork"
			cfg.ThreadID = req.ParentSession
		} else {
			cfg.Mode = "start"
		}
		cfg.Cwd = normalizeCodexDirPath(req.StateDir)
		if req.Sandbox == SandboxInherit {
			cfg.SandboxMode = ""
			cfg.SandboxPolicy = nil
		} else {
			cfg.SandboxMode = string(SandboxReadOnly)
			cfg.SandboxPolicy = &codexSandboxPolicy{
				Type:          "readOnly",
				NetworkAccess: codexBoolPtr(false),
			}
		}
		return cfg
	default:
		cfg.Mode = "start"
	}

	var roots []string
	if req.Writable && req.Workspace != "" {
		cfg.Cwd = normalizeCodexDirPath(req.Workspace)
		roots = uniqueCodexRoots(req.Workspace, req.StateDir, extraTmpDir(req.TmpDir, req.StateDir, req.Workspace))
	} else {
		cfg.Cwd = normalizeCodexDirPath(req.StateDir)
		roots = uniqueCodexRoots(req.StateDir, extraTmpDir(req.TmpDir, req.StateDir))
	}
	switch req.Sandbox {
	case SandboxInherit:
		cfg.SandboxMode = ""
		cfg.SandboxPolicy = nil
	case SandboxReadOnly:
		cfg.SandboxMode = string(SandboxReadOnly)
		cfg.SandboxPolicy = &codexSandboxPolicy{
			Type:          "readOnly",
			NetworkAccess: codexBoolPtr(false),
		}
	case SandboxWorkspaceWrite:
		cfg.SandboxMode = string(SandboxWorkspaceWrite)
		cfg.SandboxPolicy = &codexSandboxPolicy{
			Type:          "workspaceWrite",
			WritableRoots: roots,
			NetworkAccess: codexBoolPtr(false),
		}
	default:
		cfg.SandboxMode = string(SandboxDangerFullAccess)
		cfg.SandboxPolicy = &codexSandboxPolicy{
			Type: "dangerFullAccess",
		}
	}
	return cfg
}

func buildCodexAppServerLaunchPlan(bin string, req HeadlessSpawn, mcpArgs, mcpEnv []string, unsup []UnsupportedOption) (LaunchPlan, error) {
	cfg := buildCodexAppServerConfig(req)
	rawCfg, err := json.Marshal(cfg)
	if err != nil {
		return LaunchPlan{}, err
	}
	argv := make([]string, 0, 5+len(mcpArgs))
	argv = append(argv, bin, "app-server", "-c", `approval_policy="never"`)
	argv = append(argv, mcpArgs...)
	argv = append(argv, "--stdio")
	return LaunchPlan{
		Argv: argv,
		Env:  mcpEnv,
		Driver: &LaunchDriver{
			Harness:     "codex",
			Kind:        codexDriverKindAppServer,
			Config:      rawCfg,
			LiveMessage: true,
		},
		Unsupported: unsup,
	}, nil
}

func driveCodexLaunch(ctx context.Context, dio HeadlessDriveIO) error {
	switch dio.Kind {
	case "", codexDriverKindAppServer:
		return driveCodexAppServer(ctx, dio)
	default:
		return fmt.Errorf("unknown codex launch driver kind %q", dio.Kind)
	}
}

type codexRPCIncoming struct {
	ID     json.RawMessage  `json:"id"`
	Method string           `json:"method"`
	Params json.RawMessage  `json:"params"`
	Result json.RawMessage  `json:"result"`
	Error  *codexRPCErrBody `json:"error"`
}

type codexRPCErrBody struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type codexReadItem struct {
	line []byte
	err  error
}

func readBoundedJSONRPCLine(r *bufio.Reader, maxBytes int) ([]byte, error) {
	frag, err := r.ReadSlice('\n')
	if err == nil {
		if len(frag) > maxBytes {
			return nil, fmt.Errorf("codex app-server JSON-RPC line exceeds %d bytes", maxBytes)
		}
		out := make([]byte, len(frag))
		copy(out, frag)
		return out, nil
	}
	if !errors.Is(err, bufio.ErrBufferFull) {
		if len(frag) > 0 {
			out := make([]byte, len(frag))
			copy(out, frag)
			return out, err
		}
		return nil, err
	}
	buf := make([]byte, 0, len(frag)*2)
	buf = append(buf, frag...)
	for {
		if len(buf) > maxBytes {
			return nil, fmt.Errorf("codex app-server JSON-RPC line exceeds %d bytes", maxBytes)
		}
		frag, err = r.ReadSlice('\n')
		buf = append(buf, frag...)
		if len(buf) > maxBytes {
			return nil, fmt.Errorf("codex app-server JSON-RPC line exceeds %d bytes", maxBytes)
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return buf, err
		}
	}
}

func hasRPCID(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

func parseRPCIntID(raw json.RawMessage) (int64, bool) {
	var id int64
	if err := json.Unmarshal(bytes.TrimSpace(raw), &id); err != nil {
		return 0, false
	}
	return id, true
}

type codexRPCMCPServerStatus struct {
	Name          string                     `json:"name"`
	RuntimeStatus string                     `json:"runtimeStatus"`
	Tools         map[string]json.RawMessage `json:"tools"`
	ToolsError    string                     `json:"toolsError"`
}

func normalizeCodexMCPServerStatus(runtimeStatus, toolsError, startupState string, toolCount int) string {
	rt := strings.TrimSpace(runtimeStatus)
	tErr := strings.TrimSpace(toolsError)
	st := strings.TrimSpace(startupState)
	switch rt {
	case "connected":
		if tErr != "" {
			return "failed"
		}
		return "connected"
	case "disabled":
		return "disabled"
	case "failed":
		return "failed"
	case "authenticationRequired":
		return "needs-auth"
	case "cancelled":
		return "cancelled"
	case "starting":
		if st == "failed" || tErr != "" {
			return "failed"
		}
		return "starting"
	case "notStarted":
		switch {
		case st == "failed" || tErr != "":
			return "failed"
		case st == "ready":
			return "connected"
		default:
			return "notStarted"
		}
	case "":
		switch {
		case st == "failed" || tErr != "":
			return "failed"
		case st == "ready" || toolCount > 0:
			return "connected"
		case st == "cancelled":
			return "cancelled"
		case st == "starting":
			return "starting"
		default:
			return "unknown"
		}
	default:
		return rt
	}
}

func buildCodexHeadlessInit(servers []codexRPCMCPServerStatus, startupStates map[string]string) HeadlessInit {
	byName := make(map[string]codexRPCMCPServerStatus, len(servers)+len(startupStates))
	for _, s := range servers {
		name := strings.TrimSpace(s.Name)
		if name == "" {
			continue
		}
		s.Name = name
		byName[name] = s
	}
	for rawName := range startupStates {
		name := strings.TrimSpace(rawName)
		if name == "" {
			continue
		}
		if _, exists := byName[name]; !exists {
			byName[name] = codexRPCMCPServerStatus{Name: name}
		}
	}
	names := slices.Sorted(maps.Keys(byName))
	mcpServers := make([]HeadlessMCPServer, 0, len(names))
	tools := make([]string, 0)
	counts := make(map[string]int)
	for _, name := range names {
		srv := byName[name]
		st := normalizeCodexMCPServerStatus(srv.RuntimeStatus, srv.ToolsError, startupStates[name], len(srv.Tools))
		mcpServers = append(mcpServers, HeadlessMCPServer{
			Name:   name,
			Status: st,
		})
		if st == "connected" {
			counts[name] = 0
			for _, rawTool := range slices.Sorted(maps.Keys(srv.Tools)) {
				toolName := strings.TrimSpace(rawTool)
				if toolName == "" {
					continue
				}
				tools = append(tools, form.FormatMCPToolName(name, toolName))
				counts[name]++
			}
		}
	}
	slices.Sort(tools)
	tools = slices.Compact(tools)
	if tools == nil {
		tools = []string{}
	}
	if len(counts) == 0 {
		counts = nil
	}
	return HeadlessInit{
		Observed:      true,
		MCPServers:    mcpServers,
		ToolsObserved: true,
		Tools:         tools,
		MCPToolCounts: counts,
	}
}

func normalizeCodexErrorInfo(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		return strings.TrimSpace(s)
	}
	var variants map[string]struct {
		HTTPStatusCode *int `json:"httpStatusCode"`
	}
	if json.Unmarshal(trimmed, &variants) == nil && len(variants) > 0 {
		for _, k := range slices.Sorted(maps.Keys(variants)) {
			v := variants[k]
			if v.HTTPStatusCode != nil && *v.HTTPStatusCode == 429 {
				return "http_429"
			}
		}
		return slices.Sorted(maps.Keys(variants))[0]
	}
	return ""
}

func camelToSnakeASCII(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 4)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			if i > 0 && s[i-1] != '_' {
				b.WriteByte('_')
			}
			b.WriteByte(c + ('a' - 'A'))
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func parseCodexPatchChangeKind(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		return strings.TrimSpace(s)
	}
	var obj struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(trimmed, &obj) == nil {
		return strings.TrimSpace(obj.Type)
	}
	return ""
}

type codexNormalizedFileChange struct {
	Path string `json:"path"`
	Kind string `json:"kind,omitempty"`
}

// CodexMCPSpillRef references an oversized (>256 KiB) raw MCP JSON field
// spilled atomically to <traceDir>/<sha256>.json.
type CodexMCPSpillRef struct {
	SpillRef        string `json:"spillRef"`
	SHA256          string `json:"sha256"`
	CanonicalSHA256 string `json:"canonicalSha256,omitempty"`
	Bytes           int64  `json:"bytes"`
}

type codexNormalizedItem struct {
	ID             string                      `json:"id,omitempty"`
	Type           string                      `json:"type"`
	Text           string                      `json:"text,omitempty"`
	Command        string                      `json:"command,omitempty"`
	ExitCode       *int                        `json:"exit_code,omitempty"`
	Server         string                      `json:"server,omitempty"`
	Tool           string                      `json:"tool,omitempty"`
	Status         string                      `json:"status,omitempty"`
	Arguments      json.RawMessage             `json:"arguments,omitempty"`
	ArgumentsSpill *CodexMCPSpillRef           `json:"arguments_spill,omitempty"`
	Result         json.RawMessage             `json:"result,omitempty"`
	ResultSpill    *CodexMCPSpillRef           `json:"result_spill,omitempty"`
	Error          json.RawMessage             `json:"error,omitempty"`
	ErrorSpill     *CodexMCPSpillRef           `json:"error_spill,omitempty"`
	Query          string                      `json:"query,omitempty"`
	Message        string                      `json:"message,omitempty"`
	Changes        []codexNormalizedFileChange `json:"changes,omitempty"`
}

func writeAtomicCodexSpillFile(traceDir, fileName string, data []byte) error {
	cleanTrace := filepath.Clean(traceDir)
	root := cleanTrace
	if filepath.Base(cleanTrace) == "mcp" && filepath.Base(filepath.Dir(cleanTrace)) == "traces" {
		if r := filepath.Dir(filepath.Dir(cleanTrace)); r != "." && r != cleanTrace {
			root = r
		}
	}
	dir, err := safefs.OpenDir(root, cleanTrace, true, 0o700)
	if err != nil {
		return err
	}
	defer dir.Close()
	if size, _, ok, err := dir.LstatRegular(fileName); err == nil && ok && size == int64(len(data)) {
		return nil
	}
	return dir.WriteFileAtomic(fileName, data, 0o600, true)
}

func spillOrInlineCodexMCPField(raw json.RawMessage, traceDir string, logf func(string, ...any)) (json.RawMessage, *CodexMCPSpillRef) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if len(trimmed) <= codexMCPInlineLimit || strings.TrimSpace(traceDir) == "" {
		return slices.Clone(trimmed), nil
	}
	sum := sha256.Sum256(trimmed)
	digest := hex.EncodeToString(sum[:])
	canonDigest, _ := form.CanonicalJSONDigest(trimmed)
	fileName := digest + ".json"
	if err := writeAtomicCodexSpillFile(traceDir, fileName, trimmed); err != nil {
		if logf != nil {
			logf("codex app-server MCP trace spill failed (%v); preserving inline\n", err)
		}
		return slices.Clone(trimmed), nil
	}
	return nil, &CodexMCPSpillRef{
		SpillRef:        fileName,
		SHA256:          digest,
		CanonicalSHA256: canonDigest,
		Bytes:           int64(len(trimmed)),
	}
}

func joinNonEmptyLines(parts []string) string {
	var b strings.Builder
	for _, p := range parts {
		if strings.TrimSpace(p) == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(p)
	}
	return b.String()
}

func normalizeCodexThreadItem(raw json.RawMessage, traceDir string, logf func(string, ...any)) (codexNormalizedItem, bool) {
	var item struct {
		ID        string          `json:"id"`
		Type      string          `json:"type"`
		Text      string          `json:"text"`
		Summary   []string        `json:"summary"`
		Content   []string        `json:"content"`
		Command   string          `json:"command"`
		ExitCode  *int            `json:"exitCode"`
		Server    string          `json:"server"`
		Tool      string          `json:"tool"`
		Name      string          `json:"name"`
		Status    string          `json:"status"`
		Arguments json.RawMessage `json:"arguments"`
		Result    json.RawMessage `json:"result"`
		Error     json.RawMessage `json:"error"`
		Query     string          `json:"query"`
		Message   string          `json:"message"`
		Changes   []struct {
			Path string          `json:"path"`
			Kind json.RawMessage `json:"kind"`
		} `json:"changes"`
	}
	if json.Unmarshal(raw, &item) != nil || strings.TrimSpace(item.Type) == "" {
		return codexNormalizedItem{}, false
	}
	switch item.Type {
	case "userMessage", "hookPrompt":
		return codexNormalizedItem{}, false
	case "agentMessage", "agent_message":
		return codexNormalizedItem{
			ID:   item.ID,
			Type: "agent_message",
			Text: item.Text,
		}, true
	case "reasoning":
		text := cmp.Or(joinNonEmptyLines(item.Summary), joinNonEmptyLines(item.Content), item.Text)
		return codexNormalizedItem{
			ID:   item.ID,
			Type: "reasoning",
			Text: text,
		}, true
	case "commandExecution", "command_execution":
		return codexNormalizedItem{
			ID:       item.ID,
			Type:     "command_execution",
			Command:  item.Command,
			ExitCode: item.ExitCode,
			Status:   item.Status,
		}, true
	case "mcpToolCall", "mcp_tool_call":
		argsInline, argsSpill := spillOrInlineCodexMCPField(item.Arguments, traceDir, logf)
		resInline, resSpill := spillOrInlineCodexMCPField(item.Result, traceDir, logf)
		errInline, errSpill := spillOrInlineCodexMCPField(item.Error, traceDir, logf)
		return codexNormalizedItem{
			ID:             item.ID,
			Type:           "mcp_tool_call",
			Server:         item.Server,
			Tool:           item.Tool,
			Status:         item.Status,
			Arguments:      argsInline,
			ArgumentsSpill: argsSpill,
			Result:         resInline,
			ResultSpill:    resSpill,
			Error:          errInline,
			ErrorSpill:     errSpill,
		}, true
	case "fileChange", "file_change":
		var changes []codexNormalizedFileChange
		if len(item.Changes) > 0 {
			changes = make([]codexNormalizedFileChange, 0, len(item.Changes))
			for _, ch := range item.Changes {
				changes = append(changes, codexNormalizedFileChange{
					Path: ch.Path,
					Kind: parseCodexPatchChangeKind(ch.Kind),
				})
			}
		}
		return codexNormalizedItem{
			ID:      item.ID,
			Type:    "file_change",
			Status:  item.Status,
			Changes: changes,
		}, true
	case "webSearch", "web_search":
		return codexNormalizedItem{
			ID:    item.ID,
			Type:  "web_search",
			Query: item.Query,
		}, true
	case "plan":
		return codexNormalizedItem{
			ID:   item.ID,
			Type: "plan",
			Text: item.Text,
		}, true
	default:
		return codexNormalizedItem{
			ID:      item.ID,
			Type:    camelToSnakeASCII(item.Type),
			Tool:    cmp.Or(item.Tool, item.Name),
			Status:  item.Status,
			Text:    item.Text,
			Message: item.Message,
		}, true
	}
}

type codexRPCTokenBreakdown struct {
	InputTokens           int64 `json:"inputTokens"`
	CachedInputTokens     int64 `json:"cachedInputTokens"`
	CacheWriteInputTokens int64 `json:"cacheWriteInputTokens"`
	OutputTokens          int64 `json:"outputTokens"`
	ReasoningOutputTokens int64 `json:"reasoningOutputTokens"`
	TotalTokens           int64 `json:"totalTokens"`
}

func (b codexRPCTokenBreakdown) toStreamUsage() codexRolloutTokenUsage {
	return codexRolloutTokenUsage{
		Input:      b.InputTokens,
		Cached:     b.CachedInputTokens,
		CacheWrite: b.CacheWriteInputTokens,
		Output:     b.OutputTokens,
		Reasoning:  b.ReasoningOutputTokens,
		Total:      b.TotalTokens,
	}
}

type codexProcSet map[int]uint64

func (s codexProcSet) add(p SupervisedProc) {
	if p.Pid > 0 {
		s[p.Pid] = p.Start
	}
}

func (s codexProcSet) has(p SupervisedProc) bool {
	if s == nil {
		return false
	}
	start, ok := s[p.Pid]
	if !ok {
		return false
	}
	return start == 0 || p.Start == 0 || start == p.Start
}

type codexExeIdentity struct {
	canon string
	ok    bool
}

type codexProcGen struct {
	pid   int
	start uint64
}

func resolveCodexExeIdentity(raw string) codexExeIdentity {
	if raw == "" || !filepath.IsAbs(raw) {
		return codexExeIdentity{}
	}
	resolved, err := filepath.EvalSymlinks(raw)
	if err != nil || !filepath.IsAbs(resolved) {
		return codexExeIdentity{}
	}
	canon := filepath.Clean(resolved)
	if !filepath.IsAbs(canon) || canon == "/" {
		return codexExeIdentity{}
	}
	return codexExeIdentity{canon: canon, ok: true}
}

func isCodexCodeModeHostBase(base string) bool {
	return base == "codex-code-mode-host" || base == "codex-code-mode-host.exe"
}

func matchesCodexCodeModeHostProvenance(worker, cand codexExeIdentity) bool {
	if !worker.ok || !cand.ok || cand.canon == worker.canon {
		return false
	}
	return isCodexCodeModeHostBase(filepath.Base(cand.canon)) &&
		filepath.Dir(cand.canon) == filepath.Dir(worker.canon)
}

type codexCmdRef struct {
	ItemID    string
	ProcessID string
}

func (r codexCmdRef) empty() bool {
	return r.ItemID == "" && r.ProcessID == ""
}

func codexCmdRefsMatch(a, b codexCmdRef) bool {
	return (a.ItemID != "" && a.ItemID == b.ItemID) || (a.ProcessID != "" && a.ProcessID == b.ProcessID)
}

type codexTurnCmd struct {
	ItemID      string
	ProcessID   string
	Completed   bool
	HasExitCode bool
}

type codexRPCBackgroundTerminal struct {
	ItemID    string `json:"itemId"`
	ProcessID string `json:"processId"`
	Command   string `json:"command"`
	OSPid     *int   `json:"osPid"`
}

func isUnsupportedExperimentalCode(code int) bool {
	return code == -32601 || code == -32600
}

func driveCodexAppServer(ctx context.Context, dio HeadlessDriveIO) error {
	if dio.ChildStdin == nil || dio.ChildStdout == nil || dio.StreamOut == nil {
		return errors.New("codex app-server driver requires non-nil ChildStdin, ChildStdout, and StreamOut")
	}
	defer drainUnreadLiveMessages(dio.Messages)
	var closeOnce sync.Once
	closeStdin := func() {
		closeOnce.Do(func() { _ = dio.ChildStdin.Close() })
	}
	defer closeStdin()

	var cfg codexAppServerConfig
	if len(bytes.TrimSpace(dio.Config)) > 0 {
		if err := json.Unmarshal(dio.Config, &cfg); err != nil {
			return fmt.Errorf("decode codex app-server config: %w", err)
		}
	}
	if cfg.Mode == "" {
		cfg.Mode = "start"
	}

	var briefBytes []byte
	if dio.Brief != nil {
		var err error
		briefBytes, err = io.ReadAll(dio.Brief)
		if err != nil {
			return fmt.Errorf("read codex brief: %w", err)
		}
	}

	logf := func(format string, args ...any) {
		if dio.Log != nil {
			_, _ = fmt.Fprintf(dio.Log, format, args...)
		}
	}
	writeJSONLine := func(w io.Writer, v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		_, err = w.Write(b)
		return err
	}
	var streamFile *os.File
	if f, ok := dio.StreamOut.(*os.File); ok {
		streamFile = f
	}
	var lastStreamTouch time.Time
	touchStream := func() {
		if streamFile == nil {
			return
		}
		now := time.Now()
		if !lastStreamTouch.IsZero() && now.Sub(lastStreamTouch) < codexDeltaTouchInterval {
			return
		}
		if safefs.TouchFD(streamFile, now, now) == nil {
			lastStreamTouch = now
		}
	}
	emitEvent := func(v any) error {
		err := writeJSONLine(dio.StreamOut, v)
		if err == nil {
			lastStreamTouch = time.Now()
		}
		return err
	}
	emitErrorEvent := func(msg, code string) {
		_ = emitEvent(struct {
			Type    string `json:"type"`
			Message string `json:"message"`
			Code    string `json:"code,omitempty"`
		}{
			Type:    "error",
			Message: msg,
			Code:    code,
		})
	}

	var nextID int64 = 1
	sendRequest := func(method string, params any) (int64, error) {
		id := nextID
		nextID++
		req := struct {
			JSONRPC string `json:"jsonrpc"`
			ID      int64  `json:"id"`
			Method  string `json:"method"`
			Params  any    `json:"params,omitempty"`
		}{
			JSONRPC: "2.0",
			ID:      id,
			Method:  method,
			Params:  params,
		}
		return id, writeJSONLine(dio.ChildStdin, req)
	}
	sendNotification := func(method string, params any) error {
		notif := struct {
			JSONRPC string `json:"jsonrpc"`
			Method  string `json:"method"`
			Params  any    `json:"params,omitempty"`
		}{
			JSONRPC: "2.0",
			Method:  method,
			Params:  params,
		}
		return writeJSONLine(dio.ChildStdin, notif)
	}
	rejectServerRequest := func(rawID json.RawMessage, method string) {
		logf("codex app-server driver rejected interactive server request %q\n", method)
		resp := struct {
			JSONRPC string           `json:"jsonrpc"`
			ID      json.RawMessage  `json:"id"`
			Error   *codexRPCErrBody `json:"error"`
		}{
			JSONRPC: "2.0",
			ID:      rawID,
			Error: &codexRPCErrBody{
				Code:    -32601,
				Message: "headless wf driver rejects interactive server request: " + method,
			},
		}
		_ = writeJSONLine(dio.ChildStdin, resp)
	}

	readCh := make(chan codexReadItem, 32)
	go func() {
		defer close(readCh)
		br := bufio.NewReaderSize(dio.ChildStdout, 64<<10)
		for {
			line, err := readBoundedJSONRPCLine(br, codexRPCMaxLineBytes)
			if len(line) > 0 {
				readCh <- codexReadItem{line: line}
			}
			if err != nil {
				if !errors.Is(err, io.EOF) {
					readCh <- codexReadItem{err: err}
				}
				return
			}
		}
	}()

	unscopedStartupStates := map[string]string{}
	startupStatesByThread := map[string]map[string]string{}
	var threadID, turnID string
	initEmitted := false
	turnStartSent := false
	turnActive := false
	turnStartedEmitted := false
	terminalEmitted := false
	turnCompleted := false
	var turnCompletedErr error
	var latestTotal codexRolloutTokenUsage
	hasLatestTotal := false
	var lastFatalErrMsg, lastFatalErrCode string
	intentionalSettle := false
	interruptingForMessage := false
	turnPausedUndrained := false
	var turnCmds []codexTurnCmd
	var lastActiveCmd codexCmdRef
	hasEarlierYieldedTurnBg := false
	var pendingInterruptTargets []codexCmdRef
	pendingTargetOSPids := map[int]bool{}
	terminatedProcIDs := map[string]bool{}
	observedTurnPgrps := map[int]bool{}
	serviceRoots := make(codexProcSet)
	preTurnProcs := make(codexProcSet)
	preTurnPgrps := map[int]bool{}
	var recordedWorkerStart uint64
	workerGenPoisoned := false
	var cachedWorkerGen codexProcGen
	var cachedWorkerExe codexExeIdentity
	directChildHelperCache := map[codexProcGen]bool{}

	identifyCodeModeHelpers := func(byPid map[int]SupervisedProc, childrenOf map[int][]int, targetOSPids map[int]bool) (helperPids, helperPgrps, preExecPids map[int]bool) {
		if dio.ChildPid <= 0 || dio.ObserveProcExe == nil || workerGenPoisoned {
			return nil, nil, nil
		}
		worker, ok := byPid[dio.ChildPid]
		if !ok || worker.Pid != dio.ChildPid || worker.Start == 0 {
			return nil, nil, nil
		}
		if recordedWorkerStart == 0 {
			recordedWorkerStart = worker.Start
		} else if worker.Start != recordedWorkerStart {
			workerGenPoisoned = true
			return nil, nil, nil
		}

		for gen := range directChildHelperCache {
			if cur, alive := byPid[gen.pid]; !alive || cur.Start != gen.start || cur.Ppid != dio.ChildPid {
				delete(directChildHelperCache, gen)
			}
		}

		var candidates []SupervisedProc
		for _, cpid := range childrenOf[dio.ChildPid] {
			if cpid <= 0 || cpid == dio.ChildPid || targetOSPids[cpid] {
				continue
			}
			cp, exists := byPid[cpid]
			if !exists || cp.Ppid != dio.ChildPid || cp.Start == 0 || cp.Start < worker.Start {
				continue
			}
			candidates = append(candidates, cp)
		}
		if len(candidates) == 0 {
			return nil, nil, nil
		}

		wGen := codexProcGen{pid: worker.Pid, start: worker.Start}
		if cachedWorkerGen != wGen || !cachedWorkerExe.ok {
			rawExe, exeOK := dio.ObserveProcExe(worker.Pid, worker.Start)
			if !exeOK {
				return nil, nil, nil
			}
			id := resolveCodexExeIdentity(rawExe)
			if !id.ok {
				return nil, nil, nil
			}
			cachedWorkerGen = wGen
			cachedWorkerExe = id
		}

		for _, cp := range candidates {
			cGen := codexProcGen{pid: cp.Pid, start: cp.Start}
			isHelper, cached := directChildHelperCache[cGen]
			if !cached {
				rawExe, exeOK := dio.ObserveProcExe(cp.Pid, cp.Start)
				if !exeOK {
					continue
				}
				candID := resolveCodexExeIdentity(rawExe)
				if !candID.ok {
					continue
				}
				// Do not cache a negative verdict or lock the child into pre-turn
				// subtree exclusion while a freshly forked child still shares the
				// worker's own executable image before execve completes.
				if candID.canon == cachedWorkerExe.canon {
					if preExecPids == nil {
						preExecPids = make(map[int]bool)
					}
					preExecPids[cp.Pid] = true
					continue
				}
				isHelper = matchesCodexCodeModeHostProvenance(cachedWorkerExe, candID)
				directChildHelperCache[cGen] = isHelper
			}
			if !isHelper {
				continue
			}
			if helperPids == nil {
				helperPids = make(map[int]bool)
				helperPgrps = make(map[int]bool)
			}
			helperPids[cp.Pid] = true
			delete(serviceRoots, cp.Pid)
			delete(preTurnProcs, cp.Pid)
			if cp.Pgrp > 0 && cp.Pgrp != dio.ChildPid {
				helperPgrps[cp.Pgrp] = true
				delete(preTurnPgrps, cp.Pgrp)
			}
		}
		return helperPids, helperPgrps, preExecPids
	}
	var settleTicker *time.Ticker
	var settleTickCh <-chan time.Time
	var settleDeadlineTimer *time.Timer
	var settleDeadlineCh <-chan time.Time
	defer func() {
		if settleTicker != nil {
			settleTicker.Stop()
		}
		if settleDeadlineTimer != nil {
			settleDeadlineTimer.Stop()
		}
	}()

	findTurnCmd := func(itemID, procID string) int {
		if itemID != "" {
			for i := range turnCmds {
				if turnCmds[i].ItemID == itemID {
					return i
				}
			}
		}
		if procID != "" {
			for i := range turnCmds {
				if turnCmds[i].ProcessID == procID {
					return i
				}
			}
		}
		return -1
	}

	addInterruptTarget := func(ref codexCmdRef) {
		if ref.empty() {
			return
		}
		for i := range pendingInterruptTargets {
			if codexCmdRefsMatch(pendingInterruptTargets[i], ref) {
				if pendingInterruptTargets[i].ItemID == "" && ref.ItemID != "" {
					pendingInterruptTargets[i].ItemID = ref.ItemID
				}
				if pendingInterruptTargets[i].ProcessID == "" && ref.ProcessID != "" {
					pendingInterruptTargets[i].ProcessID = ref.ProcessID
				}
				return
			}
		}
		pendingInterruptTargets = append(pendingInterruptTargets, ref)
	}

	snapshotTurnInterruptTargets := func() {
		for _, c := range turnCmds {
			if !c.Completed {
				addInterruptTarget(codexCmdRef{ItemID: c.ItemID, ProcessID: c.ProcessID})
			}
		}
		if !lastActiveCmd.empty() {
			addInterruptTarget(lastActiveCmd)
		}
		for i := range pendingInterruptTargets {
			if pendingInterruptTargets[i].ProcessID == "" && pendingInterruptTargets[i].ItemID != "" {
				if idx := findTurnCmd(pendingInterruptTargets[i].ItemID, ""); idx >= 0 && turnCmds[idx].ProcessID != "" {
					pendingInterruptTargets[i].ProcessID = turnCmds[idx].ProcessID
				}
			}
		}
	}

	recordTurnCommandItem := func(completed bool, itemID, procID string, hasExit bool) {
		if itemID == "" && procID == "" {
			return
		}
		idx := findTurnCmd(itemID, procID)
		if !completed {
			for i, c := range turnCmds {
				if i != idx && c.Completed && !c.HasExitCode {
					hasEarlierYieldedTurnBg = true
					break
				}
			}
			if idx >= 0 {
				if itemID != "" {
					turnCmds[idx].ItemID = itemID
				}
				if procID != "" {
					turnCmds[idx].ProcessID = procID
				}
				turnCmds[idx].Completed = false
				turnCmds[idx].HasExitCode = false
				lastActiveCmd = codexCmdRef{ItemID: turnCmds[idx].ItemID, ProcessID: turnCmds[idx].ProcessID}
			} else {
				turnCmds = append(turnCmds, codexTurnCmd{ItemID: itemID, ProcessID: procID})
				lastActiveCmd = codexCmdRef{ItemID: itemID, ProcessID: procID}
			}
			return
		}
		var resolved codexCmdRef
		if idx >= 0 {
			if itemID != "" {
				turnCmds[idx].ItemID = itemID
			}
			if procID != "" {
				turnCmds[idx].ProcessID = procID
			}
			turnCmds[idx].Completed = true
			turnCmds[idx].HasExitCode = hasExit
			resolved = codexCmdRef{ItemID: turnCmds[idx].ItemID, ProcessID: turnCmds[idx].ProcessID}
		} else {
			turnCmds = append(turnCmds, codexTurnCmd{ItemID: itemID, ProcessID: procID, Completed: true, HasExitCode: hasExit})
			resolved = codexCmdRef{ItemID: itemID, ProcessID: procID}
		}
		if hasExit {
			if !interruptingForMessage && codexCmdRefsMatch(lastActiveCmd, resolved) {
				lastActiveCmd = codexCmdRef{}
			}
		} else if lastActiveCmd.empty() || codexCmdRefsMatch(lastActiveCmd, resolved) {
			lastActiveCmd = resolved
		}
	}

	recordTerminalInteraction := func(itemID, procID string) {
		if itemID == "" && procID == "" {
			return
		}
		idx := findTurnCmd(itemID, procID)
		if idx >= 0 {
			if turnCmds[idx].ItemID == "" && itemID != "" {
				turnCmds[idx].ItemID = itemID
			}
			if procID != "" {
				turnCmds[idx].ProcessID = procID
			}
			lastActiveCmd = codexCmdRef{ItemID: turnCmds[idx].ItemID, ProcessID: turnCmds[idx].ProcessID}
		} else {
			turnCmds = append(turnCmds, codexTurnCmd{ItemID: itemID, ProcessID: procID, Completed: true, HasExitCode: false})
			lastActiveCmd = codexCmdRef{ItemID: itemID, ProcessID: procID}
		}
	}

	snapshotPreTurnProcs := func() {
		if dio.ChildPid <= 0 || dio.ObserveProcs == nil {
			return
		}
		procs, ok := dio.ObserveProcs()
		if !ok {
			return
		}
		childrenOf := make(map[int][]int, len(procs))
		byPid := make(map[int]SupervisedProc, len(procs))
		for _, p := range procs {
			if p.Pid <= 0 {
				continue
			}
			byPid[p.Pid] = p
			childrenOf[p.Ppid] = append(childrenOf[p.Ppid], p.Pid)
		}
		helperPids, helperPgrps, preExecPids := identifyCodeModeHelpers(byPid, childrenOf, nil)
		inService := make(map[int]bool)
		markService := func(rootPid int) {
			q := []int{rootPid}
			for len(q) > 0 {
				cur := q[0]
				q = q[1:]
				if inService[cur] || helperPids[cur] {
					continue
				}
				inService[cur] = true
				q = append(q, childrenOf[cur]...)
			}
		}
		for _, p := range procs {
			if !helperPids[p.Pid] && serviceRoots.has(p) {
				markService(p.Pid)
			}
		}
		nextProcs := make(codexProcSet)
		nextPgrps := make(map[int]bool)
		for _, p := range procs {
			if p.Pid <= 0 || p.Pid == dio.ChildPid || inService[p.Pid] || helperPids[p.Pid] || preExecPids[p.Pid] {
				continue
			}
			if preTurnProcs.has(p) || (p.Pgrp > 0 && !helperPgrps[p.Pgrp] && preTurnPgrps[p.Pgrp]) {
				nextProcs.add(p)
				if p.Pgrp > 0 && p.Pgrp != dio.ChildPid && !helperPgrps[p.Pgrp] {
					nextPgrps[p.Pgrp] = true
				}
			}
		}
		visited := make(map[int]bool)
		q := slices.Clone(childrenOf[dio.ChildPid])
		for len(q) > 0 {
			cur := q[0]
			q = q[1:]
			if cur == dio.ChildPid || inService[cur] || visited[cur] || preExecPids[cur] {
				continue
			}
			visited[cur] = true
			if !helperPids[cur] {
				if p, exists := byPid[cur]; exists {
					nextProcs.add(p)
					if p.Pgrp > 0 && p.Pgrp != dio.ChildPid && !helperPgrps[p.Pgrp] {
						nextPgrps[p.Pgrp] = true
					}
				}
			}
			q = append(q, childrenOf[cur]...)
		}
		for _, p := range procs {
			if p.Pid <= 0 || p.Pid == dio.ChildPid || inService[p.Pid] || helperPids[p.Pid] || preExecPids[p.Pid] {
				continue
			}
			if p.Pgrp > 0 && !helperPgrps[p.Pgrp] && nextPgrps[p.Pgrp] {
				nextProcs.add(p)
			}
		}
		preTurnProcs = nextProcs
		preTurnPgrps = nextPgrps
	}

	observeLingeringTurnProcs := func(targetOSPids, preservedOSPids map[int]bool) ([]SupervisedProc, bool) {
		if dio.ChildPid <= 0 || dio.ObserveProcs == nil {
			return nil, false
		}
		procs, ok := dio.ObserveProcs()
		if !ok {
			return nil, false
		}
		byPid := make(map[int]SupervisedProc, len(procs))
		childrenOf := make(map[int][]int, len(procs))
		byPgrp := make(map[int][]SupervisedProc, len(procs))
		for _, p := range procs {
			if p.Pid <= 0 {
				continue
			}
			byPid[p.Pid] = p
			childrenOf[p.Ppid] = append(childrenOf[p.Ppid], p.Pid)
			if p.Pgrp > 0 {
				byPgrp[p.Pgrp] = append(byPgrp[p.Pgrp], p)
			}
		}

		helperPids, helperPgrps, _ := identifyCodeModeHelpers(byPid, childrenOf, targetOSPids)

		targetPgrps := make(map[int]bool, len(targetOSPids))
		for tpid := range targetOSPids {
			if tpid <= 0 {
				continue
			}
			if tpid != dio.ChildPid && !helperPgrps[tpid] {
				targetPgrps[tpid] = true
			}
			if tp, exists := byPid[tpid]; exists && tp.Pgrp > 0 && tp.Pgrp != dio.ChildPid && !helperPgrps[tp.Pgrp] {
				targetPgrps[tp.Pgrp] = true
			}
		}
		isExplicitTarget := func(p SupervisedProc) bool {
			return targetOSPids[p.Pid] || (p.Pgrp > 0 && (targetOSPids[p.Pgrp] || targetPgrps[p.Pgrp]))
		}

		excluded := make(map[int]bool, len(procs))
		excluded[dio.ChildPid] = true
		for hpid := range helperPids {
			// Exclude only the persistent helper node itself, never its subtree.
			excluded[hpid] = true
		}
		excludeSubtree := func(rootPid int, honorTargets bool) {
			q := []int{rootPid}
			for len(q) > 0 {
				cur := q[0]
				q = q[1:]
				if excluded[cur] {
					continue
				}
				if honorTargets {
					if cp, exists := byPid[cur]; exists && isExplicitTarget(cp) {
						continue
					}
				}
				excluded[cur] = true
				q = append(q, childrenOf[cur]...)
			}
		}

		for _, p := range procs {
			if !helperPids[p.Pid] && serviceRoots.has(p) {
				excludeSubtree(p.Pid, false)
			}
		}
		for _, p := range procs {
			if !helperPids[p.Pid] && preTurnProcs.has(p) && !isExplicitTarget(p) {
				excludeSubtree(p.Pid, true)
			}
		}
		for pgrp := range preTurnPgrps {
			if pgrp > 0 && pgrp != dio.ChildPid && !helperPgrps[pgrp] && !targetOSPids[pgrp] && !targetPgrps[pgrp] {
				for _, m := range byPgrp[pgrp] {
					if !isExplicitTarget(m) {
						excludeSubtree(m.Pid, true)
					}
				}
			}
		}
		for ppid := range preservedOSPids {
			if ppid <= 0 || targetOSPids[ppid] {
				continue
			}
			if ppid != dio.ChildPid && !helperPgrps[ppid] && !targetPgrps[ppid] {
				delete(observedTurnPgrps, ppid)
			}
			if p, exists := byPid[ppid]; exists {
				if !isExplicitTarget(p) {
					excludeSubtree(p.Pid, true)
				}
				if p.Pgrp > 0 && p.Pgrp != dio.ChildPid && !helperPgrps[p.Pgrp] && !targetOSPids[p.Pgrp] && !targetPgrps[p.Pgrp] {
					delete(observedTurnPgrps, p.Pgrp)
					for _, m := range byPgrp[p.Pgrp] {
						if !isExplicitTarget(m) {
							excludeSubtree(m.Pid, true)
						}
					}
				}
			} else if ppid != dio.ChildPid && !helperPgrps[ppid] && !targetPgrps[ppid] {
				for _, m := range byPgrp[ppid] {
					if !isExplicitTarget(m) {
						excludeSubtree(m.Pid, true)
					}
				}
			}
		}

		descendants := make(map[int]bool)
		visited := make(map[int]bool)
		q := slices.Clone(childrenOf[dio.ChildPid])
		for len(q) > 0 {
			cur := q[0]
			q = q[1:]
			if visited[cur] {
				continue
			}
			visited[cur] = true
			if helperPids[cur] {
				q = append(q, childrenOf[cur]...)
				continue
			}
			if excluded[cur] {
				continue
			}
			descendants[cur] = true
			if p, exists := byPid[cur]; exists && p.Pgrp > 0 && p.Pgrp != dio.ChildPid {
				observedTurnPgrps[p.Pgrp] = true
			}
			q = append(q, childrenOf[cur]...)
		}

		var lingering []SupervisedProc
		seen := make(map[int]bool)
		for _, p := range procs {
			if p.Pid <= 0 || excluded[p.Pid] || seen[p.Pid] {
				continue
			}
			if isExplicitTarget(p) ||
				(p.Pgrp == dio.ChildPid && p.Pid != dio.ChildPid) ||
				descendants[p.Pid] ||
				(p.Pgrp > 0 && observedTurnPgrps[p.Pgrp]) {
				seen[p.Pid] = true
				lingering = append(lingering, p)
			}
		}
		return lingering, true
	}

	emitCleanTurnCompleted := func() error {
		var usagePtr *codexRolloutTokenUsage
		if hasLatestTotal {
			u := latestTotal
			usagePtr = &u
		}
		return emitEvent(struct {
			Type  string                  `json:"type"`
			Usage *codexRolloutTokenUsage `json:"usage,omitempty"`
		}{
			Type:  "turn.completed",
			Usage: usagePtr,
		})
	}

	isSettled := func() bool {
		if intentionalSettle {
			return true
		}
		if cfg.EarlySettle && dio.SettledPath != "" {
			if _, err := os.Stat(dio.SettledPath); err == nil {
				return true
			}
		}
		return false
	}

	maybeTriggerEarlySettle := func() {
		if !cfg.EarlySettle || dio.SettledPath == "" || intentionalSettle || threadID == "" {
			return
		}
		if _, err := os.Stat(dio.SettledPath); err != nil {
			return
		}
		if turnPausedUndrained {
			intentionalSettle = true
			turnPausedUndrained = false
			turnCompleted = true
			if settleTicker != nil {
				settleTicker.Stop()
				settleTickCh = nil
			}
			return
		}
		if turnCompleted || !turnActive || turnID == "" {
			return
		}
		intentionalSettle = true
		if settleTicker != nil {
			settleTicker.Stop()
			settleTickCh = nil
		}
		_, _ = sendRequest("turn/interrupt", struct {
			ThreadID string `json:"threadId"`
			TurnID   string `json:"turnId"`
		}{ThreadID: threadID, TurnID: turnID})
		settleDeadlineTimer = time.NewTimer(codexEarlySettleTimeout)
		settleDeadlineCh = settleDeadlineTimer.C
	}

	startupStatesForThread := func(tid string) map[string]string {
		merged := make(map[string]string, len(unscopedStartupStates))
		maps.Copy(merged, unscopedStartupStates)
		if tid != "" {
			if scoped, ok := startupStatesByThread[tid]; ok {
				maps.Copy(merged, scoped)
			}
		}
		return merged
	}

	acceptTurnNotification := func(notifThreadID, notifTurnID string) bool {
		if !turnStartSent || !turnActive || turnCompleted || threadID == "" {
			return false
		}
		nt := strings.TrimSpace(notifThreadID)
		if nt != "" && nt != threadID {
			return false
		}
		nu := strings.TrimSpace(notifTurnID)
		if turnID != "" && nu != "" && nu != turnID {
			return false
		}
		return true
	}

	handleNotification := func(method string, params json.RawMessage) error {
		switch method {
		case "mcpServer/startupStatus/updated":
			if initEmitted {
				return nil
			}
			var p struct {
				ThreadID string `json:"threadId"`
				Name     string `json:"name"`
				Status   string `json:"status"`
			}
			if json.Unmarshal(params, &p) != nil {
				return nil
			}
			name := strings.TrimSpace(p.Name)
			if name == "" {
				return nil
			}
			nt := strings.TrimSpace(p.ThreadID)
			if nt == "" {
				unscopedStartupStates[name] = strings.TrimSpace(p.Status)
				return nil
			}
			if threadID != "" && nt != threadID {
				return nil
			}
			if startupStatesByThread[nt] == nil {
				startupStatesByThread[nt] = map[string]string{}
			}
			startupStatesByThread[nt][name] = strings.TrimSpace(p.Status)
		case "turn/started":
			if !turnStartSent || turnCompleted || threadID == "" {
				return nil
			}
			var p struct {
				ThreadID string `json:"threadId"`
				Turn     struct {
					ID string `json:"id"`
				} `json:"turn"`
			}
			if json.Unmarshal(params, &p) != nil {
				return nil
			}
			nt := strings.TrimSpace(p.ThreadID)
			if nt != "" && nt != threadID {
				return nil
			}
			nu := strings.TrimSpace(p.Turn.ID)
			if turnID != "" && nu != "" && nu != turnID {
				return nil
			}
			if turnID == "" && nu != "" {
				turnID = nu
			}
			turnActive = true
			if !turnStartedEmitted {
				turnStartedEmitted = true
				if err := emitEvent(struct {
					Type string `json:"type"`
				}{Type: "turn.started"}); err != nil {
					return err
				}
			}
		case "item/started", "item/completed":
			var p struct {
				ThreadID string          `json:"threadId"`
				TurnID   string          `json:"turnId"`
				Item     json.RawMessage `json:"item"`
			}
			if json.Unmarshal(params, &p) != nil || !acceptTurnNotification(p.ThreadID, p.TurnID) {
				return nil
			}
			var rawCmd struct {
				ID        string `json:"id"`
				Type      string `json:"type"`
				ProcessID string `json:"processId"`
				ExitCode  *int   `json:"exitCode"`
				ExitCode2 *int   `json:"exit_code"`
			}
			if json.Unmarshal(p.Item, &rawCmd) == nil && (rawCmd.Type == "commandExecution" || rawCmd.Type == "command_execution") {
				recordTurnCommandItem(
					method == "item/completed",
					strings.TrimSpace(rawCmd.ID),
					strings.TrimSpace(rawCmd.ProcessID),
					rawCmd.ExitCode != nil || rawCmd.ExitCode2 != nil,
				)
			}
			norm, keep := normalizeCodexThreadItem(p.Item, cfg.TraceDir, logf)
			if !keep {
				return nil
			}
			evType := "item.completed"
			if method == "item/started" {
				evType = "item.started"
			}
			if err := emitEvent(struct {
				Type string              `json:"type"`
				Item codexNormalizedItem `json:"item"`
			}{
				Type: evType,
				Item: norm,
			}); err != nil {
				return err
			}
			if method == "item/completed" {
				maybeTriggerEarlySettle()
			}
		case "item/commandExecution/terminalInteraction":
			var p struct {
				ThreadID  string `json:"threadId"`
				TurnID    string `json:"turnId"`
				ItemID    string `json:"itemId"`
				ProcessID string `json:"processId"`
			}
			if json.Unmarshal(params, &p) != nil || !acceptTurnNotification(p.ThreadID, p.TurnID) {
				return nil
			}
			recordTerminalInteraction(strings.TrimSpace(p.ItemID), strings.TrimSpace(p.ProcessID))
		case "thread/tokenUsage/updated":
			var p struct {
				ThreadID   string `json:"threadId"`
				TurnID     string `json:"turnId"`
				TokenUsage *struct {
					Last               *codexRPCTokenBreakdown `json:"last"`
					Total              *codexRPCTokenBreakdown `json:"total"`
					ModelContextWindow *int64                  `json:"modelContextWindow"`
				} `json:"tokenUsage"`
			}
			if json.Unmarshal(params, &p) != nil || !acceptTurnNotification(p.ThreadID, p.TurnID) ||
				p.TokenUsage == nil || p.TokenUsage.Last == nil || p.TokenUsage.Total == nil {
				return nil
			}
			last := p.TokenUsage.Last.toStreamUsage()
			tot := p.TokenUsage.Total.toStreamUsage()
			if hasLatestTotal && tot == latestTotal {
				return nil
			}
			latestTotal = tot
			hasLatestTotal = true
			if err := emitEvent(struct {
				Type               string                 `json:"type"`
				Last               codexRolloutTokenUsage `json:"last"`
				Total              codexRolloutTokenUsage `json:"total"`
				ModelContextWindow *int64                 `json:"model_context_window,omitempty"`
			}{
				Type:               "token_usage",
				Last:               last,
				Total:              tot,
				ModelContextWindow: p.TokenUsage.ModelContextWindow,
			}); err != nil {
				return err
			}
		case "error":
			var p struct {
				ThreadID  string `json:"threadId"`
				TurnID    string `json:"turnId"`
				WillRetry bool   `json:"willRetry"`
				Error     struct {
					Message        string          `json:"message"`
					CodexErrorInfo json.RawMessage `json:"codexErrorInfo"`
				} `json:"error"`
			}
			if json.Unmarshal(params, &p) != nil || !acceptTurnNotification(p.ThreadID, p.TurnID) {
				return nil
			}
			code := normalizeCodexErrorInfo(p.Error.CodexErrorInfo)
			if p.WillRetry {
				logf("codex app-server transient error (willRetry=true, code=%s): %s\n", code, p.Error.Message)
				return nil
			}
			if (intentionalSettle || interruptingForMessage) && !isCodexLimitCode(code) {
				logf("codex app-server error during intentional interrupt (code=%s): %s\n", code, p.Error.Message)
				return nil
			}
			lastFatalErrMsg = p.Error.Message
			lastFatalErrCode = code
			emitErrorEvent(p.Error.Message, code)
		case "item/agentMessage/delta", "item/reasoning/summaryTextDelta", "item/reasoning/textDelta", "item/plan/delta":
			var p struct {
				ThreadID string `json:"threadId"`
				TurnID   string `json:"turnId"`
			}
			if json.Unmarshal(params, &p) == nil && acceptTurnNotification(p.ThreadID, p.TurnID) {
				touchStream()
			}
		case "turn/completed":
			var p struct {
				ThreadID string `json:"threadId"`
				TurnID   string `json:"turnId"`
				Turn     struct {
					ID     string `json:"id"`
					Status string `json:"status"`
					Error  *struct {
						Message        string          `json:"message"`
						CodexErrorInfo json.RawMessage `json:"codexErrorInfo"`
					} `json:"error"`
				} `json:"turn"`
			}
			if json.Unmarshal(params, &p) != nil || !acceptTurnNotification(p.ThreadID, cmp.Or(p.Turn.ID, p.TurnID)) {
				return nil
			}
			turnCompleted = true
			turnActive = false
			if p.Turn.Status == "completed" || ((intentionalSettle || interruptingForMessage || turnPausedUndrained) && (p.Turn.Status == "interrupted" || p.Turn.Status == "cancelled")) {
				turnCompletedErr = nil
				return nil
			}
			turnPausedUndrained = false
			terminalEmitted = true
			var msg, code string
			if p.Turn.Error != nil {
				msg = p.Turn.Error.Message
				code = normalizeCodexErrorInfo(p.Turn.Error.CodexErrorInfo)
			}
			msg = cmp.Or(strings.TrimSpace(msg), strings.TrimSpace(lastFatalErrMsg), "codex turn "+cmp.Or(p.Turn.Status, "failed"))
			code = cmp.Or(code, lastFatalErrCode)
			turnCompletedErr = fmt.Errorf("codex turn %s: %s", cmp.Or(p.Turn.Status, "failed"), msg)
			type failedErrBody struct {
				Message string `json:"message"`
				Code    string `json:"code,omitempty"`
			}
			return emitEvent(struct {
				Type  string        `json:"type"`
				Error failedErrBody `json:"error"`
			}{
				Type:  "turn.failed",
				Error: failedErrBody{Message: msg, Code: code},
			})
		}
		return nil
	}

	pendingResponses := map[int64]codexRPCIncoming{}
	var awaitingRPCID int64
	var pendingTurnStartID int64

	processFrame := func(line []byte) error {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return nil
		}
		var msg codexRPCIncoming
		if json.Unmarshal(trimmed, &msg) != nil {
			return nil
		}
		switch {
		case hasRPCID(msg.ID) && msg.Method != "":
			rejectServerRequest(msg.ID, msg.Method)
		case hasRPCID(msg.ID):
			if id, ok := parseRPCIntID(msg.ID); ok {
				if pendingTurnStartID != 0 && id == pendingTurnStartID {
					pendingTurnStartID = 0
					if msg.Error != nil {
						errText := fmt.Sprintf("codex app-server turn/start error (%d): %s", msg.Error.Code, msg.Error.Message)
						turnPausedUndrained = false
						terminalEmitted = true
						emitErrorEvent(errText, "")
						turnCompleted = true
						turnActive = false
						turnCompletedErr = errors.New(errText)
						return nil
					}
					var startedTurn struct {
						Turn struct {
							ID string `json:"id"`
						} `json:"turn"`
					}
					if json.Unmarshal(msg.Result, &startedTurn) == nil && strings.TrimSpace(startedTurn.Turn.ID) != "" && turnID == "" {
						turnID = strings.TrimSpace(startedTurn.Turn.ID)
					}
					if !turnCompleted {
						turnActive = true
					}
					if !turnStartedEmitted {
						turnStartedEmitted = true
						return emitEvent(struct {
							Type string `json:"type"`
						}{Type: "turn.started"})
					}
					return nil
				}
				if awaitingRPCID != 0 && id == awaitingRPCID {
					pendingResponses[id] = msg
				}
			}
		case msg.Method != "":
			return handleNotification(msg.Method, msg.Params)
		}
		return nil
	}

	sendInterruptOnCancel := func() {
		if threadID != "" && turnID != "" && !turnCompleted {
			_, _ = sendRequest("turn/interrupt", struct {
				ThreadID string `json:"threadId"`
				TurnID   string `json:"turnId"`
			}{ThreadID: threadID, TurnID: turnID})
		}
		closeStdin()
	}

	callRPCWithWrite := func(method string, params any, deadline time.Time, respectCtx bool) (id int64, wrote bool, resp codexRPCIncoming, err error) {
		awaitingRPCID = nextID
		defer func() {
			delete(pendingResponses, awaitingRPCID)
			awaitingRPCID = 0
		}()
		id, err = sendRequest(method, params)
		if err != nil {
			return 0, false, codexRPCIncoming{}, fmt.Errorf("write %s request: %w", method, err)
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			return id, true, codexRPCIncoming{}, fmt.Errorf("%s timed out", method)
		}
		timer := time.NewTimer(rem)
		defer timer.Stop()

		var doneCh <-chan struct{}
		if respectCtx {
			doneCh = ctx.Done()
		}
		for {
			if r, ok := pendingResponses[id]; ok {
				delete(pendingResponses, id)
				return id, true, r, nil
			}
			select {
			case <-doneCh:
				sendInterruptOnCancel()
				return id, true, codexRPCIncoming{}, ctx.Err()
			case <-timer.C:
				return id, true, codexRPCIncoming{}, fmt.Errorf("%s timed out", method)
			case item, ok := <-readCh:
				if !ok {
					return id, true, codexRPCIncoming{}, fmt.Errorf("%w while awaiting %s", errCodexChildEnded, method)
				}
				if item.err != nil {
					return id, true, codexRPCIncoming{}, item.err
				}
				if err := processFrame(item.line); err != nil {
					return id, true, codexRPCIncoming{}, err
				}
			}
		}
	}

	callRPC := func(method string, params any, deadline time.Time, respectCtx bool) (codexRPCIncoming, error) {
		_, _, resp, err := callRPCWithWrite(method, params, deadline, respectCtx)
		return resp, err
	}

	bestEffortUnsubscribe := func(timeout time.Duration) {
		if threadID == "" {
			return
		}
		_, _ = callRPC("thread/unsubscribe", struct {
			ThreadID string `json:"threadId"`
		}{ThreadID: threadID}, time.Now().Add(timeout), false)
	}

	listAllMCPServers := func(tid string, deadline time.Time) ([]codexRPCMCPServerStatus, error) {
		var all []codexRPCMCPServerStatus
		cursor := ""
		for range codexMCPMaxPages {
			params := struct {
				ThreadID string `json:"threadId,omitempty"`
				Cursor   string `json:"cursor,omitempty"`
			}{
				ThreadID: tid,
				Cursor:   cursor,
			}
			resp, err := callRPC("mcpServerStatus/list", params, deadline, true)
			if err != nil {
				return nil, err
			}
			if resp.Error != nil {
				return nil, fmt.Errorf("mcpServerStatus/list error (%d): %s", resp.Error.Code, resp.Error.Message)
			}
			var body struct {
				Data       []codexRPCMCPServerStatus `json:"data"`
				NextCursor string                    `json:"nextCursor"`
			}
			if err := json.Unmarshal(resp.Result, &body); err != nil {
				return nil, fmt.Errorf("decode mcpServerStatus/list: %w", err)
			}
			all = append(all, body.Data...)
			if strings.TrimSpace(body.NextCursor) == "" {
				break
			}
			cursor = strings.TrimSpace(body.NextCursor)
		}
		return all, nil
	}

	// 1. Initialize handshake.
	type initClientInfo struct {
		Name    string `json:"name"`
		Version string `json:"version"`
	}
	type initCaps struct {
		ExperimentalAPI bool `json:"experimentalApi"`
	}
	experimentalAPI := true
	initResp, err := callRPC("initialize", struct {
		ClientInfo   initClientInfo `json:"clientInfo"`
		Capabilities initCaps       `json:"capabilities"`
	}{
		ClientInfo:   initClientInfo{Name: "super-workflow", Version: "1.0.0"},
		Capabilities: initCaps{ExperimentalAPI: true},
	}, time.Now().Add(codexRPCInitTimeout), true)
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			emitErrorEvent("codex app-server initialize failed: "+err.Error(), "")
		}
		return err
	}
	if initResp.Error != nil {
		retryResp, retryErr := callRPC("initialize", struct {
			ClientInfo   initClientInfo `json:"clientInfo"`
			Capabilities initCaps       `json:"capabilities"`
		}{
			ClientInfo:   initClientInfo{Name: "super-workflow", Version: "1.0.0"},
			Capabilities: initCaps{ExperimentalAPI: false},
		}, time.Now().Add(codexRPCInitTimeout), true)
		if retryErr != nil {
			if !errors.Is(retryErr, context.Canceled) && !errors.Is(retryErr, context.DeadlineExceeded) {
				emitErrorEvent("codex app-server initialize failed: "+retryErr.Error(), "")
			}
			return retryErr
		}
		if retryResp.Error != nil {
			msg := fmt.Sprintf("codex app-server initialize error (%d): %s", retryResp.Error.Code, retryResp.Error.Message)
			emitErrorEvent(msg, "")
			return errors.New(msg)
		}
		experimentalAPI = false
	}
	if err := sendNotification("initialized", nil); err != nil {
		emitErrorEvent("codex app-server initialized notification failed: "+err.Error(), "")
		return err
	}

	// 2. Open thread (thread/start | thread/fork | thread/resume).
	var openMethod string
	var openParams any
	switch cfg.Mode {
	case "fork":
		openMethod = "thread/fork"
		openParams = struct {
			ThreadID       string `json:"threadId"`
			Ephemeral      bool   `json:"ephemeral,omitempty"`
			ExcludeTurns   bool   `json:"excludeTurns"`
			Cwd            string `json:"cwd,omitempty"`
			ApprovalPolicy string `json:"approvalPolicy"`
			Sandbox        string `json:"sandbox,omitempty"`
			Model          string `json:"model,omitempty"`
		}{
			ThreadID:       cfg.ThreadID,
			Ephemeral:      cfg.Ephemeral,
			ExcludeTurns:   true,
			Cwd:            cfg.Cwd,
			ApprovalPolicy: "never",
			Sandbox:        cfg.SandboxMode,
			Model:          cfg.Model,
		}
	case "resume":
		openMethod = "thread/resume"
		openParams = struct {
			ThreadID       string `json:"threadId"`
			ExcludeTurns   bool   `json:"excludeTurns"`
			Cwd            string `json:"cwd,omitempty"`
			ApprovalPolicy string `json:"approvalPolicy"`
			Sandbox        string `json:"sandbox,omitempty"`
			Model          string `json:"model,omitempty"`
		}{
			ThreadID:       cfg.ThreadID,
			ExcludeTurns:   true,
			Cwd:            cfg.Cwd,
			ApprovalPolicy: "never",
			Sandbox:        cfg.SandboxMode,
			Model:          cfg.Model,
		}
	default:
		openMethod = "thread/start"
		openParams = struct {
			Ephemeral      bool   `json:"ephemeral,omitempty"`
			Cwd            string `json:"cwd,omitempty"`
			ApprovalPolicy string `json:"approvalPolicy"`
			Sandbox        string `json:"sandbox,omitempty"`
			Model          string `json:"model,omitempty"`
		}{
			Ephemeral:      cfg.Ephemeral,
			Cwd:            cfg.Cwd,
			ApprovalPolicy: "never",
			Sandbox:        cfg.SandboxMode,
			Model:          cfg.Model,
		}
	}

	openTimeout := max(codexRPCThreadTimeout, cfg.MCPStartupTimeout)
	openResp, err := callRPC(openMethod, openParams, time.Now().Add(openTimeout), true)
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			emitErrorEvent(fmt.Sprintf("codex app-server %s failed: %v", openMethod, err), "")
		}
		return err
	}
	if openResp.Error != nil {
		// If a required=true MCP server failed handshake inside thread/start|fork|resume,
		// query mcpServerStatus/list (without threadId) so byte-0 thread.init + OnInit
		// still surfaces structured MCPFailed / MCPToolViolations before aborting.
		fallbackStates := startupStatesForThread(strings.TrimSpace(cfg.ThreadID))
		if servers, listErr := listAllMCPServers("", time.Now().Add(2*time.Second)); listErr == nil && (len(servers) > 0 || len(fallbackStates) > 0) {
			initReading := buildCodexHeadlessInit(servers, fallbackStates)
			initEmitted = true
			mcpOut := initReading.MCPServers
			if mcpOut == nil {
				mcpOut = []HeadlessMCPServer{}
			}
			toolsOut := initReading.Tools
			if toolsOut == nil {
				toolsOut = []string{}
			}
			_ = emitEvent(struct {
				Type       string              `json:"type"`
				MCPServers []HeadlessMCPServer `json:"mcp_servers"`
				Tools      []string            `json:"tools"`
			}{
				Type:       "thread.init",
				MCPServers: mcpOut,
				Tools:      toolsOut,
			})
			if dio.OnInit != nil {
				if initErr := dio.OnInit(initReading); initErr != nil {
					return initErr
				}
			}
		}
		msg := fmt.Sprintf("codex app-server %s error (%d): %s", openMethod, openResp.Error.Code, openResp.Error.Message)
		emitErrorEvent(msg, "")
		return errors.New(msg)
	}

	var opened struct {
		Model  string `json:"model"`
		Thread struct {
			ID    string `json:"id"`
			Model string `json:"model"`
		} `json:"thread"`
	}
	if err := json.Unmarshal(openResp.Result, &opened); err != nil || strings.TrimSpace(opened.Thread.ID) == "" {
		msg := fmt.Sprintf("codex app-server %s returned invalid thread payload", openMethod)
		emitErrorEvent(msg, "")
		return errors.New(msg)
	}
	threadID = strings.TrimSpace(opened.Thread.ID)
	threadModel := cmp.Or(strings.TrimSpace(opened.Model), strings.TrimSpace(opened.Thread.Model), cfg.Model)
	if err := emitEvent(struct {
		Type     string `json:"type"`
		ThreadID string `json:"thread_id"`
		Model    string `json:"model,omitempty"`
	}{
		Type:     "thread.started",
		ThreadID: threadID,
		Model:    threadModel,
	}); err != nil {
		return err
	}

	// 3. MCP startup settlement & inventory before turn/start.
	settleTimeout := cfg.MCPStartupTimeout
	if settleTimeout <= 0 {
		settleTimeout = codexMCPSettleDefault
	}
	settleDeadline := time.Now().Add(settleTimeout)
	var settledServers []codexRPCMCPServerStatus
	hasSettledList := false
	for {
		callDeadline := settleDeadline
		finalPoll := hasSettledList && !time.Now().Before(settleDeadline)
		if finalPoll {
			callDeadline = time.Now().Add(min(2*time.Second, codexRPCInitTimeout))
		}
		servers, err := listAllMCPServers(threadID, callDeadline)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			if hasSettledList {
				break
			}
			emitErrorEvent("codex app-server mcpServerStatus/list failed: "+err.Error(), "")
			return err
		}
		settledServers = servers
		hasSettledList = true
		if finalPoll {
			break
		}
		curStates := startupStatesForThread(threadID)
		anyPending := false
		seenNames := make(map[string]bool, len(servers))
		for _, s := range servers {
			name := strings.TrimSpace(s.Name)
			if name == "" {
				continue
			}
			seenNames[name] = true
			rt := strings.TrimSpace(s.RuntimeStatus)
			st := curStates[name]
			if rt == "starting" || ((rt == "" || rt == "notStarted") && st == "starting") {
				anyPending = true
				break
			}
		}
		if !anyPending {
			for name, st := range curStates {
				if !seenNames[name] && st == "starting" {
					anyPending = true
					break
				}
			}
		}
		if !anyPending || !time.Now().Before(settleDeadline) {
			break
		}
		waitDur := min(codexMCPSettlePoll, time.Until(settleDeadline))
		if waitDur <= 0 {
			break
		}
		waitTimer := time.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			waitTimer.Stop()
			sendInterruptOnCancel()
			return ctx.Err()
		case <-waitTimer.C:
		case item, ok := <-readCh:
			waitTimer.Stop()
			if !ok {
				msg := "codex app-server exited during MCP startup settlement"
				emitErrorEvent(msg, "")
				return errors.New(msg)
			}
			if item.err != nil {
				emitErrorEvent("codex app-server stdout read error: "+item.err.Error(), "")
				return item.err
			}
			if err := processFrame(item.line); err != nil {
				return err
			}
		}
	}

	initReading := buildCodexHeadlessInit(settledServers, startupStatesForThread(threadID))
	initEmitted = true
	mcpOut := initReading.MCPServers
	if mcpOut == nil {
		mcpOut = []HeadlessMCPServer{}
	}
	toolsOut := initReading.Tools
	if toolsOut == nil {
		toolsOut = []string{}
	}
	if err := emitEvent(struct {
		Type       string              `json:"type"`
		ThreadID   string              `json:"thread_id"`
		Model      string              `json:"model,omitempty"`
		MCPServers []HeadlessMCPServer `json:"mcp_servers"`
		Tools      []string            `json:"tools"`
	}{
		Type:       "thread.init",
		ThreadID:   threadID,
		Model:      threadModel,
		MCPServers: mcpOut,
		Tools:      toolsOut,
	}); err != nil {
		return err
	}

	// Synchronous byte-0 init policy gate: zero LLM tokens spent on fault!
	if dio.OnInit != nil {
		if err := dio.OnInit(initReading); err != nil {
			bestEffortUnsubscribe(500 * time.Millisecond)
			closeStdin()
			return err
		}
	}

	// Snapshot long-lived stdio MCP server trees (including grandchildren or
	// already-reparented group members) spawned before Turn 1 so command draining
	// preserves them even if an intermediate launcher wrapper exits. Any early
	// persistent code-mode helper is kept on the single-node helper path rather
	// than serviceRoots so commands descended from it remain observable.
	if dio.ChildPid > 0 && dio.ObserveProcs != nil {
		if procs, ok := dio.ObserveProcs(); ok {
			byPid := make(map[int]SupervisedProc, len(procs))
			childrenOf := make(map[int][]int, len(procs))
			for _, p := range procs {
				if p.Pid <= 0 {
					continue
				}
				byPid[p.Pid] = p
				childrenOf[p.Ppid] = append(childrenOf[p.Ppid], p.Pid)
			}
			helperPids, _, preExecPids := identifyCodeModeHelpers(byPid, childrenOf, nil)
			for _, p := range procs {
				if p.Pid > 0 && p.Pid != dio.ChildPid && p.Pgrp == dio.ChildPid && !helperPids[p.Pid] && !preExecPids[p.Pid] {
					serviceRoots.add(p)
				}
			}
			visited := make(map[int]bool)
			q := slices.Clone(childrenOf[dio.ChildPid])
			for len(q) > 0 {
				cur := q[0]
				q = q[1:]
				if cur == dio.ChildPid || visited[cur] || preExecPids[cur] {
					continue
				}
				visited[cur] = true
				if !helperPids[cur] {
					if p, exists := byPid[cur]; exists {
						serviceRoots.add(p)
					}
				}
				q = append(q, childrenOf[cur]...)
			}
		}
	}

	// 4. Start model turn (turn/start).
	type turnUserInput struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	type turnStartParams struct {
		ThreadID       string              `json:"threadId"`
		Input          []turnUserInput     `json:"input"`
		Cwd            string              `json:"cwd,omitempty"`
		ApprovalPolicy string              `json:"approvalPolicy"`
		SandboxPolicy  *codexSandboxPolicy `json:"sandboxPolicy,omitempty"`
		Model          string              `json:"model,omitempty"`
		Effort         string              `json:"effort,omitempty"`
	}
	prepareTurnStart := func(text string) turnStartParams {
		snapshotPreTurnProcs()
		turnCmds = nil
		lastActiveCmd = codexCmdRef{}
		hasEarlierYieldedTurnBg = false
		pendingInterruptTargets = nil
		clear(pendingTargetOSPids)
		clear(terminatedProcIDs)
		clear(observedTurnPgrps)
		turnPausedUndrained = false
		pendingTurnStartID = 0

		turnID = ""
		turnStartSent = true
		turnActive = false
		turnStartedEmitted = false
		turnCompleted = false
		turnCompletedErr = nil
		lastFatalErrMsg = ""
		lastFatalErrCode = ""
		return turnStartParams{
			ThreadID:       threadID,
			Input:          []turnUserInput{{Type: "text", Text: text}},
			Cwd:            cfg.Cwd,
			ApprovalPolicy: "never",
			SandboxPolicy:  cfg.SandboxPolicy,
			Model:          cfg.Model,
			Effort:         cfg.Effort,
		}
	}
	completeTurnStart := func(raw json.RawMessage) error {
		var startedTurn struct {
			Turn struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		if json.Unmarshal(raw, &startedTurn) == nil && strings.TrimSpace(startedTurn.Turn.ID) != "" {
			turnID = strings.TrimSpace(startedTurn.Turn.ID)
		}
		if !turnCompleted {
			turnActive = true
		}
		if !turnStartedEmitted {
			turnStartedEmitted = true
			if err := emitEvent(struct {
				Type string `json:"type"`
			}{Type: "turn.started"}); err != nil {
				return err
			}
		}
		return nil
	}
	startTurn := func(text string) error {
		params := prepareTurnStart(text)
		turnResp, err := callRPC("turn/start", params, time.Now().Add(codexRPCThreadTimeout), true)
		if err != nil {
			if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				emitErrorEvent("codex app-server turn/start failed: "+err.Error(), "")
			}
			return err
		}
		if turnResp.Error != nil {
			msg := fmt.Sprintf("codex app-server turn/start error (%d): %s", turnResp.Error.Code, turnResp.Error.Message)
			emitErrorEvent(msg, "")
			bestEffortUnsubscribe(codexRPCUnsubTimeout)
			return errors.New(msg)
		}
		return completeTurnStart(turnResp.Result)
	}
	startFollowUpTurn := func(del DriveMessageDelivery, delivery string) error {
		params := prepareTurnStart(del.Message.Text)
		id, wrote, turnResp, err := callRPCWithWrite("turn/start", params, time.Now().Add(codexLiveTurnTimeout()), true)
		if err != nil {
			code := codexLiveMessageErrCode(err, ctx)
			if !wrote {
				if code != "ended" && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					emitErrorEvent("codex app-server turn/start failed: "+err.Error(), "")
				}
				del.Respond(DriveMessageAck{OK: false, Code: code, Undelivered: true, Error: err.Error()})
				return err
			}
			if code == "ended" {
				del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: false, Error: err.Error()})
				return err
			}
			// turn/start was already written to ChildStdin, and the child is still
			// running without an RPC reply yet: keep the session open for a late
			// response and report an ambiguous/unknown delivery outcome so callers
			// never replay the follow-up as if nothing was sent.
			pendingTurnStartID = id
			del.Respond(DriveMessageAck{
				OK:          false,
				Code:        "unknown",
				Undelivered: false,
				Error:       "ambiguous turn/start outcome after sending follow-up: " + err.Error(),
			})
			return nil
		}
		if turnResp.Error != nil {
			msg := fmt.Sprintf("codex app-server turn/start error (%d): %s", turnResp.Error.Code, turnResp.Error.Message)
			emitErrorEvent(msg, "")
			bestEffortUnsubscribe(codexRPCUnsubTimeout)
			del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: msg})
			return errors.New(msg)
		}
		if err := completeTurnStart(turnResp.Result); err != nil {
			del.Respond(DriveMessageAck{OK: false, Code: "unknown", Undelivered: false, Error: err.Error()})
			return err
		}
		del.Respond(DriveMessageAck{OK: true, Delivery: delivery})
		return nil
	}
	if err := startTurn(string(briefBytes)); err != nil {
		return err
	}

	drainUntilTurnCompleted := func(timeout time.Duration) error {
		if turnCompleted || timeout <= 0 {
			return nil
		}
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		for !turnCompleted {
			select {
			case <-ctx.Done():
				sendInterruptOnCancel()
				return ctx.Err()
			case <-timer.C:
				return nil
			case item, ok := <-readCh:
				if !ok {
					return fmt.Errorf("%w while awaiting turn/completed", errCodexChildEnded)
				}
				if item.err != nil {
					return item.err
				}
				if err := processFrame(item.line); err != nil {
					return err
				}
			}
		}
		return nil
	}

	listBackgroundTerminals := func(deadline time.Time) ([]codexRPCBackgroundTerminal, *codexRPCErrBody, error) {
		var all []codexRPCBackgroundTerminal
		cursor := ""
		for range codexMCPMaxPages {
			resp, err := callRPC("thread/backgroundTerminals/list", struct {
				ThreadID string `json:"threadId"`
				Cursor   string `json:"cursor,omitempty"`
			}{
				ThreadID: threadID,
				Cursor:   cursor,
			}, deadline, true)
			if err != nil {
				return nil, nil, err
			}
			if resp.Error != nil {
				return nil, resp.Error, nil
			}
			var body struct {
				Data       []codexRPCBackgroundTerminal `json:"data"`
				NextCursor string                       `json:"nextCursor"`
			}
			if err := json.Unmarshal(resp.Result, &body); err != nil {
				return nil, nil, fmt.Errorf("decode thread/backgroundTerminals/list: %w", err)
			}
			all = append(all, body.Data...)
			if strings.TrimSpace(body.NextCursor) == "" {
				break
			}
			cursor = strings.TrimSpace(body.NextCursor)
		}
		return all, nil, nil
	}

	waitDrainPoll := func(deadline time.Time, poll time.Duration) error {
		rem := time.Until(deadline)
		if rem <= 0 {
			return nil
		}
		timer := time.NewTimer(min(poll, rem))
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				sendInterruptOnCancel()
				return ctx.Err()
			case <-timer.C:
				return nil
			case item, ok := <-readCh:
				if !ok {
					return fmt.Errorf("%w while draining interrupted command", errCodexChildEnded)
				}
				if item.err != nil {
					return item.err
				}
				if err := processFrame(item.line); err != nil {
					return err
				}
			}
		}
	}

	matchesPendingTarget := func(bt codexRPCBackgroundTerminal, lingeringPids map[int]bool) bool {
		ref := codexCmdRef{
			ItemID:    strings.TrimSpace(bt.ItemID),
			ProcessID: strings.TrimSpace(bt.ProcessID),
		}
		for _, t := range pendingInterruptTargets {
			if codexCmdRefsMatch(t, ref) {
				return true
			}
		}
		if len(pendingInterruptTargets) == 0 && len(lingeringPids) > 0 && bt.OSPid != nil && lingeringPids[*bt.OSPid] {
			// Do not match a known completed/yielded command from turnCmds that was
			// superseded by a later completed command before --interrupt arrived.
			if idx := findTurnCmd(ref.ItemID, ref.ProcessID); idx >= 0 && turnCmds[idx].Completed {
				return false
			}
			return true
		}
		return false
	}

	drainBufferedReadCh := func() error {
		for {
			select {
			case item, ok := <-readCh:
				if !ok {
					return errCodexChildEnded
				}
				if item.err != nil {
					return item.err
				}
				if err := processFrame(item.line); err != nil {
					return err
				}
			default:
				return nil
			}
		}
	}

	handleLiveMessage := func(del DriveMessageDelivery) error {
		if err := drainBufferedReadCh(); err != nil {
			if intentionalSettle {
				del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: "worker already settled"})
				return nil
			}
			del.Respond(DriveMessageAck{OK: false, Code: codexLiveMessageErrCode(err, ctx), Undelivered: true, Error: err.Error()})
			return err
		}
		if isSettled() {
			maybeTriggerEarlySettle()
			del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: "worker already settled"})
			return nil
		}
		if pendingTurnStartID != 0 && !turnCompleted && turnID == "" {
			waitDur := codexLiveTurnTimeout()
			if del.Message.Interrupt || turnPausedUndrained {
				waitDur, _ = codexInterruptDrainTiming()
			}
			waitTimer := time.NewTimer(waitDur)
			for pendingTurnStartID != 0 && !turnCompleted && turnID == "" {
				select {
				case <-ctx.Done():
					waitTimer.Stop()
					sendInterruptOnCancel()
					del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: ctx.Err().Error()})
					return ctx.Err()
				case <-waitTimer.C:
					del.Respond(DriveMessageAck{
						OK:          false,
						Code:        "pending_turn",
						Undelivered: true,
						Error:       "prior turn/start is still awaiting response from codex app-server",
					})
					return nil
				case item, ok := <-readCh:
					if !ok {
						waitTimer.Stop()
						if intentionalSettle {
							del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: "worker already settled"})
							return nil
						}
						del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: errCodexChildEnded.Error()})
						return errCodexChildEnded
					}
					if item.err != nil {
						waitTimer.Stop()
						del.Respond(DriveMessageAck{OK: false, Code: codexLiveMessageErrCode(item.err, ctx), Undelivered: true, Error: item.err.Error()})
						return item.err
					}
					if err := processFrame(item.line); err != nil {
						waitTimer.Stop()
						del.Respond(DriveMessageAck{OK: false, Code: codexLiveMessageErrCode(err, ctx), Undelivered: true, Error: err.Error()})
						return err
					}
				}
			}
			waitTimer.Stop()
			if isSettled() {
				maybeTriggerEarlySettle()
				del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: "worker already settled"})
				return nil
			}
		}
		if del.Message.Interrupt || turnPausedUndrained {
			interruptTimeout, drainPoll := codexInterruptDrainTiming()
			deadline := time.Now().Add(interruptTimeout)

			snapshotTurnInterruptTargets()
			if dio.ChildPid > 0 && dio.ObserveProcs != nil {
				_, _ = observeLingeringTurnProcs(pendingTargetOSPids, nil)
			}

			if !turnCompleted && turnID != "" {
				interruptingForMessage = true
				intID, err := sendRequest("turn/interrupt", struct {
					ThreadID string `json:"threadId"`
					TurnID   string `json:"turnId"`
				}{ThreadID: threadID, TurnID: turnID})
				if err != nil {
					interruptingForMessage = false
					del.Respond(DriveMessageAck{OK: false, Code: codexLiveMessageErrCode(err, ctx), Undelivered: true, Error: err.Error()})
					return err
				}
				drainErr := drainUntilTurnCompleted(time.Until(deadline))
				delete(pendingResponses, intID)
				interruptingForMessage = false
				snapshotTurnInterruptTargets()
				if drainErr != nil {
					code := codexLiveMessageErrCode(drainErr, ctx)
					if !turnCompleted {
						code = "ended"
					}
					del.Respond(DriveMessageAck{OK: false, Code: code, Undelivered: true, Error: drainErr.Error()})
					return drainErr
				}
				if !turnCompleted {
					turnPausedUndrained = true
					del.Respond(DriveMessageAck{OK: false, Code: "timeout", Undelivered: true, Error: "timed out awaiting turn/completed after turn/interrupt"})
					return nil
				}
			} else {
				snapshotTurnInterruptTargets()
			}
			if isSettled() {
				maybeTriggerEarlySettle()
				del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: "worker already settled"})
				return nil
			}
			if turnCompletedErr != nil {
				turnPausedUndrained = false
				del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: turnCompletedErr.Error()})
				return nil
			}

			delivery := "interrupted_and_sent"
			if !del.Message.Interrupt {
				delivery = "started_turn"
			}

			var lingeringNow []SupervisedProc
			osOK := false
			if dio.ChildPid > 0 && dio.ObserveProcs != nil {
				lingeringNow, osOK = observeLingeringTurnProcs(pendingTargetOSPids, nil)
			}

			needDrain := len(pendingInterruptTargets) > 0 ||
				len(pendingTargetOSPids) > 0 ||
				(dio.ChildPid > 0 && dio.ObserveProcs != nil && (!osOK || len(lingeringNow) > 0))
			if !needDrain {
				return startFollowUpTurn(del, delivery)
			}

			if !experimentalAPI {
				turnPausedUndrained = true
				del.Respond(DriveMessageAck{
					OK:          false,
					Code:        "unsupported",
					Undelivered: true,
					Error:       "codex app-server does not support experimentalApi terminal lifecycle methods required to stop interrupted commands",
				})
				return nil
			}

			preservedOSPids := map[int]bool{}
			lingeringPidSet := make(map[int]bool, len(lingeringNow))
			for _, lp := range lingeringNow {
				if lp.Pid > 0 {
					lingeringPidSet[lp.Pid] = true
				}
			}

			listed, listRPCErr, listErr := listBackgroundTerminals(deadline)
			if listErr != nil {
				code := codexLiveMessageErrCode(listErr, ctx)
				if code == "ended" {
					del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: listErr.Error()})
					return listErr
				}
				if !time.Now().Before(deadline) {
					code = "timeout"
				}
				turnPausedUndrained = true
				del.Respond(DriveMessageAck{OK: false, Code: code, Undelivered: true, Error: listErr.Error()})
				return nil
			}
			if listRPCErr != nil {
				if !isUnsupportedExperimentalCode(listRPCErr.Code) {
					turnPausedUndrained = true
					del.Respond(DriveMessageAck{
						OK:          false,
						Code:        "rpc_error",
						Undelivered: true,
						Error:       fmt.Sprintf("codex app-server thread/backgroundTerminals/list error (%d): %s", listRPCErr.Code, listRPCErr.Message),
					})
					return nil
				}
				// Fallback for Codex 0.115.0–0.145.0 (clean without list/terminate).
				if hasEarlierYieldedTurnBg || len(preTurnProcs) > 0 || len(preTurnPgrps) > 0 {
					turnPausedUndrained = true
					del.Respond(DriveMessageAck{
						OK:          false,
						Code:        "unsupported",
						Undelivered: true,
						Error:       "codex app-server lacks selective thread/backgroundTerminals/terminate while earlier background terminals must be preserved",
					})
					return nil
				}
				if dio.ObserveProcs == nil || dio.ChildPid <= 0 {
					turnPausedUndrained = true
					del.Respond(DriveMessageAck{
						OK:          false,
						Code:        "unsupported",
						Undelivered: true,
						Error:       "codex app-server lacks thread/backgroundTerminals/list and OS process observation is unavailable to verify clean drain",
					})
					return nil
				}
				cleanResp, cleanErr := callRPC("thread/backgroundTerminals/clean", struct {
					ThreadID string `json:"threadId"`
				}{ThreadID: threadID}, deadline, true)
				if cleanErr != nil {
					code := codexLiveMessageErrCode(cleanErr, ctx)
					if code == "ended" {
						del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: cleanErr.Error()})
						return cleanErr
					}
					if !time.Now().Before(deadline) {
						code = "timeout"
					}
					turnPausedUndrained = true
					del.Respond(DriveMessageAck{OK: false, Code: code, Undelivered: true, Error: cleanErr.Error()})
					return nil
				}
				if cleanResp.Error != nil {
					code := "rpc_error"
					if isUnsupportedExperimentalCode(cleanResp.Error.Code) {
						code = "unsupported"
					}
					turnPausedUndrained = true
					del.Respond(DriveMessageAck{
						OK:          false,
						Code:        code,
						Undelivered: true,
						Error:       fmt.Sprintf("codex app-server thread/backgroundTerminals/clean error (%d): %s", cleanResp.Error.Code, cleanResp.Error.Message),
					})
					return nil
				}
			} else {
				var matched []codexRPCBackgroundTerminal
				var procIDsToTerminate []string
				seenTerminateID := map[string]bool{}
				addTerminateID := func(pid string) {
					pid = strings.TrimSpace(pid)
					if pid != "" && !seenTerminateID[pid] {
						seenTerminateID[pid] = true
						procIDsToTerminate = append(procIDsToTerminate, pid)
					}
				}
				for _, bt := range listed {
					if matchesPendingTarget(bt, lingeringPidSet) {
						matched = append(matched, bt)
						if bt.OSPid != nil && *bt.OSPid > 0 {
							pendingTargetOSPids[*bt.OSPid] = true
						}
						addTerminateID(bt.ProcessID)
					} else if bt.OSPid != nil && *bt.OSPid > 0 {
						preservedOSPids[*bt.OSPid] = true
					}
				}
				for _, t := range pendingInterruptTargets {
					if pid := strings.TrimSpace(t.ProcessID); pid != "" && !terminatedProcIDs[pid] {
						addTerminateID(pid)
					}
				}

				for _, procID := range procIDsToTerminate {
					termResp, termErr := callRPC("thread/backgroundTerminals/terminate", struct {
						ThreadID  string `json:"threadId"`
						ProcessID string `json:"processId"`
					}{
						ThreadID:  threadID,
						ProcessID: procID,
					}, deadline, true)
					if termErr != nil {
						code := codexLiveMessageErrCode(termErr, ctx)
						if code == "ended" {
							del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: termErr.Error()})
							return termErr
						}
						if !time.Now().Before(deadline) {
							code = "timeout"
						}
						turnPausedUndrained = true
						del.Respond(DriveMessageAck{OK: false, Code: code, Undelivered: true, Error: termErr.Error()})
						return nil
					}
					if termResp.Error != nil {
						code := "rpc_error"
						if isUnsupportedExperimentalCode(termResp.Error.Code) {
							code = "unsupported"
						}
						turnPausedUndrained = true
						del.Respond(DriveMessageAck{
							OK:          false,
							Code:        code,
							Undelivered: true,
							Error:       fmt.Sprintf("codex app-server thread/backgroundTerminals/terminate error (%d): %s", termResp.Error.Code, termResp.Error.Message),
						})
						return nil
					}
					terminatedProcIDs[procID] = true
				}

				if len(matched) > 0 {
					for {
						if !time.Now().Before(deadline) {
							turnPausedUndrained = true
							del.Respond(DriveMessageAck{
								OK:          false,
								Code:        "undrained",
								Undelivered: true,
								Error:       "interrupted command terminal remained active in thread/backgroundTerminals/list",
							})
							return nil
						}
						verifyListed, verifyRPCErr, verifyErr := listBackgroundTerminals(deadline)
						if verifyErr != nil {
							code := codexLiveMessageErrCode(verifyErr, ctx)
							if code == "ended" {
								del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: verifyErr.Error()})
								return verifyErr
							}
							turnPausedUndrained = true
							if !time.Now().Before(deadline) {
								del.Respond(DriveMessageAck{
									OK:          false,
									Code:        "undrained",
									Undelivered: true,
									Error:       "interrupted command terminal remained active in thread/backgroundTerminals/list",
								})
								return nil
							}
							del.Respond(DriveMessageAck{OK: false, Code: code, Undelivered: true, Error: verifyErr.Error()})
							return nil
						}
						if verifyRPCErr != nil {
							code := "rpc_error"
							if isUnsupportedExperimentalCode(verifyRPCErr.Code) {
								code = "unsupported"
							}
							turnPausedUndrained = true
							del.Respond(DriveMessageAck{
								OK:          false,
								Code:        code,
								Undelivered: true,
								Error:       fmt.Sprintf("codex app-server thread/backgroundTerminals/list error (%d): %s", verifyRPCErr.Code, verifyRPCErr.Message),
							})
							return nil
						}
						stillListed := false
						for _, bt := range verifyListed {
							if matchesPendingTarget(bt, lingeringPidSet) || seenTerminateID[strings.TrimSpace(bt.ProcessID)] {
								stillListed = true
							} else if bt.OSPid != nil && *bt.OSPid > 0 {
								preservedOSPids[*bt.OSPid] = true
							}
						}
						if !stillListed {
							break
						}
						if !time.Now().Before(deadline) {
							turnPausedUndrained = true
							del.Respond(DriveMessageAck{
								OK:          false,
								Code:        "undrained",
								Undelivered: true,
								Error:       "interrupted command terminal remained active in thread/backgroundTerminals/list",
							})
							return nil
						}
						if err := waitDrainPoll(deadline, drainPoll); err != nil {
							del.Respond(DriveMessageAck{OK: false, Code: codexLiveMessageErrCode(err, ctx), Undelivered: true, Error: err.Error()})
							return err
						}
					}
				}
			}

			if dio.ChildPid > 0 && dio.ObserveProcs != nil {
				for {
					rem, ok := observeLingeringTurnProcs(pendingTargetOSPids, preservedOSPids)
					if ok && len(rem) == 0 {
						break
					}
					if !time.Now().Before(deadline) {
						turnPausedUndrained = true
						msg := "interrupted worker command process remained running after cancellation"
						if !ok {
							msg = "could not observe worker process tree to confirm interrupted command exit"
						}
						del.Respond(DriveMessageAck{OK: false, Code: "undrained", Undelivered: true, Error: msg})
						return nil
					}
					if err := waitDrainPoll(deadline, drainPoll); err != nil {
						del.Respond(DriveMessageAck{OK: false, Code: codexLiveMessageErrCode(err, ctx), Undelivered: true, Error: err.Error()})
						return err
					}
				}
			}

			if isSettled() {
				maybeTriggerEarlySettle()
				del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: "worker already settled"})
				return nil
			}
			if turnCompletedErr != nil {
				turnPausedUndrained = false
				del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: turnCompletedErr.Error()})
				return nil
			}
			return startFollowUpTurn(del, delivery)
		}

		// Gentle message: steer active turn, or fall back to turn/start if the
		// active turn just completed in a race.
		var lastSteerRPCErr *codexRPCErrBody
		if turnActive && !turnCompleted && turnID != "" {
			_, wroteSteer, steerResp, steerErr := callRPCWithWrite("turn/steer", struct {
				ThreadID       string          `json:"threadId"`
				ExpectedTurnID string          `json:"expectedTurnId"`
				Input          []turnUserInput `json:"input"`
			}{
				ThreadID:       threadID,
				ExpectedTurnID: turnID,
				Input:          []turnUserInput{{Type: "text", Text: del.Message.Text}},
			}, time.Now().Add(codexLiveTurnTimeout()), true)
			if steerErr != nil {
				code := codexLiveMessageErrCode(steerErr, ctx)
				if !wroteSteer {
					del.Respond(DriveMessageAck{OK: false, Code: code, Undelivered: true, Error: steerErr.Error()})
					return steerErr
				}
				if code == "ended" {
					del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: false, Error: steerErr.Error()})
					return steerErr
				}
				del.Respond(DriveMessageAck{
					OK:          false,
					Code:        "unknown",
					Undelivered: false,
					Error:       "ambiguous turn/steer outcome after sending message: " + steerErr.Error(),
				})
				return nil
			}
			if steerResp.Error == nil {
				var steered struct {
					TurnID string `json:"turnId"`
				}
				if json.Unmarshal(steerResp.Result, &steered) == nil && strings.TrimSpace(steered.TurnID) != "" {
					turnID = strings.TrimSpace(steered.TurnID)
				}
				del.Respond(DriveMessageAck{OK: true, Delivery: "steered"})
				return nil
			}
			lastSteerRPCErr = steerResp.Error
			logf("codex app-server turn/steer returned (%d: %s); draining for turn/completed and falling back to turn/start\n",
				steerResp.Error.Code, steerResp.Error.Message)
		}
		if err := drainUntilTurnCompleted(codexSteerDrainTimeout); err != nil {
			code := codexLiveMessageErrCode(err, ctx)
			if !turnCompleted {
				code = "ended"
			}
			del.Respond(DriveMessageAck{OK: false, Code: code, Undelivered: true, Error: err.Error()})
			return err
		}
		if isSettled() {
			maybeTriggerEarlySettle()
			del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: "worker already settled"})
			return nil
		}
		if !turnCompleted {
			msg := "active codex turn did not complete after turn/steer failure"
			if lastSteerRPCErr != nil {
				msg = fmt.Sprintf("codex app-server turn/steer error (%d): %s", lastSteerRPCErr.Code, lastSteerRPCErr.Message)
			}
			del.Respond(DriveMessageAck{OK: false, Code: "rpc_error", Undelivered: true, Error: msg})
			return nil
		}
		if turnCompletedErr != nil {
			del.Respond(DriveMessageAck{OK: false, Code: "ended", Undelivered: true, Error: turnCompletedErr.Error()})
			return nil
		}
		return startFollowUpTurn(del, "started_turn")
	}

	// 5. Stream turn notifications until final turn/completed.
	msgCh := dio.Messages
	if cfg.EarlySettle && dio.SettledPath != "" {
		settleTicker = time.NewTicker(codexEarlySettlePoll)
		settleTickCh = settleTicker.C
		maybeTriggerEarlySettle()
	}
	for !turnCompleted || turnPausedUndrained {
		select {
		case <-ctx.Done():
			sendInterruptOnCancel()
			return ctx.Err()
		case <-settleTickCh:
			maybeTriggerEarlySettle()
		case <-settleDeadlineCh:
			settleDeadlineCh = nil
			logf("codex app-server early settle interrupt timed out after %s; closing cleanly\n", codexEarlySettleTimeout)
			turnCompleted = true
			turnPausedUndrained = false
		case del, ok := <-msgCh:
			if !ok {
				msgCh = nil
				continue
			}
			if err := handleLiveMessage(del); err != nil {
				return err
			}
		case item, ok := <-readCh:
			if !ok {
				if intentionalSettle {
					turnCompleted = true
					turnPausedUndrained = false
					break
				}
				errMsg := "codex app-server exited before turn/completed"
				if turnCompleted && turnPausedUndrained {
					errMsg = "codex app-server exited while interrupted command remained undrained"
				}
				if !terminalEmitted {
					emitErrorEvent(errMsg, lastFatalErrCode)
				}
				return errors.New(errMsg)
			}
			if item.err != nil {
				if !terminalEmitted {
					emitErrorEvent("codex app-server stdout read error: "+item.err.Error(), "")
				}
				return item.err
			}
			if err := processFrame(item.line); err != nil {
				return err
			}
			if turnCompleted && !turnPausedUndrained && turnCompletedErr == nil && msgCh != nil {
				select {
				case del, ok := <-msgCh:
					if !ok {
						msgCh = nil
					} else if err := handleLiveMessage(del); err != nil {
						return err
					}
				default:
				}
			}
		}
	}

	if turnCompletedErr == nil && !terminalEmitted {
		terminalEmitted = true
		if err := emitCleanTurnCompleted(); err != nil {
			return err
		}
	}

	// 6. Clean teardown: flush persisted rollout synchronously via thread/unsubscribe.
	if !(intentionalSettle && cfg.Ephemeral) {
		bestEffortUnsubscribe(codexRPCUnsubTimeout)
	}
	closeStdin()
	return turnCompletedErr
}
