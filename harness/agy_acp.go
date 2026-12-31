package harness

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/alepar/super/form"
)

// AgyTransportVar selects the headless Antigravity (agy) transport: "auto"
// (default: probes `agy acp --help` for `--stdio`, falling back to one-shot
// print mode when unavailable or when `skills=none` requires
// `--disable-slash-commands`), "acp", or "print".
const AgyTransportVar = "SUPER_WF_AGY_TRANSPORT"

const (
	agyDriverKindACP   = "agy-acp-v1"
	agyProbeCacheMax   = 64
	agyACPMaxLineBytes = 32 << 20 // 32 MiB safety bound per JSON-RPC frame
)

var (
	agyACPInitTimeout          = 15 * time.Second
	agyACPSessionTimeout       = 30 * time.Second
	agyMessageInterruptTimeout = 10 * time.Second
)

var errAgyACPChildEnded = errors.New("agy acp closed stdout")

func agyLiveMessageErrCode(err error, ctx context.Context) string {
	if ctx.Err() != nil ||
		errors.Is(err, errAgyACPChildEnded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, os.ErrClosed) ||
		errors.Is(err, syscall.EPIPE) {
		return "ended"
	}
	return "rpc_error"
}

type agyACPProbeKey struct {
	bin   string
	mtime int64
	size  int64
}

var (
	agyACPProbeMu    sync.Mutex
	agyACPProbeCache = map[agyACPProbeKey]bool{}
)

// ResetAgyACPProbeCache clears the in-process `agy acp --help` capability cache
// (used in tests).
func ResetAgyACPProbeCache() {
	agyACPProbeMu.Lock()
	clear(agyACPProbeCache)
	agyACPProbeMu.Unlock()
}

func probeAgyACP(ctx LaunchContext, fallbackBin string) bool {
	if ctx.RunCheck == nil {
		return false
	}
	exe := cmp.Or(ctx.Bin, fallbackBin, "agy")
	var key agyACPProbeKey
	cacheable := false
	if st, err := os.Stat(exe); err == nil {
		key = agyACPProbeKey{
			bin:   exe,
			mtime: st.ModTime().UnixNano(),
			size:  st.Size(),
		}
		cacheable = true
		agyACPProbeMu.Lock()
		if ok, hit := agyACPProbeCache[key]; hit {
			agyACPProbeMu.Unlock()
			return ok
		}
		agyACPProbeMu.Unlock()
	}
	out, exit := ctx.RunCheck([]string{exe, "acp", "--help"}, ctx.Env, ctx.Dir)
	supported := exit == 0 && bytes.Contains(out, []byte("--stdio"))
	if cacheable {
		agyACPProbeMu.Lock()
		if len(agyACPProbeCache) >= agyProbeCacheMax {
			clear(agyACPProbeCache)
		}
		agyACPProbeCache[key] = supported
		agyACPProbeMu.Unlock()
	}
	return supported
}

func selectAgyTransport(ctx LaunchContext, s HeadlessSpawn, bin string) (bool, error) {
	raw := strings.ToLower(strings.TrimSpace(envSliceValue(ctx.Env, AgyTransportVar)))
	switch raw {
	case "print":
		return false, nil
	case "acp":
		if ctx.NoDriver {
			return false, errors.New("agy acp transport requires a supervisor protocol driver, which is unavailable with a custom HeadlessProcess; unset SUPER_WF_AGY_TRANSPORT or use print")
		}
		if s.Tools.Skills.Mode == SkillsNone {
			return false, errors.New("agy acp does not support --disable-slash-commands (skills=none); unset SUPER_WF_AGY_TRANSPORT or use print")
		}
		if ctx.RunCheck != nil && !probeAgyACP(ctx, bin) {
			return false, errors.New("agy CLI does not support acp --stdio; unset SUPER_WF_AGY_TRANSPORT or use print")
		}
		return true, nil
	case "", "auto":
		if s.Tools.Skills.Mode == SkillsNone || ctx.NoDriver || ctx.RunCheck == nil {
			return false, nil
		}
		return probeAgyACP(ctx, bin), nil
	default:
		return false, fmt.Errorf("invalid %s=%q (want: auto, acp, print)", AgyTransportVar, raw)
	}
}

type agyACPConfig struct {
	Mode             string          `json:"mode"`                       // "start" | "resume"
	SessionID        string          `json:"sessionId,omitempty"`        // for Mode == "resume"
	Cwd              string          `json:"cwd,omitempty"`              // working directory for session/new or session/resume
	ACPMode          string          `json:"acpMode,omitempty"`          // "auto" | "default"
	Model            string          `json:"model,omitempty"`            // base slug for session/set_config_option("model")
	Effort           string          `json:"effort,omitempty"`           // thought_level for session/set_config_option("thought_level")
	DisplayModel     string          `json:"displayModel,omitempty"`     // original non-inherit model string for stream init.model
	Sandbox          HeadlessSandbox `json:"sandbox,omitempty"`          // requested sandbox policy
	ConfinedReadOnly bool            `json:"confinedReadOnly,omitempty"` // read-mostly confinement
	Workspace        string          `json:"workspace,omitempty"`
	StateDir         string          `json:"stateDir,omitempty"`
	TmpDir           string          `json:"tmpDir,omitempty"`
	WF               string          `json:"wf,omitempty"`
	AllowRules       []string        `json:"allowRules,omitempty"`
	DenyRules        []string        `json:"denyRules,omitempty"`
}

func buildAgyACPConfig(ctx LaunchContext, s HeadlessSpawn, unsandboxed, confinedReadOnly, hasPolicyRules bool) agyACPConfig {
	cfg := agyACPConfig{
		Mode:             "start",
		Cwd:              cmp.Or(normalizeCodexDirPath(s.Workspace), normalizeCodexDirPath(s.StateDir), normalizeCodexDirPath(ctx.Dir)),
		ACPMode:          "default",
		Sandbox:          s.Sandbox,
		ConfinedReadOnly: confinedReadOnly,
		Workspace:        normalizeCodexDirPath(s.Workspace),
		StateDir:         normalizeCodexDirPath(s.StateDir),
		TmpDir:           normalizeCodexDirPath(s.TmpDir),
		WF:               strings.TrimSpace(s.WF),
		AllowRules:       slices.Clone(s.Tools.AllowedTools),
		DenyRules:        slices.Clone(s.Tools.DisallowedTools),
	}
	if s.Mode == LaunchResume {
		cfg.Mode = "resume"
		cfg.SessionID = s.ParentSession
	}
	if unsandboxed && !hasPolicyRules {
		cfg.ACPMode = "auto"
	}
	if s.Model != "" && s.Model != agyInherit {
		cfg.DisplayModel = s.Model
		base, embedded, hasEmbedded := form.SplitAgyModelEffort(s.Model)
		cfg.Model = base
		if hasEmbedded {
			if embedded != "none" {
				cfg.Effort = embedded
			}
		} else if s.Effort != "" {
			cfg.Effort = agyHeadlessEffectiveEffort(s.Model, s.Effort)
		}
	} else if s.Effort != "" {
		cfg.Effort = s.Effort
	}
	return cfg
}

func buildAgyACPLaunchPlan(ctx LaunchContext, bin string, s HeadlessSpawn, unsup []UnsupportedOption) (LaunchPlan, error) {
	unsandboxed := s.Sandbox == SandboxDefault || s.Sandbox == SandboxOff || s.Sandbox == SandboxDangerFullAccess
	confinedReadOnly := !unsandboxed && (s.Sandbox == SandboxReadOnly || !s.Writable)
	addSandboxFlag := s.Sandbox == SandboxWorkspaceWrite || s.Sandbox == SandboxReadOnly
	hasPolicyRules := confinedReadOnly || len(s.Tools.AllowedTools) > 0 || len(s.Tools.DisallowedTools) > 0

	cfg := buildAgyACPConfig(ctx, s, unsandboxed, confinedReadOnly, hasPolicyRules)
	rawCfg, err := json.Marshal(cfg)
	if err != nil {
		return LaunchPlan{}, err
	}

	// Never pass --agent so ACP launches share standard Antigravity quota.
	argv := []string{bin, "acp", "--stdio"}
	if addSandboxFlag {
		argv = append(argv, "--sandbox")
	}
	if unsandboxed && !hasPolicyRules {
		argv = append(argv, "--dangerously-skip-permissions")
	}
	if s.StateDir != "" {
		argv = append(argv, "--add-dir", s.StateDir)
	}
	if extraTmp := extraTmpDir(s.TmpDir, s.StateDir); extraTmp != "" {
		argv = append(argv, "--add-dir", extraTmp)
	}
	return LaunchPlan{
		Argv: argv,
		Driver: &LaunchDriver{
			Harness:     "agy",
			Kind:        agyDriverKindACP,
			Config:      rawCfg,
			LiveMessage: true,
		},
		Unsupported: unsup,
	}, nil
}

func driveAgyLaunch(ctx context.Context, dio HeadlessDriveIO) error {
	switch dio.Kind {
	case "", agyDriverKindACP:
		return driveAgyACP(ctx, dio)
	default:
		return fmt.Errorf("unknown agy launch driver kind %q", dio.Kind)
	}
}

type agyACPLocation struct {
	Path string `json:"path"`
}

type agyACPToolCall struct {
	ToolCallID string           `json:"toolCallId"`
	Name       string           `json:"name"`
	Title      string           `json:"title"`
	Kind       string           `json:"kind"`
	Status     string           `json:"status"`
	Args       json.RawMessage  `json:"args"`
	RawInput   json.RawMessage  `json:"rawInput"`
	Locations  []agyACPLocation `json:"locations"`
}

type agyACPPermissionOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
}

type agyACPDeniedAction struct {
	Action      string `json:"action"`
	DisplayName string `json:"display_name,omitempty"`
}

func isAgyWriteOrEditTool(name string) bool {
	switch name {
	case "write_file", "edit_file", "write_to_file", "replace_file_content", "multi_replace_file_content":
		return true
	default:
		return false
	}
}

func isAgyReadHelperTool(name string) bool {
	switch name {
	case "list_dir", "find_by_name", "grep_search", "view_file_outline":
		return true
	default:
		return false
	}
}

func firstJSONStringField(fields map[string]json.RawMessage, keys ...string) string {
	for _, k := range keys {
		raw, ok := fields[k]
		if !ok {
			continue
		}
		var s string
		if json.Unmarshal(bytes.TrimSpace(raw), &s) == nil && strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}

func extractAgyACPToolTargets(cfg agyACPConfig, tc agyACPToolCall) (primary form.AgyToolTarget, all []form.AgyToolTarget, paths []string) {
	toolName := strings.TrimSpace(tc.Name)
	var fields map[string]json.RawMessage
	rawArgs := bytes.TrimSpace(tc.Args)
	if len(rawArgs) == 0 || bytes.Equal(rawArgs, []byte("null")) {
		rawArgs = bytes.TrimSpace(tc.RawInput)
	}
	if len(rawArgs) > 0 && rawArgs[0] == '{' {
		_ = json.Unmarshal(rawArgs, &fields)
	}

	cmd := firstJSONStringField(fields, "CommandLine", "commandLine", "command_line", "command", "cmd")
	rawPath := firstJSONStringField(
		fields,
		"Path", "path",
		"AbsolutePath", "absolutePath", "absolute_path",
		"TargetFile", "targetFile", "target_file",
		"DirectoryPath", "directoryPath", "directory_path",
		"SearchDirectory", "searchDirectory", "search_directory",
		"SearchPath", "searchPath", "search_path",
		"file_path", "filePath",
	)

	baseDir := cmp.Or(cfg.Cwd, cfg.Workspace, cfg.StateDir)
	addPath := func(raw string) {
		if resolved := form.ResolveAgyToolPath(raw, baseDir); resolved != "" && !slices.Contains(paths, resolved) {
			paths = append(paths, resolved)
		}
	}
	if rawPath != "" {
		addPath(rawPath)
	}
	for _, loc := range tc.Locations {
		if loc.Path != "" {
			addPath(loc.Path)
		}
	}

	var firstPath string
	if len(paths) > 0 {
		firstPath = paths[0]
	}
	primary = form.AgyToolTarget{
		ToolName: toolName,
		Command:  cmd,
		Path:     firstPath,
	}
	if len(paths) <= 1 {
		return primary, []form.AgyToolTarget{primary}, paths
	}
	all = make([]form.AgyToolTarget, len(paths))
	for i, p := range paths {
		all[i] = form.AgyToolTarget{
			ToolName: toolName,
			Command:  cmd,
			Path:     p,
		}
	}
	return primary, all, paths
}

// evalAgyACPPermission evaluates an incoming ACP session/request_permission
// tool call against cfg with Deny > Allow > Default precedence.
func evalAgyACPPermission(cfg agyACPConfig, tc agyACPToolCall) (bool, form.AgyToolTarget) {
	primary, targets, paths := extractAgyACPToolTargets(cfg, tc)
	if primary.ToolName == "" {
		return false, primary
	}

	// 1. Build and evaluate effective denies first (Deny > Allow > Default).
	var denyRules []form.AgyPermissionRule
	addParsedDeny := func(raw string) bool {
		r, err := form.ParseAgyPermissionRule(raw)
		if err != nil {
			return false
		}
		denyRules = append(denyRules, r)
		return true
	}
	if cfg.ConfinedReadOnly && cfg.Workspace != "" && !agyPathWithin(cfg.StateDir, cfg.Workspace) {
		_ = addParsedDeny(form.FormatAgyFileRule("write_file", cfg.Workspace+"/**"))
		_ = addParsedDeny(form.FormatAgyFileRule("write_file", cfg.Workspace))
		_ = addParsedDeny(form.FormatAgyFileRule("edit_file", cfg.Workspace+"/**"))
		_ = addParsedDeny(form.FormatAgyFileRule("edit_file", cfg.Workspace))
	}
	for _, raw := range cfg.DenyRules {
		if !addParsedDeny(raw) {
			// Fail closed on an unparseable explicit deny rule.
			return false, primary
		}
	}
	for _, dr := range denyRules {
		for _, tgt := range targets {
			if form.MatchAgyPermissionRule(dr, tgt) {
				return false, tgt
			}
			if dr.Kind == form.AgyRuleReadFile && isAgyReadHelperTool(tgt.ToolName) {
				if form.MatchAgyPermissionRule(dr, form.AgyToolTarget{ToolName: "read_file", Path: tgt.Path}) {
					return false, tgt
				}
			}
		}
		if primary.ToolName == "run_command" && dr.Kind == form.AgyRuleCommand {
			if form.MatchAgyCommandDenyRule(dr, primary.Command) {
				return false, primary
			}
		}
	}

	matchesAllTargets := func(rules []form.AgyPermissionRule) bool {
		if len(rules) == 0 {
			return false
		}
		for _, tgt := range targets {
			matched := false
			for _, ar := range rules {
				if form.MatchAgyPermissionRule(ar, tgt) {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
		}
		return true
	}

	// 2. ConfinedReadOnly mode: match effective allows or scoped read-only
	// built-ins; fail closed otherwise.
	if cfg.ConfinedReadOnly {
		var allowRules []form.AgyPermissionRule
		addAllow := func(raw string) {
			if r, err := form.ParseAgyPermissionRule(raw); err == nil {
				allowRules = append(allowRules, r)
			}
		}
		if cfg.WF != "" {
			addAllow(form.FormatAgyCommandRule(cfg.WF))
		}
		if cfg.Workspace != "" {
			addAllow(form.FormatAgyFileRule("read_file", cfg.Workspace+"/**"))
			addAllow(form.FormatAgyFileRule("read_file", cfg.Workspace))
		}
		if cfg.StateDir != "" {
			addAllow(form.FormatAgyFileRule("read_file", cfg.StateDir+"/**"))
			addAllow(form.FormatAgyFileRule("read_file", cfg.StateDir))
			addAllow(form.FormatAgyFileRule("write_file", cfg.StateDir+"/**"))
			addAllow(form.FormatAgyFileRule("edit_file", cfg.StateDir+"/**"))
		}
		extraTmp := extraTmpDir(cfg.TmpDir, cfg.StateDir)
		if extraTmp != "" && !agyPathWithin(extraTmp, cfg.Workspace) {
			addAllow(form.FormatAgyFileRule("read_file", extraTmp+"/**"))
			addAllow(form.FormatAgyFileRule("read_file", extraTmp))
			addAllow(form.FormatAgyFileRule("write_file", extraTmp+"/**"))
			addAllow(form.FormatAgyFileRule("edit_file", extraTmp+"/**"))
		}
		for _, raw := range cfg.AllowRules {
			addAllow(raw)
		}
		if matchesAllTargets(allowRules) {
			return true, primary
		}
		switch {
		case primary.ToolName == "manage_task" || primary.ToolName == "schedule":
			return true, primary
		case isAgyReadHelperTool(primary.ToolName):
			if len(paths) == 0 {
				return false, primary
			}
			for _, p := range paths {
				inAllowedRoot := agyPathWithin(p, cfg.Workspace) ||
					agyPathWithin(p, cfg.StateDir) ||
					(extraTmp != "" && !agyPathWithin(extraTmp, cfg.Workspace) && agyPathWithin(p, extraTmp))
				if !inAllowedRoot {
					return false, form.AgyToolTarget{ToolName: primary.ToolName, Path: p}
				}
			}
			return true, primary
		default:
			return false, primary
		}
	}

	// 3. Writable mode with policy enforcement: under SandboxWorkspaceWrite,
	// reject file writes/edits outside Workspace/StateDir/TmpDir unless
	// explicitly permitted by AllowRules; otherwise allow.
	if cfg.Sandbox == SandboxWorkspaceWrite && isAgyWriteOrEditTool(primary.ToolName) {
		var explicitAllows []form.AgyPermissionRule
		for _, raw := range cfg.AllowRules {
			if r, err := form.ParseAgyPermissionRule(raw); err == nil {
				explicitAllows = append(explicitAllows, r)
			}
		}
		if matchesAllTargets(explicitAllows) {
			return true, primary
		}
		if len(paths) == 0 {
			return false, primary
		}
		for _, p := range paths {
			if !agyPathWithin(p, cfg.Workspace) && !agyPathWithin(p, cfg.StateDir) && !agyPathWithin(p, cfg.TmpDir) {
				return false, form.AgyToolTarget{ToolName: primary.ToolName, Path: p}
			}
		}
	}
	return true, primary
}

func pickACPPermissionOptionID(options []agyACPPermissionOption, allow bool) string {
	if allow {
		for _, wantKind := range []string{"allow_once", "allow", "allow_always"} {
			for _, opt := range options {
				if opt.Kind == wantKind && strings.TrimSpace(opt.OptionID) != "" {
					return opt.OptionID
				}
			}
		}
		for _, opt := range options {
			if opt.OptionID == "allow" {
				return opt.OptionID
			}
		}
		return "allow"
	}
	for _, wantKind := range []string{"reject_once", "deny", "reject", "reject_always"} {
		for _, opt := range options {
			if opt.Kind == wantKind && strings.TrimSpace(opt.OptionID) != "" {
				return opt.OptionID
			}
		}
	}
	for _, opt := range options {
		if opt.OptionID == "deny" || opt.OptionID == "reject" {
			return opt.OptionID
		}
	}
	return "deny"
}

type agyACPTurnUsage struct {
	InputTokens      int64 `json:"inputTokens"`
	OutputTokens     int64 `json:"outputTokens"`
	CachedReadTokens int64 `json:"cachedReadTokens"`
	ThoughtTokens    int64 `json:"thoughtTokens"`
	TotalTokens      int64 `json:"totalTokens"`
}

func (u agyACPTurnUsage) toStreamUsage() agyStreamUsage {
	total := u.InputTokens + u.OutputTokens
	if total == 0 && u.TotalTokens > 0 {
		total = u.TotalTokens
	}
	return agyStreamUsage{
		InputTokens:     u.InputTokens,
		OutputTokens:    u.OutputTokens,
		ThinkingTokens:  u.ThoughtTokens,
		CacheReadTokens: u.CachedReadTokens,
		TotalTokens:     total,
	}
}

func addAgyStreamUsage(dst *agyStreamUsage, delta agyStreamUsage) {
	dst.InputTokens += delta.InputTokens
	dst.OutputTokens += delta.OutputTokens
	dst.ThinkingTokens += delta.ThinkingTokens
	dst.CacheReadTokens += delta.CacheReadTokens
	dst.TotalTokens = dst.InputTokens + dst.OutputTokens
}

func remainderAgyStreamUsage(total, recorded agyStreamUsage) agyStreamUsage {
	rem := agyStreamUsage{
		InputTokens:     max(0, total.InputTokens-recorded.InputTokens),
		OutputTokens:    max(0, total.OutputTokens-recorded.OutputTokens),
		ThinkingTokens:  max(0, total.ThinkingTokens-recorded.ThinkingTokens),
		CacheReadTokens: max(0, total.CacheReadTokens-recorded.CacheReadTokens),
	}
	rem.TotalTokens = rem.InputTokens + rem.OutputTokens
	if rem.TotalTokens == 0 && total.TotalTokens > recorded.TotalTokens {
		rem.TotalTokens = total.TotalTokens - recorded.TotalTokens
	}
	return rem
}

func decodeACPTextContent(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var obj struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(trimmed, &obj) == nil && obj.Text != "" {
		return obj.Text
	}
	var arr []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(trimmed, &arr) == nil && len(arr) > 0 {
		var b strings.Builder
		for _, item := range arr {
			b.WriteString(item.Text)
		}
		return b.String()
	}
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		return s
	}
	return ""
}

func mapACPToolStatus(status string) (state string, terminal bool) {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "pending":
		return "PENDING", false
	case "completed", "done", "succeeded":
		return "DONE", true
	case "failed", "error":
		return "FAILED", true
	case "cancelled", "canceled":
		return "CANCELLED", true
	default:
		return "ACTIVE", false
	}
}

type agyOpenTool struct {
	stepIndex int
	name      string
}

func driveAgyACP(ctx context.Context, dio HeadlessDriveIO) error {
	if dio.ChildStdin == nil || dio.ChildStdout == nil || dio.StreamOut == nil {
		return errors.New("agy acp driver requires non-nil ChildStdin, ChildStdout, and StreamOut")
	}
	defer drainUnreadLiveMessages(dio.Messages)
	var closeOnce sync.Once
	closeStdin := func() {
		closeOnce.Do(func() { _ = dio.ChildStdin.Close() })
	}
	defer closeStdin()

	var cfg agyACPConfig
	if len(bytes.TrimSpace(dio.Config)) > 0 {
		if err := json.Unmarshal(dio.Config, &cfg); err != nil {
			return fmt.Errorf("decode agy acp config: %w", err)
		}
	}
	if cfg.Mode == "" {
		cfg.Mode = "start"
	}
	if cfg.Cwd == "" {
		if wd, err := os.Getwd(); err == nil && wd != "" {
			cfg.Cwd = wd
		} else {
			cfg.Cwd = "."
		}
	}

	var briefBytes []byte
	if dio.Brief != nil {
		var err error
		briefBytes, err = io.ReadAll(dio.Brief)
		if err != nil {
			return fmt.Errorf("read agy brief: %w", err)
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

	var nextRPCID int64
	allocRPCID := func() int64 {
		nextRPCID++
		return nextRPCID
	}

	sendRPCRequest := func(id int64, method string, params any) error {
		frame := struct {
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
		return writeJSONLine(dio.ChildStdin, frame)
	}

	sendRPCNotification := func(method string, params any) error {
		frame := struct {
			JSONRPC string `json:"jsonrpc"`
			Method  string `json:"method"`
			Params  any    `json:"params,omitempty"`
		}{
			JSONRPC: "2.0",
			Method:  method,
			Params:  params,
		}
		return writeJSONLine(dio.ChildStdin, frame)
	}

	sendRPCResult := func(rawID json.RawMessage, result any) error {
		frame := struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Result  any             `json:"result"`
		}{
			JSONRPC: "2.0",
			ID:      json.RawMessage(bytes.TrimSpace(rawID)),
			Result:  result,
		}
		return writeJSONLine(dio.ChildStdin, frame)
	}

	sendRPCError := func(rawID json.RawMessage, code int, message string) error {
		frame := struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Error   codexRPCErrBody `json:"error"`
		}{
			JSONRPC: "2.0",
			ID:      json.RawMessage(bytes.TrimSpace(rawID)),
			Error:   codexRPCErrBody{Code: code, Message: message},
		}
		return writeJSONLine(dio.ChildStdin, frame)
	}

	readCh := make(chan codexReadItem, 32)
	go func() {
		defer close(readCh)
		br := bufio.NewReaderSize(dio.ChildStdout, 64<<10)
		for {
			line, err := readBoundedJSONRPCLine(br, agyACPMaxLineBytes)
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

	var deniedActions []agyACPDeniedAction
	handleServerRequest := func(msg codexRPCIncoming, suppressDeniedRecord bool) error {
		switch msg.Method {
		case "session/request_permission":
			var req struct {
				SessionID string                   `json:"sessionId"`
				ToolCall  agyACPToolCall           `json:"toolCall"`
				Options   []agyACPPermissionOption `json:"options"`
			}
			if err := json.Unmarshal(msg.Params, &req); err != nil {
				return sendRPCError(msg.ID, -32602, "invalid permission request params")
			}
			allow := false
			var deniedTarget form.AgyToolTarget
			if !suppressDeniedRecord {
				allow, deniedTarget = evalAgyACPPermission(cfg, req.ToolCall)
				if !allow {
					deniedActions = append(deniedActions, agyACPDeniedAction{
						Action:      cmp.Or(strings.TrimSpace(deniedTarget.ToolName), "tool"),
						DisplayName: form.FormatAgyDeniedDisplay(deniedTarget),
					})
				}
			}
			optID := pickACPPermissionOptionID(req.Options, allow)
			resp := struct {
				Outcome struct {
					Outcome  string `json:"outcome"`
					OptionID string `json:"optionId"`
				} `json:"outcome"`
			}{}
			resp.Outcome.Outcome = "selected"
			resp.Outcome.OptionID = optID
			return sendRPCResult(msg.ID, resp)
		default:
			return sendRPCError(msg.ID, -32601, "unsupported client method: "+msg.Method)
		}
	}

	// callHandshakeRPC executes one synchronous setup JSON-RPC request before
	// the prompt loop starts. Any replayed session/update notifications emitted
	// during session/load or session/resume are intentionally ignored here so
	// historical turns do not leak into this invocation's stream or usage.
	callHandshakeRPC := func(method string, params any, timeout time.Duration) (json.RawMessage, *codexRPCErrBody, error) {
		reqID := allocRPCID()
		if err := sendRPCRequest(reqID, method, params); err != nil {
			return nil, nil, fmt.Errorf("send %s: %w", method, err)
		}
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-timer.C:
				return nil, nil, fmt.Errorf("agy acp %s timed out after %s", method, timeout)
			case item, ok := <-readCh:
				if !ok {
					return nil, nil, fmt.Errorf("agy acp exited during %s: %w", method, errAgyACPChildEnded)
				}
				if item.err != nil {
					return nil, nil, item.err
				}
				trimmed := bytes.TrimSpace(item.line)
				if len(trimmed) == 0 || trimmed[0] != '{' {
					continue
				}
				var msg codexRPCIncoming
				if err := json.Unmarshal(trimmed, &msg); err != nil {
					logf("agy acp ignored malformed JSON during %s: %v\n", method, err)
					continue
				}
				if msg.Method != "" {
					if hasRPCID(msg.ID) {
						if err := handleServerRequest(msg, false); err != nil {
							return nil, nil, err
						}
					}
					continue
				}
				if respID, ok := parseRPCIntID(msg.ID); ok && respID == reqID {
					return msg.Result, msg.Error, nil
				}
			}
		}
	}

	// 1. initialize
	initRaw, initRPCErr, err := callHandshakeRPC("initialize", map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{},
		"clientInfo": map[string]string{
			"name":    "super-workflow",
			"version": "1.0.0",
		},
	}, agyACPInitTimeout)
	if err != nil {
		return err
	}
	if initRPCErr != nil {
		return fmt.Errorf("agy acp initialize error (%d): %s", initRPCErr.Code, initRPCErr.Message)
	}
	var initRes struct {
		AgentCapabilities struct {
			LoadSession         bool                       `json:"loadSession"`
			SessionCapabilities map[string]json.RawMessage `json:"sessionCapabilities"`
		} `json:"agentCapabilities"`
	}
	_ = json.Unmarshal(initRaw, &initRes)
	_, hasResume := initRes.AgentCapabilities.SessionCapabilities["resume"]
	_, hasCapLoad := initRes.AgentCapabilities.SessionCapabilities["load"]
	hasLoad := hasCapLoad || initRes.AgentCapabilities.LoadSession

	// 2. session/new or session/resume (fallback session/load)
	var sessRaw json.RawMessage
	var sessRPCErr *codexRPCErrBody
	switch cfg.Mode {
	case "resume":
		if !hasResume && hasLoad {
			sessRaw, sessRPCErr, err = callHandshakeRPC("session/load", map[string]any{
				"sessionId":  cfg.SessionID,
				"cwd":        cfg.Cwd,
				"mcpServers": []any{},
			}, agyACPSessionTimeout)
		} else {
			sessRaw, sessRPCErr, err = callHandshakeRPC("session/resume", map[string]any{
				"sessionId": cfg.SessionID,
				"cwd":       cfg.Cwd,
			}, agyACPSessionTimeout)
			if err == nil && sessRPCErr != nil && sessRPCErr.Code == -32601 && hasLoad {
				sessRaw, sessRPCErr, err = callHandshakeRPC("session/load", map[string]any{
					"sessionId":  cfg.SessionID,
					"cwd":        cfg.Cwd,
					"mcpServers": []any{},
				}, agyACPSessionTimeout)
			}
		}
		if err != nil {
			return err
		}
		if sessRPCErr != nil {
			return fmt.Errorf("agy acp session resume error (%d): %s", sessRPCErr.Code, sessRPCErr.Message)
		}
	default:
		sessRaw, sessRPCErr, err = callHandshakeRPC("session/new", map[string]any{
			"cwd":        cfg.Cwd,
			"mcpServers": []any{},
		}, agyACPSessionTimeout)
		if err != nil {
			return err
		}
		if sessRPCErr != nil {
			return fmt.Errorf("agy acp session/new error (%d): %s", sessRPCErr.Code, sessRPCErr.Message)
		}
	}

	var sessRes struct {
		SessionID string `json:"sessionId"`
		Models    struct {
			CurrentModelID string `json:"currentModelId"`
		} `json:"models"`
	}
	if len(bytes.TrimSpace(sessRaw)) > 0 {
		_ = json.Unmarshal(sessRaw, &sessRes)
	}
	sessionID := cmp.Or(strings.TrimSpace(sessRes.SessionID), strings.TrimSpace(cfg.SessionID))
	if sessionID == "" {
		return errors.New("agy acp session handshake returned empty sessionId")
	}

	// 3. session/set_mode & session/set_config_option (model + thought_level)
	acpMode := cmp.Or(cfg.ACPMode, "auto")
	if _, modeErr, callErr := callHandshakeRPC("session/set_mode", map[string]any{
		"sessionId": sessionID,
		"modeId":    acpMode,
	}, agyACPInitTimeout); callErr != nil {
		return callErr
	} else if modeErr != nil {
		return fmt.Errorf("agy acp session/set_mode(%q) error (%d): %s", acpMode, modeErr.Code, modeErr.Message)
	}

	if cfg.Model != "" {
		if _, modErr, callErr := callHandshakeRPC("session/set_config_option", map[string]any{
			"sessionId": sessionID,
			"configId":  "model",
			"value":     cfg.Model,
		}, agyACPInitTimeout); callErr != nil {
			return callErr
		} else if modErr != nil {
			return fmt.Errorf("agy acp set_config_option(model=%q) error (%d): %s", cfg.Model, modErr.Code, modErr.Message)
		}
	}
	if cfg.Effort != "" {
		if _, effErr, callErr := callHandshakeRPC("session/set_config_option", map[string]any{
			"sessionId": sessionID,
			"configId":  "thought_level",
			"value":     cfg.Effort,
		}, agyACPInitTimeout); callErr != nil {
			return callErr
		} else if effErr != nil {
			return fmt.Errorf("agy acp set_config_option(thought_level=%q) error (%d): %s", cfg.Effort, effErr.Code, effErr.Message)
		}
	}

	// 4. Emit normalized byte-0 init event to StreamOut and run OnInit hook.
	permMode := "request-review"
	if acpMode == "auto" {
		permMode = "auto"
	}
	streamModel := cmp.Or(cfg.DisplayModel, cfg.Model, strings.TrimSpace(sessRes.Models.CurrentModelID))
	initPayload := struct {
		ConversationID string `json:"conversation_id"`
		Model          string `json:"model,omitempty"`
		PermissionMode string `json:"permission_mode"`
	}{
		ConversationID: sessionID,
		Model:          streamModel,
		PermissionMode: permMode,
	}
	initEvent := struct {
		Event          string `json:"event"`
		ConversationID string `json:"conversation_id"`
		Init           any    `json:"init"`
	}{
		Event:          "init",
		ConversationID: sessionID,
		Init:           initPayload,
	}
	if err := writeJSONLine(dio.StreamOut, initEvent); err != nil {
		return fmt.Errorf("write agy init event: %w", err)
	}
	if dio.OnInit != nil {
		if initErr := dio.OnInit(HeadlessInit{}); initErr != nil {
			closeStdin()
			return initErr
		}
	}

	// Normalized step_update / result writers.
	type outToolInfo struct {
		Name       string          `json:"name"`
		Parameters json.RawMessage `json:"parameters,omitempty"`
	}
	type outStepUpdate struct {
		ConversationID string          `json:"conversation_id,omitempty"`
		StepIndex      *int            `json:"step_index,omitempty"`
		State          string          `json:"state,omitempty"`
		StepType       string          `json:"step_type,omitempty"`
		TextDelta      string          `json:"text_delta,omitempty"`
		ToolName       string          `json:"tool_name,omitempty"`
		ToolInfo       *outToolInfo    `json:"tool_info,omitempty"`
		Usage          *agyStreamUsage `json:"usage,omitempty"`
	}
	emitStepUpdate := func(su outStepUpdate) error {
		su.ConversationID = sessionID
		frame := struct {
			Event          string        `json:"event"`
			ConversationID string        `json:"conversation_id"`
			StepUpdate     outStepUpdate `json:"step_update"`
		}{
			Event:          "step_update",
			ConversationID: sessionID,
			StepUpdate:     su,
		}
		return writeJSONLine(dio.StreamOut, frame)
	}

	type outResult struct {
		ConversationID string               `json:"conversation_id,omitempty"`
		Status         string               `json:"status"`
		Response       string               `json:"response,omitempty"`
		Error          string               `json:"error,omitempty"`
		NumTurns       int                  `json:"num_turns,omitempty"`
		Usage          *agyStreamUsage      `json:"usage,omitempty"`
		DeniedActions  []agyACPDeniedAction `json:"denied_actions,omitempty"`
		FinishedReason string               `json:"finished_reason,omitempty"`
	}
	emitResult := func(res outResult) error {
		res.ConversationID = sessionID
		frame := struct {
			Event          string    `json:"event"`
			ConversationID string    `json:"conversation_id"`
			Result         outResult `json:"result"`
		}{
			Event:          "result",
			ConversationID: sessionID,
			Result:         res,
		}
		return writeJSONLine(dio.StreamOut, frame)
	}

	nextStepIdx := 0
	allocStep := func() *int {
		idx := nextStepIdx
		nextStepIdx++
		return &idx
	}

	isSettled := func() bool {
		return dio.SettledPath != "" && statExists(dio.SettledPath)
	}

	var (
		activePromptID       int64
		interruptingPromptID int64
		promptCount          int
		finished             bool

		curMsgStep       int
		hasCurMsgStep    bool
		curMsgID         string
		supersededMsgIDs = map[string]bool{}
		curThoughtStep   int
		hasCurThought    bool
		curResponseBuf   strings.Builder

		toolStepByID = map[string]int{}
		openTools    = map[string]agyOpenTool{}

		usageByPromptID = map[int64]*agyStreamUsage{}
		promptResponses = map[int64]codexRPCIncoming{}
		totalUsage      agyStreamUsage
	)

	sendPrompt := func(text string) (int64, error) {
		if curMsgID != "" {
			supersededMsgIDs[curMsgID] = true
		}
		hasCurMsgStep = false
		curMsgID = ""
		hasCurThought = false
		curResponseBuf.Reset()

		pid := allocRPCID()
		activePromptID = pid
		promptCount++
		usageByPromptID[pid] = &agyStreamUsage{}

		if err := emitStepUpdate(outStepUpdate{
			StepIndex: allocStep(),
			State:     "DONE",
			StepType:  "user_input",
		}); err != nil {
			return 0, err
		}
		err := sendRPCRequest(pid, "session/prompt", map[string]any{
			"sessionId": sessionID,
			"prompt": []map[string]string{
				{"type": "text", "text": text},
			},
		})
		return pid, err
	}

	sendCancel := func() error {
		return sendRPCNotification("session/cancel", map[string]any{
			"sessionId": sessionID,
		})
	}

	cancelAndClose := func() {
		if !finished {
			_ = sendCancel()
		}
		closeStdin()
	}

	emitCancelledOpenTools := func() error {
		if len(openTools) == 0 {
			return nil
		}
		keys := slices.Sorted(maps.Keys(openTools))
		slices.SortFunc(keys, func(a, b string) int {
			return cmp.Compare(openTools[a].stepIndex, openTools[b].stepIndex)
		})
		for _, k := range keys {
			ot := openTools[k]
			idx := ot.stepIndex
			if err := emitStepUpdate(outStepUpdate{
				StepIndex: &idx,
				State:     "CANCELLED",
				StepType:  "tool",
				ToolName:  ot.name,
			}); err != nil {
				return err
			}
		}
		clear(openTools)
		return nil
	}

	accountPromptResponseUsage := func(respID int64, rawResult json.RawMessage) error {
		if len(bytes.TrimSpace(rawResult)) == 0 {
			return nil
		}
		var res struct {
			Usage *agyACPTurnUsage `json:"usage"`
		}
		if json.Unmarshal(rawResult, &res) != nil || res.Usage == nil {
			return nil
		}
		respUsage := res.Usage.toStreamUsage()
		if !respUsage.hasTokens() {
			return nil
		}
		var recorded agyStreamUsage
		if rec := usageByPromptID[respID]; rec != nil {
			recorded = *rec
		}
		rem := remainderAgyStreamUsage(respUsage, recorded)
		if !rem.hasTokens() {
			return nil
		}
		if rec := usageByPromptID[respID]; rec != nil {
			addAgyStreamUsage(rec, rem)
		}
		addAgyStreamUsage(&totalUsage, rem)
		return emitStepUpdate(outStepUpdate{
			StepIndex: allocStep(),
			State:     "DONE",
			StepType:  "usage",
			Usage:     &rem,
		})
	}

	processSessionUpdate := func(rawParams json.RawMessage) error {
		var env struct {
			SessionID string `json:"sessionId"`
			Update    struct {
				SessionUpdate string           `json:"sessionUpdate"`
				MessageID     string           `json:"messageId"`
				Content       json.RawMessage  `json:"content"`
				ToolCallID    string           `json:"toolCallId"`
				Name          string           `json:"name"`
				Title         string           `json:"title"`
				Status        string           `json:"status"`
				Args          json.RawMessage  `json:"args"`
				RawInput      json.RawMessage  `json:"rawInput"`
				Usage         *agyACPTurnUsage `json:"usage"`
				Meta          struct {
					Antigravity struct {
						TurnUsage *agyACPTurnUsage `json:"turnUsage"`
					} `json:"antigravity"`
				} `json:"_meta"`
			} `json:"update"`
		}
		if err := json.Unmarshal(rawParams, &env); err != nil {
			return nil
		}
		u := env.Update
		switch u.SessionUpdate {
		case "agent_message_chunk":
			hasCurThought = false
			text := decodeACPTextContent(u.Content)
			if text == "" {
				return nil
			}
			msgID := strings.TrimSpace(u.MessageID)
			if msgID != "" && supersededMsgIDs[msgID] {
				return nil
			}
			if !hasCurMsgStep || (msgID != "" && curMsgID != "" && msgID != curMsgID) {
				idx := allocStep()
				curMsgStep = *idx
				hasCurMsgStep = true
				curMsgID = msgID
			} else if msgID != "" && curMsgID == "" {
				curMsgID = msgID
			}
			curResponseBuf.WriteString(text)
			stepIdx := curMsgStep
			return emitStepUpdate(outStepUpdate{
				StepIndex: &stepIdx,
				State:     "ACTIVE",
				StepType:  "agent_response",
				TextDelta: text,
			})

		case "agent_thought_chunk":
			text := decodeACPTextContent(u.Content)
			if text == "" {
				return nil
			}
			if !hasCurThought {
				idx := allocStep()
				curThoughtStep = *idx
				hasCurThought = true
			}
			stepIdx := curThoughtStep
			return emitStepUpdate(outStepUpdate{
				StepIndex: &stepIdx,
				State:     "ACTIVE",
				StepType:  "thinking",
				TextDelta: text,
			})

		case "tool_call", "tool_call_update":
			hasCurMsgStep = false
			hasCurThought = false
			tcID := strings.TrimSpace(u.ToolCallID)
			var stepIdx int
			if tcID != "" {
				if existing, ok := toolStepByID[tcID]; ok {
					stepIdx = existing
				} else {
					idx := allocStep()
					stepIdx = *idx
					toolStepByID[tcID] = stepIdx
				}
			} else {
				idx := allocStep()
				stepIdx = *idx
			}
			prev := openTools[tcID]
			toolName := cmp.Or(strings.TrimSpace(u.Name), prev.name, strings.TrimSpace(u.Title), "tool")
			state, terminal := mapACPToolStatus(u.Status)
			if tcID != "" {
				if terminal {
					delete(openTools, tcID)
				} else {
					openTools[tcID] = agyOpenTool{stepIndex: stepIdx, name: toolName}
				}
			}
			rawArgs := bytes.TrimSpace(u.Args)
			if len(rawArgs) == 0 || bytes.Equal(rawArgs, []byte("null")) {
				rawArgs = bytes.TrimSpace(u.RawInput)
			}
			var info *outToolInfo
			if len(rawArgs) > 0 && !bytes.Equal(rawArgs, []byte("null")) {
				info = &outToolInfo{
					Name:       toolName,
					Parameters: slices.Clone(rawArgs),
				}
			} else if u.SessionUpdate == "tool_call" {
				info = &outToolInfo{Name: toolName}
			}
			return emitStepUpdate(outStepUpdate{
				StepIndex: &stepIdx,
				State:     state,
				StepType:  "tool",
				ToolName:  toolName,
				ToolInfo:  info,
			})

		case "usage_update":
			tu := u.Meta.Antigravity.TurnUsage
			if tu == nil {
				tu = u.Usage
			}
			if tu == nil {
				return nil
			}
			su := tu.toStreamUsage()
			if !su.hasTokens() {
				return nil
			}
			if rec := usageByPromptID[activePromptID]; rec != nil {
				addAgyStreamUsage(rec, su)
			}
			addAgyStreamUsage(&totalUsage, su)
			return emitStepUpdate(outStepUpdate{
				StepIndex: allocStep(),
				State:     "DONE",
				StepType:  "usage",
				Usage:     &su,
			})
		}
		return nil
	}

	processIncomingLine := func(line []byte) error {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return nil
		}
		var msg codexRPCIncoming
		if err := json.Unmarshal(trimmed, &msg); err != nil {
			logf("agy acp ignored malformed JSON frame: %v\n", err)
			return nil
		}

		// Server -> client request (e.g. session/request_permission).
		if msg.Method != "" && hasRPCID(msg.ID) {
			return handleServerRequest(msg, interruptingPromptID != 0)
		}

		// Server -> client notification.
		if msg.Method != "" {
			if msg.Method == "session/update" {
				return processSessionUpdate(msg.Params)
			}
			return nil
		}

		// Response to a client request.
		respID, ok := parseRPCIntID(msg.ID)
		if !ok {
			return nil
		}
		promptResponses[respID] = msg
		if err := accountPromptResponseUsage(respID, msg.Result); err != nil {
			return err
		}

		// Superseded prompt completion (gentle steer) or prompt currently
		// awaiting --interrupt follow-up: never emit premature final result.
		if respID != activePromptID || respID == interruptingPromptID {
			return nil
		}

		var usagePtr *agyStreamUsage
		if totalUsage.hasTokens() {
			uCopy := totalUsage
			usagePtr = &uCopy
		}
		if msg.Error != nil {
			finished = true
			err := emitResult(outResult{
				Status:        "ERROR",
				Error:         msg.Error.Message,
				NumTurns:      promptCount,
				Usage:         usagePtr,
				DeniedActions: deniedActions,
			})
			closeStdin()
			return err
		}

		var promptRes struct {
			StopReason string `json:"stopReason"`
		}
		if len(bytes.TrimSpace(msg.Result)) > 0 {
			_ = json.Unmarshal(msg.Result, &promptRes)
		}
		finished = true
		err := emitResult(outResult{
			Status:         "SUCCESS",
			Response:       curResponseBuf.String(),
			NumTurns:       promptCount,
			Usage:          usagePtr,
			DeniedActions:  deniedActions,
			FinishedReason: promptRes.StopReason,
		})
		closeStdin()
		return err
	}

	// 5. Start Turn 1 with the brief text.
	if _, err := sendPrompt(string(briefBytes)); err != nil {
		return fmt.Errorf("send initial agy session/prompt: %w", err)
	}

	handleLiveMessage := func(del DriveMessageDelivery) error {
		if finished || isSettled() {
			del.Respond(DriveMessageAck{
				ID:          del.Message.ID,
				OK:          false,
				Code:        "ended",
				Undelivered: true,
				Error:       "unit already settled",
			})
			return nil
		}

		if !del.Message.Interrupt {
			if _, err := sendPrompt(del.Message.Text); err != nil {
				del.Respond(DriveMessageAck{
					ID:    del.Message.ID,
					OK:    false,
					Code:  agyLiveMessageErrCode(err, ctx),
					Error: err.Error(),
				})
				return err
			}
			del.Respond(DriveMessageAck{
				ID:       del.Message.ID,
				OK:       true,
				Delivery: "steered",
			})
			return nil
		}

		// In-process --interrupt: send session/cancel notification, await
		// cancelled completion of oldPromptID, mark any remaining open tools
		// CANCELLED, then send the follow-up session/prompt.
		oldPromptID := activePromptID
		interruptingPromptID = oldPromptID
		if err := sendCancel(); err != nil {
			interruptingPromptID = 0
			del.Respond(DriveMessageAck{
				ID:          del.Message.ID,
				OK:          false,
				Code:        agyLiveMessageErrCode(err, ctx),
				Undelivered: true,
				Error:       err.Error(),
			})
			return err
		}

		timer := time.NewTimer(agyMessageInterruptTimeout)
		defer timer.Stop()
		for {
			if _, done := promptResponses[oldPromptID]; done {
				break
			}
			select {
			case <-ctx.Done():
				interruptingPromptID = 0
				cancelAndClose()
				del.Respond(DriveMessageAck{
					ID:          del.Message.ID,
					OK:          false,
					Code:        "ended",
					Undelivered: true,
					Error:       ctx.Err().Error(),
				})
				return ctx.Err()
			case <-timer.C:
				interruptingPromptID = 0
				del.Respond(DriveMessageAck{
					ID:          del.Message.ID,
					OK:          false,
					Code:        "timeout",
					Undelivered: true,
					Error:       "timed out awaiting session/cancel completion from agy acp",
				})
				return nil
			case item, ok := <-readCh:
				if !ok {
					interruptingPromptID = 0
					if isSettled() {
						finished = true
						del.Respond(DriveMessageAck{
							ID:          del.Message.ID,
							OK:          false,
							Code:        "ended",
							Undelivered: true,
							Error:       "unit already settled",
						})
						return nil
					}
					del.Respond(DriveMessageAck{
						ID:          del.Message.ID,
						OK:          false,
						Code:        "ended",
						Undelivered: true,
						Error:       errAgyACPChildEnded.Error(),
					})
					return errAgyACPChildEnded
				}
				if item.err != nil {
					interruptingPromptID = 0
					del.Respond(DriveMessageAck{
						ID:          del.Message.ID,
						OK:          false,
						Code:        agyLiveMessageErrCode(item.err, ctx),
						Undelivered: true,
						Error:       item.err.Error(),
					})
					return item.err
				}
				if err := processIncomingLine(item.line); err != nil {
					interruptingPromptID = 0
					del.Respond(DriveMessageAck{
						ID:          del.Message.ID,
						OK:          false,
						Code:        agyLiveMessageErrCode(err, ctx),
						Undelivered: true,
						Error:       err.Error(),
					})
					return err
				}
			}
		}

		interruptingPromptID = 0
		if err := emitCancelledOpenTools(); err != nil {
			del.Respond(DriveMessageAck{
				ID:          del.Message.ID,
				OK:          false,
				Code:        agyLiveMessageErrCode(err, ctx),
				Undelivered: true,
				Error:       err.Error(),
			})
			return err
		}
		if isSettled() {
			var usagePtr *agyStreamUsage
			if totalUsage.hasTokens() {
				uCopy := totalUsage
				usagePtr = &uCopy
			}
			finished = true
			_ = emitResult(outResult{
				Status:         "SUCCESS",
				Response:       curResponseBuf.String(),
				NumTurns:       promptCount,
				Usage:          usagePtr,
				DeniedActions:  deniedActions,
				FinishedReason: "cancelled",
			})
			closeStdin()
			del.Respond(DriveMessageAck{
				ID:          del.Message.ID,
				OK:          false,
				Code:        "ended",
				Undelivered: true,
				Error:       "unit already settled",
			})
			return nil
		}
		if _, err := sendPrompt(del.Message.Text); err != nil {
			del.Respond(DriveMessageAck{
				ID:    del.Message.ID,
				OK:    false,
				Code:  agyLiveMessageErrCode(err, ctx),
				Error: err.Error(),
			})
			return err
		}
		del.Respond(DriveMessageAck{
			ID:       del.Message.ID,
			OK:       true,
			Delivery: "interrupted_and_sent",
		})
		return nil
	}

	msgCh := dio.Messages
	for !finished {
		select {
		case <-ctx.Done():
			cancelAndClose()
			return ctx.Err()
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
				if isSettled() {
					return nil
				}
				return errAgyACPChildEnded
			}
			if item.err != nil {
				return item.err
			}
			if err := processIncomingLine(item.line); err != nil {
				return err
			}
		}
	}
	return nil
}
