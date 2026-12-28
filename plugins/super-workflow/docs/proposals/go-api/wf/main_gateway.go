package wf

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

func defineReceiptsGatewayFlag(fs *flag.FlagSet, f *flags) {
	fs.StringVar(&f.mcpGatewayReceiptsDir, "mcp-gateway-receipts-dir", "", "private directory outside --state-dir (--mcp-gateway-receipts-dir) for MCP gateway receipts (<dir>/<run-id>/receipts.jsonl)")
}

func defineOwnerGatewayFlags(fs *flag.FlagSet, f *flags) {
	fs.Func("mcp-gateway", "MCP gateway mode (--mcp-gateway): off, auto (attach when available, otherwise run without gateway), or required (fail closed without healthy gateway; default auto)", func(v string) error {
		mode, err := form.ParseMCPGatewayMode(v)
		if err != nil {
			return err
		}
		f.mcpGateway = string(mode)
		return nil
	})
	fs.StringVar(&f.mcpGatewayBinding, "mcp-gateway-binding", "", "canonical JSON object or @file (--mcp-gateway-binding) bound into the run's MCP gateway digest")
	fs.StringVar(&f.mcpGatewayControl, "mcp-gateway-control", "", "path to 0600 control file (--mcp-gateway-control) of an external '<bin> gateway serve <def>' host")
	defineReceiptsGatewayFlag(fs, f)
	fs.DurationVar(&f.mcpGatewayToolTimeout, "mcp-gateway-tool-timeout", 0, "per-call MCP gateway tool timeout passed to headless clients (--mcp-gateway-tool-timeout, e.g. 2m; Mode A embedded server uses a shorter deadline margin)")
	fs.DurationVar(&f.mcpGatewayStartupTimeout, "mcp-gateway-startup-timeout", 0, "MCP gateway server startup/handshake timeout passed to headless clients (--mcp-gateway-startup-timeout, e.g. 30s)")
}

func defineAttachGatewayFlags(fs *flag.FlagSet, f *flags) {
	fs.StringVar(&f.mcpGatewayControl, "mcp-gateway-control", "", "path to 0600 control file (--mcp-gateway-control) of an external '<bin> gateway serve <def>' host")
}

func workspaceOrDot(ws string) string {
	if ws != "" {
		return ws
	}
	return "."
}

func loadGatewayBindingArg(raw, baseDir, flagName string) (json.RawMessage, error) {
	if flagName == "" {
		flagName = "--mcp-gateway-binding"
	}
	if raw == "" {
		return nil, nil
	}
	data := []byte(raw)
	if raw[0] == '@' {
		path := raw[1:]
		if path == "" {
			return nil, fmt.Errorf("%s @<file>: empty path", flagName)
		}
		resolved := path
		if !filepath.IsAbs(resolved) && baseDir != "" {
			if _, err := os.Stat(resolved); err != nil {
				resolved = filepath.Join(baseDir, path)
			}
		}
		fileBytes, err := os.ReadFile(resolved)
		if err != nil {
			return nil, fmt.Errorf("%s %s: %w", flagName, raw, err)
		}
		data = fileBytes
	}
	canon, err := canonicalGatewayBindingBytes(json.RawMessage(data))
	if err != nil {
		return nil, fmt.Errorf("%s: invalid JSON: %w", flagName, err)
	}
	return canon, nil
}

func (c *cli) resolveGatewayMode(f *flags) (string, error) {
	if f == nil || f.mcpGateway == "" {
		return form.MCPGatewayModeAuto, nil
	}
	return form.ParseMCPGatewayMode(f.mcpGateway)
}

func (c *cli) effectiveGatewayControlPath(f *flags, mode string) string {
	if f != nil && f.mcpGatewayControl != "" {
		return f.mcpGatewayControl
	}
	if mode == form.MCPGatewayModeOff {
		return ""
	}
	if c != nil && c.env != nil {
		return c.env(MCPGatewayControlVar)
	}
	return ""
}

func (c *cli) effectiveGatewayReceiptsDir(verb, stateDir string, f *flags) (string, int) {
	var raw string
	explicit := f != nil && f.set["mcp-gateway-receipts-dir"]
	if explicit {
		raw = f.mcpGatewayReceiptsDir
	} else if c != nil && c.env != nil {
		raw = c.env(MCPGatewayReceiptsDirVar)
	}
	if raw == "" {
		if c != nil {
			c.mcpGatewayReceiptsDir = ""
		}
		return "", exitOK
	}
	absDir, err := filepath.Abs(raw)
	if err != nil {
		return "", c.failf(exitUsage, "%s: --mcp-gateway-receipts-dir: %v", verb, err)
	}
	if err := checkGatewayReceiptsDir(absDir, stateDir); err != nil {
		return "", c.failf(exitUsage, "%s: --mcp-gateway-receipts-dir: %v", verb, err)
	}
	if c != nil {
		c.mcpGatewayReceiptsDir = absDir
	}
	return absDir, exitOK
}

func (c *cli) configureAttachGateway(verb string, f *flags) int {
	controlPath := c.effectiveGatewayControlPath(f, form.MCPGatewayModeAuto)
	if controlPath == "" {
		c.mcpGatewayClient = nil
		return exitOK
	}
	client, err := newHTTPGatewayClientFromFile(controlPath)
	if err != nil {
		return c.failf(exitUsage, "%s: --mcp-gateway-control: %v", verb, err)
	}
	c.mcpGatewayClient = client
	return exitOK
}

func (c *cli) validateGatewayTimeoutFlags(verb, mode string, f *flags) int {
	if f == nil {
		return exitOK
	}
	if f.mcpGatewayToolTimeout < 0 {
		return c.failf(exitUsage, "%s: --mcp-gateway-tool-timeout must be 0 or more", verb)
	}
	if f.mcpGatewayStartupTimeout < 0 {
		return c.failf(exitUsage, "%s: --mcp-gateway-startup-timeout must be 0 or more", verb)
	}
	if mode == form.MCPGatewayModeOff {
		if f.set["mcp-gateway-tool-timeout"] {
			return c.failf(exitUsage, "%s: --mcp-gateway-tool-timeout cannot be combined with --mcp-gateway=off", verb)
		}
		if f.set["mcp-gateway-startup-timeout"] {
			return c.failf(exitUsage, "%s: --mcp-gateway-startup-timeout cannot be combined with --mcp-gateway=off", verb)
		}
	}
	return exitOK
}

func resolveGatewayTimeouts(reg *Registration, f *flags) (toolTimeout, startupTimeout, serverMargin time.Duration) {
	if reg != nil {
		toolTimeout = reg.GatewayToolTimeout
		startupTimeout = reg.GatewayStartupTimeout
		serverMargin = reg.GatewayServerTimeoutMargin
	}
	if f != nil {
		if f.set["mcp-gateway-tool-timeout"] {
			toolTimeout = f.mcpGatewayToolTimeout
		}
		if f.set["mcp-gateway-startup-timeout"] {
			startupTimeout = f.mcpGatewayStartupTimeout
		}
	}
	return toolTimeout, startupTimeout, serverMargin
}

func (c *cli) configureStartGateway(reg *Registration, stateDir, workspace string, attachingLive bool, f *flags) int {
	mode, err := c.resolveGatewayMode(f)
	if err != nil {
		return c.failf(exitUsage, "run: %v", err)
	}
	if code := c.validateGatewayTimeoutFlags("run", mode, f); code != exitOK {
		return code
	}
	receiptsDir, rcode := c.effectiveGatewayReceiptsDir("run", stateDir, f)
	if rcode != exitOK {
		return rcode
	}
	redactBinding := f != nil && f.mcpGatewayRedactBinding
	bindingSet := f != nil && f.set["mcp-gateway-binding"]
	var binding json.RawMessage
	if bindingSet {
		binding, err = loadGatewayBindingArg(f.mcpGatewayBinding, workspace, "--mcp-gateway-binding")
		if err != nil {
			return c.failf(exitUsage, "run: %v", err)
		}
	}
	if mode == form.MCPGatewayModeOff {
		if bindingSet {
			return c.failf(exitUsage, "run: --mcp-gateway-binding cannot be combined with --mcp-gateway=off")
		}
		if redactBinding {
			return c.failf(exitUsage, "run: --mcp-gateway-redact-binding cannot be combined with --mcp-gateway=off")
		}
		if f != nil && f.set["mcp-gateway-receipts-dir"] {
			return c.failf(exitUsage, "run: --mcp-gateway-receipts-dir cannot be combined with --mcp-gateway=off")
		}
		if !attachingLive && reg != nil && reg.RequireGateway {
			return c.failf(exitUsage, "run: definition %s requires MCP gateway interception (--mcp-gateway=off refused)", reg.Def.name)
		}
		c.mcpGatewayClient = nil
		if attachingLive {
			c.mcpGatewayCfg = &MCPGatewayRunConfig{ExplicitDisable: true}
		} else {
			c.mcpGatewayCfg = nil
		}
		return exitOK
	}

	controlPath := c.effectiveGatewayControlPath(f, mode)
	var httpClient *httpGatewayClient
	if controlPath != "" {
		httpClient, err = newHTTPGatewayClientFromFile(controlPath)
		if err != nil {
			return c.failf(exitUsage, "run: --mcp-gateway-control: %v", err)
		}
	}

	req := mode == form.MCPGatewayModeRequired || (reg != nil && reg.RequireGateway)
	hasEmbedded := reg != nil && reg.ResolverFactory != nil
	if req && httpClient == nil && !hasEmbedded {
		return c.failf(exitUsage, "run: --mcp-gateway=required requires a definition with ResolverFactory or --mcp-gateway-control")
	}

	c.mcpGatewayClient = nil
	if httpClient != nil {
		c.mcpGatewayClient = httpClient
	}
	toolTimeout, startupTimeout, serverMargin := resolveGatewayTimeouts(reg, f)
	timeoutFlagsSet := f != nil && (f.set["mcp-gateway-tool-timeout"] || f.set["mcp-gateway-startup-timeout"])

	if attachingLive {
		c.mcpGatewayCfg = &MCPGatewayRunConfig{
			Required:               req,
			Binding:                binding,
			OmitBindingFromJournal: redactBinding,
			ToolTimeout:            toolTimeout,
			StartupTimeout:         startupTimeout,
			ServerTimeoutMargin:    serverMargin,
			ReceiptsDir:            receiptsDir,
			inheritJournalPolicy:   true,
			explicitRequiredSet:    (f != nil && f.set["mcp-gateway"] && mode == form.MCPGatewayModeRequired) || (reg != nil && reg.RequireGateway),
			explicitBindingSet:     bindingSet,
		}
		return exitOK
	}

	if httpClient != nil || hasEmbedded || req || bindingSet || redactBinding || timeoutFlagsSet {
		c.mcpGatewayCfg = &MCPGatewayRunConfig{
			Required:               req,
			Binding:                binding,
			OmitBindingFromJournal: redactBinding,
			ToolTimeout:            toolTimeout,
			StartupTimeout:         startupTimeout,
			ServerTimeoutMargin:    serverMargin,
			ReceiptsDir:            receiptsDir,
		}
	} else {
		c.mcpGatewayCfg = nil
	}
	return exitOK
}

func (c *cli) configureResumeGateway(verb, stateDir, baseDir string, f *flags) int {
	mode, err := c.resolveGatewayMode(f)
	if err != nil {
		return c.failf(exitUsage, "%s: %v", verb, err)
	}
	if code := c.validateGatewayTimeoutFlags(verb, mode, f); code != exitOK {
		return code
	}
	receiptsDir, rcode := c.effectiveGatewayReceiptsDir(verb, stateDir, f)
	if rcode != exitOK {
		return rcode
	}
	bindingSet := f != nil && f.set["mcp-gateway-binding"]
	var binding json.RawMessage
	if bindingSet {
		binding, err = loadGatewayBindingArg(f.mcpGatewayBinding, baseDir, "--mcp-gateway-binding")
		if err != nil {
			return c.failf(exitUsage, "%s: %v", verb, err)
		}
	}
	if mode == form.MCPGatewayModeOff {
		if bindingSet {
			return c.failf(exitUsage, "%s: --mcp-gateway-binding cannot be combined with --mcp-gateway=off", verb)
		}
		if f != nil && f.set["mcp-gateway-receipts-dir"] {
			return c.failf(exitUsage, "%s: --mcp-gateway-receipts-dir cannot be combined with --mcp-gateway=off", verb)
		}
		c.mcpGatewayClient = nil
		c.mcpGatewayCfg = &MCPGatewayRunConfig{ExplicitDisable: true}
		return exitOK
	}

	controlPath := c.effectiveGatewayControlPath(f, mode)
	c.mcpGatewayClient = nil
	if controlPath != "" {
		client, err := newHTTPGatewayClientFromFile(controlPath)
		if err != nil {
			return c.failf(exitUsage, "%s: --mcp-gateway-control: %v", verb, err)
		}
		c.mcpGatewayClient = client
	}
	var toolTimeout, startupTimeout time.Duration
	if f != nil && f.set["mcp-gateway-tool-timeout"] {
		toolTimeout = f.mcpGatewayToolTimeout
	}
	if f != nil && f.set["mcp-gateway-startup-timeout"] {
		startupTimeout = f.mcpGatewayStartupTimeout
	}
	c.mcpGatewayCfg = &MCPGatewayRunConfig{
		Required:             mode == form.MCPGatewayModeRequired,
		Binding:              binding,
		ToolTimeout:          toolTimeout,
		StartupTimeout:       startupTimeout,
		ReceiptsDir:          receiptsDir,
		inheritJournalPolicy: true,
		explicitRequiredSet:  f != nil && f.set["mcp-gateway"] && mode == form.MCPGatewayModeRequired,
		explicitBindingSet:   bindingSet,
	}
	return exitOK
}

type driveGatewaySetup struct {
	reg          *Registration
	started      *RunStartedData
	cfg          *MCPGatewayRunConfig
	external     GatewayClient
	usesEmbedded bool
}

func (c *cli) firstRunStarted(stateDir string, id RunID) (*RunStartedData, error) {
	j := c.budgeted(rootedFileJournal(stateDir, c.workspace))
	if s, ok := j.(stateStore); ok && s.isSQLiteRun(id) {
		first, err := s.firstEvent(id, false)
		if err != nil {
			return nil, err
		}
		return firstStarted([]JournalRecord{first})
	}
	rd := filepath.Join(stateDir, "runs", string(id))
	if rec, ok := peekFirstRunRecord(rd); ok {
		if rj, isRooted := j.(*rootedJournal); isRooted {
			origin, roots := rj.rootsFromFirst(rec)
			if rec.Roots == nil {
				rec.Roots = &origin
			}
			if relocated, rErr := rj.rootRecords(origin, roots, []JournalRecord{rec}); rErr == nil && len(relocated) == 1 {
				rec = relocated[0]
			}
		}
		if started, err := firstStarted([]JournalRecord{rec}); err == nil {
			return started, nil
		}
	}
	recs, err := c.runRecords(stateDir, id)
	if err != nil {
		return nil, err
	}
	return firstStarted(recs)
}

func (c *cli) resolveDriveGateway(verb, stateDir string, run RunID, f *flags) (driveGatewaySetup, int) {
	var out driveGatewaySetup
	started, err := c.firstRunStarted(stateDir, run)
	if err != nil {
		return out, c.fromError(verb, err)
	}
	out.started = started
	out.reg = c.registration(started.Def)

	mode, err := c.resolveGatewayMode(f)
	if err != nil {
		return out, c.failf(exitUsage, "%s: %v", verb, err)
	}
	if code := c.validateGatewayTimeoutFlags(verb, mode, f); code != exitOK {
		return out, code
	}
	receiptsDir, rcode := c.effectiveGatewayReceiptsDir(verb, stateDir, f)
	if rcode != exitOK {
		return out, rcode
	}
	baseDir := workspaceOrDot(c.workspace)
	if started.Workspace != "" && c.workspace == "" {
		baseDir = started.Workspace
	}
	bindingSet := f != nil && f.set["mcp-gateway-binding"]
	var binding json.RawMessage
	if bindingSet {
		binding, err = loadGatewayBindingArg(f.mcpGatewayBinding, baseDir, "--mcp-gateway-binding")
		if err != nil {
			return out, c.failf(exitUsage, "%s: %v", verb, err)
		}
	}
	if mode == form.MCPGatewayModeOff {
		if bindingSet {
			return out, c.failf(exitUsage, "%s: --mcp-gateway-binding cannot be combined with --mcp-gateway=off", verb)
		}
		if f != nil && f.set["mcp-gateway-receipts-dir"] {
			return out, c.failf(exitUsage, "%s: --mcp-gateway-receipts-dir cannot be combined with --mcp-gateway=off", verb)
		}
		out.cfg = &MCPGatewayRunConfig{ExplicitDisable: true}
		return out, exitOK
	}

	controlPath := c.effectiveGatewayControlPath(f, mode)
	if controlPath != "" {
		client, err := newHTTPGatewayClientFromFile(controlPath)
		if err != nil {
			return out, c.failf(exitUsage, "%s: --mcp-gateway-control: %v", verb, err)
		}
		out.external = client
	}

	req := mode == form.MCPGatewayModeRequired || (out.reg != nil && out.reg.RequireGateway)
	toolTimeout, startupTimeout, serverMargin := resolveGatewayTimeouts(out.reg, f)
	timeoutFlagsSet := f != nil && (f.set["mcp-gateway-tool-timeout"] || f.set["mcp-gateway-startup-timeout"])
	runWantsGateway := started.MCPGateway != nil || req || bindingSet
	if runWantsGateway || out.external != nil || receiptsDir != "" || timeoutFlagsSet {
		out.cfg = &MCPGatewayRunConfig{
			Required:             req,
			Binding:              binding,
			ToolTimeout:          toolTimeout,
			StartupTimeout:       startupTimeout,
			ServerTimeoutMargin:  serverMargin,
			ReceiptsDir:          receiptsDir,
			inheritJournalPolicy: true,
			explicitRequiredSet:  (f != nil && f.set["mcp-gateway"] && mode == form.MCPGatewayModeRequired) || (out.reg != nil && out.reg.RequireGateway),
			explicitBindingSet:   bindingSet,
		}
	}
	if out.external == nil && runWantsGateway && out.reg != nil && out.reg.ResolverFactory != nil {
		out.usesEmbedded = true
	}
	return out, exitOK
}

func mintGatewayAdminToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func pathIsInside(child, parent string) bool {
	if child == "" || parent == "" {
		return false
	}
	rel, err := filepath.Rel(filepath.Clean(parent), filepath.Clean(child))
	return err == nil && !relEscapesParent(rel)
}

func ensurePrivateGatewayRuntimeDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		return fmt.Errorf("gateway runtime directory %s must be a real directory", dir)
	}
	return os.Chmod(dir, 0o700)
}

func (c *cli) defaultGatewayControlFilePath(absStateDir, defName string) (string, error) {
	baseState := absStateDir
	if baseState == "" {
		var err error
		baseState, err = filepath.Abs(c.cfg.stateDir())
		if err != nil {
			return "", err
		}
	}
	canonState, err := canonicalPathForContainment(baseState)
	if err != nil {
		return "", err
	}
	var canonWS string
	if c != nil && c.workspace != "" {
		canonWS, _ = canonicalPathForContainment(c.workspace)
	} else if cwd, err := canonicalPathForContainment("."); err == nil {
		canonTmp, _ := canonicalPathForContainment(os.TempDir())
		if cwd != "/" && cwd != "/tmp" && cwd != canonTmp {
			canonWS = cwd
		}
	}

	var xdgRuntime string
	if c != nil && c.env != nil {
		xdgRuntime = c.env("XDG_RUNTIME_DIR")
	} else {
		xdgRuntime = os.Getenv("XDG_RUNTIME_DIR")
	}

	type runtimeCand struct {
		base      string
		perUserID bool
	}
	var cands []runtimeCand
	if xdgRuntime != "" && filepath.IsAbs(xdgRuntime) {
		cands = append(cands, runtimeCand{base: xdgRuntime, perUserID: false})
	}
	if td := os.TempDir(); td != "" {
		if absTD, err := filepath.Abs(td); err == nil {
			cands = append(cands, runtimeCand{base: absTD, perUserID: true})
		}
	}
	if cd, err := os.UserCacheDir(); err == nil && cd != "" {
		if absCD, err := filepath.Abs(cd); err == nil {
			cands = append(cands, runtimeCand{base: absCD, perUserID: false})
		}
	}
	cands = append(cands, runtimeCand{base: "/tmp", perUserID: true})

	var chosenDir string
	for _, cand := range cands {
		subdir := "super-workflow-mcpgw"
		if cand.perUserID {
			subdir = fmt.Sprintf("super-workflow-mcpgw-%d", os.Getuid())
		}
		dir := filepath.Join(cand.base, subdir)
		canonDir, err := canonicalPathForContainment(dir)
		if err != nil {
			continue
		}
		if pathIsInside(canonDir, canonState) || pathIsInside(canonState, canonDir) {
			continue
		}
		if canonWS != "" && (pathIsInside(canonDir, canonWS) || pathIsInside(canonWS, canonDir)) {
			continue
		}
		if err := ensurePrivateGatewayRuntimeDir(dir); err != nil {
			continue
		}
		chosenDir = dir
		break
	}
	if chosenDir == "" {
		return "", errors.New("no writable runtime directory outside --state-dir and workspace for default control file")
	}

	fileNonce, err := mintGatewayAdminToken()
	if err != nil {
		return "", fmt.Errorf("mint control file nonce: %w", err)
	}
	scopeSum := sha256.Sum256([]byte(canonState + "\x00" + defName))
	fileName := fmt.Sprintf("%s-%d-%s.control.json", hex.EncodeToString(scopeSum[:8]), os.Getpid(), fileNonce[:12])
	return filepath.Join(chosenDir, fileName), nil
}

func (c *cli) gatewayCommand(args []string) int {
	bin := c.binaryName()

	if len(args) == 0 {
		return c.failf(exitUsage, "gateway: missing subcommand (usage: %s gateway serve <def> [flags])", bin)
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprintf(c.stdout, "usage: %s gateway serve <def> [flags]\nhost an out-of-process loopback MCP gateway daemon for <def>\n", bin)
		return exitOK
	}
	if args[0] != "serve" {
		return c.failf(exitUsage, "gateway: unknown subcommand %q (want 'serve')", args[0])
	}

	rest := args[1:]
	var defName string
	if len(rest) > 0 && len(rest[0]) > 0 && rest[0][0] != '-' {
		defName = rest[0]
		rest = rest[1:]
	}

	fs := flag.NewFlagSet("gateway serve", flag.ContinueOnError)
	fs.SetOutput(c.stderr)
	var (
		listenAddr         string
		controlFile        string
		stateDir           string
		receiptsDir        string
		inventoryProofMode string
		redactReceipts     string
		bindingRaw         string
		pageSize           int
		callTimeout        time.Duration
	)
	fs.StringVar(&listenAddr, "listen", "127.0.0.1:0", "loopback TCP listen address")
	fs.StringVar(&controlFile, "control-file", "", "path to write 0600 JSON discovery descriptor (default: 0700 runtime/temp directory outside --state-dir)")
	fs.StringVar(&stateDir, "state-dir", c.cfg.stateDir(), "default state directory for runs hosted by this daemon")
	fs.StringVar(&receiptsDir, "receipts-dir", "", "private directory outside --state-dir for call receipts (<dir>/<run-id>/receipts.jsonl)")
	fs.StringVar(&inventoryProofMode, "inventory-proof-mode", "", "octal file mode for <run-dir>/mcpgw/inventory/<launch-id>.json (default 0600, e.g. 0640 or 0644)")
	fs.StringVar(&redactReceipts, "redact-receipts", form.MCPReceiptRedactionNone, "redact persisted CallReceipts: none, private, or all")
	fs.StringVar(&bindingRaw, "binding", "", "default canonical JSON binding object (or @file)")
	fs.IntVar(&pageSize, "page-size", 0, "tools/list pagination slice size (0 serves all tools in one page)")
	fs.DurationVar(&callTimeout, "call-timeout", 0, "optional per-call timeout")

	for _, a := range rest {
		if a == "-h" || a == "--help" {
			fmt.Fprintf(c.stdout, "usage: %s gateway serve <def> [flags]\nhost an out-of-process loopback MCP gateway daemon for <def>\n\nflags:\n", bin)
			fs.SetOutput(c.stdout)
			fs.PrintDefaults()
			return exitOK
		}
	}

	if err := fs.Parse(rest); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	callTimeoutExplicit := false
	fs.Visit(func(fl *flag.Flag) {
		if fl.Name == "call-timeout" {
			callTimeoutExplicit = true
		}
	})
	if defName == "" && fs.NArg() == 1 {
		defName = fs.Arg(0)
	} else if fs.NArg() > 0 {
		return c.failf(exitUsage, "gateway serve: unexpected argument %q", fs.Arg(0))
	}
	if defName == "" && c.cfg.named() && len(c.cfg.Defs) > 0 {
		defName = c.cfg.Defs[0].Def.name
	}
	if defName == "" {
		return c.failf(exitUsage, "gateway serve: missing definition name")
	}
	if pageSize < 0 {
		return c.failf(exitUsage, "gateway serve: --page-size must be 0 or more")
	}
	if callTimeout < 0 {
		return c.failf(exitUsage, "gateway serve: --call-timeout must be 0 or more")
	}
	omitPrivateMeta, omitDigests, err := form.ParseMCPReceiptRedaction(redactReceipts)
	if err != nil {
		return c.failf(exitUsage, "gateway serve: --redact-receipts: %v", err)
	}
	var proofMode os.FileMode
	if inventoryProofMode != "" {
		parsedMode, perr := strconv.ParseUint(inventoryProofMode, 8, 32)
		if perr != nil || parsedMode == 0 || parsedMode > 0o777 {
			return c.failf(exitUsage, "gateway serve: --inventory-proof-mode %q must be a non-zero octal permission mask <= 0777", inventoryProofMode)
		}
		proofMode = os.FileMode(parsedMode)
	}

	reg := c.registration(defName)
	if reg == nil {
		return c.failf(exitUsage, "gateway serve: unknown definition %s", defName)
	}
	if reg.ResolverFactory == nil {
		return c.failf(exitUsage, "gateway serve: definition %s registers no MCP gateway ResolverFactory", defName)
	}

	defaultBinding, err := loadGatewayBindingArg(bindingRaw, ".", "--binding")
	if err != nil {
		return c.failf(exitUsage, "gateway serve: %v", err)
	}
	var absStateDir string
	if stateDir != "" {
		absStateDir, err = filepath.Abs(stateDir)
		if err != nil {
			return c.failf(exitInfra, "gateway serve: %v", err)
		}
	}
	var absReceiptsDir string
	if receiptsDir == "" && c != nil && c.env != nil {
		receiptsDir = c.env(MCPGatewayReceiptsDirVar)
	}
	if receiptsDir != "" {
		absReceiptsDir, err = filepath.Abs(receiptsDir)
		if err != nil {
			return c.failf(exitUsage, "gateway serve: --receipts-dir: %v", err)
		}
		if err := checkGatewayReceiptsDir(absReceiptsDir, absStateDir); err != nil {
			return c.failf(exitUsage, "gateway serve: --receipts-dir: %v", err)
		}
	}

	adminToken, err := mintGatewayAdminToken()
	if err != nil {
		return c.failf(exitInfra, "gateway serve: mint admin token: %v", err)
	}

	if !callTimeoutExplicit && callTimeout == 0 && reg.GatewayToolTimeout > 0 {
		callTimeout = ServerCallTimeoutWithMargin(reg.GatewayToolTimeout, reg.GatewayServerTimeoutMargin)
	}

	var srvOpts []mcpgw.ServerOption
	if pageSize > 0 {
		srvOpts = append(srvOpts, mcpgw.WithPageSize(pageSize))
	}
	if callTimeout > 0 {
		srvOpts = append(srvOpts, mcpgw.WithCallTimeout(callTimeout))
	}
	if omitPrivateMeta || omitDigests {
		srvOpts = append(srvOpts, mcpgw.WithReceiptRedaction(mcpgw.ReceiptRedaction{
			OmitPrivateMeta: omitPrivateMeta,
			OmitDigests:     omitDigests,
		}))
	}

	cs, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
		AdminToken:         adminToken,
		Factory:            reg.ResolverFactory,
		ListenAddr:         listenAddr,
		DefaultBinding:     defaultBinding,
		DefaultStateDir:    absStateDir,
		ReceiptsDir:        absReceiptsDir,
		InventoryProofMode: proofMode,
		ServerOptions:      srvOpts,
	})
	if err != nil {
		return c.failf(exitUsage, "gateway serve: %v", err)
	}

	sigCtx, stopSig := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSig()

	if err := cs.Start(sigCtx); err != nil {
		return c.failf(exitInfra, "gateway serve: start: %v", err)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = cs.Close(shutCtx)
	}()

	endpoint := "http://" + cs.Addr()
	var absControl string
	if controlFile != "" {
		absControl, err = filepath.Abs(controlFile)
		if err != nil {
			return c.failf(exitInfra, "gateway serve: %v", err)
		}
	} else {
		absControl, err = c.defaultGatewayControlFilePath(absStateDir, defName)
		if err != nil {
			return c.failf(exitInfra, "gateway serve: %v", err)
		}
	}
	if err := mcpgw.WriteControlFile(absControl, mcpgw.ControlFile{
		Endpoint:   endpoint,
		AdminToken: adminToken,
		DefName:    defName,
		PID:        os.Getpid(),
	}); err != nil {
		return c.failf(exitInfra, "gateway serve: write control file: %v", err)
	}
	defer func() {
		_ = os.Remove(absControl)
	}()

	info, err := json.Marshal(struct {
		Endpoint    string `json:"endpoint"`
		ControlFile string `json:"controlFile"`
		DefName     string `json:"defName"`
		PID         int    `json:"pid"`
	}{
		Endpoint:    endpoint,
		ControlFile: absControl,
		DefName:     defName,
		PID:         os.Getpid(),
	})
	if err == nil {
		fmt.Fprintln(c.stdout, string(info))
	}

	<-sigCtx.Done()
	return exitOK
}
