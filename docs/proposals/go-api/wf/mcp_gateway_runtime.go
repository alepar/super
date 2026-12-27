package wf

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

var processReceiptInventoryCache = mcpgw.NewReceiptInventoryCache()

type gatewayRunIDContextKey struct{}

func withGatewayRunID(ctx context.Context, runID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if runID == "" {
		return ctx
	}
	return context.WithValue(ctx, gatewayRunIDContextKey{}, runID)
}

func gatewayRunIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	s, _ := ctx.Value(gatewayRunIDContextKey{}).(string)
	return s
}

func (c *cycle) ctxOrBg() context.Context {
	if c != nil && c.runCtx != nil {
		return c.runCtx
	}
	return context.Background()
}

func (c *cycle) gatewayCtx(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = c.ctxOrBg()
	}
	if c == nil {
		return ctx
	}
	return withGatewayRunID(ctx, string(c.run))
}

func (e *Engine) runDirFor(run RunID) string {
	if e == nil {
		return ""
	}
	if e.opts.RunDir != nil {
		if d := e.opts.RunDir(run); d != "" {
			return d
		}
	}
	if e.opts.StateRoot != "" && run != "" {
		return filepath.Join(e.opts.StateRoot, "runs", string(run))
	}
	return ""
}

func (c *cycle) gatewayRunDir() string {
	if c == nil || c.e == nil {
		return ""
	}
	return c.e.runDirFor(c.run)
}

func mcpGatewayDir(runDir string) string {
	if runDir == "" {
		return ""
	}
	return filepath.Join(runDir, "mcpgw")
}

func mcpGatewayLaunchConfigPath(runDir, launchID string) string {
	if runDir == "" || launchID == "" {
		return ""
	}
	return filepath.Join(runDir, "mcpgw", form.FormatMCPGatewayLaunchConfigFilename(launchID))
}

func mcpGatewayLaunchDir(runDir, launchID string) string {
	if runDir == "" || launchID == "" {
		return ""
	}
	return filepath.Join(runDir, "mcpgw", "launches", launchID)
}

func mcpGatewayTraceDir(runDir string) string {
	if runDir == "" {
		return ""
	}
	return filepath.Join(runDir, "traces", "mcp")
}

type gatewayMCPServerEntry struct {
	Type    string            `json:"type"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers,omitempty"`
}

type gatewayMCPConfigDoc struct {
	MCPServers map[string]gatewayMCPServerEntry `json:"mcpServers"`
}

func bearerGatewayServerURL(rawURL, expectedServer string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("wf: invalid gateway server URL %q", rawURL)
	}
	if _, srv, ok := form.ParseMCPGatewayPath(u.Path); ok {
		if srv != expectedServer {
			return "", fmt.Errorf("wf: gateway server URL %q targets %q, want %q", rawURL, srv, expectedServer)
		}
		p, err := form.FormatMCPGatewayBearerPath(srv)
		if err != nil {
			return "", err
		}
		u.Path = p
		u.RawPath = ""
		return u.String(), nil
	}
	if srv, ok := form.ParseMCPGatewayBearerPath(u.Path); ok && srv == expectedServer {
		u.RawPath = ""
		return u.String(), nil
	}
	return "", fmt.Errorf("wf: unexpected gateway server URL path in %q", rawURL)
}

func writeGatewayLaunchMCPConfig(runDir, launchID string, servers []string, serverURLs map[string]string) (string, error) {
	if runDir == "" {
		return "", errors.New("wf: MCP gateway launch requires a run directory")
	}
	if launchID == "" {
		return "", errors.New("wf: empty gateway launchID")
	}
	dir := mcpGatewayDir(runDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	doc := gatewayMCPConfigDoc{
		MCPServers: make(map[string]gatewayMCPServerEntry, len(servers)),
	}
	authHeaderVal := "Bearer ${" + MCPGatewayLaunchTokenVar + "}"
	for _, srv := range servers {
		u := serverURLs[srv]
		if u == "" {
			return "", fmt.Errorf("wf: missing gateway URL for server %q on launch %s", srv, launchID)
		}
		bearerURL, err := bearerGatewayServerURL(u, srv)
		if err != nil {
			return "", err
		}
		doc.MCPServers[srv] = gatewayMCPServerEntry{
			Type: "http",
			URL:  bearerURL,
			Headers: map[string]string{
				"Authorization": authHeaderVal,
			},
		}
	}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return "", err
	}
	raw = append(raw, '\n')

	dst := mcpGatewayLaunchConfigPath(runDir, launchID)
	tmp, err := os.CreateTemp(dir, ".launch-"+launchID+"-*.tmp")
	if err != nil {
		return "", err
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
		return "", err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return "", err
	}
	cleanup = false
	return dst, nil
}

func removeGatewayLaunchConfig(runDir, launchID string) {
	p := mcpGatewayLaunchConfigPath(runDir, launchID)
	if p != "" {
		_ = os.Remove(p)
	}
}

func removeGatewayLaunchDir(runDir, launchID string) {
	p := mcpGatewayLaunchDir(runDir, launchID)
	if p == "" || filepath.Base(p) != launchID {
		return
	}
	_ = os.RemoveAll(p)
}

func cleanupGatewayLaunchFiles(runDir, launchID string, removeDir bool) {
	removeGatewayLaunchConfig(runDir, launchID)
	if removeDir {
		removeGatewayLaunchDir(runDir, launchID)
	}
}

func checkGatewayHarnessCapabilities(cfg *HeadlessConfig, target string, hl harness.Headless) error {
	if hl == nil {
		return fmt.Errorf("%w: MCP gateway interception failed preflight: harness %s has no headless launch", ErrRejected, target)
	}
	if cfg.customCmd(target) != nil {
		return fmt.Errorf("%w: MCP gateway interception failed preflight: harness %s uses custom --headless-cmd, bypassing adapter MCP isolation", ErrRejected, target)
	}
	caps := hl.Spec().Capabilities
	if !caps.MCPConfig.Supported() || !caps.NoMCP.Supported() {
		return fmt.Errorf("%w: MCP gateway interception failed preflight: harness %s does not support strict MCP isolation (MCPConfig and NoMCP capabilities required)", ErrRejected, target)
	}
	return nil
}

func checkGatewayPlanUnsupported(target string, unsup []harness.UnsupportedOption) error {
	for _, opt := range unsup {
		if opt.Feature == "no-mcp" || opt.Feature == "mcp-config" {
			return fmt.Errorf("%w: MCP gateway interception refused launch on %s: unsupported %s (%s)", ErrRejected, normalizeHarness(target), opt.Feature, opt.Reason)
		}
	}
	return nil
}

func logicalGatewayToolPolicy(eff ToolPolicy, catalogDigest string, servers []string) ToolPolicy {
	logical := eff.Clone()
	if len(servers) == 0 {
		logical.MCP = MCPPolicy{Mode: MCPModeNone}
	} else {
		logical.MCP = MCPPolicy{Mode: MCPModeOnly, Config: "mcpgw:" + catalogDigest}
	}
	return logical
}

func launchGatewayToolPolicy(eff ToolPolicy, mcpConfigPath string, servers []string, isSeed bool) ToolPolicy {
	launch := eff.Clone()
	if len(servers) == 0 {
		launch.MCP = MCPPolicy{Mode: MCPModeNone}
		return launch
	}
	launch.MCP = MCPPolicy{Mode: MCPModeOnly, Config: mcpConfigPath}
	if !isSeed {
		allowed := slices.Clone(launch.AllowedTools)
		for _, srv := range servers {
			rule := form.FormatMCPToolName(srv, "*")
			if !slices.Contains(allowed, rule) {
				allowed = append(allowed, rule)
			}
		}
		launch.AllowedTools = allowed
	}
	return launch
}

func (c *cycle) gatewayToolTimeout() time.Duration {
	if c != nil && c.e != nil && c.e.opts.MCPGatewayConfig != nil {
		return c.e.opts.MCPGatewayConfig.ToolTimeout
	}
	return 0
}

func (c *cycle) gatewayStartupTimeout() time.Duration {
	if c != nil && c.e != nil && c.e.opts.MCPGatewayConfig != nil {
		return c.e.opts.MCPGatewayConfig.StartupTimeout
	}
	return 0
}

func canonicalGatewayBindingBytes(raw json.RawMessage) (json.RawMessage, error) {
	if isNullOrWhitespaceBinding(raw) {
		return nil, nil
	}
	canon, err := form.CanonicalJSON(raw)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(canon), nil
}

func (c *cycle) gatewayJournalConfig() *MCPGatewayJournalConfig {
	if c == nil || c.st == nil || c.st.started == nil {
		return nil
	}
	return c.st.started.MCPGateway
}

func (c *cycle) gatewayRequired() bool {
	if jcfg := c.gatewayJournalConfig(); jcfg != nil && jcfg.Required {
		return true
	}
	if c != nil && c.e != nil && c.e.opts.MCPGatewayConfig != nil && c.e.opts.MCPGatewayConfig.Required {
		return true
	}
	return false
}

func (c *cycle) gatewayActive() bool {
	if c == nil || c.e == nil || c.e.recordedReplay {
		return false
	}
	if cfg := c.e.opts.MCPGatewayConfig; cfg != nil && cfg.ExplicitDisable {
		return false
	}
	jcfg := c.gatewayJournalConfig()
	if jcfg == nil {
		return false
	}
	return c.e.opts.MCPGateway != nil || jcfg.Required
}

func (c *cycle) canonicalGatewayRunRef() mcpgw.RunRef {
	var defName, ws string
	var required bool
	var binding json.RawMessage
	var parentLink *mcpgw.RunLink
	var tags map[string]string
	if c.st != nil && c.st.started != nil {
		defName = c.st.started.Def
		ws = c.st.started.Workspace
		parentLink = c.st.started.ParentLink.Clone()
		tags = maps.Clone(c.st.started.Tags)
		if jcfg := c.st.started.MCPGateway; jcfg != nil {
			required = jcfg.Required
			binding = slices.Clone(jcfg.Binding)
		}
	}
	return mcpgw.RunRef{
		RunID:      string(c.run),
		DefName:    defName,
		Workspace:  ws,
		StateDir:   c.e.opts.StateRoot,
		RunDir:     c.gatewayRunDir(),
		Required:   required,
		Binding:    binding,
		ParentLink: parentLink,
		Tags:       tags,
	}
}

func (c *cycle) checkGatewayBinding(requireLive bool) error {
	if c == nil || c.e == nil || c.e.recordedReplay {
		return nil
	}
	jcfg := c.gatewayJournalConfig()
	cfg := c.e.opts.MCPGatewayConfig
	if jcfg == nil {
		if cfg != nil && (cfg.Required || cfg.explicitBindingSet) {
			return fmt.Errorf("%w: run %s was started without MCP gateway interception", ErrGatewayBindingChanged, c.run)
		}
		return nil
	}
	if cfg != nil {
		if cfg.ExplicitDisable {
			return fmt.Errorf("%w: run %s recorded MCP gateway interception and cannot be reopened with gateway disabled", ErrGatewayBindingChanged, c.run)
		}
		if !cfg.inheritJournalPolicy {
			digest, err := ComputeGatewayBindingDigest(cfg.Required, cfg.Binding)
			if err != nil {
				return fmt.Errorf("%w: invalid MCP gateway binding: %v", ErrRejected, err)
			}
			if jcfg.BindingDigest != "" && digest != jcfg.BindingDigest {
				return fmt.Errorf("%w: run %s recorded digest %s, caller supplied %s", ErrGatewayBindingChanged, c.run, jcfg.BindingDigest, digest)
			}
		} else {
			if cfg.explicitRequiredSet && cfg.Required != jcfg.Required {
				return fmt.Errorf("%w: run %s recorded required=%v, caller supplied required=%v", ErrGatewayBindingChanged, c.run, jcfg.Required, cfg.Required)
			}
			if cfg.explicitBindingSet {
				digest, err := ComputeGatewayBindingDigest(jcfg.Required, cfg.Binding)
				if err != nil {
					return fmt.Errorf("%w: invalid MCP gateway binding: %v", ErrRejected, err)
				}
				if jcfg.BindingDigest != "" && digest != jcfg.BindingDigest {
					return fmt.Errorf("%w: run %s recorded digest %s, caller supplied %s", ErrGatewayBindingChanged, c.run, jcfg.BindingDigest, digest)
				}
			}
		}
	}
	if requireLive && !c.exemptLiveGateway && jcfg.Required && c.e.opts.MCPGateway == nil {
		return fmt.Errorf("%w: run %s requires an active MCP gateway", ErrGatewayBindingChanged, c.run)
	}
	return nil
}

func (c *cycle) ensureGatewayRunOpen(ctx context.Context) error {
	if err := c.checkGatewayBinding(true); err != nil {
		return err
	}
	if c == nil || c.e == nil || c.e.recordedReplay {
		return nil
	}
	jcfg := c.gatewayJournalConfig()
	gw := c.e.opts.MCPGateway
	if jcfg == nil || gw == nil {
		return nil
	}
	gctx := c.gatewayCtx(ctx)
	ref := c.canonicalGatewayRunRef()
	gotDigest, err := gw.OpenRun(gctx, ref)
	if err != nil {
		return err
	}
	if jcfg.BindingDigest != "" && gotDigest != "" && gotDigest != jcfg.BindingDigest {
		return fmt.Errorf("%w: gateway host returned binding digest %s, run %s recorded %s", ErrGatewayBindingChanged, gotDigest, c.run, jcfg.BindingDigest)
	}
	return nil
}

func (c *cycle) closeGatewayRun(ctx context.Context) {
	if c == nil || c.e == nil || c.e.recordedReplay || c.dry {
		return
	}
	gw := c.e.opts.MCPGateway
	if gw == nil || c.gatewayJournalConfig() == nil {
		return
	}
	gctx := c.gatewayCtx(ctx)
	_ = gw.CloseRun(gctx, string(c.run))
}

func (c *cycle) buildGatewayLaunchMeta(in *instance, u *unit, launchID, claim, target, model string, isSeed, isFork, isResume, ephemeral, writable bool, labels []string) mcpgw.LaunchMeta {
	var unitName, instID, stateName string
	attempt := 0
	if u != nil {
		unitName = u.Name
		attempt = u.Attempt
	}
	if in != nil {
		instID = in.ID
		stateName = in.Cur
		if attempt == 0 {
			attempt = in.Attempt
		}
		if len(labels) == 0 && c.st != nil {
			_, _, labels = c.st.pinnedUnitIdentity(in, unitName, in.Cur)
		}
	}
	var parentLink *mcpgw.RunLink
	var tags map[string]string
	if c.st != nil && c.st.started != nil {
		parentLink = c.st.started.ParentLink.Clone()
		tags = maps.Clone(c.st.started.Tags)
	}
	return mcpgw.LaunchMeta{
		LaunchID:   launchID,
		RunID:      string(c.run),
		Unit:       unitName,
		Instance:   instID,
		State:      stateName,
		Attempt:    attempt,
		Claim:      claim,
		Labels:     slices.Clone(labels),
		Harness:    normalizeHarness(target),
		Model:      model,
		IsSeed:     isSeed,
		IsFork:     isFork,
		IsResume:   isResume,
		Ephemeral:  ephemeral,
		Writable:   writable,
		ParentLink: parentLink,
		Tags:       tags,
	}
}

func verifyOfflineGatewayInventory(runDir, runID, launchID, expectedDigest string, expectedServers []string) error {
	if len(expectedServers) == 0 {
		return nil
	}
	if runDir == "" {
		return errors.New("MCP gateway inventory unverified: missing run directory for receipts log")
	}
	if launchID == "" {
		return errors.New("MCP gateway inventory unverified: missing launchId")
	}
	path := mcpGatewayReceiptsPath(runDir)
	latest, existed, _, err := processReceiptInventoryCache.LookupLaunchInventory(path, runID, launchID, expectedServers)
	if err != nil {
		return fmt.Errorf("MCP gateway inventory unverified: corrupt receipts log: %w", err)
	}
	if !existed {
		return fmt.Errorf("MCP gateway inventory unverified: receipts log missing for launch %s", launchID)
	}
	proofs := make(map[string]string, len(expectedServers))
	for _, srv := range expectedServers {
		inv, ok := latest[srv]
		if !ok {
			return fmt.Errorf("MCP gateway inventory unverified for launch %s server %q: status %s (tools/list never completed)", launchID, srv, mcpgw.InventoryPending)
		}
		if inv.Status != mcpgw.InventoryVerified {
			detail := inv.Detail
			if detail != "" {
				return fmt.Errorf("MCP gateway inventory unverified for launch %s server %q: status %s (%s)", launchID, srv, inv.Status, detail)
			}
			return fmt.Errorf("MCP gateway inventory unverified for launch %s server %q: status %s", launchID, srv, inv.Status)
		}
		if expectedDigest != "" && inv.CatalogDigest != expectedDigest {
			return fmt.Errorf("MCP gateway inventory unverified for launch %s server %q: catalog digest %s does not match expected %s", launchID, srv, inv.CatalogDigest, expectedDigest)
		}
		proofs[srv] = inv.InventoryProof
	}
	if !mcpgw.VerifyCommittedInventoryProofs(launchID, expectedDigest, expectedServers, proofs) {
		return fmt.Errorf("MCP gateway inventory unverified for launch %s: missing or invalid gateway writer proof", launchID)
	}
	return nil
}

func (c *cycle) instHasDrainingRetiredNeedStop(instID string) bool {
	if c == nil || c.e == nil || c.e.recordedReplay || c.st == nil || len(c.st.retiredNeedStop) == 0 {
		return false
	}
	names := c.st.retiredNeedStopByInst[instID]
	if len(names) == 0 {
		return false
	}
	p := c.e.headlessProcess()
	for _, name := range names {
		hs, ok := c.st.retiredNeedStop[name]
		if !ok {
			continue
		}
		if p.State(hs) != HeadlessExited {
			return true
		}
	}
	return false
}

func (c *cycle) hasDrainingRetiredNeedStop() bool {
	if c == nil || c.e == nil || c.e.recordedReplay || c.st == nil || c.st.ended || c.st.paused || len(c.st.retiredNeedStop) == 0 {
		return false
	}
	p := c.e.headlessProcess()
	for name, hs := range c.st.retiredNeedStop {
		if ref, ok := c.st.names[name]; ok {
			if in := c.st.insts[ref.Instance]; in != nil && !c.untilUnitAllows(in) {
				continue
			}
		}
		if p.State(hs) != HeadlessExited {
			return true
		}
	}
	return false
}

func (c *cycle) collectUnreferencedGatewayLaunches(activeLaunchDirIDs map[string]bool) map[string]HeadlessStartedData {
	out := map[string]HeadlessStartedData{}
	add := func(hs HeadlessStartedData) {
		dirID := hs.gatewayLaunchDirID()
		if dirID == "" || activeLaunchDirIDs[dirID] {
			return
		}
		out[dirID] = hs
	}
	for _, hs := range c.st.retiredHeadless {
		add(hs)
	}
	for _, hs := range c.st.retiredNeedStop {
		add(hs)
	}
	for _, end := range c.st.endedUnits {
		if end.Headless != nil {
			add(*end.Headless)
		}
	}
	for _, id := range c.st.order {
		in := c.st.insts[id]
		if in == nil || in.Unit == nil {
			continue
		}
		if hs := effectiveHeadlessOf(in.Unit); hs != nil {
			add(*hs)
		}
	}
	return out
}

func (c *cycle) sweepUnreferencedGatewayLaunches(gctx context.Context, gw GatewayClient, runDir string, activeLaunchIDs, activeLaunchDirIDs map[string]bool, gatewayReportedIDs []string) bool {
	revokedSet := map[string]bool{}
	revokedAny := false

	// 1. Revoke any active route reported by the gateway that no live unit/seed owns
	// (including routes left behind by an interrupted spawn that never reached the journal).
	if gw != nil {
		for _, lid := range gatewayReportedIDs {
			if lid == "" || activeLaunchIDs[lid] || revokedSet[lid] {
				continue
			}
			if gw.RevokeLaunch(gctx, lid, "unreferenced launch cleanup") == nil {
				c.e.markGatewayLaunchRevoked(lid)
				revokedSet[lid] = true
				revokedAny = true
			}
		}
	}

	if runDir == "" {
		return revokedAny
	}

	// 2. Remove orphaned launch-<id>.mcp.json files and launch scratch directories
	// by scanning present files once rather than issuing 2N Stat/Revoke calls across
	// all historical completed launches.
	gwDir := mcpGatewayDir(runDir)
	var unref map[string]HeadlessStartedData
	loadUnref := func() map[string]HeadlessStartedData {
		if unref == nil {
			unref = c.collectUnreferencedGatewayLaunches(activeLaunchDirIDs)
		}
		return unref
	}

	if entries, err := os.ReadDir(gwDir); err == nil {
		for _, ent := range entries {
			if ent.IsDir() {
				continue
			}
			lid, ok := form.ParseMCPGatewayLaunchConfigFilename(ent.Name())
			if !ok || activeLaunchIDs[lid] {
				continue
			}
			if gw != nil && !revokedSet[lid] && !c.e.isGatewayLaunchRevoked(lid) {
				if gw.RevokeLaunch(gctx, lid, "unreferenced launch cleanup") == nil {
					c.e.markGatewayLaunchRevoked(lid)
					revokedSet[lid] = true
					revokedAny = true
				}
			}
			removeGatewayLaunchConfig(runDir, lid)
		}
	}

	launchesDir := filepath.Join(gwDir, "launches")
	if entries, err := os.ReadDir(launchesDir); err == nil {
		var p HeadlessProcess
		for _, ent := range entries {
			if !ent.IsDir() {
				continue
			}
			dirID := ent.Name()
			if !form.IsSafeSinglePathSegment(dirID) || activeLaunchDirIDs[dirID] {
				continue
			}
			hs, known := loadUnref()[dirID]
			if known && (hs.Status != "" || hs.Pid != 0) {
				if p == nil {
					p = c.e.headlessProcess()
				}
				if p.State(hs) != HeadlessExited {
					continue
				}
			}
			removeGatewayLaunchDir(runDir, dirID)
		}
	}
	return revokedAny
}

// reconcileGateway runs in driveOnce() after applyRecoveryAnswers() and before
// loseEndedChildren()/loseGoneHeadless():
//  1. Stops and drains any retiredNeedStop launches (revoking their gateway routes
//     and removing 0600 launch files once exited).
//  2. Enforces live gateway binding rules (unless exemptLiveGateway is set on
//     deterministic wf resume).
//  3. Auto-calls ensureGatewayRunOpen when !health.RunOpen (self-healing Mode B).
//  4. Revokes unreferenced gateway launches.
//  5. Settles live gateway-bound units (skipping Recovery, PendingResume, and
//     waveClaim, and including HeadlessExited launches before loseGoneHeadless)
//     via withdrawSettledUnit on in.Settled else loseUnit(LostCauseGatewayLost)
//     when gateway health fails or ActiveLaunches is missing expected launches.
func (c *cycle) reconcileGateway(ctx context.Context) error {
	if c == nil || c.headlessInert() || c.st == nil || c.st.ended {
		return nil
	}
	gctx := c.gatewayCtx(ctx)
	gw := c.e.opts.MCPGateway
	p := c.e.headlessProcess()
	runDir := c.gatewayRunDir()

	// 1. Drain retiredNeedStop children recorded by offline Engine.Done inventory refusals
	// when a coordinator or live gateway cycle runs.
	if gw != nil || c.requireLiveGateway {
		for _, name := range slices.Sorted(maps.Keys(c.st.retiredNeedStop)) {
			hs := c.st.retiredNeedStop[name]
			if ref, ok := c.st.names[name]; ok {
				if in := c.st.insts[ref.Instance]; in != nil && !c.untilUnitAllows(in) {
					continue
				}
			}
			if hs.LaunchID != "" {
				if gw != nil {
					if gw.RevokeLaunch(gctx, hs.LaunchID, "retired unstopped launch") == nil {
						c.e.markGatewayLaunchRevoked(hs.LaunchID)
					}
				}
				removeGatewayLaunchConfig(runDir, hs.LaunchID)
			}
			st := p.State(hs)
			if st != HeadlessExited {
				_ = p.Stop(hs)
				st = p.State(hs)
			}
			if st == HeadlessExited {
				if dirID := hs.gatewayLaunchDirID(); dirID != "" {
					removeGatewayLaunchDir(runDir, dirID)
				}
			}
		}
	}

	if !c.exemptLiveGateway {
		if err := c.checkGatewayBinding(c.requireLiveGateway); err != nil {
			return err
		}
	}

	// 2. Collect live gateway-bound units (including HeadlessExited launches so
	// gateway loss wins over normal ended-without-done recovery), live launch
	// directories (including MCPNone children), and currently reserved seeds.
	activeLaunchIDs := map[string]bool{}
	activeLaunchDirIDs := map[string]bool{}
	reservedSeeds := map[string]HeadlessSeedData{}
	for _, sd := range c.st.seeds {
		key := sd.Session
		if key == "" {
			key = sd.gatewayLaunchDirID()
		}
		if key == "" {
			continue
		}
		if sd.Reserved {
			reservedSeeds[key] = sd
		} else {
			delete(reservedSeeds, key)
		}
	}
	for _, sd := range reservedSeeds {
		if sd.LaunchID != "" {
			activeLaunchIDs[sd.LaunchID] = true
		}
		if dirID := sd.gatewayLaunchDirID(); dirID != "" {
			activeLaunchDirIDs[dirID] = true
		}
	}
	var liveGW []*instance
	for _, id := range slices.Clone(c.st.order) {
		in := c.st.insts[id]
		if in == nil || in.Unit == nil {
			continue
		}
		u := in.Unit
		hs := headlessOf(u)
		if hs == nil {
			continue
		}
		if u.State == UnitHeld {
			if c.headlessLive(u) {
				if hs.LaunchID != "" {
					activeLaunchIDs[hs.LaunchID] = true
				}
				if dirID := hs.gatewayLaunchDirID(); dirID != "" {
					activeLaunchDirIDs[dirID] = true
				}
			}
			continue
		}
		if !u.State.live() {
			continue
		}
		if u.Recovery != nil || u.PendingResume != nil || u.waveClaim() {
			if dirID := hs.gatewayLaunchDirID(); dirID != "" && c.headlessLive(u) {
				activeLaunchDirIDs[dirID] = true
			}
			continue
		}
		if dirID := hs.gatewayLaunchDirID(); dirID != "" {
			activeLaunchDirIDs[dirID] = true
		}
		if hs.LaunchID == "" {
			continue
		}
		activeLaunchIDs[hs.LaunchID] = true
		if c.untilUnitAllows(in) {
			liveGW = append(liveGW, in)
		}
	}

	if c.exemptLiveGateway {
		return nil
	}

	loseMatchingLiveGW := func(shouldLose func(launchID string) bool) error {
		for _, in := range liveGW {
			if in == nil || in.Unit == nil || !in.Unit.State.live() {
				continue
			}
			hs := headlessOf(in.Unit)
			var hsCopy HeadlessStartedData
			if hs != nil {
				hsCopy = *hs
			}
			if !shouldLose(hsCopy.LaunchID) {
				continue
			}
			if hsCopy.LaunchID != "" {
				if gw != nil {
					if gw.RevokeLaunch(gctx, hsCopy.LaunchID, LostCauseGatewayLost) == nil {
						c.e.markGatewayLaunchRevoked(hsCopy.LaunchID)
					}
				}
				removeGatewayLaunchConfig(runDir, hsCopy.LaunchID)
			}
			if hsCopy.Status != "" || hsCopy.Pid != 0 {
				state := pollRetiredHeadlessState(p, hsCopy)
				if state != HeadlessExited {
					_ = p.Stop(hsCopy)
					state = pollRetiredHeadlessState(p, hsCopy)
				}
				if state != HeadlessExited {
					continue // process group still draining; yield until exited so no two children overlap
				}
			}
			if in.Settled {
				if err := c.withdrawSettledUnit(in, LostCauseGatewayLost); err != nil {
					return err
				}
			} else {
				if err := c.loseUnit(in, LostCauseGatewayLost, false); err != nil {
					return err
				}
			}
			if dirID := hsCopy.gatewayLaunchDirID(); dirID != "" {
				removeGatewayLaunchDir(runDir, dirID)
			}
		}
		return nil
	}
	loseAllLiveGW := func() error {
		return loseMatchingLiveGW(func(string) bool { return true })
	}

	if gw == nil {
		if !c.requireLiveGateway {
			return nil
		}
		_ = c.sweepUnreferencedGatewayLaunches(gctx, nil, runDir, activeLaunchIDs, activeLaunchDirIDs, nil)
		if len(liveGW) > 0 {
			return loseAllLiveGW()
		}
		return nil
	}

	jcfg := c.gatewayJournalConfig()
	if jcfg == nil && len(liveGW) == 0 {
		_ = c.sweepUnreferencedGatewayLaunches(gctx, gw, runDir, activeLaunchIDs, activeLaunchDirIDs, nil)
		return nil
	}

	health, herr := gw.Healthy(gctx)
	if herr != nil {
		if err := loseAllLiveGW(); err != nil {
			return err
		}
		if c.gatewayRequired() {
			return fmt.Errorf("MCP gateway unhealthy: %w", herr)
		}
		return nil
	}

	recheckHealth := false
	if !health.RunOpen && !c.st.paused && jcfg != nil {
		if err := c.ensureGatewayRunOpen(gctx); err != nil {
			return err
		}
		health, herr = gw.Healthy(gctx)
		if herr != nil {
			if err := loseAllLiveGW(); err != nil {
				return err
			}
			if c.gatewayRequired() {
				return fmt.Errorf("MCP gateway unhealthy: %w", herr)
			}
			return nil
		}
	}

	if c.sweepUnreferencedGatewayLaunches(gctx, gw, runDir, activeLaunchIDs, activeLaunchDirIDs, health.ActiveLaunchIDs) {
		recheckHealth = true
	}

	if recheckHealth {
		health, herr = gw.Healthy(gctx)
		if herr != nil {
			if err := loseAllLiveGW(); err != nil {
				return err
			}
			if c.gatewayRequired() {
				return fmt.Errorf("MCP gateway unhealthy: %w", herr)
			}
			return nil
		}
	}

	if len(liveGW) > 0 {
		if !health.RunOpen {
			if err := loseAllLiveGW(); err != nil {
				return err
			}
		} else {
			gwActiveSet := make(map[string]bool, len(health.ActiveLaunchIDs))
			for _, lid := range health.ActiveLaunchIDs {
				gwActiveSet[lid] = true
			}
			if err := loseMatchingLiveGW(func(lid string) bool { return !gwActiveSet[lid] }); err != nil {
				return err
			}
		}
	}
	return nil
}
