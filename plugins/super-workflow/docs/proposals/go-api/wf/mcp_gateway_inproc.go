package wf

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

type inProcSharedReceiptLog struct {
	log  *mcpgw.ReceiptLog
	refs int
}

type inProcOpenRun struct {
	runID         string
	stateDir      string
	runDir        string
	required      bool
	canonBinding  []byte
	bindingDigest string
	receiptPath   string
	server        *mcpgw.GatewayServer
}

func (e *inProcOpenRun) conflictsWith(rawRef, effectiveRef mcpgw.RunRef, canonBinding []byte) bool {
	if !bytes.Equal(e.canonBinding, canonBinding) || e.required != effectiveRef.Required {
		return true
	}
	if e.stateDir == "" && effectiveRef.StateDir != "" {
		return true
	}
	if rawRef.StateDir != "" && e.stateDir != "" && filepath.Clean(e.stateDir) != filepath.Clean(rawRef.StateDir) {
		return true
	}
	if e.runDir == "" && effectiveRef.RunDir != "" {
		return true
	}
	if rawRef.RunDir != "" && e.runDir != "" && filepath.Clean(e.runDir) != filepath.Clean(rawRef.RunDir) {
		return true
	}
	return false
}

// inProcessGatewayClient hosts one in-process loopback mcpgw.GatewayServer and
// mcpgw.ReceiptLog per open run inside RunDriver (Mode A).
type inProcessGatewayClient struct {
	factory        mcpgw.ResolverFactory
	defaultBinding json.RawMessage
	canonDefault   []byte
	serverOpts     []mcpgw.ServerOption

	mu            sync.Mutex
	closed        bool
	lastRunID     string
	runs          map[string]*inProcOpenRun
	launchToRun   map[string]string
	receiptLogs   map[string]*inProcSharedReceiptLog
	closingRunsWG sync.WaitGroup
}

var _ GatewayClient = (*inProcessGatewayClient)(nil)

func newInProcessGatewayClient(factory mcpgw.ResolverFactory, defaultBinding json.RawMessage, opts ...mcpgw.ServerOption) (*inProcessGatewayClient, error) {
	if factory == nil {
		return nil, errors.New("wf: nil MCP gateway ResolverFactory")
	}
	var canonDefault []byte
	var clonedBinding json.RawMessage
	if !isNullOrWhitespaceBinding(defaultBinding) {
		var err error
		canonDefault, err = form.CanonicalJSON(defaultBinding)
		if err != nil {
			return nil, fmt.Errorf("wf: invalid MCP gateway binding JSON: %w", err)
		}
		clonedBinding = slices.Clone(defaultBinding)
	}
	return &inProcessGatewayClient{
		factory:        factory,
		defaultBinding: clonedBinding,
		canonDefault:   canonDefault,
		serverOpts:     slices.Clone(opts),
		runs:           make(map[string]*inProcOpenRun),
		launchToRun:    make(map[string]string),
		receiptLogs:    make(map[string]*inProcSharedReceiptLog),
	}, nil
}

func (c *inProcessGatewayClient) acquireReceiptLogLocked(path string) (*mcpgw.ReceiptLog, error) {
	cleanPath := filepath.Clean(path)
	if existing, ok := c.receiptLogs[cleanPath]; ok {
		existing.refs++
		return existing.log, nil
	}
	rlog, err := mcpgw.OpenReceiptLog(cleanPath)
	if err != nil {
		return nil, err
	}
	c.receiptLogs[cleanPath] = &inProcSharedReceiptLog{
		log:  rlog,
		refs: 1,
	}
	return rlog, nil
}

func (c *inProcessGatewayClient) releaseReceiptLogLocked(path string) *mcpgw.ReceiptLog {
	if path == "" {
		return nil
	}
	cleanPath := filepath.Clean(path)
	shared, ok := c.receiptLogs[cleanPath]
	if !ok {
		return nil
	}
	shared.refs--
	if shared.refs > 0 {
		return nil
	}
	delete(c.receiptLogs, cleanPath)
	return shared.log
}

func composeGatewayHooks(primary, secondary mcpgw.Hooks) mcpgw.Hooks {
	return mcpgw.Hooks{
		OnInventory: func(r mcpgw.InventoryReceipt) error {
			if primary.OnInventory != nil {
				if err := primary.OnInventory(r); err != nil {
					return err
				}
			}
			if secondary.OnInventory != nil {
				return secondary.OnInventory(r)
			}
			return nil
		},
		OnCallComplete: func(r mcpgw.CallReceipt) error {
			if primary.OnCallComplete != nil {
				if err := primary.OnCallComplete(r); err != nil {
					return err
				}
			}
			if secondary.OnCallComplete != nil {
				return secondary.OnCallComplete(r)
			}
			return nil
		},
		OnLaunchRevoked: func(launchID, reason string) {
			if primary.OnLaunchRevoked != nil {
				primary.OnLaunchRevoked(launchID, reason)
			}
			if secondary.OnLaunchRevoked != nil {
				secondary.OnLaunchRevoked(launchID, reason)
			}
		},
	}
}

func (c *inProcessGatewayClient) OpenRun(ctx context.Context, ref mcpgw.RunRef) (string, error) {
	if ref.RunID == "" {
		return "", errors.New("wf: empty RunRef.RunID")
	}
	effectiveRef := ref
	if effectiveRef.RunDir == "" && effectiveRef.StateDir != "" {
		effectiveRef.RunDir = filepath.Join(effectiveRef.StateDir, "runs", effectiveRef.RunID)
	}
	canonBinding := []byte("null")
	if isNullOrWhitespaceBinding(effectiveRef.Binding) {
		if len(c.canonDefault) > 0 {
			effectiveRef.Binding = slices.Clone(c.defaultBinding)
			canonBinding = slices.Clone(c.canonDefault)
		}
	} else {
		var err error
		canonBinding, err = form.CanonicalJSON(effectiveRef.Binding)
		if err != nil {
			return "", fmt.Errorf("wf: invalid RunRef.Binding JSON: %w", err)
		}
	}
	bindingDigest, err := ComputeGatewayBindingDigest(effectiveRef.Required, json.RawMessage(canonBinding))
	if err != nil {
		return "", err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return "", errors.New("wf: in-process MCP gateway is closed")
	}
	if existing, ok := c.runs[effectiveRef.RunID]; ok {
		conflict := existing.conflictsWith(ref, effectiveRef, canonBinding)
		digest := existing.bindingDigest
		if !conflict {
			c.lastRunID = effectiveRef.RunID
		}
		c.mu.Unlock()
		if conflict {
			return "", fmt.Errorf("%w: %w", ErrGatewayBindingChanged, mcpgw.ErrRunBindingConflict)
		}
		return digest, nil
	}
	c.mu.Unlock()

	resolver, err := c.factory.OpenRun(ctx, effectiveRef)
	if err != nil {
		return "", err
	}

	receiptBaseDir := effectiveRef.RunDir
	if receiptBaseDir == "" {
		receiptBaseDir = effectiveRef.StateDir
	}
	var receiptPath string
	if receiptBaseDir != "" {
		receiptPath = filepath.Clean(mcpGatewayReceiptsPath(receiptBaseDir))
	}

	var baseCfg mcpgw.ServerConfig
	for _, opt := range c.serverOpts {
		if opt != nil {
			opt(&baseCfg)
		}
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = resolver.Close(ctx)
		return "", errors.New("wf: in-process MCP gateway is closed")
	}
	if existing, ok := c.runs[effectiveRef.RunID]; ok {
		conflict := existing.conflictsWith(ref, effectiveRef, canonBinding)
		digest := existing.bindingDigest
		if !conflict {
			c.lastRunID = effectiveRef.RunID
		}
		c.mu.Unlock()
		_ = resolver.Close(ctx)
		if conflict {
			return "", fmt.Errorf("%w: %w", ErrGatewayBindingChanged, mcpgw.ErrRunBindingConflict)
		}
		return digest, nil
	}
	var rlog *mcpgw.ReceiptLog
	if receiptPath != "" {
		rlog, err = c.acquireReceiptLogLocked(receiptPath)
		if err != nil {
			c.mu.Unlock()
			_ = resolver.Close(ctx)
			return "", err
		}
	}
	c.mu.Unlock()

	releaseAcquiredLog := func() {
		if receiptPath == "" {
			return
		}
		c.mu.Lock()
		toClose := c.releaseReceiptLogLocked(receiptPath)
		c.mu.Unlock()
		if toClose != nil {
			_ = toClose.Close()
		}
	}

	var logHooks mcpgw.Hooks
	if rlog != nil {
		logHooks = rlog.Hooks()
	}
	combined := composeGatewayHooks(baseCfg.Hooks, logHooks)
	runOpts := make([]mcpgw.ServerOption, 0, len(c.serverOpts)+2)
	runOpts = append(runOpts, c.serverOpts...)
	runOpts = append(runOpts, mcpgw.WithListenAddr("127.0.0.1:0"), mcpgw.WithHooks(combined))

	srv, err := mcpgw.NewServer(resolver, runOpts...)
	if err != nil {
		releaseAcquiredLog()
		_ = resolver.Close(ctx)
		return "", err
	}
	if err := srv.Start(ctx); err != nil {
		_ = srv.Close(ctx)
		releaseAcquiredLog()
		return "", err
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = srv.Close(ctx)
		releaseAcquiredLog()
		return "", errors.New("wf: in-process MCP gateway is closed")
	}
	if existing, ok := c.runs[effectiveRef.RunID]; ok {
		conflict := existing.conflictsWith(ref, effectiveRef, canonBinding)
		digest := existing.bindingDigest
		if !conflict {
			c.lastRunID = effectiveRef.RunID
		}
		c.mu.Unlock()
		_ = srv.Close(ctx)
		releaseAcquiredLog()
		if conflict {
			return "", fmt.Errorf("%w: %w", ErrGatewayBindingChanged, mcpgw.ErrRunBindingConflict)
		}
		return digest, nil
	}
	c.runs[effectiveRef.RunID] = &inProcOpenRun{
		runID:         effectiveRef.RunID,
		stateDir:      effectiveRef.StateDir,
		runDir:        effectiveRef.RunDir,
		required:      effectiveRef.Required,
		canonBinding:  canonBinding,
		bindingDigest: bindingDigest,
		receiptPath:   receiptPath,
		server:        srv,
	}
	c.lastRunID = effectiveRef.RunID
	c.mu.Unlock()
	return bindingDigest, nil
}

func (c *inProcessGatewayClient) CloseRun(ctx context.Context, runID string) error {
	if runID == "" {
		return errors.New("wf: empty runID in CloseRun")
	}
	c.mu.Lock()
	entry, ok := c.runs[runID]
	if ok {
		delete(c.runs, runID)
		for lid, rid := range c.launchToRun {
			if rid == runID {
				delete(c.launchToRun, lid)
			}
		}
		if c.lastRunID == runID {
			c.lastRunID = ""
			for rem := range c.runs {
				c.lastRunID = rem
				break
			}
		}
		c.closingRunsWG.Add(1)
	}
	c.mu.Unlock()
	if !ok {
		return nil
	}
	defer c.closingRunsWG.Done()
	srvErr := entry.server.Close(ctx)
	c.mu.Lock()
	logToClose := c.releaseReceiptLogLocked(entry.receiptPath)
	c.mu.Unlock()
	var logErr error
	if logToClose != nil {
		logErr = logToClose.Close()
	}
	if srvErr != nil {
		return srvErr
	}
	return logErr
}

func (c *inProcessGatewayClient) resolveEntryLocked(ctx context.Context, metaRunID string) (*inProcOpenRun, error) {
	if c.closed {
		return nil, errors.New("wf: in-process MCP gateway is closed")
	}
	runID := metaRunID
	if runID == "" {
		runID = gatewayRunIDFromContext(ctx)
	}
	if runID == "" {
		runID = c.lastRunID
	}
	if runID == "" {
		return nil, errors.New("wf: MCP gateway run is not open")
	}
	entry := c.runs[runID]
	if entry == nil {
		return nil, fmt.Errorf("wf: MCP gateway run %q is not open", runID)
	}
	return entry, nil
}

func (c *inProcessGatewayClient) PreviewCatalog(ctx context.Context, meta mcpgw.LaunchMeta, filter mcpgw.ToolFilter) (string, []string, error) {
	c.mu.Lock()
	entry, err := c.resolveEntryLocked(ctx, meta.RunID)
	c.mu.Unlock()
	if err != nil {
		return "", nil, err
	}
	if meta.RunID == "" {
		meta.RunID = entry.runID
	}
	return entry.server.PreviewCatalog(ctx, meta, filter)
}

func (c *inProcessGatewayClient) RegisterLaunch(ctx context.Context, meta mcpgw.LaunchMeta, filter mcpgw.ToolFilter) (mcpgw.LaunchRegistration, error) {
	c.mu.Lock()
	entry, err := c.resolveEntryLocked(ctx, meta.RunID)
	c.mu.Unlock()
	if err != nil {
		return mcpgw.LaunchRegistration{}, err
	}
	if meta.RunID == "" {
		meta.RunID = entry.runID
	}
	reg, err := entry.server.RegisterLaunch(ctx, meta, filter)
	if err != nil {
		return mcpgw.LaunchRegistration{}, err
	}
	c.mu.Lock()
	if c.closed || c.runs[entry.runID] != entry {
		c.mu.Unlock()
		_ = entry.server.RevokeLaunch(reg.LaunchID, "run closed during registration")
		return mcpgw.LaunchRegistration{}, errors.New("wf: MCP gateway run closed during registration")
	}
	c.launchToRun[reg.LaunchID] = entry.runID
	c.mu.Unlock()
	return reg, nil
}

func (c *inProcessGatewayClient) RevokeLaunch(ctx context.Context, launchID string, reason string) error {
	if launchID == "" {
		return errors.New("wf: empty launchID")
	}
	c.mu.Lock()
	runID := c.launchToRun[launchID]
	if runID == "" {
		runID = gatewayRunIDFromContext(ctx)
	}
	if runID == "" {
		runID = c.lastRunID
	}
	delete(c.launchToRun, launchID)
	entry := c.runs[runID]
	c.mu.Unlock()
	if entry == nil {
		return nil
	}
	return entry.server.RevokeLaunch(launchID, reason)
}

func (c *inProcessGatewayClient) Healthy(ctx context.Context) (mcpgw.GatewayHealth, error) {
	runID := gatewayRunIDFromContext(ctx)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return mcpgw.GatewayHealth{}, errors.New("wf: in-process MCP gateway is closed")
	}
	if runID != "" {
		entry := c.runs[runID]
		c.mu.Unlock()
		if entry == nil {
			return mcpgw.GatewayHealth{RunOpen: false, ActiveLaunches: 0}, nil
		}
		ids := entry.server.ActiveLaunchIDs()
		return mcpgw.GatewayHealth{
			RunOpen:         true,
			ActiveLaunches:  len(ids),
			ActiveLaunchIDs: ids,
		}, nil
	}
	entries := make([]*inProcOpenRun, 0, len(c.runs))
	for _, entry := range c.runs {
		entries = append(entries, entry)
	}
	c.mu.Unlock()

	active := 0
	var activeIDs []string
	for _, entry := range entries {
		ids := entry.server.ActiveLaunchIDs()
		active += len(ids)
		activeIDs = append(activeIDs, ids...)
	}
	if len(activeIDs) > 1 {
		slices.Sort(activeIDs)
	}
	return mcpgw.GatewayHealth{
		RunOpen:         len(entries) > 0,
		ActiveLaunches:  active,
		ActiveLaunchIDs: activeIDs,
	}, nil
}

func (c *inProcessGatewayClient) Close(ctx context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	entries := make([]*inProcOpenRun, 0, len(c.runs))
	for _, entry := range c.runs {
		entries = append(entries, entry)
	}
	clear(c.runs)
	clear(c.launchToRun)
	c.lastRunID = ""
	c.mu.Unlock()

	var firstErr error
	for _, entry := range entries {
		if err := entry.server.Close(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
		c.mu.Lock()
		logToClose := c.releaseReceiptLogLocked(entry.receiptPath)
		c.mu.Unlock()
		if logToClose != nil {
			if err := logToClose.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	c.closingRunsWG.Wait()
	return firstErr
}
