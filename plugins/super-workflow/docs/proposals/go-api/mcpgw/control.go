package mcpgw

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/internal/safefs"
)

// ControlFile is the 0600 JSON discovery descriptor written by an external
// gateway serve host and read by short-lived workflow CLI commands.
type ControlFile struct {
	Endpoint   string `json:"endpoint"`
	AdminToken string `json:"adminToken"`
	DefName    string `json:"defName,omitempty"`
	PID        int    `json:"pid,omitempty"`
}

// WriteControlFile atomically writes cf as 0600 JSON to path (creating parent
// directories with mode 0700) without following symlinks.
func WriteControlFile(path string, cf ControlFile) error {
	if path == "" {
		return errors.New("mcpgw: empty control file path")
	}
	if err := form.CheckMCPGatewayToken(cf.AdminToken); err != nil {
		return fmt.Errorf("%w: invalid admin token: %w", ErrUnauthorized, err)
	}
	raw, err := json.MarshalIndent(cf, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return safefs.WriteFileAtomic(mcpgwAnchor(path), path, raw, 0o600, 0o700, true)
}

// ReadControlFile reads and validates a ControlFile JSON descriptor from path.
func ReadControlFile(path string) (ControlFile, error) {
	raw, err := safefs.ReadFileNoFollow(mcpgwAnchor(path), path)
	if err != nil {
		return ControlFile{}, err
	}
	var cf ControlFile
	if err := json.Unmarshal(raw, &cf); err != nil {
		return ControlFile{}, err
	}
	if cf.Endpoint == "" {
		return ControlFile{}, errors.New("mcpgw: control file missing endpoint")
	}
	if err := form.CheckMCPGatewayToken(cf.AdminToken); err != nil {
		return ControlFile{}, fmt.Errorf("%w: invalid control file admin token: %w", ErrUnauthorized, err)
	}
	return cf, nil
}

// ControlServerConfig configures a multi-run loopback ControlServer hosting
// both /_control/v1/... admin routes and multiplexed /mcp/... launch routes.
type ControlServerConfig struct {
	AdminToken         string
	Factory            ResolverFactory
	ListenAddr         string
	DefaultBinding     json.RawMessage
	DefaultStateDir    string
	ReceiptsDir        string
	InventoryProofMode os.FileMode
	ServerOptions      []ServerOption
}

type sharedReceiptLog struct {
	log  *ReceiptLog
	refs int
}

type openRunEntry struct {
	runID         string
	stateDir      string
	runDir        string
	required      bool
	canonBinding  []byte
	bindingDigest string
	receiptPath   string
	server        *GatewayServer
}

func (e *openRunEntry) conflictsWith(rawRef, effectiveRef RunRef, canonBinding []byte) bool {
	if !bytes.Equal(e.canonBinding, canonBinding) || e.required != effectiveRef.Required {
		return true
	}
	if e.stateDir == "" && effectiveRef.StateDir != "" {
		return true
	}
	if rawRef.StateDir != "" && filepath.Clean(e.stateDir) != filepath.Clean(rawRef.StateDir) {
		return true
	}
	if e.runDir == "" && effectiveRef.RunDir != "" {
		return true
	}
	if rawRef.RunDir != "" && filepath.Clean(e.runDir) != filepath.Clean(rawRef.RunDir) {
		return true
	}
	return false
}

// ControlServer hosts an authenticated loopback HTTP control plane at
// /_control/v1/... alongside multiplexed per-run /mcp/{token}/{server} routes.
type ControlServer struct {
	cfg            ControlServerConfig
	instanceID     string
	canonDefault   []byte
	handler        http.Handler
	controlMux     *http.ServeMux
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc

	mu          sync.Mutex
	ln          net.Listener
	httpSrv     *http.Server
	boundAddr   string
	boundPort   int
	started     bool
	closing     bool
	closed      bool
	serveDoneCh chan struct{}

	runs          map[string]*openRunEntry
	tokenToRun    map[string]string
	launchToRun   map[string]string
	receiptLogs   map[string]*sharedReceiptLog
	closingRunsWG sync.WaitGroup
}

// NewControlServer validates cfg and constructs a multi-run ControlServer.
func NewControlServer(cfg ControlServerConfig) (*ControlServer, error) {
	if err := form.CheckMCPGatewayToken(cfg.AdminToken); err != nil {
		return nil, fmt.Errorf("%w: invalid AdminToken: %w", ErrUnauthorized, err)
	}
	if cfg.Factory == nil {
		return nil, errors.New("mcpgw: nil ControlServerConfig.Factory")
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	checkedAddr, err := validateLoopbackListenAddr(cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	cfg.ListenAddr = checkedAddr

	var canonDefault []byte
	if !isEmptyOrNullJSON(cfg.DefaultBinding) {
		canonDefault, err = form.CanonicalJSON(cfg.DefaultBinding)
		if err != nil {
			return nil, fmt.Errorf("mcpgw: invalid DefaultBinding JSON: %w", err)
		}
		cfg.DefaultBinding = slices.Clone(cfg.DefaultBinding)
	}
	cfg.ServerOptions = slices.Clone(cfg.ServerOptions)
	instID, err := MintToken()
	if err != nil {
		return nil, err
	}

	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())
	cs := &ControlServer{
		cfg:            cfg,
		instanceID:     instID,
		canonDefault:   canonDefault,
		shutdownCtx:    shutdownCtx,
		shutdownCancel: shutdownCancel,
		runs:           make(map[string]*openRunEntry),
		tokenToRun:     make(map[string]string),
		launchToRun:    make(map[string]string),
		receiptLogs:    make(map[string]*sharedReceiptLog),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/_control/v1/health", cs.withAdminAuth(http.MethodGet, cs.handleHealth))
	mux.HandleFunc("/_control/v1/open-run", cs.withAdminAuth(http.MethodPost, cs.handleOpenRun))
	mux.HandleFunc("/_control/v1/close-run", cs.withAdminAuth(http.MethodPost, cs.handleCloseRun))
	mux.HandleFunc("/_control/v1/preview-catalog", cs.withAdminAuth(http.MethodPost, cs.handlePreviewCatalog))
	mux.HandleFunc("/_control/v1/register-launch", cs.withAdminAuth(http.MethodPost, cs.handleRegisterLaunch))
	mux.HandleFunc("/_control/v1/revoke-launch", cs.withAdminAuth(http.MethodPost, cs.handleRevokeLaunch))
	mux.HandleFunc("/_control/", cs.handleUnknownControl)
	cs.controlMux = mux
	cs.handler = http.HandlerFunc(cs.serveHTTP)
	return cs, nil
}

// Handler returns the unified HTTP handler multiplexing /mcp/... and /_control/v1/...
func (cs *ControlServer) Handler() http.Handler {
	return cs.handler
}

// Addr returns the bound loopback host:port once started, or "" before Start.
func (cs *ControlServer) Addr() string {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.boundAddr
}

// InstanceID returns the 128-bit hex instance identifier minted for this ControlServer.
func (cs *ControlServer) InstanceID() string {
	return cs.instanceID
}

func (cs *ControlServer) listenPort() int {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.boundPort
}

// Start binds the configured loopback TCP address and serves control + MCP routes.
func (cs *ControlServer) Start(ctx context.Context) error {
	checkedAddr, err := validateLoopbackListenAddr(cs.cfg.ListenAddr)
	if err != nil {
		return err
	}

	cs.mu.Lock()
	if cs.closed || cs.closing {
		cs.mu.Unlock()
		return errors.New("mcpgw: control server is closed")
	}
	if cs.started {
		cs.mu.Unlock()
		return errors.New("mcpgw: control server already started")
	}
	cs.mu.Unlock()

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", checkedAddr)
	if err != nil {
		return err
	}
	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok || !tcpAddr.IP.IsLoopback() {
		_ = ln.Close()
		return fmt.Errorf("%w: bound %v", ErrNonLoopbackAddr, ln.Addr())
	}

	httpSrv := &http.Server{
		Handler:           cs.handler,
		ReadHeaderTimeout: 30 * time.Second,
	}
	doneCh := make(chan struct{})

	cs.mu.Lock()
	if cs.closed || cs.closing || cs.started {
		cs.mu.Unlock()
		_ = ln.Close()
		return errors.New("mcpgw: control server state changed during start")
	}
	cs.ln = ln
	cs.httpSrv = httpSrv
	cs.boundAddr = tcpAddr.String()
	cs.boundPort = tcpAddr.Port
	cs.started = true
	cs.serveDoneCh = doneCh
	for _, entry := range cs.runs {
		entry.server.setExternalAddr(cs.boundAddr, cs.boundPort)
	}
	cs.mu.Unlock()

	go func() {
		defer close(doneCh)
		_ = httpSrv.Serve(ln)
	}()
	return nil
}

func (cs *ControlServer) checkAdminToken(r *http.Request) bool {
	var dummy [32]byte
	tok, ok := form.ParseBearerToken(r.Header.Get("Authorization"))
	if !ok || form.CheckMCPGatewayToken(tok) != nil {
		_ = subtle.ConstantTimeCompare(dummy[:], dummy[:])
		return false
	}
	return subtle.ConstantTimeCompare([]byte(tok), []byte(cs.cfg.AdminToken)) == 1
}

func (cs *ControlServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	port := cs.listenPort()
	if err := form.CheckLoopbackHost(r.Host, port); err != nil {
		http.Error(w, "forbidden host", http.StatusForbidden)
		return
	}
	if err := form.CheckLoopbackOrigin(r.Header.Get("Origin")); err != nil {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}

	path := r.URL.Path
	if path == form.MCPGatewayLivePath {
		if r.URL.RawPath != "" && r.URL.RawPath != r.URL.Path {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		launchID := q.Get("launchId")
		instanceID := q.Get("instanceId")
		var dummy [32]byte
		live := false
		if launchID != "" && form.CheckMCPGatewayToken(instanceID) == nil &&
			subtle.ConstantTimeCompare([]byte(cs.instanceID), []byte(instanceID)) == 1 {
			cs.mu.Lock()
			var srv *GatewayServer
			if !cs.closed && !cs.closing {
				if runID := cs.launchToRun[launchID]; runID != "" {
					if entry := cs.runs[runID]; entry != nil {
						srv = entry.server
					}
				}
			}
			cs.mu.Unlock()
			if srv != nil {
				live = srv.IsLaunchLive(launchID, instanceID)
			}
		} else {
			_ = subtle.ConstantTimeCompare(dummy[:], dummy[:])
		}
		writeControlJSON(w, http.StatusOK, LiveProbeResponse{
			Live:       live,
			InstanceID: cs.instanceID,
		})
		return
	}
	if len(path) >= len(mcpPathPrefix) && path[:len(mcpPathPrefix)] == mcpPathPrefix {
		cs.serveMCPRoute(w, r)
		return
	}

	cs.controlMux.ServeHTTP(w, r)
}

func (cs *ControlServer) serveMCPRoute(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawPath != "" && r.URL.RawPath != r.URL.Path {
		http.NotFound(w, r)
		return
	}

	var candidateTok string
	path := r.URL.Path
	if tok, _, ok := form.ParseMCPGatewayPath(path); ok {
		candidateTok = tok
	} else if _, ok := form.ParseMCPGatewayBearerPath(path); ok {
		bTok, bOK := form.ParseBearerToken(r.Header.Get("Authorization"))
		if !bOK {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		candidateTok = bTok
	} else if hasMalformedTokenForServerSegment(path) {
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	} else {
		http.NotFound(w, r)
		return
	}

	var dummy [32]byte
	if form.CheckMCPGatewayToken(candidateTok) != nil {
		_ = subtle.ConstantTimeCompare(dummy[:], dummy[:])
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	candBytes := []byte(candidateTok)

	cs.mu.Lock()
	if cs.closed {
		cs.mu.Unlock()
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	var matchedRunID string
	checked := 0
	for tok, runID := range cs.tokenToRun {
		checked++
		if subtle.ConstantTimeCompare([]byte(tok), candBytes) == 1 {
			matchedRunID = runID
		}
	}
	if checked == 0 {
		_ = subtle.ConstantTimeCompare(candBytes, dummy[:])
	}
	var srv *GatewayServer
	if matchedRunID != "" {
		if entry := cs.runs[matchedRunID]; entry != nil {
			srv = entry.server
		}
	}
	cs.mu.Unlock()

	if srv == nil {
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	srv.Handler().ServeHTTP(w, r)
}

func (cs *ControlServer) handleUnknownControl(w http.ResponseWriter, r *http.Request) {
	if !cs.checkAdminToken(r) {
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	http.NotFound(w, r)
}

func (cs *ControlServer) withAdminAuth(wantMethod string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !cs.checkAdminToken(r) {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		if r.Method != wantMethod {
			w.Header().Set("Allow", wantMethod)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		next(w, r)
	}
}

func writeControlJSON(w http.ResponseWriter, statusCode int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		http.Error(w, "internal encoding error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_, _ = w.Write(raw)
}

func writeControlError(w http.ResponseWriter, statusCode int, msg string) {
	writeControlJSON(w, statusCode, struct {
		Error string `json:"error"`
	}{Error: msg})
}

func readControlJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	reader := http.MaxBytesReader(w, r.Body, defaultMaxBodyBytes)
	defer reader.Close()
	raw, err := io.ReadAll(reader)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeControlError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return false
		}
		writeControlError(w, http.StatusBadRequest, "failed to read request body")
		return false
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		writeControlError(w, http.StatusBadRequest, "invalid JSON request body")
		return false
	}
	return true
}

func computeRunBindingDigest(required bool, canonBinding []byte) (string, error) {
	bRaw := json.RawMessage("null")
	if len(canonBinding) > 0 {
		bRaw = json.RawMessage(canonBinding)
	}
	env, err := json.Marshal(struct {
		Binding               json.RawMessage `json:"binding"`
		ProtocolPolicyVersion int             `json:"protocolPolicyVersion"`
		Required              bool            `json:"required"`
	}{
		Binding:               bRaw,
		ProtocolPolicyVersion: 1,
		Required:              required,
	})
	if err != nil {
		return "", err
	}
	return form.CanonicalJSONDigest(env)
}

func composeHooks(primary, secondary Hooks) Hooks {
	return Hooks{
		OnInventory: func(r InventoryReceipt) error {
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
		OnCallComplete: func(r CallReceipt) error {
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
		OnCallDelivered: func(r DeliveryReceipt) error {
			if primary.OnCallDelivered != nil {
				if err := primary.OnCallDelivered(r); err != nil {
					return err
				}
			}
			if secondary.OnCallDelivered != nil {
				return secondary.OnCallDelivered(r)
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

func (cs *ControlServer) acquireReceiptLogLocked(anchorRoot, path string) (*ReceiptLog, error) {
	cleanPath := filepath.Clean(path)
	if existing, ok := cs.receiptLogs[cleanPath]; ok {
		existing.refs++
		return existing.log, nil
	}
	rlog, err := OpenReceiptLogAnchored(anchorRoot, cleanPath)
	if err != nil {
		return nil, err
	}
	cs.receiptLogs[cleanPath] = &sharedReceiptLog{
		log:  rlog,
		refs: 1,
	}
	return rlog, nil
}

func (cs *ControlServer) releaseReceiptLogLocked(path string) *ReceiptLog {
	if path == "" {
		return nil
	}
	cleanPath := filepath.Clean(path)
	shared, ok := cs.receiptLogs[cleanPath]
	if !ok {
		return nil
	}
	shared.refs--
	if shared.refs > 0 {
		return nil
	}
	delete(cs.receiptLogs, cleanPath)
	return shared.log
}

func (cs *ControlServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	runID := r.URL.Query().Get("runId")

	cs.mu.Lock()
	var entries []*openRunEntry
	runOpen := false
	if runID != "" {
		if entry, ok := cs.runs[runID]; ok {
			runOpen = true
			entries = []*openRunEntry{entry}
		}
	} else {
		runOpen = len(cs.runs) > 0
		entries = make([]*openRunEntry, 0, len(cs.runs))
		for _, entry := range cs.runs {
			entries = append(entries, entry)
		}
	}
	cs.mu.Unlock()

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
	var baseCfg ServerConfig
	for _, opt := range cs.cfg.ServerOptions {
		if opt != nil {
			opt(&baseCfg)
		}
	}
	callTimeoutMS := max(int64(0), baseCfg.CallTimeout.Milliseconds())
	if len(entries) == 1 {
		callTimeoutMS = max(int64(0), entries[0].server.CallTimeout().Milliseconds())
	}
	writeControlJSON(w, http.StatusOK, GatewayHealth{
		InstanceID:      cs.instanceID,
		RunOpen:         runOpen,
		ActiveLaunches:  active,
		ActiveLaunchIDs: activeIDs,
		CallTimeoutMS:   callTimeoutMS,
	})
}

func (cs *ControlServer) handleOpenRun(w http.ResponseWriter, r *http.Request) {
	var ref RunRef
	if !readControlJSON(w, r, &ref) {
		return
	}
	if ref.RunID == "" {
		writeControlError(w, http.StatusBadRequest, "missing runId")
		return
	}

	effectiveRef := ref
	if effectiveRef.StateDir == "" && cs.cfg.DefaultStateDir != "" {
		effectiveRef.StateDir = cs.cfg.DefaultStateDir
	}
	if effectiveRef.RunDir == "" && effectiveRef.StateDir != "" {
		if !form.IsSafeSinglePathSegment(effectiveRef.RunID) {
			writeControlError(w, http.StatusBadRequest, "invalid runId")
			return
		}
		effectiveRef.RunDir = filepath.Join(effectiveRef.StateDir, "runs", effectiveRef.RunID)
	}
	if cs.cfg.ReceiptsDir != "" && !form.IsSafeSinglePathSegment(effectiveRef.RunID) {
		writeControlError(w, http.StatusBadRequest, "invalid runId")
		return
	}

	canonBinding := []byte("null")
	if isEmptyOrNullJSON(effectiveRef.Binding) {
		if len(cs.canonDefault) > 0 {
			effectiveRef.Binding = slices.Clone(cs.cfg.DefaultBinding)
			canonBinding = slices.Clone(cs.canonDefault)
		}
	} else {
		var err error
		canonBinding, err = form.CanonicalJSON(effectiveRef.Binding)
		if err != nil {
			writeControlError(w, http.StatusBadRequest, "invalid binding JSON")
			return
		}
	}

	bindingDigest, err := computeRunBindingDigest(effectiveRef.Required, canonBinding)
	if err != nil {
		writeControlError(w, http.StatusInternalServerError, "failed to compute binding digest")
		return
	}

	cs.mu.Lock()
	if cs.closed || cs.closing {
		cs.mu.Unlock()
		writeControlError(w, http.StatusServiceUnavailable, "control server is closed")
		return
	}
	if existing, exists := cs.runs[effectiveRef.RunID]; exists {
		conflict := existing.conflictsWith(ref, effectiveRef, canonBinding)
		digest := existing.bindingDigest
		cs.mu.Unlock()
		if conflict {
			writeControlError(w, http.StatusConflict, ErrRunBindingConflict.Error())
			return
		}
		writeControlJSON(w, http.StatusOK, struct {
			RunID         string `json:"runId"`
			BindingDigest string `json:"bindingDigest"`
		}{
			RunID:         effectiveRef.RunID,
			BindingDigest: digest,
		})
		return
	}
	cs.closingRunsWG.Add(1)
	cs.mu.Unlock()
	defer cs.closingRunsWG.Done()

	openCtx, openCancel := context.WithCancel(r.Context())
	stopShutdownWatch := context.AfterFunc(cs.shutdownCtx, openCancel)
	resolver, err := cs.cfg.Factory.OpenRun(openCtx, effectiveRef)
	stopShutdownWatch()
	openCancel()
	if err != nil {
		writeControlError(w, http.StatusInternalServerError, "failed to open run resolver")
		return
	}

	closeUnusedResolver := func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = resolver.Close(cleanupCtx)
	}

	var receiptAnchor, receiptPath string
	if cs.cfg.ReceiptsDir != "" {
		receiptAnchor = filepath.Clean(cs.cfg.ReceiptsDir)
		receiptPath = filepath.Clean(filepath.Join(receiptAnchor, effectiveRef.RunID, "receipts.jsonl"))
	} else {
		receiptBaseDir := effectiveRef.RunDir
		if receiptBaseDir == "" {
			receiptBaseDir = effectiveRef.StateDir
		}
		if receiptBaseDir != "" {
			receiptPath = filepath.Clean(filepath.Join(receiptBaseDir, "mcpgw", "receipts.jsonl"))
			receiptAnchor = safefs.AnchorRoot(receiptPath, effectiveRef.StateDir, effectiveRef.RunDir)
		}
	}

	var proofStore *InventoryProofStore
	if effectiveRef.RunDir != "" {
		invDir := filepath.Join(effectiveRef.RunDir, "mcpgw", "inventory")
		proofStore, err = NewInventoryProofStore(
			safefs.AnchorRoot(invDir, effectiveRef.StateDir, effectiveRef.RunDir),
			invDir,
			cs.cfg.InventoryProofMode,
		)
		if err != nil {
			closeUnusedResolver()
			writeControlError(w, http.StatusInternalServerError, "failed to initialize inventory proof store")
			return
		}
	}

	// Probe base options so we can compose user-configured Hooks with per-run ReceiptLog hooks
	// and remove tokens from ControlServer's route map on RevokeLaunch.
	var baseCfg ServerConfig
	for _, opt := range cs.cfg.ServerOptions {
		if opt != nil {
			opt(&baseCfg)
		}
	}

	cs.mu.Lock()
	if cs.closed || cs.closing {
		cs.mu.Unlock()
		closeUnusedResolver()
		writeControlError(w, http.StatusServiceUnavailable, "control server is closed")
		return
	}
	if existing, exists := cs.runs[effectiveRef.RunID]; exists {
		conflict := existing.conflictsWith(ref, effectiveRef, canonBinding)
		digest := existing.bindingDigest
		cs.mu.Unlock()
		closeUnusedResolver()
		if conflict {
			writeControlError(w, http.StatusConflict, ErrRunBindingConflict.Error())
			return
		}
		writeControlJSON(w, http.StatusOK, struct {
			RunID         string `json:"runId"`
			BindingDigest string `json:"bindingDigest"`
		}{
			RunID:         effectiveRef.RunID,
			BindingDigest: digest,
		})
		return
	}

	var rlog *ReceiptLog
	if receiptPath != "" {
		rlog, err = cs.acquireReceiptLogLocked(receiptAnchor, receiptPath)
		if err != nil {
			cs.mu.Unlock()
			closeUnusedResolver()
			writeControlError(w, http.StatusInternalServerError, "failed to open receipt log")
			return
		}
	}

	var logHooks Hooks
	if rlog != nil || proofStore != nil {
		runID := effectiveRef.RunID
		instID := cs.instanceID
		logHooks = Hooks{
			OnInventory: func(r InventoryReceipt) error {
				if rlog != nil {
					if err := rlog.AppendInventory(r); err != nil {
						return err
					}
				}
				if proofStore != nil {
					if err := proofStore.RecordInventory(r, instID); err != nil {
						return err
					}
				}
				return nil
			},
			OnCallComplete: func(r CallReceipt) error {
				if rlog != nil {
					return rlog.AppendCall(r)
				}
				return nil
			},
			OnCallDelivered: func(r DeliveryReceipt) error {
				if rlog != nil {
					return rlog.AppendDelivery(r)
				}
				return nil
			},
			OnLaunchRevoked: func(launchID, reason string) {
				at := time.Now().UTC()
				if rlog != nil {
					_ = rlog.AppendLaunchEvent(LaunchEventReceipt{
						RunID:      runID,
						LaunchID:   launchID,
						InstanceID: instID,
						Event:      "revoked",
						Reason:     reason,
						At:         at,
					})
				}
				if proofStore != nil {
					_ = proofStore.RecordRevoked(runID, launchID, instID, reason, at)
				}
			},
		}
	}
	combinedHooks := composeHooks(baseCfg.Hooks, logHooks)
	runOpts := make([]ServerOption, 0, len(cs.cfg.ServerOptions)+3)
	runOpts = append(runOpts, cs.cfg.ServerOptions...)
	runOpts = append(runOpts, WithListenAddr("127.0.0.1:0"), withServerInstanceID(cs.instanceID), WithHooks(combinedHooks))

	srv, err := NewServer(resolver, runOpts...)
	if err != nil {
		toClose := cs.releaseReceiptLogLocked(receiptPath)
		cs.mu.Unlock()
		if toClose != nil {
			_ = toClose.Close()
		}
		closeUnusedResolver()
		writeControlError(w, http.StatusInternalServerError, "failed to initialize run server")
		return
	}

	extAddr := cs.boundAddr
	if extAddr == "" {
		extAddr = r.Host
	}
	srv.setExternalAddr(extAddr, cs.boundPort)

	cs.runs[effectiveRef.RunID] = &openRunEntry{
		runID:         effectiveRef.RunID,
		stateDir:      effectiveRef.StateDir,
		runDir:        effectiveRef.RunDir,
		required:      effectiveRef.Required,
		canonBinding:  canonBinding,
		bindingDigest: bindingDigest,
		receiptPath:   receiptPath,
		server:        srv,
	}
	cs.mu.Unlock()

	writeControlJSON(w, http.StatusOK, struct {
		RunID         string `json:"runId"`
		BindingDigest string `json:"bindingDigest"`
	}{
		RunID:         effectiveRef.RunID,
		BindingDigest: bindingDigest,
	})
}

func (cs *ControlServer) handleCloseRun(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RunID string `json:"runId"`
	}
	if !readControlJSON(w, r, &req) {
		return
	}
	if req.RunID == "" {
		writeControlError(w, http.StatusBadRequest, "missing runId")
		return
	}

	cs.mu.Lock()
	entry, exists := cs.runs[req.RunID]
	if exists {
		delete(cs.runs, req.RunID)
		for tok, rid := range cs.tokenToRun {
			if rid == req.RunID {
				delete(cs.tokenToRun, tok)
			}
		}
		for lid, rid := range cs.launchToRun {
			if rid == req.RunID {
				delete(cs.launchToRun, lid)
			}
		}
		cs.closingRunsWG.Add(1)
	}
	cs.mu.Unlock()

	if exists {
		closeErr := entry.server.Close(r.Context())
		releaseLog := func() {
			defer cs.closingRunsWG.Done()
			_ = entry.server.waitOps(context.Background())
			_ = entry.server.waitResolverClosed(context.Background())
			cs.mu.Lock()
			logToClose := cs.releaseReceiptLogLocked(entry.receiptPath)
			cs.mu.Unlock()
			if logToClose != nil {
				_ = logToClose.Close()
			}
		}
		if closeErr == nil {
			releaseLog()
		} else {
			go releaseLog()
		}
	}
	writeControlJSON(w, http.StatusOK, struct {
		RunID  string `json:"runId"`
		Closed bool   `json:"closed"`
	}{
		RunID:  req.RunID,
		Closed: exists,
	})
}

func (cs *ControlServer) handlePreviewCatalog(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RunID  string     `json:"runId"`
		Meta   LaunchMeta `json:"meta"`
		Filter ToolFilter `json:"filter"`
	}
	if !readControlJSON(w, r, &req) {
		return
	}
	runID := req.RunID
	if runID == "" {
		runID = req.Meta.RunID
	}
	if runID == "" {
		writeControlError(w, http.StatusBadRequest, "missing runId")
		return
	}
	if req.Meta.RunID == "" {
		req.Meta.RunID = runID
	}

	cs.mu.Lock()
	entry := cs.runs[runID]
	cs.mu.Unlock()
	if entry == nil {
		writeControlError(w, http.StatusNotFound, "run is not open")
		return
	}

	digest, servers, err := entry.server.PreviewCatalog(r.Context(), req.Meta, req.Filter)
	if err != nil {
		if errors.Is(err, ErrCatalogInvalid) {
			writeControlError(w, http.StatusBadRequest, ErrCatalogInvalid.Error())
			return
		}
		writeControlError(w, http.StatusInternalServerError, "preview catalog failed")
		return
	}

	writeControlJSON(w, http.StatusOK, struct {
		CatalogDigest string   `json:"catalogDigest"`
		Servers       []string `json:"servers,omitempty"`
	}{
		CatalogDigest: digest,
		Servers:       servers,
	})
}

func (cs *ControlServer) handleRegisterLaunch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RunID  string     `json:"runId"`
		Meta   LaunchMeta `json:"meta"`
		Filter ToolFilter `json:"filter"`
	}
	if !readControlJSON(w, r, &req) {
		return
	}
	runID := req.RunID
	if runID == "" {
		runID = req.Meta.RunID
	}
	if runID == "" {
		writeControlError(w, http.StatusBadRequest, "missing runId")
		return
	}
	if req.Meta.LaunchID == "" {
		writeControlError(w, http.StatusBadRequest, "missing meta.launchId")
		return
	}
	if req.Meta.RunID == "" {
		req.Meta.RunID = runID
	}

	cs.mu.Lock()
	entry := cs.runs[runID]
	if entry == nil {
		cs.mu.Unlock()
		writeControlError(w, http.StatusNotFound, "run is not open")
		return
	}
	if _, dup := cs.launchToRun[req.Meta.LaunchID]; dup {
		cs.mu.Unlock()
		writeControlError(w, http.StatusConflict, "launchId is already active")
		return
	}
	if cs.boundAddr == "" && r.Host != "" {
		entry.server.setExternalAddr(r.Host, 0)
	}
	cs.mu.Unlock()

	reg, err := entry.server.RegisterLaunch(r.Context(), req.Meta, req.Filter)
	if err != nil {
		if errors.Is(err, ErrCatalogInvalid) {
			writeControlError(w, http.StatusBadRequest, ErrCatalogInvalid.Error())
			return
		}
		writeControlError(w, http.StatusInternalServerError, "register launch failed")
		return
	}

	cs.mu.Lock()
	if cs.closed || cs.closing || cs.runs[runID] != entry {
		cs.mu.Unlock()
		_ = entry.server.RevokeLaunch(reg.LaunchID, "run closed during registration")
		writeControlError(w, http.StatusNotFound, "run closed during registration")
		return
	}
	if _, dup := cs.launchToRun[reg.LaunchID]; dup {
		cs.mu.Unlock()
		_ = entry.server.RevokeLaunch(reg.LaunchID, "duplicate launchId race")
		writeControlError(w, http.StatusConflict, "launchId is already active")
		return
	}
	cs.tokenToRun[reg.Token] = runID
	cs.launchToRun[reg.LaunchID] = runID
	cs.mu.Unlock()

	writeControlJSON(w, http.StatusOK, reg)
}

func (cs *ControlServer) handleRevokeLaunch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RunID    string `json:"runId"`
		LaunchID string `json:"launchId"`
		Reason   string `json:"reason"`
	}
	if !readControlJSON(w, r, &req) {
		return
	}
	if req.LaunchID == "" {
		writeControlError(w, http.StatusBadRequest, "missing launchId")
		return
	}

	cs.mu.Lock()
	runID := req.RunID
	if mappedRun, ok := cs.launchToRun[req.LaunchID]; ok {
		if runID == "" {
			runID = mappedRun
		}
	}
	var entry *openRunEntry
	if runID != "" {
		entry = cs.runs[runID]
	}
	if entry != nil && (req.RunID == "" || cs.launchToRun[req.LaunchID] == runID) {
		delete(cs.launchToRun, req.LaunchID)
		entry.server.mu.Lock()
		if ls := entry.server.launches[req.LaunchID]; ls != nil {
			delete(cs.tokenToRun, ls.token)
		}
		entry.server.mu.Unlock()
	}
	cs.mu.Unlock()

	if entry != nil {
		_ = entry.server.RevokeLaunch(req.LaunchID, req.Reason)
	}
	writeControlJSON(w, http.StatusOK, struct {
		LaunchID string `json:"launchId"`
		Revoked  bool   `json:"revoked"`
	}{
		LaunchID: req.LaunchID,
		Revoked:  entry != nil,
	})
}

// Close revokes active launches across open runs, shuts down the control plane
// HTTP listener, drains and closes all open per-run gateway servers and resolvers,
// and flushes/closes all open ReceiptLogs.
func (cs *ControlServer) Close(ctx context.Context) error {
	cs.mu.Lock()
	if cs.closed || cs.closing {
		cs.mu.Unlock()
		return nil
	}
	cs.closing = true
	shutdownCancel := cs.shutdownCancel
	httpSrv := cs.httpSrv
	serveDoneCh := cs.serveDoneCh

	entries := make([]*openRunEntry, 0, len(cs.runs))
	for _, entry := range cs.runs {
		entries = append(entries, entry)
	}
	clear(cs.runs)
	clear(cs.tokenToRun)
	clear(cs.launchToRun)
	cs.mu.Unlock()

	if shutdownCancel != nil {
		shutdownCancel()
	}

	// Revoke all active launches and cancel in-flight resolver work before waiting
	// on httpSrv.Shutdown so blocked MCP handlers release promptly.
	for _, entry := range entries {
		entry.server.beginShutdown("control server closed")
	}

	var firstErr error
	if httpSrv != nil {
		if err := httpSrv.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
		if serveDoneCh != nil {
			select {
			case <-serveDoneCh:
			case <-ctx.Done():
				if firstErr == nil {
					firstErr = ctx.Err()
				}
			}
		}
	}

	for _, entry := range entries {
		if err := entry.server.Close(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
		if entry.server.waitOps(ctx) == nil && entry.server.waitResolverClosed(ctx) == nil {
			cs.mu.Lock()
			logToClose := cs.releaseReceiptLogLocked(entry.receiptPath)
			cs.mu.Unlock()
			if logToClose != nil {
				if err := logToClose.Close(); err != nil && firstErr == nil {
					firstErr = err
				}
			}
		} else {
			cs.closingRunsWG.Add(1)
			e := entry
			go func() {
				defer cs.closingRunsWG.Done()
				_ = e.server.waitOps(context.Background())
				_ = e.server.waitResolverClosed(context.Background())
				cs.mu.Lock()
				logToClose := cs.releaseReceiptLogLocked(e.receiptPath)
				cs.mu.Unlock()
				if logToClose != nil {
					_ = logToClose.Close()
				}
			}()
		}
	}

	closingDone := make(chan struct{})
	go func() {
		cs.closingRunsWG.Wait()
		close(closingDone)
	}()
	select {
	case <-closingDone:
	case <-ctx.Done():
		if firstErr == nil {
			firstErr = ctx.Err()
		}
	}

	cs.mu.Lock()
	var remainingLogs []*ReceiptLog
	if len(cs.receiptLogs) > 0 && ctx.Err() == nil {
		for _, shared := range cs.receiptLogs {
			remainingLogs = append(remainingLogs, shared.log)
		}
		clear(cs.receiptLogs)
	}
	cs.closed = true
	cs.closing = false
	cs.mu.Unlock()

	for _, rlog := range remainingLogs {
		if err := rlog.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
