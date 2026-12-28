package mcpgw

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
)

const defaultMaxBodyBytes int64 = 16 << 20 // 16 MiB

// ServerConfig configures a standalone mcpgw Streamable HTTP server.
type ServerConfig struct {
	ListenAddr          string
	PageSize            int
	MaxBodyBytes        int64
	CallTimeout         time.Duration
	ReceiptRedaction    ReceiptRedaction
	ValidateToolInputs  bool
	ValidateToolOutputs bool
	SchemaValidator     func(schema, doc json.RawMessage) error
	Hooks               Hooks
	Logger              func(format string, args ...any)
	instanceID          string
}

// ServerOption mutates ServerConfig prior to Server construction.
type ServerOption func(*ServerConfig)

// WithListenAddr configures the loopback TCP listen address (default "127.0.0.1:0").
func WithListenAddr(addr string) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.ListenAddr = addr
	}
}

// WithPageSize configures the tools/list pagination slice size (<= 0 serves all tools in one page).
func WithPageSize(n int) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.PageSize = n
	}
}

// WithMaxBodyBytes configures the maximum accepted HTTP JSON-RPC request body size in bytes.
func WithMaxBodyBytes(n int64) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.MaxBodyBytes = n
	}
}

// WithCallTimeout configures an optional per-call deadline applied to Resolver.Resolve.
func WithCallTimeout(d time.Duration) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.CallTimeout = d
	}
}

// WithHooks attaches synchronous receipt and revocation lifecycle callbacks.
func WithHooks(hooks Hooks) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.Hooks = hooks
	}
}

// WithLogger configures private server-side diagnostic logging (never echoed to MCP clients).
func WithLogger(fn func(format string, args ...any)) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.Logger = fn
	}
}

// WithReceiptRedaction configures optional redaction of private resolver metadata
// and/or argument and reply digests on persisted CallReceipts.
func WithReceiptRedaction(r ReceiptRedaction) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.ReceiptRedaction = r
	}
}

// WithInstanceID pins the server's 128-bit hex InstanceID (validated by NewServer)
// so multi-run gateway hosts share one process-lifetime instance identity.
func WithInstanceID(id string) ServerOption {
	return func(cfg *ServerConfig) {
		cfg.instanceID = id
	}
}

func withServerInstanceID(id string) ServerOption {
	return WithInstanceID(id)
}

// MintToken generates a cryptographic 128-bit lowercase hex token matching form.MCPGatewayToken.
func MintToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("mcpgw: mint random token: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

func validateLoopbackListenAddr(addr string) (string, error) {
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrNonLoopbackAddr, err)
	}
	if host == "" {
		return "", fmt.Errorf("%w: wildcard host in %q", ErrNonLoopbackAddr, addr)
	}
	portNum, err := strconv.Atoi(port)
	if err != nil || portNum < 0 || portNum > 65535 {
		return "", fmt.Errorf("%w: invalid port in %q", ErrNonLoopbackAddr, addr)
	}
	if ip := net.ParseIP(host); ip != nil {
		if !ip.IsLoopback() {
			return "", fmt.Errorf("%w: %q", ErrNonLoopbackAddr, addr)
		}
		return addr, nil
	}
	if strings.EqualFold(host, "localhost") {
		ips, err := net.LookupIP(host)
		if err != nil || len(ips) == 0 {
			return "", fmt.Errorf("%w: lookup %q: %v", ErrNonLoopbackAddr, host, err)
		}
		for _, ip := range ips {
			if !ip.IsLoopback() {
				return "", fmt.Errorf("%w: %q resolved to non-loopback %s", ErrNonLoopbackAddr, host, ip.String())
			}
		}
		return addr, nil
	}
	return "", fmt.Errorf("%w: %q", ErrNonLoopbackAddr, addr)
}

type inFlightKey struct {
	serverName string
	sessionID  string
	requestID  string
}

type sessionState struct {
	id        string
	createdAt time.Time
}

type sessionListState struct {
	inProgress   bool
	activeCursor string
	nextOffset   int
	pagesServed  int
	completed    bool
	corrupt      bool
}

type launchServerState struct {
	server             Server
	toolMap            map[string]Tool
	inventoryProof     string
	listMu             sync.Mutex
	sessions           map[string]*sessionState
	listBySession      map[string]*sessionListState
	anySessionVerified bool
	inventory          InventoryReceipt
}

type cancelCause struct {
	source CancelSource
	reason string
}

type inFlightCall struct {
	cancel context.CancelFunc
	cause  atomic.Pointer[cancelCause]
}

func (c *inFlightCall) recordCause(src CancelSource, reason string) {
	if c == nil {
		return
	}
	c.cause.CompareAndSwap(nil, &cancelCause{source: src, reason: reason})
}

func (c *inFlightCall) cancelWith(src CancelSource, reason string) {
	if c == nil {
		return
	}
	c.recordCause(src, reason)
	if c.cancel != nil {
		c.cancel()
	}
}

type launchState struct {
	meta            LaunchMeta
	token           string
	catalogDigest   string
	serverOrder     []string
	servers         map[string]*launchServerState
	active          bool
	revokeCtx       context.Context
	revokeCancel    context.CancelFunc
	inFlight        int
	drainedCh       chan struct{}
	inFlightCancels map[inFlightKey]map[uint64]*inFlightCall
	calls           []CallReceipt
	deliveries      []DeliveryReceipt
}

// GatewayServer serves authenticated per-launch MCP Streamable HTTP JSON-RPC 2.0 routes
// over loopback TCP backed by a single Resolver.
type GatewayServer struct {
	cfg          ServerConfig
	instanceID   string
	resolver     Resolver
	handler      http.Handler
	serverCtx    context.Context
	serverCancel context.CancelFunc

	mu                sync.Mutex
	ln                net.Listener
	httpSrv           *http.Server
	boundAddr         string
	boundPort         int
	extAddr           string
	extPort           int
	started           bool
	shuttingDown      bool
	closing           bool
	closed            bool
	opsInFlight       int
	opsDrainedCh      chan struct{}
	nextCallSeq       uint64
	launches          map[string]*launchState
	activeLaunches    map[string]*launchState
	serveDoneCh       chan struct{}
	resolverCloseOnce sync.Once
	resolverCloseErr  error
	resolverDoneCh    chan struct{}
}

// HTTPServer aliases GatewayServer for callers disambiguating against the catalog Server descriptor.
type HTTPServer = GatewayServer

// NewServer constructs a standalone MCP gateway GatewayServer backed by resolver.
func NewServer(resolver Resolver, opts ...ServerOption) (*GatewayServer, error) {
	if resolver == nil {
		return nil, errors.New("mcpgw: nil Resolver")
	}
	cfg := ServerConfig{
		ListenAddr:   "127.0.0.1:0",
		MaxBodyBytes: defaultMaxBodyBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultMaxBodyBytes
	}
	checkedAddr, err := validateLoopbackListenAddr(cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	cfg.ListenAddr = checkedAddr

	instID := cfg.instanceID
	if instID == "" {
		instID, err = MintToken()
		if err != nil {
			return nil, err
		}
	} else if err := form.CheckMCPGatewayToken(instID); err != nil {
		return nil, fmt.Errorf("mcpgw: invalid server instanceId: %w", err)
	}

	serverCtx, serverCancel := context.WithCancel(context.Background())
	closedOps := make(chan struct{})
	close(closedOps)

	s := &GatewayServer{
		cfg:            cfg,
		instanceID:     instID,
		resolver:       resolver,
		serverCtx:      serverCtx,
		serverCancel:   serverCancel,
		opsDrainedCh:   closedOps,
		launches:       make(map[string]*launchState),
		activeLaunches: make(map[string]*launchState),
		resolverDoneCh: make(chan struct{}),
	}
	s.handler = http.HandlerFunc(s.serveHTTP)
	return s, nil
}

func (s *GatewayServer) beginOp(ctx context.Context) (context.Context, context.CancelFunc, bool) {
	s.mu.Lock()
	if s.closed || s.closing || s.shuttingDown {
		s.mu.Unlock()
		return nil, nil, false
	}
	if s.opsInFlight == 0 {
		s.opsDrainedCh = make(chan struct{})
	}
	s.opsInFlight++
	serverCtx := s.serverCtx
	s.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	opCtx, opCancel := context.WithCancel(ctx)
	stopWatch := context.AfterFunc(serverCtx, opCancel)
	cleanup := func() {
		stopWatch()
		opCancel()
	}
	return opCtx, cleanup, true
}

func (s *GatewayServer) endOp() {
	s.mu.Lock()
	s.opsInFlight--
	if s.opsInFlight == 0 {
		close(s.opsDrainedCh)
	}
	s.mu.Unlock()
}

func (s *GatewayServer) waitOps(ctx context.Context) error {
	s.mu.Lock()
	if s.opsInFlight == 0 {
		s.mu.Unlock()
		return nil
	}
	ch := s.opsDrainedCh
	s.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *GatewayServer) beginShutdown(reason string) {
	s.mu.Lock()
	if s.closed || s.shuttingDown {
		s.mu.Unlock()
		return
	}
	s.shuttingDown = true
	activeIDs := make([]string, 0, len(s.activeLaunches))
	var inFlight []*inFlightCall
	for id, ls := range s.activeLaunches {
		activeIDs = append(activeIDs, id)
		for _, bySeq := range ls.inFlightCancels {
			for _, fc := range bySeq {
				fc.recordCause(CancelSourceServerShutdown, reason)
				inFlight = append(inFlight, fc)
			}
		}
	}
	s.mu.Unlock()

	for _, fc := range inFlight {
		fc.cancelWith(CancelSourceServerShutdown, reason)
	}
	s.serverCancel()
	for _, id := range activeIDs {
		_ = s.RevokeLaunch(id, reason)
	}
}

func (s *GatewayServer) logf(format string, args ...any) {
	if s.cfg.Logger != nil {
		s.cfg.Logger(format, args...)
	}
}

func (s *GatewayServer) setExternalAddr(addr string, port int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.extAddr = addr
	s.extPort = port
}

func (s *GatewayServer) effectiveAddrAndPort() (string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.boundAddr != "" {
		return s.boundAddr, s.boundPort
	}
	return s.extAddr, s.extPort
}

// Handler returns the Streamable HTTP JSON-RPC 2.0 handler for this Server.
func (s *GatewayServer) Handler() http.Handler {
	return s.handler
}

// Start binds the configured loopback TCP address and serves HTTP requests in the background.
func (s *GatewayServer) Start(ctx context.Context) error {
	checkedAddr, err := validateLoopbackListenAddr(s.cfg.ListenAddr)
	if err != nil {
		return err
	}

	s.mu.Lock()
	if s.closed || s.closing || s.shuttingDown {
		s.mu.Unlock()
		return errors.New("mcpgw: server is closed")
	}
	if s.started {
		s.mu.Unlock()
		return errors.New("mcpgw: server already started")
	}
	s.mu.Unlock()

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
		Handler:           s.handler,
		ReadHeaderTimeout: 30 * time.Second,
	}
	doneCh := make(chan struct{})

	s.mu.Lock()
	if s.closed || s.closing || s.shuttingDown || s.started {
		s.mu.Unlock()
		_ = ln.Close()
		return errors.New("mcpgw: server state changed during start")
	}
	s.ln = ln
	s.httpSrv = httpSrv
	s.boundAddr = tcpAddr.String()
	s.boundPort = tcpAddr.Port
	s.started = true
	s.serveDoneCh = doneCh
	s.mu.Unlock()

	go func() {
		defer close(doneCh)
		if serveErr := httpSrv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			s.logf("mcpgw: http serve error: %v", serveErr)
		}
	}()
	return nil
}

// Addr returns the bound loopback host:port once started, or "" before Start.
func (s *GatewayServer) Addr() string {
	addr, _ := s.effectiveAddrAndPort()
	return addr
}

// InstanceID returns the 128-bit hex instance identifier minted for this server.
func (s *GatewayServer) InstanceID() string {
	return s.instanceID
}

// CallTimeout returns the configured per-call deadline applied to Resolver.Resolve (0 if none).
func (s *GatewayServer) CallTimeout() time.Duration {
	return s.cfg.CallTimeout
}

// LiveAddr returns the bound loopback TCP host:port when a real TCP listener is
// active (either directly via Start or multiplexed under a started ControlServer),
// or "" for unstarted in-memory Handler tests.
func (s *GatewayServer) LiveAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started && s.boundAddr != "" {
		return s.boundAddr
	}
	if s.extPort > 0 && s.extAddr != "" {
		return s.extAddr
	}
	return ""
}

// IsLaunchLive reports whether instanceID matches this server's InstanceID and
// launchID is currently active on this server.
func (s *GatewayServer) IsLaunchLive(launchID, instanceID string) bool {
	var dummy [32]byte
	if launchID == "" || form.CheckMCPGatewayToken(instanceID) != nil {
		_ = subtle.ConstantTimeCompare(dummy[:], dummy[:])
		return false
	}
	if subtle.ConstantTimeCompare([]byte(s.instanceID), []byte(instanceID)) != 1 {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.closing || s.shuttingDown {
		return false
	}
	ls := s.activeLaunches[launchID]
	return ls != nil && ls.active
}

// URLFor formats the full loopback Streamable HTTP URL for token and serverName.
func (s *GatewayServer) URLFor(token, serverName string) (string, error) {
	p, err := form.FormatMCPGatewayPath(token, serverName)
	if err != nil {
		return "", err
	}
	addr := s.Addr()
	if addr == "" {
		return "", errors.New("mcpgw: server has no bound address")
	}
	return "http://" + addr + p, nil
}

func sortedFilteredServers(filtered []Server) ([]Server, []string) {
	sorted := slices.Clone(filtered)
	slices.SortFunc(sorted, func(a, b Server) int {
		return cmp.Compare(a.Name, b.Name)
	})
	names := make([]string, 0, len(sorted))
	for _, srv := range sorted {
		names = append(names, srv.Name)
	}
	return sorted, names
}

// PreviewCatalog resolves, filters, validates, and digests the tool catalog for
// meta and filter without minting a launch token or registering routes.
func (s *GatewayServer) PreviewCatalog(ctx context.Context, meta LaunchMeta, filter ToolFilter) (catalogDigest string, servers []string, err error) {
	opCtx, opCleanup, ok := s.beginOp(ctx)
	if !ok {
		return "", nil, errors.New("mcpgw: server is closed")
	}
	defer s.endOp()
	defer opCleanup()

	cleanMeta := meta.Clone()
	cleanMeta.ProofSeed = ""
	rawServers, err := s.resolver.Catalog(opCtx, cleanMeta)
	if err != nil {
		return "", nil, err
	}
	filtered, err := FilterCatalog(rawServers, filter)
	if err != nil {
		return "", nil, err
	}
	digest, err := CatalogDigest(filtered)
	if err != nil {
		return "", nil, err
	}
	_, names := sortedFilteredServers(filtered)
	return digest, names, nil
}

// RegisterLaunch resolves and filters the launch's tool catalog, mints a 128-bit
// launch token, binds per-server routes, and returns the LaunchRegistration.
func (s *GatewayServer) RegisterLaunch(ctx context.Context, meta LaunchMeta, filter ToolFilter) (LaunchRegistration, error) {
	if meta.LaunchID == "" {
		return LaunchRegistration{}, errors.New("mcpgw: empty LaunchMeta.LaunchID")
	}
	proofSeed := meta.ProofSeed
	if proofSeed != "" {
		if err := form.CheckMCPGatewayToken(proofSeed); err != nil {
			return LaunchRegistration{}, fmt.Errorf("mcpgw: invalid LaunchMeta.ProofSeed: %w", err)
		}
	}

	opCtx, opCleanup, ok := s.beginOp(ctx)
	if !ok {
		return LaunchRegistration{}, errors.New("mcpgw: server is closed")
	}
	defer s.endOp()
	defer opCleanup()

	s.mu.Lock()
	if _, exists := s.activeLaunches[meta.LaunchID]; exists {
		s.mu.Unlock()
		return LaunchRegistration{}, fmt.Errorf("mcpgw: launch %q is already active", meta.LaunchID)
	}
	s.mu.Unlock()

	cleanMeta := meta.Clone()
	cleanMeta.ProofSeed = ""
	rawServers, err := s.resolver.Catalog(opCtx, cleanMeta)
	if err != nil {
		return LaunchRegistration{}, err
	}
	filtered, err := FilterCatalog(rawServers, filter)
	if err != nil {
		return LaunchRegistration{}, err
	}
	digest, err := CatalogDigest(filtered)
	if err != nil {
		return LaunchRegistration{}, err
	}
	tok, err := MintToken()
	if err != nil {
		return LaunchRegistration{}, err
	}

	sortedServers, serverNames := sortedFilteredServers(filtered)
	srvMap := make(map[string]*launchServerState, len(sortedServers))
	for _, srv := range sortedServers {
		var invProof string
		if proofSeed != "" {
			invProof, err = DeriveServerInventoryProof(proofSeed, srv.Name)
			if err != nil {
				return LaunchRegistration{}, err
			}
		}
		tMap := make(map[string]Tool, len(srv.Tools))
		for _, tl := range srv.Tools {
			tMap[tl.Name] = tl
		}
		srvMap[srv.Name] = &launchServerState{
			server:         srv,
			toolMap:        tMap,
			inventoryProof: invProof,
			sessions:       make(map[string]*sessionState),
			listBySession:  make(map[string]*sessionListState),
			inventory: InventoryReceipt{
				RunID:         cleanMeta.RunID,
				LaunchID:      cleanMeta.LaunchID,
				Server:        srv.Name,
				CatalogDigest: digest,
				ToolCount:     len(srv.Tools),
				Status:        InventoryPending,
			},
		}
	}

	revokeCtx, revokeCancel := context.WithCancel(context.Background())
	closedDrain := make(chan struct{})
	close(closedDrain)

	ls := &launchState{
		meta:            cleanMeta,
		token:           tok,
		catalogDigest:   digest,
		serverOrder:     serverNames,
		servers:         srvMap,
		active:          true,
		revokeCtx:       revokeCtx,
		revokeCancel:    revokeCancel,
		drainedCh:       closedDrain,
		inFlightCancels: make(map[inFlightKey]map[uint64]*inFlightCall),
	}

	s.mu.Lock()
	if s.closed || s.closing || s.shuttingDown {
		s.mu.Unlock()
		revokeCancel()
		return LaunchRegistration{}, errors.New("mcpgw: server is closed")
	}
	if _, exists := s.activeLaunches[cleanMeta.LaunchID]; exists {
		s.mu.Unlock()
		revokeCancel()
		return LaunchRegistration{}, fmt.Errorf("mcpgw: launch %q is already active", cleanMeta.LaunchID)
	}
	s.launches[cleanMeta.LaunchID] = ls
	s.activeLaunches[cleanMeta.LaunchID] = ls
	addr := s.boundAddr
	if addr == "" {
		addr = s.extAddr
	}
	s.mu.Unlock()

	var serverURLs map[string]string
	if len(serverNames) > 0 && addr != "" {
		serverURLs = make(map[string]string, len(serverNames))
		for _, name := range serverNames {
			p, err := form.FormatMCPGatewayPath(tok, name)
			if err != nil {
				_ = s.RevokeLaunch(meta.LaunchID, "url-format-error")
				return LaunchRegistration{}, err
			}
			serverURLs[name] = "http://" + addr + p
		}
	}

	return LaunchRegistration{
		LaunchID:      meta.LaunchID,
		InstanceID:    s.instanceID,
		LiveAddr:      s.LiveAddr(),
		Token:         tok,
		CatalogDigest: digest,
		Servers:       slices.Clone(serverNames),
		ServerURLs:    serverURLs,
	}, nil
}

// ActiveLaunches returns the number of currently active (non-revoked) launches.
func (s *GatewayServer) ActiveLaunches() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.activeLaunches)
}

// ActiveLaunchIDs returns a sorted snapshot of currently active (non-revoked) launch IDs.
func (s *GatewayServer) ActiveLaunchIDs() []string {
	s.mu.Lock()
	if len(s.activeLaunches) == 0 {
		s.mu.Unlock()
		return nil
	}
	ids := make([]string, 0, len(s.activeLaunches))
	for id := range s.activeLaunches {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	slices.Sort(ids)
	return ids
}

// RevokeLaunch immediately deactivates launchID's token and sessions, cancels
// any in-flight Resolver.Resolve calls for launchID, and invokes Hooks.OnLaunchRevoked.
// Revoking an already-revoked or unknown launchID is a no-op returning nil.
func (s *GatewayServer) RevokeLaunch(launchID, reason string) error {
	if launchID == "" {
		return errors.New("mcpgw: empty launchID")
	}

	s.mu.Lock()
	ls := s.activeLaunches[launchID]
	if ls == nil || !ls.active {
		s.mu.Unlock()
		return nil
	}
	ls.active = false
	delete(s.activeLaunches, launchID)
	for _, srvState := range ls.servers {
		clear(srvState.sessions)
		srvState.sessions = nil
		clear(srvState.listBySession)
		srvState.listBySession = nil
		clear(srvState.toolMap)
		srvState.toolMap = nil
		srvState.server.Tools = nil
	}
	var cancels []*inFlightCall
	for _, bySeq := range ls.inFlightCancels {
		for _, fc := range bySeq {
			fc.recordCause(CancelSourceLaunchRevoked, reason)
			cancels = append(cancels, fc)
		}
	}
	revokeCancel := ls.revokeCancel
	s.mu.Unlock()

	revokeCancel()
	for _, fc := range cancels {
		fc.cancelWith(CancelSourceLaunchRevoked, reason)
	}
	if s.cfg.Hooks.OnLaunchRevoked != nil {
		s.cfg.Hooks.OnLaunchRevoked(launchID, reason)
	}
	return nil
}

// WaitCalls blocks until all in-flight tools/call invocations for launchID
// finish or ctx expires.
func (s *GatewayServer) WaitCalls(ctx context.Context, launchID string) error {
	s.mu.Lock()
	ls := s.launches[launchID]
	if ls == nil || ls.inFlight == 0 {
		s.mu.Unlock()
		return nil
	}
	ch := ls.drainedCh
	s.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// LaunchInventory returns a snapshot of the per-server tools/list InventoryReceipts
// recorded for launchID, ordered by server name.
func (s *GatewayServer) LaunchInventory(launchID string) []InventoryReceipt {
	s.mu.Lock()
	defer s.mu.Unlock()
	ls := s.launches[launchID]
	if ls == nil {
		return nil
	}
	out := make([]InventoryReceipt, 0, len(ls.serverOrder))
	for _, name := range ls.serverOrder {
		if srvState, ok := ls.servers[name]; ok {
			out = append(out, srvState.inventory)
		}
	}
	return out
}

// LaunchCalls returns a snapshot of all tools/call CallReceipts recorded for launchID
// in completion order.
func (s *GatewayServer) LaunchCalls(launchID string) []CallReceipt {
	s.mu.Lock()
	defer s.mu.Unlock()
	ls := s.launches[launchID]
	if ls == nil || len(ls.calls) == 0 {
		return nil
	}
	out := make([]CallReceipt, len(ls.calls))
	for i, c := range ls.calls {
		cp := c
		cp.Meta = maps.Clone(c.Meta)
		out[i] = cp
	}
	return out
}

// LaunchDeliveries returns a snapshot of all post-write DeliveryReceipts
// recorded for launchID in delivery order.
func (s *GatewayServer) LaunchDeliveries(launchID string) []DeliveryReceipt {
	s.mu.Lock()
	defer s.mu.Unlock()
	ls := s.launches[launchID]
	if ls == nil || len(ls.deliveries) == 0 {
		return nil
	}
	return slices.Clone(ls.deliveries)
}

// lookupActiveLaunchByToken finds the active launch matching candidateToken
// using constant-time byte comparisons across all active launches.
func (s *GatewayServer) lookupActiveLaunchByToken(candidateToken string) (*launchState, bool) {
	var dummy [32]byte
	if form.CheckMCPGatewayToken(candidateToken) != nil {
		_ = subtle.ConstantTimeCompare(dummy[:], dummy[:])
		return nil, false
	}
	candBytes := []byte(candidateToken)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.closing || s.shuttingDown {
		_ = subtle.ConstantTimeCompare(candBytes, dummy[:])
		return nil, false
	}
	var matched *launchState
	checked := 0
	for _, ls := range s.activeLaunches {
		checked++
		if subtle.ConstantTimeCompare([]byte(ls.token), candBytes) == 1 {
			matched = ls
		}
	}
	if checked == 0 {
		_ = subtle.ConstantTimeCompare(candBytes, dummy[:])
	}
	return matched, matched != nil
}

func (s *GatewayServer) closeResolver(ctx context.Context) error {
	s.resolverCloseOnce.Do(func() {
		s.resolverCloseErr = s.resolver.Close(ctx)
		s.mu.Lock()
		s.closed = true
		s.closing = false
		s.mu.Unlock()
		close(s.resolverDoneCh)
	})
	return s.resolverCloseErr
}

func (s *GatewayServer) waitResolverClosed(ctx context.Context) error {
	select {
	case <-s.resolverDoneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close revokes all remaining active launches, shuts down the loopback HTTP
// listener, waits for in-flight tool and catalog calls up to ctx, and closes the Resolver.
// If ctx expires before in-flight operations drain, Close returns ctx.Err() and
// defers Resolver.Close until all in-flight operations complete.
func (s *GatewayServer) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if s.closing {
		s.mu.Unlock()
		return s.waitResolverClosed(ctx)
	}
	s.closing = true
	allIDs := make([]string, 0, len(s.launches))
	for id := range s.launches {
		allIDs = append(allIDs, id)
	}
	httpSrv := s.httpSrv
	serveDoneCh := s.serveDoneCh
	s.mu.Unlock()

	s.beginShutdown("server closed")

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

	opsErr := s.waitOps(ctx)
	if opsErr != nil && firstErr == nil {
		firstErr = opsErr
	}
	for _, id := range allIDs {
		if err := s.WaitCalls(ctx, id); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if opsErr != nil {
		go func() {
			_ = s.waitOps(context.Background())
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = s.closeResolver(cleanupCtx)
		}()
		return firstErr
	}

	if err := s.closeResolver(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}
