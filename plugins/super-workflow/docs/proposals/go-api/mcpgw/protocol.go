package mcpgw

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
)

const (
	mcpProtocolDefault = "2025-06-18"
	mcpProtocol202503  = "2025-03-26"
	mcpProtocol202411  = "2024-11-05"

	rpcErrParse          = -32700
	rpcErrInvalidRequest = -32600
	rpcErrMethodNotFound = -32601
	rpcErrInvalidParams  = -32602
	rpcErrInternal       = -32603

	mcpPathPrefix = "/mcp/"
)

type jsonRPCErrorObj struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type jsonRPCResponse struct {
	JSONRPC string           `json:"jsonrpc"`
	ID      json.RawMessage  `json:"id"`
	Result  any              `json:"result,omitempty"`
	Error   *jsonRPCErrorObj `json:"error,omitempty"`
}

func negotiateProtocolVersion(requested string) string {
	switch requested {
	case mcpProtocolDefault, mcpProtocol202503, mcpProtocol202411:
		return requested
	default:
		return mcpProtocolDefault
	}
}

func isValidJSONRPCID(raw json.RawMessage) bool {
	_, ok := form.CanonicalJSONRPCID(raw)
	return ok
}

// splitRawMCPTwoSegments checks whether path has the shape "/mcp/<seg1>/<seg2>"
// where <seg2> is a valid MCP gateway server name, used to distinguish malformed
// URL-path tokens (401 Unauthorized) from unrelated 404 paths without watched
// strings.* parsing helpers.
func hasMalformedTokenForServerSegment(path string) bool {
	if len(path) <= len(mcpPathPrefix) || path[:len(mcpPathPrefix)] != mcpPathPrefix {
		return false
	}
	rest := path[len(mcpPathPrefix):]
	slashIdx := -1
	for i := 0; i < len(rest); i++ {
		if rest[i] == '/' {
			if slashIdx >= 0 {
				return false
			}
			slashIdx = i
		}
	}
	if slashIdx < 0 {
		return false
	}
	srv := rest[slashIdx+1:]
	return form.CheckMCPGatewayServerName(srv) == nil
}

func writeRPCMessage(w http.ResponseWriter, statusCode int, sseOnly bool, resp jsonRPCResponse) {
	if len(bytes.TrimSpace(resp.ID)) == 0 {
		resp.ID = json.RawMessage("null")
	}
	payload, err := json.Marshal(resp)
	if err != nil {
		http.Error(w, "internal encoding error", http.StatusInternalServerError)
		return
	}
	if sseOnly {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(statusCode)
		_, _ = w.Write([]byte("event: message\ndata: "))
		_, _ = w.Write(payload)
		_, _ = w.Write([]byte("\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_, _ = w.Write(payload)
}

func writeRPCResult(w http.ResponseWriter, sseOnly bool, id json.RawMessage, result any) {
	writeRPCMessage(w, http.StatusOK, sseOnly, jsonRPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	})
}

func writeRPCError(w http.ResponseWriter, statusCode int, sseOnly bool, id json.RawMessage, code int, msg string) {
	writeRPCMessage(w, statusCode, sseOnly, jsonRPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error: &jsonRPCErrorObj{
			Code:    code,
			Message: msg,
		},
	})
}

func (s *GatewayServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	_, listenPort := s.effectiveAddrAndPort()
	if err := form.CheckLoopbackHost(r.Host, listenPort); err != nil {
		http.Error(w, "forbidden host", http.StatusForbidden)
		return
	}
	if err := form.CheckLoopbackOrigin(r.Header.Get("Origin")); err != nil {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}

	// Reject percent-encoded path tricks (such as %2F or %2E) before route matching.
	if r.URL.RawPath != "" && r.URL.RawPath != r.URL.Path {
		http.NotFound(w, r)
		return
	}

	launch, srvName, authStatus := s.authenticateRoute(r)
	if authStatus != http.StatusOK {
		http.Error(w, http.StatusText(authStatus), authStatus)
		return
	}

	s.mu.Lock()
	if !launch.active || s.closed {
		s.mu.Unlock()
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	srvState, srvExists := launch.servers[srvName]
	s.mu.Unlock()
	if !srvExists {
		http.NotFound(w, r)
		return
	}

	switch r.Method {
	case http.MethodGet:
		w.Header().Set("Allow", "POST, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	case http.MethodDelete:
		s.handleDeleteSession(w, r, launch, srvName, srvState)
		return
	case http.MethodPost:
		s.handlePostRPC(w, r, launch, srvName, srvState)
		return
	default:
		w.Header().Set("Allow", "POST, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
}

func (s *GatewayServer) authenticateRoute(r *http.Request) (*launchState, string, int) {
	path := r.URL.Path
	if tok, srvName, ok := form.ParseMCPGatewayPath(path); ok {
		if authHdr := r.Header.Get("Authorization"); authHdr != "" {
			bTok, bOK := form.ParseBearerToken(authHdr)
			if !bOK || form.CheckMCPGatewayToken(bTok) != nil || subtle.ConstantTimeCompare([]byte(tok), []byte(bTok)) != 1 {
				return nil, "", http.StatusUnauthorized
			}
		}
		ls, found := s.lookupActiveLaunchByToken(tok)
		if !found {
			return nil, "", http.StatusUnauthorized
		}
		return ls, srvName, http.StatusOK
	}

	if srvName, ok := form.ParseMCPGatewayBearerPath(path); ok {
		bTok, bOK := form.ParseBearerToken(r.Header.Get("Authorization"))
		if !bOK {
			_, _ = s.lookupActiveLaunchByToken("")
			return nil, "", http.StatusUnauthorized
		}
		ls, found := s.lookupActiveLaunchByToken(bTok)
		if !found {
			return nil, "", http.StatusUnauthorized
		}
		return ls, srvName, http.StatusOK
	}

	if hasMalformedTokenForServerSegment(path) {
		_, _ = s.lookupActiveLaunchByToken("")
		return nil, "", http.StatusUnauthorized
	}
	return nil, "", http.StatusNotFound
}

func (s *GatewayServer) handleDeleteSession(w http.ResponseWriter, r *http.Request, launch *launchState, srvName string, srvState *launchServerState) {
	sid := r.Header.Get("Mcp-Session-Id")
	if sid == "" {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	s.mu.Lock()
	if !launch.active || s.closed {
		s.mu.Unlock()
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	if _, ok := srvState.sessions[sid]; !ok {
		s.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	delete(srvState.sessions, sid)
	var cancels []context.CancelFunc
	for k, bySeq := range launch.inFlightCancels {
		if k.serverName == srvName && k.sessionID == sid {
			for _, fn := range bySeq {
				cancels = append(cancels, fn)
			}
		}
	}
	s.mu.Unlock()

	for _, fn := range cancels {
		fn()
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *GatewayServer) handlePostRPC(w http.ResponseWriter, r *http.Request, launch *launchState, srvName string, srvState *launchServerState) {
	sseOnly := form.AcceptPrefersSSEOnly(r.Header.Get("Accept"))
	sid := r.Header.Get("Mcp-Session-Id")

	// Conditional Mcp-Session-Id validation: non-empty header must belong to this
	// exact (launchID, serverName), while empty header is permitted (e.g., pre-init
	// probes like server/discover, initialize itself, or stateless callers).
	if sid != "" {
		s.mu.Lock()
		active := launch.active && !s.closed
		_, sessionOK := srvState.sessions[sid]
		s.mu.Unlock()
		if !active {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		if !sessionOK {
			http.NotFound(w, r)
			return
		}
	}

	reader := http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	defer reader.Close()
	body, err := io.ReadAll(reader)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		writeRPCError(w, http.StatusOK, sseOnly, json.RawMessage("null"), rpcErrParse, "parse error")
		return
	}

	var rawFields map[string]json.RawMessage
	if err := json.Unmarshal(body, &rawFields); err != nil || rawFields == nil {
		writeRPCError(w, http.StatusOK, sseOnly, json.RawMessage("null"), rpcErrParse, "parse error")
		return
	}

	rawID, hasID := rawFields["id"]
	if hasID && !isValidJSONRPCID(rawID) {
		writeRPCError(w, http.StatusOK, sseOnly, json.RawMessage("null"), rpcErrInvalidRequest, "invalid request id")
		return
	}

	var ver string
	if rawVer, ok := rawFields["jsonrpc"]; !ok || json.Unmarshal(rawVer, &ver) != nil || ver != "2.0" {
		idOut := json.RawMessage("null")
		if hasID {
			idOut = rawID
		}
		writeRPCError(w, http.StatusOK, sseOnly, idOut, rpcErrInvalidRequest, "invalid jsonrpc version")
		return
	}

	var method string
	if rawMethod, ok := rawFields["method"]; !ok || json.Unmarshal(rawMethod, &method) != nil || method == "" {
		idOut := json.RawMessage("null")
		if hasID {
			idOut = rawID
		}
		writeRPCError(w, http.StatusOK, sseOnly, idOut, rpcErrInvalidRequest, "invalid method")
		return
	}
	rawParams := rawFields["params"]

	// JSON-RPC notifications omit "id".
	if !hasID {
		switch method {
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
			return
		case "notifications/cancelled":
			s.handleNotificationCancelled(launch, srvName, sid, rawParams)
			w.WriteHeader(http.StatusAccepted)
			return
		default:
			w.WriteHeader(http.StatusAccepted)
			return
		}
	}

	switch method {
	case "initialize":
		s.handleInitialize(w, sseOnly, rawID, rawParams, launch, srvState)
	case "notifications/initialized":
		w.WriteHeader(http.StatusAccepted)
	case "notifications/cancelled":
		s.handleNotificationCancelled(launch, srvName, sid, rawParams)
		w.WriteHeader(http.StatusAccepted)
	case "ping":
		writeRPCResult(w, sseOnly, rawID, struct{}{})
	case "tools/list":
		s.handleToolsList(w, r, sseOnly, rawID, rawParams, sid, launch, srvState)
	case "tools/call":
		s.handleToolsCall(w, r, sseOnly, rawID, rawParams, sid, launch, srvName, srvState)
	default:
		writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrMethodNotFound, "method not found")
	}
}

func (s *GatewayServer) handleInitialize(w http.ResponseWriter, sseOnly bool, rawID, rawParams json.RawMessage, launch *launchState, srvState *launchServerState) {
	var params struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	if len(bytes.TrimSpace(rawParams)) > 0 && !bytes.Equal(bytes.TrimSpace(rawParams), []byte("null")) {
		if err := json.Unmarshal(rawParams, &params); err != nil {
			writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrInvalidParams, "invalid initialize params")
			return
		}
	}

	newSID, err := MintToken()
	if err != nil {
		s.logf("mcpgw: mint session id failed: %v", err)
		writeRPCError(w, http.StatusInternalServerError, sseOnly, rawID, rpcErrInternal, "internal error")
		return
	}

	s.mu.Lock()
	if !launch.active || s.closed {
		s.mu.Unlock()
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	srvState.sessions[newSID] = &sessionState{
		id:        newSID,
		createdAt: time.Now().UTC(),
	}
	srv := srvState.server
	s.mu.Unlock()

	version := srv.Version
	if version == "" {
		version = "1.0.0"
	}

	type toolsCap struct {
		ListChanged bool `json:"listChanged"`
	}
	type capabilities struct {
		Tools toolsCap `json:"tools"`
	}
	type serverInfo struct {
		Name    string `json:"name"`
		Version string `json:"version"`
	}
	type initResult struct {
		ProtocolVersion string       `json:"protocolVersion"`
		Capabilities    capabilities `json:"capabilities"`
		ServerInfo      serverInfo   `json:"serverInfo"`
		Instructions    string       `json:"instructions,omitempty"`
	}

	w.Header().Set("Mcp-Session-Id", newSID)
	writeRPCResult(w, sseOnly, rawID, initResult{
		ProtocolVersion: negotiateProtocolVersion(params.ProtocolVersion),
		Capabilities: capabilities{
			Tools: toolsCap{ListChanged: false},
		},
		ServerInfo: serverInfo{
			Name:    srv.Name,
			Version: version,
		},
		Instructions: srv.Instructions,
	})
}

func (s *GatewayServer) handleNotificationCancelled(launch *launchState, srvName, sid string, rawParams json.RawMessage) {
	if len(bytes.TrimSpace(rawParams)) == 0 {
		return
	}
	var params struct {
		RequestID json.RawMessage `json:"requestId"`
	}
	if err := json.Unmarshal(rawParams, &params); err != nil {
		return
	}
	canonID, ok := form.CanonicalJSONRPCID(params.RequestID)
	if !ok {
		return
	}
	key := inFlightKey{
		serverName: srvName,
		sessionID:  sid,
		requestID:  canonID,
	}

	s.mu.Lock()
	bySeq := launch.inFlightCancels[key]
	var cancels []context.CancelFunc
	for _, fn := range bySeq {
		cancels = append(cancels, fn)
	}
	s.mu.Unlock()
	for _, fn := range cancels {
		fn()
	}
}

func (s *GatewayServer) handleToolsList(w http.ResponseWriter, r *http.Request, sseOnly bool, rawID, rawParams json.RawMessage, sid string, launch *launchState, srvState *launchServerState) {
	_, opCleanup, ok := s.beginOp(r.Context())
	if !ok {
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	defer s.endOp()
	defer opCleanup()

	var cursor string
	trimmedParams := bytes.TrimSpace(rawParams)
	if len(trimmedParams) > 0 && !bytes.Equal(trimmedParams, []byte("null")) {
		if trimmedParams[0] != '{' {
			writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrInvalidParams, "invalid tools/list params")
			return
		}
		var rawObj map[string]json.RawMessage
		if err := json.Unmarshal(trimmedParams, &rawObj); err != nil {
			writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrInvalidParams, "invalid tools/list params")
			return
		}
		if rawCur, ok := rawObj["cursor"]; ok && !bytes.Equal(bytes.TrimSpace(rawCur), []byte("null")) {
			if err := json.Unmarshal(rawCur, &cursor); err != nil {
				writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrInvalidParams, "cursor must be a string")
				return
			}
		}
	}

	srvState.listMu.Lock()
	defer srvState.listMu.Unlock()

	s.mu.Lock()
	if !launch.active || s.closed || s.closing || s.shuttingDown {
		s.mu.Unlock()
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	if sid != "" {
		if _, ok := srvState.sessions[sid]; !ok {
			s.mu.Unlock()
			http.NotFound(w, r)
			return
		}
	}

	// Snapshot session and aggregate state before applying transitions so a failing
	// OnInventory hook rolls back cleanly to the exact pre-request state.
	prevAgg := srvState.inventory
	prevAnyVerified := srvState.anySessionVerified
	st, hadSessionEntry := srvState.listBySession[sid]
	var prevSession sessionListState
	if hadSessionEntry {
		prevSession = *st
	} else {
		st = &sessionListState{}
		srvState.listBySession[sid] = st
	}

	rollback := func() {
		srvState.inventory = prevAgg
		srvState.anySessionVerified = prevAnyVerified
		if hadSessionEntry {
			*st = prevSession
		} else {
			delete(srvState.listBySession, sid)
		}
	}

	now := time.Now().UTC()
	tools := srvState.server.Tools
	pageSize := s.cfg.PageSize

	var (
		offset        int
		fireReceipt   bool
		receiptToFire InventoryReceipt
		invalidCursor bool
	)

	if cursor == "" {
		wasInProgress := st.inProgress
		// Starting a fresh pass from offset 0 resets the per-pass taint so a complete
		// retry walk across every page can recover to InventoryVerified, while still
		// recording InventoryCorrupt until that full pass reaches its terminal page.
		st.corrupt = false
		st.inProgress = false
		st.activeCursor = ""
		st.nextOffset = 0
		if wasInProgress && !srvState.anySessionVerified {
			srvState.inventory.Status = InventoryCorrupt
			srvState.inventory.Detail = "cursor restarted before completion"
			srvState.inventory.SessionID = sid
			srvState.inventory.UpdatedAt = now
			fireReceipt = true
		}
		offset = 0
	} else {
		if !st.inProgress || cursor != st.activeCursor {
			st.corrupt = true
			st.inProgress = false
			st.activeCursor = ""
			st.nextOffset = 0
			invalidCursor = true
			if !srvState.anySessionVerified {
				srvState.inventory.Status = InventoryCorrupt
				srvState.inventory.Detail = "invalid or stale pagination cursor"
				srvState.inventory.SessionID = sid
				srvState.inventory.UpdatedAt = now
				fireReceipt = true
				receiptToFire = srvState.inventory
			}
		} else {
			offset = st.nextOffset
		}
	}

	if invalidCursor {
		s.mu.Unlock()
		if fireReceipt && s.cfg.Hooks.OnInventory != nil {
			if err := s.cfg.Hooks.OnInventory(receiptToFire); err != nil {
				s.logf("mcpgw: OnInventory hook error launch=%s server=%s: %v", launch.meta.LaunchID, srvState.server.Name, err)
				s.mu.Lock()
				rollback()
				s.mu.Unlock()
				writeRPCError(w, http.StatusInternalServerError, sseOnly, rawID, rpcErrInternal, "internal error")
				return
			}
		}
		writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrInvalidParams, "invalid cursor")
		return
	}

	var page []Tool
	var nextCursor string
	if pageSize <= 0 || len(tools) == 0 {
		page = tools
	} else {
		end := min(offset+pageSize, len(tools))
		page = tools[offset:end]
		if end < len(tools) {
			minted, err := MintToken()
			if err != nil {
				rollback()
				s.mu.Unlock()
				s.logf("mcpgw: mint cursor failed: %v", err)
				writeRPCError(w, http.StatusInternalServerError, sseOnly, rawID, rpcErrInternal, "internal error")
				return
			}
			nextCursor = minted
			st.inProgress = true
			st.activeCursor = nextCursor
			st.nextOffset = end
		} else {
			st.inProgress = false
			st.activeCursor = ""
			st.nextOffset = 0
		}
	}
	if page == nil {
		page = []Tool{}
	}

	st.pagesServed++
	srvState.inventory.PagesServed++
	srvState.inventory.UpdatedAt = now

	if nextCursor != "" {
		if !srvState.anySessionVerified && srvState.inventory.Status != InventoryCorrupt {
			prevStatus := srvState.inventory.Status
			srvState.inventory.Status = InventoryIncomplete
			srvState.inventory.SessionID = sid
			if prevStatus != InventoryIncomplete {
				fireReceipt = true
			}
		}
	} else {
		if !st.corrupt {
			st.completed = true
			if !srvState.anySessionVerified {
				srvState.anySessionVerified = true
				srvState.inventory.Status = InventoryVerified
				srvState.inventory.Detail = ""
				srvState.inventory.SessionID = sid
				srvState.inventory.InventoryProof = srvState.inventoryProof
				srvState.inventory.CompletedAt = now
				fireReceipt = true
			}
		}
	}

	if fireReceipt {
		receiptToFire = srvState.inventory
	}
	s.mu.Unlock()

	if fireReceipt && s.cfg.Hooks.OnInventory != nil {
		if err := s.cfg.Hooks.OnInventory(receiptToFire); err != nil {
			s.logf("mcpgw: OnInventory hook error launch=%s server=%s: %v", launch.meta.LaunchID, srvState.server.Name, err)
			s.mu.Lock()
			rollback()
			s.mu.Unlock()
			writeRPCError(w, http.StatusInternalServerError, sseOnly, rawID, rpcErrInternal, "internal error")
			return
		}
	}

	type listToolsResult struct {
		Tools      []Tool `json:"tools"`
		NextCursor string `json:"nextCursor,omitempty"`
	}
	writeRPCResult(w, sseOnly, rawID, listToolsResult{
		Tools:      page,
		NextCursor: nextCursor,
	})
}

type wireCallToolResult struct {
	Content           []ContentBlock  `json:"content"`
	StructuredContent json.RawMessage `json:"structuredContent,omitempty"`
	IsError           bool            `json:"isError,omitempty"`
}

func digestWireCallResult(res wireCallToolResult) string {
	raw, err := json.Marshal(res)
	if err != nil {
		return ""
	}
	d, err := form.CanonicalJSONDigest(raw)
	if err != nil {
		return ""
	}
	return d
}

func (s *GatewayServer) commitCallReceipt(w http.ResponseWriter, sseOnly bool, rawID json.RawMessage, launch *launchState, receipt CallReceipt) bool {
	if s.cfg.Hooks.OnCallComplete != nil {
		if err := s.cfg.Hooks.OnCallComplete(receipt); err != nil {
			s.logf("mcpgw: OnCallComplete hook error launch=%s call=%s: %v", launch.meta.LaunchID, receipt.CallID, err)
			writeRPCError(w, http.StatusInternalServerError, sseOnly, rawID, rpcErrInternal, "internal error")
			return false
		}
	}
	s.mu.Lock()
	cp := receipt
	cp.Meta = maps.Clone(receipt.Meta)
	launch.calls = append(launch.calls, cp)
	s.mu.Unlock()
	return true
}

func (s *GatewayServer) handleToolsCall(w http.ResponseWriter, r *http.Request, sseOnly bool, rawID, rawParams json.RawMessage, sid string, launch *launchState, srvName string, srvState *launchServerState) {
	_, opCleanup, ok := s.beginOp(r.Context())
	if !ok {
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	defer s.endOp()
	defer opCleanup()

	trimmedParams := bytes.TrimSpace(rawParams)
	if len(trimmedParams) == 0 || trimmedParams[0] != '{' {
		writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrInvalidParams, "invalid tools/call params")
		return
	}
	var params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if err := json.Unmarshal(trimmedParams, &params); err != nil || params.Name == "" {
		writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrInvalidParams, "invalid tools/call params")
		return
	}

	trimmedArgs := bytes.TrimSpace(params.Arguments)
	normArgs := json.RawMessage("{}")
	if len(trimmedArgs) > 0 && !bytes.Equal(trimmedArgs, []byte("null")) {
		canonArgs, err := form.CanonicalJSON(trimmedArgs)
		if err != nil || len(canonArgs) < 2 || canonArgs[0] != '{' {
			writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrInvalidParams, "tool arguments must be a JSON object")
			return
		}
		normArgs = trimmedArgs
	}
	argsDigest, err := CanonicalMCPArgsDigest(params.Arguments)
	if err != nil {
		writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrInvalidParams, "invalid tool arguments")
		return
	}

	tokID, err := MintToken()
	if err != nil {
		s.logf("mcpgw: mint call id failed: %v", err)
		writeRPCError(w, http.StatusInternalServerError, sseOnly, rawID, rpcErrInternal, "internal error")
		return
	}
	callID := "C" + tokID
	startedAt := time.Now().UTC()

	canonReqID, ok := form.CanonicalJSONRPCID(rawID)
	if !ok {
		canonReqID = string(rawID)
	}

	s.mu.Lock()
	if !launch.active || s.closed || s.closing || s.shuttingDown {
		s.mu.Unlock()
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	if sid != "" {
		if _, ok := srvState.sessions[sid]; !ok {
			s.mu.Unlock()
			http.NotFound(w, r)
			return
		}
	}
	_, toolAllowed := srvState.toolMap[params.Name]
	isSeed := launch.meta.IsSeed
	metaClone := launch.meta.Clone()
	s.mu.Unlock()

	// Unknown or filtered-out tool -> record CallStatusDenied and return JSON-RPC -32602.
	if !toolAllowed {
		completedAt := time.Now().UTC()
		receipt := CallReceipt{
			CallID:           callID,
			RunID:            metaClone.RunID,
			LaunchID:         metaClone.LaunchID,
			SessionID:        sid,
			Server:           srvName,
			Tool:             params.Name,
			ArgsDigest:       argsDigest,
			Status:           CallStatusDenied,
			IsError:          true,
			Completeness:     CompletenessUnavailable,
			UnavailableCause: "tool-not-allowed",
			StartedAt:        startedAt,
			CompletedAt:      completedAt,
			DurationMS:       max(0, completedAt.Sub(startedAt).Milliseconds()),
		}
		if !s.commitCallReceipt(w, sseOnly, rawID, launch, receipt) {
			return
		}
		writeRPCError(w, http.StatusOK, sseOnly, rawID, rpcErrInvalidParams, "tool not found or not allowed")
		return
	}

	// Unconditional IsSeed denial: bridge seeds never invoke Resolver.Resolve.
	if isSeed {
		wireRes := wireCallToolResult{
			Content: []ContentBlock{TextContent("tool execution disabled during seed initialization")},
			IsError: true,
		}
		completedAt := time.Now().UTC()
		receipt := CallReceipt{
			CallID:           callID,
			RunID:            metaClone.RunID,
			LaunchID:         metaClone.LaunchID,
			SessionID:        sid,
			Server:           srvName,
			Tool:             params.Name,
			ArgsDigest:       argsDigest,
			ReplyDigest:      digestWireCallResult(wireRes),
			Status:           CallStatusDenied,
			IsError:          true,
			Completeness:     CompletenessUnavailable,
			UnavailableCause: "seed-read-only",
			StartedAt:        startedAt,
			CompletedAt:      completedAt,
			DurationMS:       max(0, completedAt.Sub(startedAt).Milliseconds()),
		}
		if !s.commitCallReceipt(w, sseOnly, rawID, launch, receipt) {
			return
		}
		writeRPCResult(w, sseOnly, rawID, wireRes)
		return
	}

	callCtx, callCancel := context.WithCancel(r.Context())
	defer callCancel()

	var timeoutCtx context.Context
	var timeoutCancel context.CancelFunc
	execCtx := callCtx
	if s.cfg.CallTimeout > 0 {
		timeoutCtx, timeoutCancel = context.WithTimeout(callCtx, s.cfg.CallTimeout)
		defer timeoutCancel()
		execCtx = timeoutCtx
	}

	fKey := inFlightKey{
		serverName: srvName,
		sessionID:  sid,
		requestID:  canonReqID,
	}

	s.mu.Lock()
	if !launch.active || s.closed || s.closing || s.shuttingDown {
		s.mu.Unlock()
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	if sid != "" {
		if _, ok := srvState.sessions[sid]; !ok {
			s.mu.Unlock()
			http.NotFound(w, r)
			return
		}
	}
	if launch.inFlight == 0 {
		launch.drainedCh = make(chan struct{})
	}
	launch.inFlight++
	s.nextCallSeq++
	callSeq := s.nextCallSeq
	if launch.inFlightCancels[fKey] == nil {
		launch.inFlightCancels[fKey] = make(map[uint64]context.CancelFunc, 1)
	}
	launch.inFlightCancels[fKey][callSeq] = callCancel
	revokeCtx := launch.revokeCtx
	s.mu.Unlock()

	stopRevokeWatch := context.AfterFunc(revokeCtx, callCancel)
	defer stopRevokeWatch()

	defer func() {
		s.mu.Lock()
		if bySeq := launch.inFlightCancels[fKey]; bySeq != nil {
			delete(bySeq, callSeq)
			if len(bySeq) == 0 {
				delete(launch.inFlightCancels, fKey)
			}
		}
		launch.inFlight--
		if launch.inFlight == 0 {
			close(launch.drainedCh)
		}
		s.mu.Unlock()
	}()

	reply, resolveErr := s.resolver.Resolve(execCtx, Call{
		CallID:     callID,
		SessionID:  sid,
		Launch:     metaClone,
		Server:     srvName,
		Tool:       params.Name,
		Arguments:  normArgs,
		ArgsDigest: argsDigest,
		StartedAt:  startedAt,
	})
	completedAt := time.Now().UTC()
	durMS := max(0, completedAt.Sub(startedAt).Milliseconds())

	var (
		wireRes wireCallToolResult
		receipt CallReceipt
	)

	if resolveErr != nil {
		s.logf("mcpgw: resolver error launch=%s server=%s tool=%s call=%s: %v",
			metaClone.LaunchID, srvName, params.Name, callID, resolveErr)
		status := CallStatusResolverError
		switch {
		case (timeoutCtx != nil && errors.Is(timeoutCtx.Err(), context.DeadlineExceeded) && callCtx.Err() == nil) ||
			errors.Is(resolveErr, context.DeadlineExceeded):
			status = CallStatusTimedOut
		case callCtx.Err() != nil || errors.Is(resolveErr, context.Canceled):
			status = CallStatusCancelled
		}
		wireRes = wireCallToolResult{
			Content: []ContentBlock{TextContent("tool temporarily unavailable")},
			IsError: true,
		}
		receipt = CallReceipt{
			CallID:       callID,
			RunID:        metaClone.RunID,
			LaunchID:     metaClone.LaunchID,
			SessionID:    sid,
			Server:       srvName,
			Tool:         params.Name,
			ArgsDigest:   argsDigest,
			ReplyDigest:  digestWireCallResult(wireRes),
			Status:       status,
			IsError:      true,
			Completeness: CompletenessUnavailable,
			StartedAt:    startedAt,
			CompletedAt:  completedAt,
			DurationMS:   durMS,
		}
	} else if reply.Completeness == CompletenessUnavailable {
		content := slices.Clone(reply.Content)
		if len(content) == 0 {
			content = []ContentBlock{TextContent("tool unavailable")}
		}
		var structured json.RawMessage
		if !isEmptyOrNullJSON(reply.StructuredContent) {
			structured = slices.Clone(reply.StructuredContent)
		}
		wireRes = wireCallToolResult{
			Content:           content,
			StructuredContent: structured,
			IsError:           true,
		}
		receipt = CallReceipt{
			CallID:           callID,
			RunID:            metaClone.RunID,
			LaunchID:         metaClone.LaunchID,
			SessionID:        sid,
			Server:           srvName,
			Tool:             params.Name,
			ArgsDigest:       argsDigest,
			ReplyDigest:      digestWireCallResult(wireRes),
			Status:           CallStatusUnavailable,
			IsError:          true,
			Completeness:     CompletenessUnavailable,
			UnavailableCause: reply.UnavailableCause,
			CacheHit:         reply.CacheHit,
			CacheEntryID:     reply.CacheEntryID,
			StartedAt:        startedAt,
			CompletedAt:      completedAt,
			DurationMS:       durMS,
			Meta:             maps.Clone(reply.Meta),
		}
	} else {
		completeness := reply.Completeness
		if completeness == "" {
			completeness = CompletenessComplete
		}
		status := CallStatusOK
		if reply.IsError {
			status = CallStatusToolError
		}
		content := slices.Clone(reply.Content)
		if content == nil {
			content = []ContentBlock{}
		}
		var structured json.RawMessage
		if !isEmptyOrNullJSON(reply.StructuredContent) {
			structured = slices.Clone(reply.StructuredContent)
		}
		wireRes = wireCallToolResult{
			Content:           content,
			StructuredContent: structured,
			IsError:           reply.IsError,
		}
		receipt = CallReceipt{
			CallID:           callID,
			RunID:            metaClone.RunID,
			LaunchID:         metaClone.LaunchID,
			SessionID:        sid,
			Server:           srvName,
			Tool:             params.Name,
			ArgsDigest:       argsDigest,
			ReplyDigest:      digestWireCallResult(wireRes),
			Status:           status,
			IsError:          reply.IsError,
			Completeness:     completeness,
			UnavailableCause: reply.UnavailableCause,
			CacheHit:         reply.CacheHit,
			CacheEntryID:     reply.CacheEntryID,
			StartedAt:        startedAt,
			CompletedAt:      completedAt,
			DurationMS:       durMS,
			Meta:             maps.Clone(reply.Meta),
		}
	}

	// Guard against malformed json.RawMessage fields (e.g. StructuredContent or Resource)
	// returned by a buggy Resolver so we never commit a receipt for an unmarshalable reply.
	if _, marshalErr := json.Marshal(wireRes); marshalErr != nil {
		s.logf("mcpgw: resolver returned invalid JSON payload launch=%s server=%s tool=%s call=%s: %v",
			metaClone.LaunchID, srvName, params.Name, callID, marshalErr)
		wireRes = wireCallToolResult{
			Content: []ContentBlock{TextContent("tool temporarily unavailable")},
			IsError: true,
		}
		receipt = CallReceipt{
			CallID:       callID,
			RunID:        metaClone.RunID,
			LaunchID:     metaClone.LaunchID,
			SessionID:    sid,
			Server:       srvName,
			Tool:         params.Name,
			ArgsDigest:   argsDigest,
			ReplyDigest:  digestWireCallResult(wireRes),
			Status:       CallStatusResolverError,
			IsError:      true,
			Completeness: CompletenessUnavailable,
			StartedAt:    startedAt,
			CompletedAt:  completedAt,
			DurationMS:   durMS,
		}
	}

	if !s.commitCallReceipt(w, sseOnly, rawID, launch, receipt) {
		return
	}
	writeRPCResult(w, sseOnly, rawID, wireRes)
}
