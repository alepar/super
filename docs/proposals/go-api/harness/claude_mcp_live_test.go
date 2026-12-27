package harness_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
)

type recordedLiveMCPCall struct {
	Server string
	Tool   string
	Args   json.RawMessage
}

type liveMCPSessionPagination struct {
	nextOffset   int
	activeCursor string
	inProgress   bool
	verified     bool
	corrupt      bool
	closed       bool
	pagesServed  int
}

type loopbackStreamableHTTPMCPTestServer struct {
	URL           string
	Token         string
	ServerName    string
	LargeSentinel string

	mu          sync.Mutex
	sessions    map[string]*liveMCPSessionPagination // Mcp-Session-Id -> per-session tools/list progression
	anonCorrupt int
	calls       []recordedLiveMCPCall
}

type liveMCPToolSpec struct {
	Name        string
	Description string
	Annotations map[string]any
	Handler     func(args json.RawMessage) (text string, isError bool)
}

func negotiateLiveMCPProtocolVersion(requested string) string {
	switch requested {
	case "2025-06-18", "2025-03-26", "2024-11-05":
		return requested
	default:
		return "2025-06-18"
	}
}

func startLoopbackStreamableHTTPMCPTestServer(t *testing.T, serverName string, tools []liveMCPToolSpec) *loopbackStreamableHTTPMCPTestServer {
	t.Helper()
	var tokBytes [16]byte
	_, _ = rand.Read(tokBytes[:])
	token := hex.EncodeToString(tokBytes[:])

	routePath, err := form.FormatMCPGatewayPath(token, serverName)
	if err != nil {
		t.Fatalf("FormatMCPGatewayPath: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen loopback: %v", err)
	}

	srv := &loopbackStreamableHTTPMCPTestServer{
		URL:           fmt.Sprintf("http://%s%s", ln.Addr().String(), routePath),
		Token:         token,
		ServerName:    serverName,
		LargeSentinel: "SENTINEL_TAIL_8F4A2C91",
		sessions:      map[string]*liveMCPSessionPagination{},
	}

	newHexID := func() string {
		var b [16]byte
		_, _ = rand.Read(b[:])
		return hex.EncodeToString(b[:])
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTok, gotSrv, ok := form.ParseMCPGatewayPath(r.URL.Path)
		if !ok || gotSrv != serverName {
			http.NotFound(w, r)
			return
		}
		if gotTok != token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		sid := strings.TrimSpace(r.Header.Get("Mcp-Session-Id"))
		switch r.Method {
		case http.MethodGet:
			w.Header().Set("Allow", "POST, DELETE")
			http.Error(w, "SSE stream not offered", http.StatusMethodNotAllowed)
			return
		case http.MethodDelete:
			if sid != "" {
				srv.mu.Lock()
				st, exists := srv.sessions[sid]
				valid := exists && !st.closed
				if valid {
					st.closed = true
				}
				srv.mu.Unlock()
				if !valid {
					http.NotFound(w, r)
					return
				}
			}
			w.WriteHeader(http.StatusNoContent)
			return
		case http.MethodPost:
		default:
			w.Header().Set("Allow", "POST, DELETE")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var rpcReq struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&rpcReq); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}

		isNotif := len(bytes.TrimSpace(rpcReq.ID)) == 0 || bytes.Equal(bytes.TrimSpace(rpcReq.ID), []byte("null"))

		writeRPCResult := func(res any) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      rpcReq.ID,
				"result":  res,
			})
		}
		writeRPCErr := func(code int, msg string) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      rpcReq.ID,
				"error":   map[string]any{"code": code, "message": msg},
			})
		}

		if rpcReq.Method == "initialize" {
			var initParams struct {
				ProtocolVersion string `json:"protocolVersion"`
			}
			if len(bytes.TrimSpace(rpcReq.Params)) > 0 {
				_ = json.Unmarshal(rpcReq.Params, &initParams)
			}
			newSID := newHexID()
			srv.mu.Lock()
			srv.sessions[newSID] = &liveMCPSessionPagination{}
			srv.mu.Unlock()
			w.Header().Set("Mcp-Session-Id", newSID)
			writeRPCResult(map[string]any{
				"protocolVersion": negotiateLiveMCPProtocolVersion(initParams.ProtocolVersion),
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": serverName, "version": "1.0.0"},
			})
			return
		}

		// Validate Mcp-Session-Id only when header is present so pre-initialize
		// probes like Claude Code's server/discover receive JSON-RPC -32601 ([R3],[R4]).
		if sid != "" {
			srv.mu.Lock()
			st, exists := srv.sessions[sid]
			valid := exists && !st.closed
			srv.mu.Unlock()
			if !valid {
				http.NotFound(w, r)
				return
			}
		}

		if isNotif {
			w.WriteHeader(http.StatusAccepted)
			return
		}

		switch rpcReq.Method {
		case "ping":
			writeRPCResult(map[string]any{})
		case "tools/list":
			if sid == "" {
				srv.mu.Lock()
				srv.anonCorrupt++
				srv.mu.Unlock()
				writeRPCErr(-32602, "tools/list requires Mcp-Session-Id")
				return
			}
			var cursor string
			if trimmed := bytes.TrimSpace(rpcReq.Params); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
				if trimmed[0] != '{' {
					srv.mu.Lock()
					if st := srv.sessions[sid]; st != nil {
						st.corrupt = true
						st.inProgress = false
						st.verified = false
						st.activeCursor = ""
						st.nextOffset = 0
					} else {
						srv.anonCorrupt++
					}
					srv.mu.Unlock()
					writeRPCErr(-32602, "invalid tools/list params")
					return
				}
				var rawObj map[string]json.RawMessage
				if err := json.Unmarshal(trimmed, &rawObj); err != nil {
					srv.mu.Lock()
					if st := srv.sessions[sid]; st != nil {
						st.corrupt = true
						st.inProgress = false
						st.verified = false
						st.activeCursor = ""
						st.nextOffset = 0
					} else {
						srv.anonCorrupt++
					}
					srv.mu.Unlock()
					writeRPCErr(-32602, "invalid tools/list params")
					return
				}
				if rawCur, hasCur := rawObj["cursor"]; hasCur && !bytes.Equal(bytes.TrimSpace(rawCur), []byte("null")) {
					if err := json.Unmarshal(rawCur, &cursor); err != nil {
						srv.mu.Lock()
						if st := srv.sessions[sid]; st != nil {
							st.corrupt = true
							st.inProgress = false
							st.verified = false
							st.activeCursor = ""
							st.nextOffset = 0
						} else {
							srv.anonCorrupt++
						}
						srv.mu.Unlock()
						writeRPCErr(-32602, "cursor must be a string")
						return
					}
				}
			}

			// Authoritative per-session 1-tool-per-page progression check ([R3], [R4], [TA1]).
			srv.mu.Lock()
			st := srv.sessions[sid]
			if st == nil || st.closed {
				srv.anonCorrupt++
				srv.mu.Unlock()
				writeRPCErr(-32602, "unknown session")
				return
			}
			if st.corrupt {
				srv.mu.Unlock()
				writeRPCErr(-32602, "session pagination state corrupt")
				return
			}

			var offset int
			if cursor == "" {
				if st.inProgress {
					st.corrupt = true
					st.inProgress = false
					st.verified = false
					st.activeCursor = ""
					st.nextOffset = 0
					srv.mu.Unlock()
					writeRPCErr(-32602, "cursor restarted before completion")
					return
				}
				offset = 0
				st.verified = false
			} else {
				if !st.inProgress || cursor != st.activeCursor {
					st.corrupt = true
					st.inProgress = false
					st.verified = false
					st.activeCursor = ""
					st.nextOffset = 0
					srv.mu.Unlock()
					writeRPCErr(-32602, "invalid or out-of-order cursor")
					return
				}
				offset = st.nextOffset
			}

			pageTools := make([]any, 0, 1)
			nextCursor := ""
			if offset < len(tools) {
				tl := tools[offset]
				entry := map[string]any{
					"name":        tl.Name,
					"description": tl.Description,
					"inputSchema": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"tag": map[string]any{"type": "string"},
						},
					},
				}
				if tl.Annotations != nil {
					entry["annotations"] = tl.Annotations
				}
				pageTools = append(pageTools, entry)
				if offset+1 < len(tools) {
					nextCursor = fmt.Sprintf("page-%d-%s", offset+1, newHexID())
					st.inProgress = true
					st.nextOffset = offset + 1
					st.activeCursor = nextCursor
				} else {
					st.inProgress = false
					st.nextOffset = len(tools)
					st.activeCursor = ""
					st.verified = true
				}
			} else {
				st.inProgress = false
				st.nextOffset = 0
				st.activeCursor = ""
				st.verified = true
			}
			st.pagesServed++
			srv.mu.Unlock()

			res := map[string]any{"tools": pageTools}
			if nextCursor != "" {
				res["nextCursor"] = nextCursor
			}
			writeRPCResult(res)
		case "tools/call":
			var p struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			}
			if err := json.Unmarshal(rpcReq.Params, &p); err != nil {
				writeRPCErr(-32602, "invalid params")
				return
			}
			for _, tl := range tools {
				if tl.Name == p.Name {
					srv.mu.Lock()
					srv.calls = append(srv.calls, recordedLiveMCPCall{
						Server: serverName,
						Tool:   p.Name,
						Args:   slices.Clone(p.Arguments),
					})
					srv.mu.Unlock()
					text, isErr := tl.Handler(p.Arguments)
					writeRPCResult(map[string]any{
						"isError": isErr,
						"content": []any{map[string]any{"type": "text", "text": text}},
					})
					return
				}
			}
			writeRPCErr(-32602, "unknown tool")
		default:
			writeRPCErr(-32601, "method not found: "+rpcReq.Method)
		}
	})

	httpSrv := &http.Server{Handler: handler}
	go func() { _ = httpSrv.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
	})
	return srv
}

func (s *loopbackStreamableHTTPMCPTestServer) Stats() (verified, incomplete, corrupt int, calls []recordedLiveMCPCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	corrupt = s.anonCorrupt
	for _, st := range s.sessions {
		switch {
		case st.corrupt:
			corrupt++
		case st.inProgress:
			incomplete++
		case st.verified:
			verified++
		}
	}
	return verified, incomplete, corrupt, slices.Clone(s.calls)
}

func prepareIsolatedLiveClaudeConfigDir(t *testing.T) string {
	t.Helper()
	cfgDir := t.TempDir()
	var candidates []string
	if envDir := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); envDir != "" && !strings.HasPrefix(filepath.Base(envDir), "harness-test-claude_config_dir") {
		candidates = append(candidates, envDir)
	}
	if h, err := os.UserHomeDir(); err == nil && h != "" {
		candidates = append(candidates, filepath.Join(h, ".claude"))
	}
	for _, srcDir := range candidates {
		credBytes, err := os.ReadFile(filepath.Join(srcDir, ".credentials.json"))
		if err == nil {
			if err := os.WriteFile(filepath.Join(cfgDir, ".credentials.json"), credBytes, 0o600); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	return cfgDir
}

func buildClaudeLargeSpillPayload(sentinel string) string {
	const lineCount = 3600
	var b strings.Builder
	b.Grow(lineCount*84 + 64)
	filler := strings.Repeat("A", 70)
	for i := 1; i <= lineCount; i++ {
		fmt.Fprintf(&b, "LINE_%04d %s\n", i, filler)
	}
	fmt.Fprintf(&b, "FINAL_TOKEN=%s\n", sentinel)
	return b.String()
}

func resolveCleanTestPath(p string) string {
	clean := filepath.Clean(p)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(resolved)
	}
	return clean
}

func isTestPathWithinDir(candidate, dir string) bool {
	if candidate == "" || dir == "" {
		return false
	}
	c := resolveCleanTestPath(candidate)
	d := resolveCleanTestPath(dir)
	rel, err := filepath.Rel(d, c)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func decodeClaudeToolResultText(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if json.Unmarshal(trimmed, &s) == nil {
			return s
		}
	}
	if trimmed[0] == '[' {
		var blocks []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(trimmed, &blocks) == nil {
			var b strings.Builder
			for _, blk := range blocks {
				if blk.Text != "" {
					if b.Len() > 0 {
						b.WriteByte('\n')
					}
					b.WriteString(blk.Text)
				}
			}
			return b.String()
		}
	}
	return string(trimmed)
}

func verifyClaudeSpillReadback(outBytes []byte, workDir, stateDir, sentinel string, minSpillBytes int64) error {
	type readUse struct {
		id       string
		filePath string
	}
	type toolRes struct {
		isError bool
		text    string
	}

	var knownServers []string
	var spillIDs []string
	var readUses []readUse
	resultsByID := map[string]toolRes{}
	var finalTexts []string

	sc := bufio.NewScanner(bytes.NewReader(outBytes))
	sc.Buffer(make([]byte, 0, 64<<10), 32<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var ev struct {
			Type       string                      `json:"type"`
			Subtype    string                      `json:"subtype"`
			MCPServers []harness.HeadlessMCPServer `json:"mcp_servers"`
			Message    json.RawMessage             `json:"message"`
			Result     string                      `json:"result"`
		}
		if json.Unmarshal(line, &ev) != nil {
			continue
		}
		switch ev.Type {
		case "system":
			if ev.Subtype == "init" {
				for _, s := range ev.MCPServers {
					if n := strings.TrimSpace(s.Name); n != "" {
						knownServers = append(knownServers, n)
						if norm := form.NormalizeClaudeMCPServerSegment(n); norm != "" && norm != n {
							knownServers = append(knownServers, norm)
						}
					}
				}
			}
		case "assistant":
			var msg struct {
				Content []struct {
					ID    string          `json:"id"`
					Type  string          `json:"type"`
					Name  string          `json:"name"`
					Text  string          `json:"text"`
					Input json.RawMessage `json:"input"`
				} `json:"content"`
			}
			if len(ev.Message) == 0 || json.Unmarshal(ev.Message, &msg) != nil {
				continue
			}
			for _, c := range msg.Content {
				switch c.Type {
				case "text":
					if strings.TrimSpace(c.Text) != "" {
						finalTexts = append(finalTexts, c.Text)
					}
				case "tool_use":
					id := strings.TrimSpace(c.ID)
					if c.Name == "Read" {
						var in struct {
							FilePath string `json:"file_path"`
							Path     string `json:"path"`
						}
						_ = json.Unmarshal(c.Input, &in)
						fp := strings.TrimSpace(in.FilePath)
						if fp == "" {
							fp = strings.TrimSpace(in.Path)
						}
						readUses = append(readUses, readUse{id: id, filePath: fp})
						continue
					}
					if _, toolName, ok := form.ParseMCPToolServer(c.Name, knownServers); ok && toolName == "large_spill" {
						spillIDs = append(spillIDs, id)
					} else if c.Name == "mcp__my_server__large_spill" {
						spillIDs = append(spillIDs, id)
					}
				}
			}
		case "user":
			var msg struct {
				Content json.RawMessage `json:"content"`
			}
			if len(ev.Message) == 0 || json.Unmarshal(ev.Message, &msg) != nil {
				continue
			}
			trimmed := bytes.TrimSpace(msg.Content)
			if len(trimmed) == 0 || trimmed[0] != '[' {
				continue
			}
			var blocks []struct {
				Type      string          `json:"type"`
				ToolUseID string          `json:"tool_use_id"`
				IsError   bool            `json:"is_error"`
				Content   json.RawMessage `json:"content"`
			}
			if json.Unmarshal(trimmed, &blocks) != nil {
				continue
			}
			for _, blk := range blocks {
				if blk.Type != "tool_result" {
					continue
				}
				id := strings.TrimSpace(blk.ToolUseID)
				if id == "" {
					continue
				}
				resultsByID[id] = toolRes{
					isError: blk.IsError,
					text:    decodeClaudeToolResultText(blk.Content),
				}
			}
		case "result":
			if strings.TrimSpace(ev.Result) != "" {
				finalTexts = append(finalTexts, ev.Result)
			}
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("scan claude stdout: %w", err)
	}
	if len(spillIDs) == 0 {
		return errors.New("stream contains no large_spill MCP tool_use")
	}

	var spillToolResultTexts []string
	for _, id := range spillIDs {
		res, ok := resultsByID[id]
		if !ok {
			return fmt.Errorf("missing tool_result for large_spill tool_use %q", id)
		}
		if res.isError {
			return fmt.Errorf("large_spill tool_result %q reported is_error=true: %s", id, res.text)
		}
		if strings.Contains(res.text, sentinel) {
			return fmt.Errorf("large_spill tool_result %q delivered trailing sentinel inline instead of spilling to disk", id)
		}
		spillToolResultTexts = append(spillToolResultTexts, res.text)
	}

	if len(readUses) == 0 {
		return errors.New("confined Claude child never invoked Read against a spilled tool-results file")
	}

	verifiedRead := false
	var readRejectReasons []string
	for _, ru := range readUses {
		if ru.filePath == "" || !filepath.IsAbs(ru.filePath) {
			readRejectReasons = append(readRejectReasons, fmt.Sprintf("Read(%q): non-absolute file_path", ru.filePath))
			continue
		}
		if isTestPathWithinDir(ru.filePath, workDir) || isTestPathWithinDir(ru.filePath, stateDir) {
			readRejectReasons = append(readRejectReasons, fmt.Sprintf("Read(%q): path is inside workDir/stateDir rather than external Claude tool-results spill dir", ru.filePath))
			continue
		}
		if !slices.Contains(strings.Split(filepath.ToSlash(filepath.Clean(ru.filePath)), "/"), "tool-results") {
			readRejectReasons = append(readRejectReasons, fmt.Sprintf("Read(%q): path is not under a tool-results spill directory", ru.filePath))
			continue
		}
		referencedInNotice := false
		cleanReadPath := resolveCleanTestPath(ru.filePath)
		baseReadName := filepath.Base(ru.filePath)
		for _, notice := range spillToolResultTexts {
			if strings.Contains(notice, ru.filePath) || strings.Contains(notice, cleanReadPath) || (baseReadName != "" && baseReadName != "." && strings.Contains(notice, baseReadName)) {
				referencedInNotice = true
				break
			}
		}
		if !referencedInNotice {
			readRejectReasons = append(readRejectReasons, fmt.Sprintf("Read(%q): path was not announced in large_spill spill notice", ru.filePath))
			continue
		}
		st, statErr := os.Stat(ru.filePath)
		if statErr != nil || !st.Mode().IsRegular() {
			readRejectReasons = append(readRejectReasons, fmt.Sprintf("Read(%q): spilled artifact missing or non-regular (%v)", ru.filePath, statErr))
			continue
		}
		if st.Size() < minSpillBytes {
			readRejectReasons = append(readRejectReasons, fmt.Sprintf("Read(%q): spilled artifact size %d < %d", ru.filePath, st.Size(), minSpillBytes))
			continue
		}
		diskBytes, readErr := os.ReadFile(ru.filePath)
		if readErr != nil || !bytes.Contains(diskBytes, []byte(sentinel)) {
			readRejectReasons = append(readRejectReasons, fmt.Sprintf("Read(%q): spilled artifact unreadable or missing sentinel (%v)", ru.filePath, readErr))
			continue
		}
		res, hasRes := resultsByID[ru.id]
		if !hasRes {
			readRejectReasons = append(readRejectReasons, fmt.Sprintf("Read(%q): missing tool_result for id %q", ru.filePath, ru.id))
			continue
		}
		if res.isError {
			readRejectReasons = append(readRejectReasons, fmt.Sprintf("Read(%q): failed inside confined dontAsk child: %s", ru.filePath, res.text))
			continue
		}
		if !strings.Contains(res.text, sentinel) {
			readRejectReasons = append(readRejectReasons, fmt.Sprintf("Read(%q): succeeded without reading sentinel segment", ru.filePath))
			continue
		}
		verifiedRead = true
		break
	}
	if !verifiedRead {
		return fmt.Errorf("no successful confined Read of spilled tool-results artifact observed (%s)", strings.Join(readRejectReasons, "; "))
	}

	sawSentinelReply := false
	for _, txt := range finalTexts {
		if strings.Contains(txt, sentinel) {
			sawSentinelReply = true
			break
		}
	}
	if !sawSentinelReply {
		return fmt.Errorf("final assistant/result message missing sentinel %q", sentinel)
	}
	return nil
}

func hasPositiveClaudeCredentialErrorText(s string) bool {
	lower := strings.ToLower(strings.TrimSpace(s))
	if lower == "" {
		return false
	}
	for _, marker := range []string{
		`"type":"authentication_error"`,
		`"type": "authentication_error"`,
		"failed to authenticate",
		"invalid authentication credentials",
		"invalid api key",
		"oauth token has expired",
		"oauth session expired",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// classifyClaudeCredentialFailure returns (reason, true) iff byte-0 MCP
// discovery succeeded cleanly, zero MCP tool calls ran, and Claude's structured
// stream-json output positively identifies an Anthropic authentication /
// expired-credential failure ([TA3]). Loose "oauth" substrings in stderr or
// unrelated error details never qualify.
func classifyClaudeCredentialFailure(
	hi harness.HeadlessInit,
	outBytes []byte,
	streamCalls []harness.ObservedMCPCall,
	gwCalls []recordedLiveMCPCall,
) (string, bool) {
	if !hi.Observed || !hi.ToolsObserved || len(hi.FailedMCP()) != 0 {
		return "", false
	}
	if len(streamCalls) != 0 || len(gwCalls) != 0 {
		return "", false
	}

	sawTerminalError := false
	var authReason string

	sc := bufio.NewScanner(bytes.NewReader(outBytes))
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var ev struct {
			Type           string          `json:"type"`
			IsError        bool            `json:"is_error"`
			APIErrorStatus int             `json:"api_error_status"`
			RawError       json.RawMessage `json:"error"`
			Result         string          `json:"result"`
			Errors         []string        `json:"errors"`
		}
		if json.Unmarshal(line, &ev) != nil {
			continue
		}
		switch ev.Type {
		case "assistant":
			var errCode string
			if len(ev.RawError) > 0 && json.Unmarshal(ev.RawError, &errCode) == nil {
				if strings.TrimSpace(errCode) == "authentication_failed" && authReason == "" {
					authReason = "assistant.error=authentication_failed"
				}
			}
		case "error":
			sawTerminalError = true
			var errObj struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			}
			if len(ev.RawError) > 0 && json.Unmarshal(ev.RawError, &errObj) == nil {
				if strings.TrimSpace(errObj.Type) == "authentication_error" {
					authReason = "error.type=authentication_error: " + strings.TrimSpace(errObj.Message)
				} else if authReason == "" && hasPositiveClaudeCredentialErrorText(errObj.Message) {
					authReason = strings.TrimSpace(errObj.Message)
				}
			}
		case "result":
			if !ev.IsError {
				return "", false
			}
			sawTerminalError = true
			if ev.APIErrorStatus == http.StatusUnauthorized {
				authReason = fmt.Sprintf("result.api_error_status=401 (%s)", strings.TrimSpace(ev.Result))
			} else if authReason == "" {
				if hasPositiveClaudeCredentialErrorText(ev.Result) {
					authReason = strings.TrimSpace(ev.Result)
				} else {
					for _, msg := range ev.Errors {
						if hasPositiveClaudeCredentialErrorText(msg) {
							authReason = strings.TrimSpace(msg)
							break
						}
					}
				}
			}
		}
	}
	if sc.Err() != nil || !sawTerminalError || authReason == "" {
		return "", false
	}
	return authReason, true
}

func TestLoopbackStreamableHTTPMCPTestServerPagination(t *testing.T) {
	makeTools := func() []liveMCPToolSpec {
		return []liveMCPToolSpec{
			{Name: "t0", Description: "tool 0", Handler: func(json.RawMessage) (string, bool) { return "0", false }},
			{Name: "t1", Description: "tool 1", Handler: func(json.RawMessage) (string, bool) { return "1", false }},
			{Name: "t2", Description: "tool 2", Handler: func(json.RawMessage) (string, bool) { return "2", false }},
		}
	}

	rpcCall := func(t *testing.T, url, sid, method string, params any) (respSID string, result map[string]any, errCode int) {
		t.Helper()
		bodyObj := map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  method,
		}
		if params != nil {
			bodyObj["params"] = params
		}
		raw, err := json.Marshal(bodyObj)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if sid != "" {
			req.Header.Set("Mcp-Session-Id", sid)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP status = %d, want 200", resp.StatusCode)
		}
		var rpcResp struct {
			Result map[string]any `json:"result"`
			Error  *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&rpcResp); err != nil {
			t.Fatal(err)
		}
		if rpcResp.Error != nil {
			return resp.Header.Get("Mcp-Session-Id"), nil, rpcResp.Error.Code
		}
		return resp.Header.Get("Mcp-Session-Id"), rpcResp.Result, 0
	}

	t.Run("interleaved multi-session sequential progression verifies both sessions", func(t *testing.T) {
		gw := startLoopbackStreamableHTTPMCPTestServer(t, "srv", makeTools())
		sidA, _, code := rpcCall(t, gw.URL, "", "initialize", map[string]any{"protocolVersion": "2025-06-18"})
		if code != 0 || sidA == "" {
			t.Fatalf("init A: sid=%q code=%d", sidA, code)
		}
		sidB, _, code := rpcCall(t, gw.URL, "", "initialize", map[string]any{"protocolVersion": "2025-06-18"})
		if code != 0 || sidB == "" {
			t.Fatalf("init B: sid=%q code=%d", sidB, code)
		}

		_, resA0, code := rpcCall(t, gw.URL, sidA, "tools/list", map[string]any{})
		if code != 0 || resA0["nextCursor"] == nil {
			t.Fatalf("A page 0: code=%d res=%+v", code, resA0)
		}
		_, resB0, code := rpcCall(t, gw.URL, sidB, "tools/list", map[string]any{})
		if code != 0 || resB0["nextCursor"] == nil {
			t.Fatalf("B page 0: code=%d res=%+v", code, resB0)
		}
		// Mid-walk: both sessions must report incomplete=2, verified=0, corrupt=0.
		if v, inc, cor, _ := gw.Stats(); v != 0 || inc != 2 || cor != 0 {
			t.Fatalf("mid-walk stats = (v=%d, inc=%d, cor=%d), want (0, 2, 0)", v, inc, cor)
		}

		_, resA1, code := rpcCall(t, gw.URL, sidA, "tools/list", map[string]any{"cursor": resA0["nextCursor"]})
		if code != 0 || resA1["nextCursor"] == nil {
			t.Fatalf("A page 1: code=%d res=%+v", code, resA1)
		}
		_, resA2, code := rpcCall(t, gw.URL, sidA, "tools/list", map[string]any{"cursor": resA1["nextCursor"]})
		if code != 0 || resA2["nextCursor"] != nil {
			t.Fatalf("A page 2: code=%d res=%+v", code, resA2)
		}
		// Session A complete, Session B still incomplete!
		if v, inc, cor, _ := gw.Stats(); v != 1 || inc != 1 || cor != 0 {
			t.Fatalf("partial multi-session stats = (v=%d, inc=%d, cor=%d), want (1, 1, 0)", v, inc, cor)
		}

		_, resB1, code := rpcCall(t, gw.URL, sidB, "tools/list", map[string]any{"cursor": resB0["nextCursor"]})
		if code != 0 || resB1["nextCursor"] == nil {
			t.Fatalf("B page 1: code=%d res=%+v", code, resB1)
		}
		_, resB2, code := rpcCall(t, gw.URL, sidB, "tools/list", map[string]any{"cursor": resB1["nextCursor"]})
		if code != 0 || resB2["nextCursor"] != nil {
			t.Fatalf("B page 2: code=%d res=%+v", code, resB2)
		}
		if v, inc, cor, _ := gw.Stats(); v != 2 || inc != 0 || cor != 0 {
			t.Fatalf("final stats = (v=%d, inc=%d, cor=%d), want (2, 0, 0)", v, inc, cor)
		}
	})

	t.Run("skipped page synthesized cursor marks session corrupt and unverified", func(t *testing.T) {
		gw := startLoopbackStreamableHTTPMCPTestServer(t, "srv", makeTools())
		sid, _, _ := rpcCall(t, gw.URL, "", "initialize", nil)
		if _, _, code := rpcCall(t, gw.URL, sid, "tools/list", map[string]any{"cursor": "page-2"}); code != -32602 {
			t.Fatalf("skip directly to page-2: code=%d, want -32602", code)
		}
		if v, inc, cor, _ := gw.Stats(); v != 0 || inc != 0 || cor != 1 {
			t.Fatalf("stats after skipped page = (v=%d, inc=%d, cor=%d), want (0, 0, 1)", v, inc, cor)
		}
	})

	t.Run("replayed cursor and mid-walk restart mark sessions corrupt", func(t *testing.T) {
		gw := startLoopbackStreamableHTTPMCPTestServer(t, "srv", makeTools())

		// Session 1: replays page-1 cursor twice.
		sid1, _, _ := rpcCall(t, gw.URL, "", "initialize", nil)
		_, r0, _ := rpcCall(t, gw.URL, sid1, "tools/list", nil)
		cur1 := r0["nextCursor"]
		if _, _, code := rpcCall(t, gw.URL, sid1, "tools/list", map[string]any{"cursor": cur1}); code != 0 {
			t.Fatalf("first use of cur1 failed: %d", code)
		}
		if _, _, code := rpcCall(t, gw.URL, sid1, "tools/list", map[string]any{"cursor": cur1}); code != -32602 {
			t.Fatalf("replayed cur1: code=%d, want -32602", code)
		}

		// Session 2: restarts cursor="" mid-walk before reaching final page.
		sid2, _, _ := rpcCall(t, gw.URL, "", "initialize", nil)
		_, _, _ = rpcCall(t, gw.URL, sid2, "tools/list", nil)
		if _, _, code := rpcCall(t, gw.URL, sid2, "tools/list", map[string]any{}); code != -32602 {
			t.Fatalf("mid-walk cursor restart: code=%d, want -32602", code)
		}

		// Missing Mcp-Session-Id on tools/list also increments corrupt.
		if _, _, code := rpcCall(t, gw.URL, "", "tools/list", nil); code != -32602 {
			t.Fatalf("sessionless tools/list: code=%d, want -32602", code)
		}

		if v, inc, cor, _ := gw.Stats(); v != 0 || inc != 0 || cor != 3 {
			t.Fatalf("stats = (v=%d, inc=%d, cor=%d), want (0, 0, 3)", v, inc, cor)
		}
	})
}

func TestVerifyClaudeSpillReadback(t *testing.T) {
	const sentinel = "SENTINEL_TAIL_8F4A2C91"
	const minBytes = 256 << 10

	workDir := t.TempDir()
	stateDir := t.TempDir()
	claudeCfg := t.TempDir()
	spillDir := filepath.Join(claudeCfg, "projects", "-tmp-proj", "sess-1", "tool-results")
	if err := os.MkdirAll(spillDir, 0o700); err != nil {
		t.Fatal(err)
	}
	spillFile := filepath.Join(spillDir, "toolu_spill_1.txt")
	fullPayload := buildClaudeLargeSpillPayload(sentinel)
	if err := os.WriteFile(spillFile, []byte(fullPayload), 0o600); err != nil {
		t.Fatal(err)
	}

	initLine := `{"type":"system","subtype":"init","session_id":"sess-1","mcp_servers":[{"name":"my.server","status":"connected"}]}`
	spillUseLine := `{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_spill_1","name":"mcp__my_server__large_spill","input":{"tag":"probe"}}]}}`
	spilledNoticeLine := fmt.Sprintf(`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_spill_1","content":"Output too large (291KB). Full output saved to %s"}]}}`, spillFile)
	inlineLeakLine := fmt.Sprintf(`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_spill_1","content":"inline %s"}]}}`, sentinel)
	readUseLine := fmt.Sprintf(`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_read_1","name":"Read","input":{"file_path":%q,"offset":3595,"limit":10}}]}}`, spillFile)
	readOKLine := fmt.Sprintf(`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_read_1","is_error":false,"content":"3601→FINAL_TOKEN=%s"}]}}`, sentinel)
	readDeniedLine := `{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_read_1","is_error":true,"content":"Permission to use Read has been denied in dontAsk mode"}]}}`
	finalReplyLine := fmt.Sprintf(`{"type":"assistant","message":{"content":[{"type":"text","text":"FINAL_TOKEN=%s"}]}}`, sentinel)

	t.Run("rejects inline delivery without spill or Read", func(t *testing.T) {
		raw := strings.Join([]string{initLine, spillUseLine, inlineLeakLine, finalReplyLine}, "\n")
		if err := verifyClaudeSpillReadback([]byte(raw), workDir, stateDir, sentinel, minBytes); err == nil {
			t.Fatal("expected inline delivery without spill/Read to fail verification")
		}
	})

	t.Run("rejects missing Read call even when spilled notice exists", func(t *testing.T) {
		raw := strings.Join([]string{initLine, spillUseLine, spilledNoticeLine, finalReplyLine}, "\n")
		if err := verifyClaudeSpillReadback([]byte(raw), workDir, stateDir, sentinel, minBytes); err == nil {
			t.Fatal("expected missing Read tool_use to fail verification")
		}
	})

	t.Run("rejects denied Read inside confined dontAsk child", func(t *testing.T) {
		raw := strings.Join([]string{initLine, spillUseLine, spilledNoticeLine, readUseLine, readDeniedLine, finalReplyLine}, "\n")
		if err := verifyClaudeSpillReadback([]byte(raw), workDir, stateDir, sentinel, minBytes); err == nil {
			t.Fatal("expected denied Read tool_result to fail verification")
		}
	})

	t.Run("rejects Read targeting file inside workDir instead of external spill path", func(t *testing.T) {
		insideFile := filepath.Join(workDir, "tool-results", "fake.txt")
		if err := os.MkdirAll(filepath.Dir(insideFile), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(insideFile, []byte(fullPayload), 0o600); err != nil {
			t.Fatal(err)
		}
		fakeNotice := fmt.Sprintf(`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"toolu_spill_1","content":"saved to %s"}]}}`, insideFile)
		fakeRead := fmt.Sprintf(`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"toolu_read_1","name":"Read","input":{"file_path":%q}}]}}`, insideFile)
		raw := strings.Join([]string{initLine, spillUseLine, fakeNotice, fakeRead, readOKLine, finalReplyLine}, "\n")
		if err := verifyClaudeSpillReadback([]byte(raw), workDir, stateDir, sentinel, minBytes); err == nil {
			t.Fatal("expected Read inside workDir to fail external spill readability verification")
		}
	})

	t.Run("accepts observed confined Read of external >256KiB spill artifact", func(t *testing.T) {
		raw := strings.Join([]string{initLine, spillUseLine, spilledNoticeLine, readUseLine, readOKLine, finalReplyLine}, "\n")
		if err := verifyClaudeSpillReadback([]byte(raw), workDir, stateDir, sentinel, minBytes); err != nil {
			t.Fatalf("expected valid spill readback to pass, got: %v", err)
		}
	})
}

func TestClassifyClaudeCredentialFailure(t *testing.T) {
	goodInit := harness.HeadlessInit{
		Observed:      true,
		ToolsObserved: true,
		MCPServers:    []harness.HeadlessMCPServer{{Name: "my.server", Status: "connected"}},
		MCPToolCounts: map[string]int{"my.server": 2},
	}

	t.Run("accepts HTTP 401 and expired OAuth session after clean MCP init with zero tool calls", func(t *testing.T) {
		out401 := `{"type":"system","subtype":"init","session_id":"s1"}` + "\n" +
			`{"type":"assistant","error":"authentication_failed","message":{"content":[{"type":"text","text":"Failed to authenticate"}]}}` + "\n" +
			`{"type":"result","subtype":"success","is_error":true,"terminal_reason":"api_error","api_error_status":401,"result":"Failed to authenticate. API Error: 401 {\"type\":\"error\",\"error\":{\"type\":\"authentication_error\",\"message\":\"OAuth token has expired.\"}}"}` + "\n"
		if reason, ok := classifyClaudeCredentialFailure(goodInit, []byte(out401), nil, nil); !ok || reason == "" {
			t.Fatalf("expected 401 auth failure to classify positively, got (%q, %v)", reason, ok)
		}

		outExpiredSession := `{"type":"system","subtype":"init","session_id":"s2"}` + "\n" +
			`{"type":"result","subtype":"error_during_execution","is_error":true,"result":"Failed to authenticate: OAuth session expired and could not be refreshed"}` + "\n"
		if reason, ok := classifyClaudeCredentialFailure(goodInit, []byte(outExpiredSession), nil, nil); !ok || reason == "" {
			t.Fatalf("expected expired OAuth session result to classify positively, got (%q, %v)", reason, ok)
		}
	})

	t.Run("rejects loose oauth substrings, uninitialized launches, failed MCP, HTTP 500, and post-tool-call failures", func(t *testing.T) {
		unrelatedOAuth := `{"type":"system","subtype":"init","session_id":"s3"}` + "\n" +
			`{"type":"result","subtype":"error_during_execution","is_error":true,"result":"MCP server oauth callback endpoint unreachable"}` + "\n"
		if reason, ok := classifyClaudeCredentialFailure(goodInit, []byte(unrelatedOAuth), nil, nil); ok {
			t.Fatalf("expected unrelated oauth error to be rejected, got %q", reason)
		}

		http500 := `{"type":"system","subtype":"init","session_id":"s4"}` + "\n" +
			`{"type":"result","subtype":"error_during_execution","is_error":true,"terminal_reason":"api_error","api_error_status":500,"result":"Internal server error"}` + "\n"
		if reason, ok := classifyClaudeCredentialFailure(goodInit, []byte(http500), nil, nil); ok {
			t.Fatalf("expected HTTP 500 to be rejected, got %q", reason)
		}

		out401 := `{"type":"result","is_error":true,"api_error_status":401,"result":"Failed to authenticate"}` + "\n"
		if _, ok := classifyClaudeCredentialFailure(harness.HeadlessInit{}, []byte(out401), nil, nil); ok {
			t.Fatal("expected uninitialized HeadlessInit (e.g. bad CLI flag regression) to be rejected")
		}

		failedMCPInit := harness.HeadlessInit{
			Observed:      true,
			ToolsObserved: true,
			MCPServers:    []harness.HeadlessMCPServer{{Name: "my.server", Status: "failed"}},
		}
		if _, ok := classifyClaudeCredentialFailure(failedMCPInit, []byte(out401), nil, nil); ok {
			t.Fatal("expected failed MCP server init to be rejected")
		}

		if _, ok := classifyClaudeCredentialFailure(goodInit, []byte(out401), nil, []recordedLiveMCPCall{{Server: "my.server", Tool: "large_spill"}}); ok {
			t.Fatal("expected failure after an executed MCP call to be rejected")
		}
	})
}

func TestLiveClaudeHeadlessStreamableHTTPPaginationNormalizationAndSpill(t *testing.T) {
	if os.Getenv("WF_LIVE_HARNESS_TEST") != "1" {
		t.Skip("set WF_LIVE_HARNESS_TEST=1 to run live claude MCP integration tests")
	}
	claudeBin, err := exec.LookPath("claude")
	if err != nil {
		t.Skipf("claude binary not found on PATH: %v", err)
	}

	cl := harness.HeadlessFor("claude")
	workDir := t.TempDir()
	stateDir := t.TempDir()
	claudeCfgDir := prepareIsolatedLiveClaudeConfigDir(t)

	// Build a >256 KiB (>50,000-char, 3601-line) payload ending with LargeSentinel so
	// Claude Code spills the result to $CLAUDE_CONFIG_DIR/projects/<project>/<session>/tool-results/ ([R14], [R15]).
	const minSpillBytes = 256 << 10
	const sentinel = "SENTINEL_TAIL_8F4A2C91"
	largePayload := buildClaudeLargeSpillPayload(sentinel)
	if len(largePayload) < minSpillBytes {
		t.Fatalf("largePayload len = %d, want >= %d", len(largePayload), minSpillBytes)
	}

	gw := startLoopbackStreamableHTTPMCPTestServer(t, "my.server", []liveMCPToolSpec{
		{
			Name:        "alpha_ping",
			Description: "Deterministic ping tool",
			Handler: func(args json.RawMessage) (string, bool) {
				return "PONG:" + string(bytes.TrimSpace(args)), false
			},
		},
		{
			Name:        "large_spill",
			Description: "Returns a >256 KiB multi-line text payload ending with a trailing sentinel",
			Handler: func(_ json.RawMessage) (string, bool) {
				return largePayload, false
			},
		},
		{
			Name:        "secret_drop",
			Description: "Should be removed by --disallowedTools mcp__my_server__secret_drop",
			Handler: func(_ json.RawMessage) (string, bool) {
				return "unexpected", false
			},
		},
	})

	mcpCfg := filepath.Join(stateDir, "claude-live.mcp.json")
	mcpDoc, _ := json.Marshal(map[string]any{
		"mcpServers": map[string]any{
			"my.server": map[string]any{
				"type": "http",
				"url":  gw.URL,
			},
		},
	})
	if err := os.WriteFile(mcpCfg, mcpDoc, 0o600); err != nil {
		t.Fatal(err)
	}

	plan, err := cl.BuildLaunch(harness.LaunchContext{
		Bin: claudeBin,
		Dir: workDir,
	}, harness.HeadlessSpawn{
		Bin:               claudeBin,
		Workspace:         workDir,
		StateDir:          stateDir,
		Sandbox:           harness.SandboxReadOnly, // --permission-mode dontAsk
		MCPStartupTimeout: 15 * time.Second,
		MCPToolTimeout:    90 * time.Second,
		Tools: harness.ToolPolicy{
			MCP:             harness.MCPPolicy{Mode: harness.MCPOnly, Config: mcpCfg},
			AllowedTools:    []string{"mcp__my.server__*"},
			DisallowedTools: []string{"mcp__my.server__secret_drop"},
		},
	})
	if err != nil {
		t.Fatalf("claude BuildLaunch: %v", err)
	}

	baseEnv := append(
		harness.ScrubbedEnv(os.Environ(), append(harness.HeadlessScrub(), "CLAUDE_CONFIG_DIR")),
		"CLAUDE_CONFIG_DIR="+claudeCfgDir,
	)

	t.Run("byte-0 Streamable HTTP discovery 3-page tools/list and dotted --disallowedTools filtering", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		outPath := filepath.Join(t.TempDir(), "claude-init.stdout")
		outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer outFile.Close()

		argv := append(slices.Clone(plan.Argv), "--max-turns", "1")
		cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
		cmd.Dir = workDir
		// Dead loopback ANTHROPIC_BASE_URL stops cleanly right after emitting byte-0 system/init ([R8],[R9]).
		cmd.Env = append(append(slices.Clone(baseEnv), plan.Env...), "ANTHROPIC_BASE_URL=http://127.0.0.1:1")
		cmd.Stdin = strings.NewReader("hi\n")
		cmd.Stdout = outFile
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		_ = cmd.Run()

		hi := cl.ReadInit(outPath)
		if !hi.Observed || !hi.ToolsObserved {
			rawOut, _ := os.ReadFile(outPath)
			t.Fatalf("expected Observed && ToolsObserved from live claude byte-0 init, got %+v\nstdout=%s\nstderr=%s", hi, rawOut, stderr.String())
		}
		if len(hi.FailedMCP()) != 0 {
			t.Fatalf("FailedMCP = %+v", hi.FailedMCP())
		}
		// 3 tools served across 3 pages minus 1 disallowed tool (secret_drop) = 2 tools reverse-mapped to "my.server"!
		if hi.MCPToolCounts["my.server"] != 2 {
			t.Fatalf("MCPToolCounts = %+v, want my.server=2 (tools=%v)", hi.MCPToolCounts, hi.Tools)
		}
		if slices.Contains(hi.Tools, "mcp__my_server__secret_drop") {
			t.Fatalf("--disallowedTools failed to strip mcp__my_server__secret_drop: %v", hi.Tools)
		}
		verified, incomplete, corrupt, _ := gw.Stats()
		if verified < 1 || incomplete != 0 || corrupt != 0 {
			t.Fatalf("gateway inventory stats: verified=%d incomplete=%d corrupt=%d", verified, incomplete, corrupt)
		}
	})

	t.Run("live dontAsk tool execution and >256KiB ~/.claude/projects/.../tool-results/ spill readback", func(t *testing.T) {
		login := cl.LoginCheck(claudeBin)
		authCmd := exec.Command(login.Argv[0], login.Argv[1:]...)
		authCmd.Env = baseEnv
		authOut, authErr := authCmd.CombinedOutput()
		authExit := 0
		if authErr != nil {
			if ee, ok := errors.AsType[*exec.ExitError](authErr); ok {
				authExit = ee.ExitCode()
			} else {
				authExit = 1
			}
		}
		if !login.LoggedIn(authOut, authExit) {
			t.Skipf("skipping live Claude LLM spill turn: claude auth status not logged in (%s)", bytes.TrimSpace(authOut))
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		outPath := filepath.Join(t.TempDir(), "claude-live-spill.stdout")
		outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer outFile.Close()

		prompt := "Call the MCP tool `mcp__my_server__large_spill` with `{\"tag\":\"probe\"}`. " +
			"Its >256 KiB (3601-line) output exceeds the inline limit and is saved to a `tool-results` file on disk. " +
			"Use the `Read` tool on that saved file path (for example with `offset: 3590, limit: 20`) to read the final line, " +
			"and reply with the exact `FINAL_TOKEN=...` value and nothing else."

		cmd := exec.CommandContext(ctx, plan.Argv[0], plan.Argv[1:]...)
		cmd.Dir = workDir
		cmd.Env = append(slices.Clone(baseEnv), plan.Env...)
		cmd.Stdin = strings.NewReader(prompt)
		cmd.Stdout = outFile
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		runErr := cmd.Run()

		rawOut, readOutErr := os.ReadFile(outPath)
		if readOutErr != nil {
			t.Fatalf("read claude stdout %s: %v", outPath, readOutErr)
		}

		// Always verify byte-0 launch, MCP connection, 3-page pagination, and
		// --disallowedTools filtering before considering any credential skip ([TA3]).
		hi := cl.ReadInit(outPath)
		if !hi.Observed || !hi.ToolsObserved {
			t.Fatalf("expected Observed && ToolsObserved before LLM turn, got %+v\nstdout=%s\nstderr=%s", hi, rawOut, stderr.String())
		}
		if len(hi.FailedMCP()) != 0 || hi.MCPToolCounts["my.server"] != 2 {
			t.Fatalf("unexpected MCP init before LLM turn: %+v", hi)
		}
		verified, incomplete, corrupt, gwCalls := gw.Stats()
		if verified < 1 || incomplete != 0 || corrupt != 0 {
			t.Fatalf("gateway inventory stats: verified=%d incomplete=%d corrupt=%d", verified, incomplete, corrupt)
		}

		reading := cl.ReadStream(harness.StreamReadContext{}, outPath)
		if runErr != nil || reading.End == harness.HeadlessEndError {
			if reason, ok := classifyClaudeCredentialFailure(hi, rawOut, reading.MCPCalls, gwCalls); ok {
				t.Skipf("skipping live Claude LLM spill turn due to positively identified Anthropic credential failure: %s", reason)
			}
		}
		if runErr != nil {
			t.Fatalf("claude live spill run failed: %v (reading=%+v stderr=%s)", runErr, reading, stderr.String())
		}
		if err := verifyClaudeSpillReadback(rawOut, workDir, stateDir, gw.LargeSentinel, minSpillBytes); err != nil {
			t.Fatalf("claude spill readback verification failed: %v\nstdout=%s", err, rawOut)
		}
		if !strings.Contains(reading.LastMessage, gw.LargeSentinel) {
			t.Fatalf("expected Claude to read back spilled trailing sentinel %q, got LastMessage=%q", gw.LargeSentinel, reading.LastMessage)
		}
		sawSpillCall := false
		for _, mc := range reading.MCPCalls {
			if mc.Server == "my.server" && mc.Tool == "large_spill" && mc.Status == "completed" {
				sawSpillCall = true
			}
		}
		if !sawSpillCall {
			t.Fatalf("expected reverse-mapped ObservedMCPCall for my.server/large_spill, got %+v", reading.MCPCalls)
		}
	})
}
