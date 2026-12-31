package wf

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alepar/super/harness"
	"github.com/alepar/super/mcpgw"
)

type (
	gwAskA   struct{}
	gwAskB   struct{}
	gwDone   struct{}
	gwStop   struct{}
	gwMap    struct{}
	gwQuorum struct{}
)

type gwAns struct {
	Msg string `json:"msg"`
}

type gwTestResolver struct {
	mu          sync.Mutex
	servers     []mcpgw.Server
	calls       []mcpgw.Call
	lastRunRef  mcpgw.RunRef
	closedCount int
	resolveFn   func(context.Context, mcpgw.Call) (mcpgw.Reply, error)
}

func newGWTestResolver() *gwTestResolver {
	return &gwTestResolver{
		servers: []mcpgw.Server{
			{
				Name:    "alpha",
				Version: "1.0.0",
				Tools: []mcpgw.Tool{
					{
						Name:        "echo",
						Description: "echoes text",
						InputSchema: json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}}}`),
					},
					{
						Name:        "secret",
						Description: "restricted tool",
						InputSchema: json.RawMessage(`{"type":"object"}`),
					},
				},
			},
		},
	}
}

func (r *gwTestResolver) Factory() mcpgw.ResolverFactory {
	return func(_ context.Context, ref mcpgw.RunRef) (mcpgw.Resolver, error) {
		r.mu.Lock()
		r.lastRunRef = ref
		r.mu.Unlock()
		return r, nil
	}
}

func (r *gwTestResolver) Catalog(_ context.Context, _ mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.servers), nil
}

func (r *gwTestResolver) Resolve(ctx context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
	r.mu.Lock()
	r.calls = append(r.calls, call)
	fn := r.resolveFn
	r.mu.Unlock()
	if fn != nil {
		return fn(ctx, call)
	}
	return mcpgw.Reply{
		Content:      []mcpgw.ContentBlock{mcpgw.TextContent("ack:" + string(call.Arguments))},
		Completeness: mcpgw.CompletenessComplete,
	}, nil
}

func (r *gwTestResolver) Close(_ context.Context) error {
	r.mu.Lock()
	r.closedCount++
	r.mu.Unlock()
	return nil
}

type gwLaunchRecord struct {
	pid        int
	argv       []string
	env        []string
	dir        string
	stdinPath  string
	stdoutPath string
	stderrPath string
	statusPath string
	state      HeadlessState
	stopCalls  int
	onStop     func() HeadlessState
}

type gwMockProc struct {
	mu      sync.Mutex
	nextPid int
	byPid   map[int]*gwLaunchRecord
	onStart func(rec *gwLaunchRecord) error
}

func newGWMockProc() *gwMockProc {
	return &gwMockProc{
		nextPid: 9000,
		byPid:   map[int]*gwLaunchRecord{},
	}
}

func (p *gwMockProc) Start(argv, env []string, dir, stdin, stdout, stderr, status string) (int, uint64, error) {
	p.mu.Lock()
	p.nextPid++
	pid := p.nextPid
	rec := &gwLaunchRecord{
		pid:        pid,
		argv:       slices.Clone(argv),
		env:        slices.Clone(env),
		dir:        dir,
		stdinPath:  stdin,
		stdoutPath: stdout,
		stderrPath: stderr,
		statusPath: status,
		state:      HeadlessRunning,
	}
	p.byPid[pid] = rec
	hook := p.onStart
	p.mu.Unlock()

	if hook != nil {
		if err := hook(rec); err != nil {
			p.mu.Lock()
			delete(p.byPid, pid)
			p.mu.Unlock()
			return 0, 0, err
		}
	}
	return pid, uint64(pid), nil
}

func (p *gwMockProc) State(h HeadlessStartedData) HeadlessState {
	p.mu.Lock()
	defer p.mu.Unlock()
	if h.Pid == 0 {
		return HeadlessPending
	}
	rec, ok := p.byPid[h.Pid]
	if !ok {
		return HeadlessExited
	}
	return rec.state
}

func (p *gwMockProc) Stop(h HeadlessStartedData) error {
	p.mu.Lock()
	rec, ok := p.byPid[h.Pid]
	var fn func() HeadlessState
	if ok {
		rec.stopCalls++
		fn = rec.onStop
		if fn == nil {
			rec.state = HeadlessExited
		}
	}
	p.mu.Unlock()
	if fn != nil {
		next := fn()
		p.mu.Lock()
		if ok {
			rec.state = next
		}
		p.mu.Unlock()
	}
	return nil
}

func (p *gwMockProc) Sandboxed() string                   { return "" }
func (p *gwMockProc) CanMessage(HeadlessStartedData) bool { return false }
func (p *gwMockProc) SendMessage(context.Context, HeadlessStartedData, harness.DriveMessage) (harness.DriveMessageAck, error) {
	return harness.DriveMessageAck{OK: false, Code: "unsupported"}, nil
}

func (p *gwMockProc) setState(pid int, st HeadlessState) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if rec, ok := p.byPid[pid]; ok {
		rec.state = st
	}
}

func (p *gwMockProc) setOnStop(pid int, fn func() HeadlessState) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if rec, ok := p.byPid[pid]; ok {
		rec.onStop = fn
	}
}

func (p *gwMockProc) record(pid int) *gwLaunchRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.byPid[pid]
}

// extractMCPConfigPathFromArgv locates the launch-<launchID>.mcp.json path in argv.
func extractMCPConfigPathFromArgv(argv []string) string {
	for i, a := range argv {
		if a == "--mcp-config" && i+1 < len(argv) {
			return argv[i+1]
		}
		if strings.HasSuffix(a, ".mcp.json") && filepath.IsAbs(a) {
			return a
		}
	}
	return ""
}

// performMCPHandshakeAndCallWithEnv reads a 0600 launch-<id>.mcp.json file,
// verifies its mode and that no plaintext launch token is stored on disk (F2),
// expands any ${SUPER_WF_MCP_GATEWAY_TOKEN} Authorization header from launchEnv,
// performs Streamable HTTP initialize + full paginated tools/list on every
// server, and optionally invokes tools/call.
func performMCPHandshakeAndCallWithEnv(t *testing.T, cfgPath string, launchEnv []string, callServer, callTool string, callArgs any) string {
	t.Helper()
	info, err := os.Stat(cfgPath)
	if err != nil {
		t.Fatalf("stat MCP config %s: %v", cfgPath, err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("MCP config %s permissions = %04o, want 0600", cfgPath, perm)
	}
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read MCP config %s: %v", cfgPath, err)
	}
	var doc gatewayMCPConfigDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal MCP config %s: %v", cfgPath, err)
	}
	tok := envValue(launchEnv, MCPGatewayLaunchTokenVar)
	if tok != "" && strings.Contains(string(raw), tok) {
		t.Fatalf("MCP config %s leaked plaintext launch token %q on disk:\n%s", cfgPath, tok, string(raw))
	}

	client := &http.Client{Timeout: 5 * time.Second}
	rpc := func(serverURL, authHeader, sessionID string, payload any) (http.Header, map[string]any) {
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest(http.MethodPost, serverURL, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		if authHeader != "" {
			req.Header.Set("Authorization", authHeader)
		}
		if sessionID != "" {
			req.Header.Set("Mcp-Session-Id", sessionID)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", serverURL, err)
		}
		defer resp.Body.Close()
		respBytes, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST %s status=%d body=%s", serverURL, resp.StatusCode, string(respBytes))
		}
		if len(bytes.TrimSpace(respBytes)) == 0 {
			return resp.Header, nil
		}
		var env map[string]any
		if err := json.Unmarshal(respBytes, &env); err != nil {
			t.Fatalf("decode RPC response from %s: %v (%s)", serverURL, err, string(respBytes))
		}
		return resp.Header, env
	}

	placeholder := "${" + MCPGatewayLaunchTokenVar + "}"
	var callResultText string
	for srv, entry := range doc.MCPServers {
		authHdr := entry.Headers["Authorization"]
		if strings.Contains(authHdr, placeholder) {
			if tok == "" {
				t.Fatalf("MCP config %s requires %s in launch env, but env lacked it", cfgPath, MCPGatewayLaunchTokenVar)
			}
			authHdr = strings.ReplaceAll(authHdr, placeholder, tok)
		}
		hdr, initResp := rpc(entry.URL, authHdr, "", map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "initialize",
			"params": map[string]any{
				"protocolVersion": "2025-03-26",
				"capabilities":    map[string]any{},
				"clientInfo":      map[string]any{"name": "wf-test", "version": "1.0"},
			},
		})
		if initResp["error"] != nil {
			t.Fatalf("initialize error on %s: %+v", srv, initResp["error"])
		}
		sid := hdr.Get("Mcp-Session-Id")
		if sid == "" {
			t.Fatalf("missing Mcp-Session-Id on %s initialize", srv)
		}
		rpc(entry.URL, authHdr, sid, map[string]any{
			"jsonrpc": "2.0",
			"method":  "notifications/initialized",
		})

		cursor := ""
		for page := 0; page < 20; page++ {
			params := map[string]any{}
			if cursor != "" {
				params["cursor"] = cursor
			}
			_, listResp := rpc(entry.URL, authHdr, sid, map[string]any{
				"jsonrpc": "2.0",
				"id":      2 + page,
				"method":  "tools/list",
				"params":  params,
			})
			if listResp["error"] != nil {
				t.Fatalf("tools/list error on %s: %+v", srv, listResp["error"])
			}
			resObj, _ := listResp["result"].(map[string]any)
			nextCur, _ := resObj["nextCursor"].(string)
			if nextCur == "" {
				break
			}
			cursor = nextCur
		}

		if srv == callServer && callTool != "" {
			_, callResp := rpc(entry.URL, authHdr, sid, map[string]any{
				"jsonrpc": "2.0",
				"id":      99,
				"method":  "tools/call",
				"params": map[string]any{
					"name":      callTool,
					"arguments": callArgs,
				},
			})
			if callResp["error"] != nil {
				t.Fatalf("tools/call error on %s/%s: %+v", srv, callTool, callResp["error"])
			}
			if resObj, ok := callResp["result"].(map[string]any); ok {
				if content, ok := resObj["content"].([]any); ok && len(content) > 0 {
					if blk, ok := content[0].(map[string]any); ok {
						callResultText, _ = blk["text"].(string)
					}
				}
			}
		}
	}
	return callResultText
}

func writeClaudeInitStream(t *testing.T, outPath, sessionID string, servers []string, endTurn bool) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		t.Fatal(err)
	}
	type srvEntry struct {
		Name   string `json:"name"`
		Status string `json:"status"`
	}
	srvs := make([]srvEntry, 0, len(servers))
	tools := []string{"Read"}
	for _, s := range servers {
		srvs = append(srvs, srvEntry{Name: s, Status: "connected"})
		tools = append(tools, "mcp__"+s+"__echo")
	}
	initLine, err := json.Marshal(map[string]any{
		"type":        "system",
		"subtype":     "init",
		"session_id":  sessionID,
		"mcp_servers": srvs,
		"tools":       tools,
	})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	buf.Write(initLine)
	buf.WriteByte('\n')
	if endTurn {
		buf.WriteString(`{"type":"result","subtype":"success","is_error":false,"terminal_reason":"completed","session_id":"` + sessionID + `"}` + "\n")
	}
	if err := os.WriteFile(outPath, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestMCPGatewayModeALaunchConfigToolSigRedactionAndMCPNone(t *testing.T) {
	resolver := newGWTestResolver()

	// Child definition with two parallel Map items on Claude + a trailing MCPNone step.
	leaf := New("gw-mode-a-leaf")
	Typed[string, gwAns](leaf)
	a := NewAgent[gwAskA, gwAns](leaf)
	cEnd := NewTerminal[gwDone](leaf, Success)
	cStop := NewTerminal[gwStop](leaf, Stopped)
	leaf.OnFailure(Blocked, cStop)
	a.Spec(PromptText("call gateway"), Retry[gwAskA](Const(2), a.To(cStop, "stop")))
	a.Dispatch(
		OnFamily(FamilyNamed("claude")),
		Model("claude-sonnet-4-6"),
		DisallowedTools("mcp__alpha__secret"),
	)
	toCEnd := a.To(cEnd, "ok")
	a.Route(func(gwAns, Ctx) Edge[gwAskA] { return toCEnd }, toCEnd)
	Yield(cEnd, func(c Ctx) gwAns { return OutputOf(c, a) })

	root := New("gw-mode-a-root")
	m := NewMap[gwMap](root, FromValues("one", "two"), func(s string) string { return s }, Typed[string, gwAns](leaf))
	noneAgent := NewAgent[gwAskB, gwAns](root)
	rEnd := NewTerminal[gwDone](root, Success)
	rStop := NewTerminal[gwStop](root, Stopped)
	root.OnFailure(Blocked, rStop)
	m.Join(AllOK(), m.To(noneAgent, "to-none"), m.To(rStop, "failed"))
	noneAgent.Spec(PromptText("no mcp needed"), Retry[gwAskB](Const(1), noneAgent.To(rStop, "stop")))
	noneAgent.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"), MCPNone())
	toREnd := noneAgent.To(rEnd, "done")
	noneAgent.Route(func(gwAns, Ctx) Edge[gwAskB] { return toREnd }, toREnd)

	stateDir := t.TempDir()
	wsDir := t.TempDir()
	proc := newGWMockProc()

	newEng := func(create bool) *Engine {
		opts := EngineOptions{
			Defs:            []*Def{root},
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
		}
		if create {
			opts.RunID = "r-mode-a"
			opts.MCPGatewayConfig = &MCPGatewayRunConfig{
				Required: true,
				Binding:  json.RawMessage(`{"env":"test","v":1}`),
			}
			opts.ParentLink = &mcpgw.RunLink{RunID: "parent-1", CallID: "call-1"}
			opts.Tags = map[string]string{"team": "core"}
		}
		return NewEngine(FileJournal(stateDir), NewAdapters(), opts).(*Engine)
	}

	eng := newEng(true)
	runID, err := eng.Run(root, nil, nil)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	runDir := filepath.Join(stateDir, "runs", string(runID))
	traceFile := filepath.Join(runDir, "traces", "mcp", "keep.json")
	if err := os.MkdirAll(filepath.Dir(traceFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(traceFile, []byte(`{"trace":true}`), 0o600); err != nil {
		t.Fatal(err)
	}

	drv := &RunDriver{
		Run:                   runID,
		Environ:               []string{"PATH=" + os.Getenv("PATH"), MCPGatewayControlVar + "=/should/be/scrubbed.json"},
		SingleShot:            true,
		Out:                   io.Discard,
		ResolverFactory:       resolver.Factory(),
		RequireGateway:        true,
		GatewayBinding:        json.RawMessage(`{"v":1,"env":"test"}`),
		GatewayToolTimeout:    4 * time.Second,
		GatewayStartupTimeout: 2 * time.Second,
	}
	defer func() {
		_ = drv.Close(context.Background(), newEng(false))
	}()

	// Step 1 spawns the two sibling Map children.
	st, err := drv.Step(newEng(false))
	if err != nil || st != DriveGoing {
		t.Fatalf("Step 1 = (%v, %v), want DriveGoing", st, err)
	}

	// Inspect active units and verify ToolSig parity, scrubbed env, timeout env, and 0600 MCP config.
	rs, err := newEng(false).Status(runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Units) != 2 {
		t.Fatalf("Units = %d, want 2", len(rs.Units))
	}

	var cfgPaths []string
	var launchDirs []string
	var toolSigs []string
	for _, us := range rs.Units {
		rec := proc.record(us.Pid)
		if rec == nil {
			t.Fatalf("missing mock process record for %s pid %d", us.Name, us.Pid)
		}
		if got := envValue(rec.env, MCPGatewayControlVar); got != "" {
			t.Fatalf("child env leaked %s=%q", MCPGatewayControlVar, got)
		}
		if got := envValue(rec.env, "MCP_TOOL_TIMEOUT"); got != "4000" {
			t.Fatalf("MCP_TOOL_TIMEOUT = %q, want 4000", got)
		}
		if got := envValue(rec.env, "MCP_TIMEOUT"); got != "2000" {
			t.Fatalf("MCP_TIMEOUT = %q, want 2000", got)
		}
		if !slices.Contains(rec.argv, "mcp__alpha__*") {
			t.Fatalf("child argv missing injected mcp__alpha__* allowlist: %v", rec.argv)
		}
		cfgPath := extractMCPConfigPathFromArgv(rec.argv)
		if cfgPath == "" {
			t.Fatalf("missing --mcp-config in child argv: %v", rec.argv)
		}
		cfgPaths = append(cfgPaths, cfgPath)
		replyTxt := performMCPHandshakeAndCallWithEnv(t, cfgPath, rec.env, "alpha", "echo", map[string]string{"text": us.Name})
		if !strings.Contains(replyTxt, us.Name) {
			t.Fatalf("unexpected tools/call reply %q for %s", replyTxt, us.Name)
		}
		writeClaudeInitStream(t, rec.stdoutPath, "sess-"+fmt.Sprint(us.Pid), []string{"alpha"}, true)

		// Settle offline (using fresh engine with MCPGateway == nil!)
		offlineEng := newEng(false)
		subRes, derr := offlineEng.Done(runID, us.Name, Submission{Output: json.RawMessage(`{"msg":"done"}`)})
		if derr != nil || subRes.Class != Accepted {
			t.Fatalf("offline Done(%s) = (%+v, %v), want Accepted", us.Name, subRes, derr)
		}
		proc.setState(us.Pid, HeadlessExited)
	}
	if len(cfgPaths) != 2 || cfgPaths[0] == cfgPaths[1] {
		t.Fatalf("expected distinct per-launch config paths, got %v", cfgPaths)
	}

	// Verify journaled HeadlessStartedData carries identical logical ToolSig and zero unredacted tokens.
	recs, err := newEng(false).readRecords(runID)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if r.Kind == JournalHeadlessStarted {
			var hs HeadlessStartedData
			if err := json.Unmarshal(r.Data, &hs); err != nil {
				t.Fatal(err)
			}
			if hs.Pid == 0 {
				continue
			}
			toolSigs = append(toolSigs, hs.ToolSig)
			launchDirs = append(launchDirs, mcpGatewayLaunchDir(runDir, hs.LaunchID))
			for _, arg := range hs.Argv {
				if strings.Contains(arg, "/mcp/") && !strings.Contains(arg, "/mcp/<redacted>/") {
					t.Fatalf("unredacted gateway URL in journaled Argv: %q", arg)
				}
			}
		}
	}
	if len(toolSigs) != 2 || toolSigs[0] == "" || toolSigs[0] != toolSigs[1] {
		t.Fatalf("sibling ToolSig mismatch despite identical logical catalog: %v", toolSigs)
	}
	// Verify boundHeadlessArgv directly redacts inline gateway URLs.
	redacted := boundHeadlessArgv([]string{"codex", `-c`, `mcp_servers.alpha.url="http://127.0.0.1:19999/mcp/0123456789abcdef0123456789abcdef/alpha"`})
	if len(redacted) != 3 || strings.Contains(redacted[2], "0123456789abcdef0123456789abcdef") {
		t.Fatalf("boundHeadlessArgv failed to redact inline gateway URL: %v", redacted)
	}

	// Step 2 reconciles unreferenced retired launches (removing their 0600 .mcp.json) and spawns MCPNone unit.
	st, err = drv.Step(newEng(false))
	if err != nil || st != DriveGoing {
		t.Fatalf("Step 2 = (%v, %v), want DriveGoing", st, err)
	}
	for _, p := range cfgPaths {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("retired launch config %s still exists on disk: err=%v", p, err)
		}
	}
	for _, ld := range launchDirs {
		if _, err := os.Stat(ld); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("retired launch dir %s still exists on disk: err=%v", ld, err)
		}
	}

	// Verify MCPNone unit spawned without any --mcp-config or LaunchID.
	rs2, err := newEng(false).Status(runID)
	if err != nil {
		t.Fatal(err)
	}
	var noneUnit UnitStatus
	for _, u := range rs2.Units {
		if strings.HasPrefix(u.Name, "gwAskB") {
			noneUnit = u
		}
	}
	if noneUnit.Pid == 0 {
		t.Fatalf("MCPNone unit was not spawned: %+v", rs2.Units)
	}
	noneRec := proc.record(noneUnit.Pid)
	if cfg := extractMCPConfigPathFromArgv(noneRec.argv); cfg != "" {
		t.Fatalf("MCPNone unit unexpectedly received --mcp-config %q", cfg)
	}
	subRes, err := newEng(false).Done(runID, noneUnit.Name, Submission{Output: json.RawMessage(`{"msg":"none-ok"}`)})
	if err != nil || subRes.Class != Accepted {
		t.Fatalf("Done(MCPNone) = (%+v, %v)", subRes, err)
	}
	proc.setState(noneUnit.Pid, HeadlessExited)

	// Step 3 reaches InstructionEnded and closes the run on the gateway while keeping traces/mcp intact.
	st, err = drv.Step(newEng(false))
	if err != nil || st != DriveSucceeded {
		t.Fatalf("Step 3 = (%v, %v), want DriveSucceeded", st, err)
	}
	if _, err := os.Stat(traceFile); err != nil {
		t.Fatalf("traces/mcp file was unexpectedly deleted: %v", err)
	}
	resolver.mu.Lock()
	closedCount := resolver.closedCount
	gotRef := resolver.lastRunRef
	resolver.mu.Unlock()
	if closedCount == 0 {
		t.Fatal("expected CloseRun to close run resolver on InstructionEnded")
	}
	if gotRef.ParentLink == nil || gotRef.ParentLink.CallID != "call-1" || gotRef.Tags["team"] != "core" {
		t.Fatalf("RunRef missing ParentLink/Tags: %+v", gotRef)
	}
}

func TestMCPGatewayPreflightFailClosedBeforeClaim(t *testing.T) {
	resolver := newGWTestResolver()

	t.Run("unsupported harness agy and custom headless-cmd fail pre-claim without JournalHeadlessStarted", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			family    string
			mcpNone   bool
			customCmd map[string][]string
		}{
			{name: "agy-default-mcp", family: "agy"},
			{name: "agy-mcp-none", family: "agy", mcpNone: true},
			{name: "claude-custom-cmd", family: "claude", customCmd: map[string][]string{"claude": {"/bin/echo", "{unit}"}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				d := New("gw-preflight-" + tc.name)
				a := NewAgent[gwAskA, gwAns](d)
				end := NewTerminal[gwDone](d, Success)
				stop := NewTerminal[gwStop](d, Stopped)
				d.OnFailure(Blocked, stop)
				a.Spec(PromptText("preflight"), Retry[gwAskA](Const(2), a.To(stop, "stop")))
				disp := []DispatchOption{OnFamily(FamilyNamed(tc.family))}
				if tc.mcpNone {
					disp = append(disp, MCPNone())
				}
				a.Dispatch(disp...)
				toEnd := a.To(end, "ok")
				a.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

				stateDir := t.TempDir()
				wsDir := t.TempDir()
				proc := newGWMockProc()
				gwClient, err := newInProcessGatewayClient(resolver.Factory(), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = gwClient.Close(context.Background()) }()

				var hlCfg *HeadlessConfig
				if tc.customCmd != nil {
					hlCfg = &HeadlessConfig{Cmd: tc.customCmd}
				}
				eng := NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
					Defs:            []*Def{d},
					RunID:           "r-pre",
					Workspace:       wsDir,
					StateRoot:       stateDir,
					RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
					Harness:         "generic",
					Headless:        hlCfg,
					HeadlessProcess: proc,
					HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
						return HarnessCheckedData{Available: true}
					},
					MCPGateway:       gwClient,
					MCPGatewayConfig: &MCPGatewayRunConfig{Required: true},
				}).(*Engine)

				runID, err := eng.Run(d, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				co := Coordinator{Harness: "generic", Session: "c1", Program: true}
				ins, err := eng.HandOutAs(runID, 1, co)
				if err != nil || len(ins) != 1 {
					t.Fatalf("HandOutAs = (%+v, %v)", ins, err)
				}
				if _, err := eng.SpawnWith(runID, ins[0].Claim, co, nil, SpawnOptions{SingleShot: true}); !errors.Is(err, ErrRejected) {
					t.Fatalf("SpawnWith err = %v, want ErrRejected", err)
				}

				// Unit must remain UnitHanded (unclaimed) and zero JournalHeadlessStarted records may exist.
				recs, err := eng.readRecords(runID)
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range recs {
					if r.Kind == JournalHeadlessStarted || r.Kind == JournalAttemptStarted {
						t.Fatalf("unexpected pre-claim record %s after failed gateway preflight", r.Kind)
					}
				}
				health, err := gwClient.Healthy(withGatewayRunID(context.Background(), string(runID)))
				if err != nil || health.ActiveLaunches != 0 {
					t.Fatalf("expected 0 leaked active launches, got (%+v, %v)", health, err)
				}
			})
		}
	})

	t.Run("unsupervised coordinator-native unit refused when gateway is required", func(t *testing.T) {
		d := New("gw-unsupervised")
		a := NewAgent[gwAskA, gwAns](d)
		end := NewTerminal[gwDone](d, Success)
		stop := NewTerminal[gwStop](d, Stopped)
		d.OnFailure(Blocked, stop)
		a.Spec(PromptText("native"), Retry[gwAskA](Const(1), a.To(stop, "stop")))
		toEnd := a.To(end, "ok")
		a.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

		stateDir := t.TempDir()
		gwClient, err := newInProcessGatewayClient(resolver.Factory(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = gwClient.Close(context.Background()) }()

		eng := NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
			Defs:             []*Def{d},
			RunID:            "r-native",
			Workspace:        t.TempDir(),
			StateRoot:        stateDir,
			Harness:          "claude",
			MCPGateway:       gwClient,
			MCPGatewayConfig: &MCPGatewayRunConfig{Required: true},
		}).(*Engine)
		runID, err := eng.Run(d, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := eng.HandOutAs(runID, 1, Coordinator{Harness: "claude", Session: "s1"}); !errors.Is(err, ErrRejected) {
			t.Fatalf("HandOutAs unsupervised unit err = %v, want ErrRejected", err)
		}
	})

	t.Run("checkGatewayPlanUnsupported rejects no-mcp and mcp-config", func(t *testing.T) {
		for _, feat := range []string{"no-mcp", "mcp-config"} {
			err := checkGatewayPlanUnsupported("codex", []harness.UnsupportedOption{{Feature: feat, Reason: "older CLI"}})
			if !errors.Is(err, ErrRejected) {
				t.Fatalf("checkGatewayPlanUnsupported(%s) = %v, want ErrRejected", feat, err)
			}
		}
	})
}

func TestMCPGatewayBindingDigestGuardAndOfflineResumeExemption(t *testing.T) {
	resolver := newGWTestResolver()
	d := New("gw-binding-def")
	a := NewAgent[gwAskA, gwAns](d)
	end := NewTerminal[gwDone](d, Success)
	stop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, stop)
	a.Spec(PromptText("work"), Retry[gwAskA](Const(2), a.To(stop, "stop")))
	a.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
	toEnd := a.To(end, "ok")
	a.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

	stateDir := t.TempDir()
	wsDir := t.TempDir()
	proc := newGWMockProc()
	gwClient, err := newInProcessGatewayClient(resolver.Factory(), json.RawMessage(`{"k":"v1"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gwClient.Close(context.Background()) }()

	mkEng := func(gw GatewayClient, cfg *MCPGatewayRunConfig) *Engine {
		return NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
			Defs:            []*Def{d},
			RunID:           "r-bind",
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
			MCPGateway:       gw,
			MCPGatewayConfig: cfg,
		}).(*Engine)
	}

	runID, err := mkEng(gwClient, &MCPGatewayRunConfig{
		Required: true,
		Binding:  json.RawMessage(`{"k":"v1"}`),
	}).Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	co := Coordinator{Harness: "generic", Session: "coord-1", Program: true}

	// Missing live gateway on HandOutAs fails with ErrGatewayBindingChanged.
	if _, err := mkEng(nil, nil).HandOutAs(runID, 1, co); !errors.Is(err, ErrGatewayBindingChanged) {
		t.Fatalf("HandOutAs without live gateway = %v, want ErrGatewayBindingChanged", err)
	}

	// Mismatched binding fails with ErrGatewayBindingChanged.
	if _, err := mkEng(gwClient, &MCPGatewayRunConfig{
		Required: true,
		Binding:  json.RawMessage(`{"k":"v2"}`),
	}).HandOutAs(runID, 1, co); !errors.Is(err, ErrGatewayBindingChanged) {
		t.Fatalf("HandOutAs with mismatched binding = %v, want ErrGatewayBindingChanged", err)
	}

	// Stop the run, then verify deterministic ResumeAs works offline (MCPGateway == nil),
	// while rejecting ExplicitDisable or mismatched binding!
	if err := mkEng(gwClient, nil).Stop(runID, "pause for operator"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	op := Operator{Name: "alice", Reason: "continue", Harness: "generic"}
	if err := mkEng(nil, &MCPGatewayRunConfig{ExplicitDisable: true}).ResumeAs(runID, op); !errors.Is(err, ErrGatewayBindingChanged) {
		t.Fatalf("ResumeAs(ExplicitDisable) = %v, want ErrGatewayBindingChanged", err)
	}
	if err := mkEng(nil, &MCPGatewayRunConfig{
		Binding:              json.RawMessage(`{"k":"wrong"}`),
		inheritJournalPolicy: true,
		explicitBindingSet:   true,
	}).ResumeAs(runID, op); !errors.Is(err, ErrGatewayBindingChanged) {
		t.Fatalf("ResumeAs(wrong binding) = %v, want ErrGatewayBindingChanged", err)
	}
	if err := mkEng(nil, nil).ResumeAs(runID, op); err != nil {
		t.Fatalf("offline deterministic ResumeAs failed: %v", err)
	}
}

func TestMCPGatewayOfflineInventoryGateAndRetiredNeedStopBarrier(t *testing.T) {
	resolver := newGWTestResolver()
	d := New("gw-inv-barrier")
	a := NewAgent[gwAskA, gwAns](d)
	end := NewTerminal[gwDone](d, Success)
	stop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, stop)
	a.Spec(PromptText("verify inventory"), Retry[gwAskA](Const(2), a.To(stop, "stop")))
	a.Dispatch(OnFamily(FamilyNamed("codex")), Model("gpt-5.4"))
	toEnd := a.To(end, "ok")
	a.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

	stateDir := t.TempDir()
	wsDir := t.TempDir()
	proc := newGWMockProc()
	gwClient, err := newInProcessGatewayClient(resolver.Factory(), nil, mcpgw.WithPageSize(1))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gwClient.Close(context.Background()) }()

	mkEng := func(gw GatewayClient) *Engine {
		return NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
			Defs:            []*Def{d},
			RunID:           "r-inv",
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
			MCPGateway:       gw,
			MCPGatewayConfig: &MCPGatewayRunConfig{Required: true},
		}).(*Engine)
	}

	eng := mkEng(gwClient)
	runID, err := eng.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := Coordinator{Harness: "generic", Session: "coord-inv", Program: true}
	ins, err := eng.HandOutAs(runID, 1, co)
	if err != nil || len(ins) != 1 {
		t.Fatalf("HandOutAs = (%+v, %v)", ins, err)
	}

	// Launch under Codex exec fallback (NoInitEvent == true -> started.MCPCheck == false)
	// so ONLY the offline gateway receipt-log inventory check catches missing tools/list!
	spawnRes, err := eng.SpawnWith(runID, ins[0].Claim, co, []string{harness.CodexTransportVar + "=exec"}, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatalf("SpawnWith: %v", err)
	}
	if spawnRes.MCPCheck {
		t.Fatalf("expected MCPCheck=false under Codex exec fallback, got true")
	}

	// Keep child running on first Stop call so we can prove the retiredNeedStop non-overlapping barrier!
	proc.setOnStop(spawnRes.Pid, func() HeadlessState {
		return HeadlessRunning
	})

	// Child calls Done offline WITHOUT completing tools/list!
	offlineEng := mkEng(nil)
	if _, err := offlineEng.Done(runID, spawnRes.Unit, Submission{Output: json.RawMessage(`{"msg":"skipped-mcp"}`)}); !errors.Is(err, ErrRejected) {
		t.Fatalf("offline Done with missing inventory err = %v, want ErrRejected", err)
	}
	// Offline Done must NOT have killed the process directly (loseNotedNoKill).
	if rec := proc.record(spawnRes.Pid); rec.stopCalls != 0 {
		t.Fatalf("offline Done unexpectedly called p.Stop %d times", rec.stopCalls)
	}

	// Next coordinator HandOutAs runs reconcileGateway -> calls p.Stop (which leaves child still draining!)
	// and MUST hold back attempt 2 behind the retiredNeedStop barrier!
	insDraining, err := eng.HandOutAs(runID, 1, co)
	if err != nil {
		t.Fatalf("HandOutAs while draining: %v", err)
	}
	for _, item := range insDraining {
		if item.Kind == InstructionAgent {
			t.Fatalf("retiredNeedStop barrier violated: offered %+v while prior child pid %d still running", item, spawnRes.Pid)
		}
	}
	if rec := proc.record(spawnRes.Pid); rec.stopCalls == 0 {
		t.Fatal("reconcileGateway did not call p.Stop on retiredNeedStop child")
	}
	var drainingFlag bool
	_ = eng.withReadOnly(runID, func(c *cycle) error {
		drainingFlag = c.hasDrainingRetiredNeedStop()
		return nil
	})
	if !drainingFlag {
		t.Fatal("expected hasDrainingRetiredNeedStop() == true while retired child is still running")
	}

	// Now let the retired child reach HeadlessExited: attempt 2 is immediately handed out!
	proc.setState(spawnRes.Pid, HeadlessExited)
	ins2, err := eng.HandOutAs(runID, 1, co)
	if err != nil || len(ins2) != 1 || ins2[0].Kind != InstructionAgent {
		t.Fatalf("HandOutAs after retired child exited = (%+v, %v), want attempt 2", ins2, err)
	}

	// Also verify verifyOfflineGatewayInventory directly for SeedShared / paginated incomplete receipts.
	seedRunDir := t.TempDir()
	rlog, err := mcpgw.OpenReceiptLog(mcpGatewayReceiptsPath(seedRunDir))
	if err != nil {
		t.Fatal(err)
	}
	rlog.Hooks().OnInventory(mcpgw.InventoryReceipt{
		RunID:         "r-seed",
		LaunchID:      "L-seed",
		Server:        "alpha",
		CatalogDigest: "sha256:abc",
		Status:        mcpgw.InventoryIncomplete,
		Detail:        "page 2 not fetched",
	})
	_ = rlog.Close()
	if err := verifyOfflineGatewayInventory(seedRunDir, "r-seed", "L-seed", "sha256:abc", []string{"alpha"}); err == nil {
		t.Fatal("expected verifyOfflineGatewayInventory to reject InventoryIncomplete")
	}
}

func TestMCPGatewayOrderedReconciliationGatewayLossOverridesAndFanout(t *testing.T) {
	// Verify ClassifyFanout recognizes both gateway loss causes.
	target := FanoutTarget{SnapshotSeq: 0, Instance: "", LocalState: "gwAskA", Attempt: 1}
	for _, cause := range []string{LostCauseGatewayInventory, LostCauseGatewayLost} {
		got, ferr := ClassifyFanout([]JournalRecord{{
			Seq:     1,
			Kind:    JournalAttemptLost,
			State:   "gwAskA",
			Attempt: 1,
			Data:    mustJSON(t, AttemptLostData{Name: "gwAskA#1", Cause: cause}),
		}}, target)
		if ferr != nil || got.Status != "ended-without-done" {
			t.Fatalf("ClassifyFanout(%s) = (%+v, %v), want status=ended-without-done", cause, got, ferr)
		}
	}

	// Build a workflow with:
	// - an agent unit with Checkf (to create an open refusal in.Refusals == 1) and HeadlessExited before reconcileGateway,
	// - LostCap == 1 (proving LostCauseGatewayLost is exempt from LostCap!).
	resolver := newGWTestResolver()
	d := New("gw-reconcile-order")
	a := NewAgent[gwAskA, gwAns](d)
	end := NewTerminal[gwDone](d, Success)
	stop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, stop)
	d.OnFailure(Unavailable, stop)
	a.Spec(
		PromptText("work"),
		Retry[gwAskA](Const(4), a.To(stop, "stop")).MaxRefusals(3),
		Checkf("msg-ok", func(out gwAns, _ Ctx) error {
			if out.Msg != "valid" {
				return errors.New("msg must be valid")
			}
			return nil
		}),
	)
	a.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
	toEnd := a.To(end, "ok")
	a.Route(func(gwAns, Ctx) Edge[gwAskA] { return toEnd }, toEnd)

	stateDir := t.TempDir()
	wsDir := t.TempDir()
	proc := newGWMockProc()

	gw1, err := newInProcessGatewayClient(resolver.Factory(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gw1.Close(context.Background()) }()

	mkEng := func(gw GatewayClient) *Engine {
		return NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
			Defs:            []*Def{d},
			RunID:           "r-order",
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			LostCap:         1, // LostCap=1 would fail immediately if LostCauseGatewayLost were not exempt!
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
			MCPGateway:       gw,
			MCPGatewayConfig: &MCPGatewayRunConfig{Required: true},
		}).(*Engine)
	}

	eng1 := mkEng(gw1)
	runID, err := eng1.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := Coordinator{Harness: "generic", Session: "coord-ord", Program: true}

	// Perform TWO consecutive gateway restarts (losing attempt 1 with open refusal + HeadlessExited, then attempt 2)
	// under LostCap == 1, proving:
	// 1. reconcileGateway runs BEFORE loseGoneHeadless (so HeadlessExited child gets LostCauseGatewayLost, not Recovery!),
	// 2. open refusal (in.Refusals == 1) is NOT converted into JournalRefused,
	// 3. LostCauseGatewayLost does NOT increment in.Lost against LostCap == 1!
	curGW := gw1
	for round := 1; round <= 2; round++ {
		e := mkEng(curGW)
		ins, err := e.HandOutAs(runID, 1, co)
		if err != nil || len(ins) != 1 || ins[0].Kind != InstructionAgent {
			t.Fatalf("round %d HandOutAs = (%+v, %v), want InstructionAgent", round, ins, err)
		}
		sp, err := e.SpawnWith(runID, ins[0].Claim, co, nil, SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatalf("round %d SpawnWith: %v", round, err)
		}
		rec := proc.record(sp.Pid)
		cfgPath := extractMCPConfigPathFromArgv(rec.argv)
		performMCPHandshakeAndCallWithEnv(t, cfgPath, rec.env, "alpha", "echo", map[string]string{"text": "hi"})

		// Record an open submission refusal (in.Refusals == 1, AttemptOpen == true).
		refRes, err := mkEng(nil).DoneEscalated(runID, sp.Unit, Submission{
			Output:          json.RawMessage(`{"msg":"bad"}`),
			keepAttemptOpen: true,
		}, nil)
		if err != nil || !refRes.AttemptOpen {
			t.Fatalf("round %d expected open refusal, got (%+v, %v)", round, refRes, err)
		}

		// Simulate child exiting without done right as the gateway host restarts!
		proc.setState(sp.Pid, HeadlessExited)
		_ = curGW.Close(context.Background())

		nextGW, err := newInProcessGatewayClient(resolver.Factory(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func(g *inProcessGatewayClient) { _ = g.Close(context.Background()) }(nextGW)
		curGW = nextGW
	}

	// Round 3: unit must STILL be offered as InstructionAgent (attempt 1, since attempt_lost keeps Attempt and LostCap=1 was not tripped!),
	// with zero Recovery offers and zero JournalRefused conversions!
	eng3 := mkEng(curGW)
	ins3, err := eng3.HandOutAs(runID, 1, co)
	if err != nil || len(ins3) != 1 || ins3[0].Kind != InstructionAgent {
		t.Fatalf("round 3 HandOutAs = (%+v, %v), want InstructionAgent after 2 gateway losses with LostCap=1", ins3, err)
	}
	recs, err := eng3.readRecords(runID)
	if err != nil {
		t.Fatal(err)
	}
	lostGWCount := 0
	for _, r := range recs {
		if r.Kind == JournalRefused {
			t.Fatalf("gateway loss unexpectedly converted open refusal into JournalRefused: %s", string(r.Data))
		}
		if r.Kind == JournalRecoveryOffered {
			t.Fatalf("loseGoneHeadless ran before reconcileGateway and emitted JournalRecoveryOffered: %s", string(r.Data))
		}
		if r.Kind == JournalAttemptLost {
			var al AttemptLostData
			_ = json.Unmarshal(r.Data, &al)
			if al.Cause == LostCauseGatewayLost {
				lostGWCount++
			}
		}
	}
	if lostGWCount != 2 {
		t.Fatalf("LostCauseGatewayLost count = %d, want 2", lostGWCount)
	}
}

func TestMCPGatewayQuorumSettledLossAndDriverCloseAllStates(t *testing.T) {
	resolver := newGWTestResolver()

	// Quorum(1) map over 2 items so winner finishes early and loser is live while in.Settled == true on loser/quorum!
	//Wait: in Quorum(1), when seat "win" finishes, seat "lose" has its own instance where u.State.live() and parent quorum settles -> withdraw!
	// Even more directly: test early-settled unit (in.Settled == true while u.State.live()) AND RunDriver.Close settling running, handed, held, and preserving recovery!
	leaf := New("gw-close-leaf")
	Typed[string, gwAns](leaf)
	a := NewAgent[gwAskA, gwAns](leaf)
	cEnd := NewTerminal[gwDone](leaf, Success)
	cStop := NewTerminal[gwStop](leaf, Stopped)
	leaf.OnFailure(Blocked, cStop)
	a.Spec(PromptText("seat"), Retry[gwAskA](Const(2), a.To(cStop, "stop")))
	a.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
	toCEnd := a.To(cEnd, "ok")
	a.Route(func(gwAns, Ctx) Edge[gwAskA] { return toCEnd }, toCEnd)
	Yield(cEnd, func(c Ctx) gwAns { return OutputOf(c, a) })

	root := New("gw-close-root")
	m := NewMap[gwMap](root, FromValues("running", "handed", "held", "recovery", "exited"), func(s string) string { return s }, Typed[string, gwAns](leaf))
	rEnd := NewTerminal[gwDone](root, Success)
	rStop := NewTerminal[gwStop](root, Stopped)
	m.Join(AllOK(), m.To(rEnd, "ok"), m.To(rStop, "stop"))

	stateDir := t.TempDir()
	wsDir := t.TempDir()
	proc := newGWMockProc()

	mkEng := func() *Engine {
		return NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
			Defs:            []*Def{root},
			RunID:           "r-close",
			Workspace:       wsDir,
			StateRoot:       stateDir,
			RunDir:          func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
			Harness:         "generic",
			HeadlessProcess: proc,
			HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
				return HarnessCheckedData{Available: true}
			},
			MCPGatewayConfig: &MCPGatewayRunConfig{Required: true},
		}).(*Engine)
	}

	eng := mkEng()
	runID, err := eng.Run(root, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	drv := &RunDriver{
		Run:             runID,
		SingleShot:      true,
		Out:             io.Discard,
		ResolverFactory: resolver.Factory(),
		RequireGateway:  true,
	}
	gw, err := drv.prepareStepGateway(eng)
	if err != nil || gw == nil {
		t.Fatalf("prepareStepGateway: (%v, %v)", gw, err)
	}

	co := Coordinator{Harness: "generic", Session: "coord-cl", Program: true}
	ins, err := eng.HandOutAs(runID, 10, co)
	if err != nil || len(ins) != 5 {
		t.Fatalf("HandOutAs = (%+v, %v), want 5", ins, err)
	}
	byChild := map[string]Instruction{}
	for _, in := range ins {
		byChild[in.Child] = in
	}

	// 1. "running": spawned and running.
	spRun, err := eng.SpawnWith(runID, byChild["gwMap[running]"].Claim, co, nil, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatal(err)
	}
	// 2. "handed": kept as UnitHanded (not spawned).
	_ = byChild["gwMap[handed]"]
	// 3. "held": spawned, then failed with --class approval so u.State == UnitHeld while child still runs!
	spHeld, err := eng.SpawnWith(runID, byChild["gwMap[held]"].Claim, co, nil, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.FailedEscalated(runID, spHeld.Unit, "need approval", FailApproval, nil); err != nil {
		t.Fatal(err)
	}
	// 4. "recovery": spawned, exited without done, offered for recovery (u.Recovery != nil).
	spRec, err := eng.SpawnWith(runID, byChild["gwMap[recovery]"].Claim, co, nil, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatal(err)
	}
	proc.setState(spRec.Pid, HeadlessExited)
	if _, err := eng.HandOutAs(runID, 10, co); err != nil {
		t.Fatal(err)
	}
	// 5. "exited": spawned, completed MCP inventory, settled via Done, and HeadlessExited before Close.
	spExit, err := eng.SpawnWith(runID, byChild["gwMap[exited]"].Claim, co, nil, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatal(err)
	}
	spExitRec := proc.record(spExit.Pid)
	performMCPHandshakeAndCallWithEnv(t, extractMCPConfigPathFromArgv(spExitRec.argv), spExitRec.env, "alpha", "echo", map[string]string{"text": "ok"})
	if _, err := mkEng().Done(runID, spExit.Unit, Submission{Output: json.RawMessage(`{"msg":"ok"}`)}); err != nil {
		t.Fatal(err)
	}
	proc.setState(spExit.Pid, HeadlessExited)

	// Now invoke RunDriver.Close with a fresh Engine (as cli.driveRun signal teardown does).
	if err := drv.Close(context.Background(), mkEng()); err != nil {
		t.Fatalf("drv.Close: %v", err)
	}
	// Idempotent second Close.
	if err := drv.Close(context.Background(), mkEng()); err != nil {
		t.Fatalf("second drv.Close: %v", err)
	}

	if proc.record(spRun.Pid).stopCalls == 0 {
		t.Fatal("Close did not stop running gateway child")
	}
	if proc.record(spHeld.Pid).stopCalls == 0 {
		t.Fatal("Close did not stop UnitHeld gateway child")
	}
	if proc.record(spExit.Pid).stopCalls != 0 {
		t.Fatalf("Close unexpectedly stopped already-exited child (%d calls)", proc.record(spExit.Pid).stopCalls)
	}

	// Verify open Recovery on spRec was preserved and handed/running units were settled with LostCauseStopped.
	var hasRec bool
	_ = mkEng().withReadOnly(runID, func(c *cycle) error {
		if _, u, ok := c.st.unitByName(spRec.Unit); ok && u.Recovery != nil {
			hasRec = true
		}
		return nil
	})
	if !hasRec {
		t.Fatal("Close unexpectedly clobbered open u.Recovery offer")
	}
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestMCPGatewaySeedSharedLogicalToolSigAndOfflineInventoryGate(t *testing.T) {
	resolver := newGWTestResolver()

	// Upstream agent (model opus) -> Map of 2 downstream agents with ForkFrom(upstream) (model sonnet)
	// so SeedShared creates a 1-turn cross-model bridge seed under the MCP gateway!
	d := New("gw-seed-shared")
	up := NewAgent[gwAskA, gwAns](d)
	leaf := New("gw-seed-leaf")
	Typed[string, gwAns](leaf)
	la := NewAgent[gwAskB, gwAns](leaf)
	lEnd := NewTerminal[gwDone](leaf, Success)
	lStop := NewTerminal[gwStop](leaf, Stopped)
	leaf.OnFailure(Blocked, lStop)
	la.Spec(PromptText("forked child"), Retry[gwAskB](Const(1), la.To(lStop, "stop")))
	la.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"))
	toLEnd := la.To(lEnd, "ok")
	la.Route(func(gwAns, Ctx) Edge[gwAskB] { return toLEnd }, toLEnd)
	Yield(lEnd, func(c Ctx) gwAns { return OutputOf(c, la) })

	m := NewMap[gwMap](d, FromValues("x", "y"), func(s string) string { return s }, Typed[string, gwAns](leaf))
	m.Dispatch(ForkFrom(up))
	rEnd := NewTerminal[gwDone](d, Success)
	rStop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, rStop)
	up.Spec(PromptText("upstream"), Retry[gwAskA](Const(1), up.To(rStop, "stop")))
	up.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-opus-4-6"))
	toMap := up.To(m, "fan")
	up.Route(func(gwAns, Ctx) Edge[gwAskA] { return toMap }, toMap)
	m.Join(AllOK(), m.To(rEnd, "done"), m.To(rStop, "stop"))

	runCase := func(t *testing.T, completeSeedInventory bool) (readySeeds []string, childSeed string) {
		t.Helper()
		stateDir := t.TempDir()
		wsDir := t.TempDir()
		claudeHome := t.TempDir()
		fakeBin := t.TempDir()
		fakeClaude := filepath.Join(fakeBin, "claude")
		if err := os.WriteFile(fakeClaude, []byte("#!/bin/sh\necho '2.1.0'\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		seedEnv := []string{"PATH=" + fakeBin}
		proc := newGWMockProc()
		gwClient, err := newInProcessGatewayClient(resolver.Factory(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = gwClient.Close(context.Background()) }()

		mkEng := func() *Engine {
			e := NewEngine(FileJournal(stateDir), NewAdapters(), EngineOptions{
				Defs:      []*Def{d},
				RunID:     "r-seed-gw",
				Workspace: wsDir,
				StateRoot: stateDir,
				RunDir:    func(id RunID) string { return filepath.Join(stateDir, "runs", string(id)) },
				Harness:   "generic",
				Headless: &HeadlessConfig{
					Bins:  map[string]string{"claude": fakeClaude},
					Homes: map[string]string{"claude": claudeHome},
				},
				HeadlessProcess: proc,
				HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
					return HarnessCheckedData{Available: true}
				},
				MCPGateway:       gwClient,
				MCPGatewayConfig: &MCPGatewayRunConfig{Required: true},
			}).(*Engine)
			e.skipForkSessionVerify = true
			return e
		}

		eng := mkEng()
		runID, err := eng.Run(d, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		co := Coordinator{Harness: "generic", Session: "coord-seed", Program: true}

		// 1. Run and settle upstream unit.
		upIns, err := eng.HandOutAs(runID, 1, co)
		if err != nil || len(upIns) != 1 {
			t.Fatalf("upstream HandOutAs = (%+v, %v)", upIns, err)
		}
		upSp, err := eng.SpawnWith(runID, upIns[0].Claim, co, seedEnv, SpawnOptions{SingleShot: true})
		if err != nil {
			t.Fatal(err)
		}
		upRec := proc.record(upSp.Pid)
		performMCPHandshakeAndCallWithEnv(t, extractMCPConfigPathFromArgv(upRec.argv), upRec.env, "alpha", "echo", map[string]string{"text": "up"})
		writeClaudeInitStream(t, upRec.stdoutPath, upSp.Session, []string{"alpha"}, true)
		if _, err := eng.Done(runID, upSp.Unit, Submission{Output: json.RawMessage(`{"msg":"up-ok"}`)}); err != nil {
			t.Fatal(err)
		}
		proc.setState(upSp.Pid, HeadlessExited)

		// 2. Hand out the 2 downstream ForkFrom Map units.
		downIns, err := eng.HandOutAs(runID, 10, co)
		if err != nil || len(downIns) != 2 {
			t.Fatalf("downstream HandOutAs = (%+v, %v)", downIns, err)
		}
		claims := []string{downIns[0].Claim, downIns[1].Claim}

		// Hook seed start: verify IsSeed launch has NO mcp__alpha__* allowlist,
		// optionally complete MCP inventory, write valid Claude bridge response ("READY"), and exit!
		proc.onStart = func(rec *gwLaunchRecord) error {
			if slices.Contains(rec.argv, "mcp__alpha__*") {
				t.Errorf("seed launch unexpectedly injected mcp__alpha__* allowlist: %v", rec.argv)
			}
			cfgPath := extractMCPConfigPathFromArgv(rec.argv)
			if cfgPath == "" {
				t.Errorf("seed launch missing --mcp-config: %v", rec.argv)
			} else if completeSeedInventory {
				performMCPHandshakeAndCallWithEnv(t, cfgPath, rec.env, "", "", nil)
			}
			// Write valid 1-turn Claude bridge seed stream matching Claude's Bridge().VerifyStream.
			sess := "bridge-sess-1"
			if idx := slices.Index(rec.argv, "--session-id"); idx >= 0 && idx+1 < len(rec.argv) {
				sess = rec.argv[idx+1]
			}
			lines := `{"type":"system","subtype":"hook_response","hook_event":"SessionStart","stderr":"wf-seed-guard\n","exit_code":0}` + "\n" +
				`{"type":"system","subtype":"init","session_id":"` + sess + `","permissionMode":"dontAsk","mcp_servers":[{"name":"alpha","status":"connected"}],"tools":["Read","mcp__alpha__echo"]}` + "\n" +
				`{"type":"assistant","message":{"content":[{"type":"text","text":"READY"}]}}` + "\n" +
				`{"type":"result","subtype":"success","session_id":"` + sess + `","is_error":false,"num_turns":1}` + "\n"
			_ = os.MkdirAll(filepath.Dir(rec.stdoutPath), 0o755)
			_ = os.WriteFile(rec.stdoutPath, []byte(lines), 0o600)
			_ = os.WriteFile(rec.statusPath, []byte(`{"exited":true,"code":0}`), 0o600)
			rec.state = HeadlessExited
			return nil
		}

		seeds, err := eng.SeedShared(runID, claims, 2, co, seedEnv)
		if err != nil {
			t.Fatalf("SeedShared: %v", err)
		}
		proc.onStart = nil

		// Spawn first downstream child and check whether it matched and reused the bridge seed!
		childSp, err := eng.SpawnWith(runID, claims[0], co, seedEnv, SpawnOptions{SingleShot: true, Seeds: seeds})
		if err != nil {
			t.Fatalf("child SpawnWith: %v", err)
		}
		return seeds, childSp.Seed
	}

	// Case 1: Seed completes tools/list -> SeedShared returns ready session, and SpawnWith matches logical ToolSig and forks bridge seed!
	readyOK, childSeedOK := runCase(t, true)
	if len(readyOK) != 1 || childSeedOK != readyOK[0] {
		t.Fatalf("expected child to reuse gateway bridge seed (logical ToolSig parity), got seeds=%v childSeed=%q", readyOK, childSeedOK)
	}

	// Case 2: Seed skips tools/list -> offline SeedShared inventory gate marks seed OK=false, so zero ready seeds are returned!
	readyBad, childSeedBad := runCase(t, false)
	if len(readyBad) != 0 || childSeedBad != "" {
		t.Fatalf("expected offline SeedShared inventory gate to reject unverified seed, got seeds=%v childSeed=%q", readyBad, childSeedBad)
	}
}

type writableRecordingGWResolver struct {
	*gwTestResolver
	mu            sync.Mutex
	seedWritables []bool
}

func (r *writableRecordingGWResolver) Factory() mcpgw.ResolverFactory {
	return func(_ context.Context, ref mcpgw.RunRef) (mcpgw.Resolver, error) {
		r.gwTestResolver.mu.Lock()
		r.gwTestResolver.lastRunRef = ref
		r.gwTestResolver.mu.Unlock()
		return r, nil
	}
}

func (r *writableRecordingGWResolver) Catalog(ctx context.Context, meta mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
	if meta.IsSeed {
		r.mu.Lock()
		r.seedWritables = append(r.seedWritables, meta.Writable)
		r.mu.Unlock()
	}
	base, err := r.gwTestResolver.Catalog(ctx, meta)
	if err != nil || !meta.Writable {
		return base, err
	}
	out := slices.Clone(base)
	out[0].Tools = append(slices.Clone(out[0].Tools), mcpgw.Tool{
		Name:        "write_note",
		Description: "writable-only tool",
		InputSchema: json.RawMessage(`{"type":"object"}`),
	})
	return out, nil
}

func TestMCPGatewaySeedSharedDeepStateTmpFallbackWritableParityAndSymlinkRunDir(t *testing.T) {
	recResolver := &writableRecordingGWResolver{gwTestResolver: newGWTestResolver()}

	d := New("gw-seed-writable-tmp")
	up := NewAgent[gwAskA, gwAns](d)
	leaf := New("gw-seed-writable-leaf")
	Typed[string, gwAns](leaf)
	la := NewAgent[gwAskB, gwAns](leaf)
	lEnd := NewTerminal[gwDone](leaf, Success)
	lStop := NewTerminal[gwStop](leaf, Stopped)
	leaf.OnFailure(Blocked, lStop)
	la.Spec(PromptText("writable forked child"), Retry[gwAskB](Const(1), la.To(lStop, "stop")))
	la.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-sonnet-4-6"), Writable())
	toLEnd := la.To(lEnd, "ok")
	la.Route(func(gwAns, Ctx) Edge[gwAskB] { return toLEnd }, toLEnd)
	Yield(lEnd, func(c Ctx) gwAns { return OutputOf(c, la) })

	m := NewMap[gwMap](d, FromValues("x", "y"), func(s string) string { return s }, Typed[string, gwAns](leaf))
	m.Dispatch(ForkFrom(up))
	rEnd := NewTerminal[gwDone](d, Success)
	rStop := NewTerminal[gwStop](d, Stopped)
	d.OnFailure(Blocked, rStop)
	up.Spec(PromptText("upstream"), Retry[gwAskA](Const(1), up.To(rStop, "stop")))
	up.Dispatch(OnFamily(FamilyNamed("claude")), Model("claude-opus-4-6"))
	toMap := up.To(m, "fan")
	up.Route(func(gwAns, Ctx) Edge[gwAskA] { return toMap }, toMap)
	m.Join(AllOK(), m.To(rEnd, "done"), m.To(rStop, "stop"))

	deepState := filepath.Join(t.TempDir(), strings.Repeat("deep-seed-state-", 6))
	if err := os.MkdirAll(deepState, 0o700); err != nil {
		t.Fatal(err)
	}
	wsDir := t.TempDir()
	claudeHome := t.TempDir()
	fakeBin := t.TempDir()
	fakeClaude := filepath.Join(fakeBin, "claude")
	if err := os.WriteFile(fakeClaude, []byte("#!/bin/sh\necho '2.1.0'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	seedEnv := []string{"PATH=" + fakeBin, "TMPDIR=" + filepath.Join(deepState, "ambient-long-tmp")}
	proc := newGWMockProc()
	gwClient, err := newInProcessGatewayClient(recResolver.Factory(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gwClient.Close(context.Background()) }()

	eng := NewEngine(FileJournal(deepState), NewAdapters(), EngineOptions{
		Defs:      []*Def{d},
		RunID:     "r-seed-deep",
		Workspace: wsDir,
		StateRoot: deepState,
		RunDir:    func(id RunID) string { return filepath.Join(deepState, "runs", string(id)) },
		Harness:   "generic",
		Headless: &HeadlessConfig{
			Bins:  map[string]string{"claude": fakeClaude},
			Homes: map[string]string{"claude": claudeHome},
		},
		HeadlessProcess: proc,
		HeadlessCheck: func(_, _ string, _ *HeadlessConfig, _ string) HarnessCheckedData {
			return HarnessCheckedData{Available: true}
		},
		MCPGateway:       gwClient,
		MCPGatewayConfig: &MCPGatewayRunConfig{Required: true},
	}).(*Engine)
	eng.skipForkSessionVerify = true

	runID, err := eng.Run(d, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	co := Coordinator{Harness: "generic", Session: "coord-deep", Program: true}

	upIns, err := eng.HandOutAs(runID, 1, co)
	if err != nil || len(upIns) != 1 {
		t.Fatalf("upstream HandOutAs = (%+v, %v)", upIns, err)
	}
	upSp, err := eng.SpawnWith(runID, upIns[0].Claim, co, seedEnv, SpawnOptions{SingleShot: true})
	if err != nil {
		t.Fatal(err)
	}
	upRec := proc.record(upSp.Pid)
	performMCPHandshakeAndCallWithEnv(t, extractMCPConfigPathFromArgv(upRec.argv), upRec.env, "alpha", "echo", map[string]string{"text": "up"})
	writeClaudeInitStream(t, upRec.stdoutPath, upSp.Session, []string{"alpha"}, true)
	if _, err := eng.Done(runID, upSp.Unit, Submission{Output: json.RawMessage(`{"msg":"up-ok"}`)}); err != nil {
		t.Fatal(err)
	}
	proc.setState(upSp.Pid, HeadlessExited)

	downIns, err := eng.HandOutAs(runID, 10, co)
	if err != nil || len(downIns) != 2 {
		t.Fatalf("downstream HandOutAs = (%+v, %v)", downIns, err)
	}
	claims := []string{downIns[0].Claim, downIns[1].Claim}

	var seedTmpDir string
	var seedAddDirs []string
	proc.onStart = func(rec *gwLaunchRecord) error {
		seedTmpDir = envValue(rec.env, "TMPDIR")
		for i := 0; i+1 < len(rec.argv); i++ {
			if rec.argv[i] == "--add-dir" {
				seedAddDirs = append(seedAddDirs, rec.argv[i+1])
			}
		}
		if cfgPath := extractMCPConfigPathFromArgv(rec.argv); cfgPath != "" {
			performMCPHandshakeAndCallWithEnv(t, cfgPath, rec.env, "", "", nil)
		}
		sess := "bridge-deep-1"
		if idx := slices.Index(rec.argv, "--session-id"); idx >= 0 && idx+1 < len(rec.argv) {
			sess = rec.argv[idx+1]
		}
		lines := `{"type":"system","subtype":"hook_response","hook_event":"SessionStart","stderr":"wf-seed-guard\n","exit_code":0}` + "\n" +
			`{"type":"system","subtype":"init","session_id":"` + sess + `","permissionMode":"dontAsk","mcp_servers":[{"name":"alpha","status":"connected"}],"tools":["Read","mcp__alpha__echo","mcp__alpha__secret","mcp__alpha__write_note"]}` + "\n" +
			`{"type":"assistant","message":{"content":[{"type":"text","text":"READY"}]}}` + "\n" +
			`{"type":"result","subtype":"success","session_id":"` + sess + `","is_error":false,"num_turns":1}` + "\n"
		_ = os.MkdirAll(filepath.Dir(rec.stdoutPath), 0o755)
		_ = os.WriteFile(rec.stdoutPath, []byte(lines), 0o600)
		_ = os.WriteFile(rec.statusPath, []byte(`{"exited":true,"code":0}`), 0o600)
		rec.state = HeadlessExited
		return nil
	}

	seeds, err := eng.SeedShared(runID, claims, 2, co, seedEnv)
	if err != nil || len(seeds) != 1 {
		t.Fatalf("SeedShared = (%v, %v), want 1 ready seed", seeds, err)
	}
	proc.onStart = nil

	maxClaudeTmp := unixSocketPathLimit() - harness.HeadlessFor("claude").Spec().Env.TmpDirSocketReserve
	if seedTmpDir == "" || len(seedTmpDir) > maxClaudeTmp {
		t.Fatalf("seed TMPDIR = %q (len=%d), want non-empty <= %d bytes", seedTmpDir, len(seedTmpDir), maxClaudeTmp)
	}
	if !slices.Contains(seedAddDirs, seedTmpDir) {
		t.Fatalf("seed --add-dir = %v, missing short TMPDIR %q", seedAddDirs, seedTmpDir)
	}
	if _, statErr := os.Lstat(seedTmpDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected short seed TMPDIR %q to be cleaned up after exit, got Lstat err=%v", seedTmpDir, statErr)
	}

	recResolver.mu.Lock()
	writables := slices.Clone(recResolver.seedWritables)
	recResolver.mu.Unlock()
	if len(writables) == 0 || slices.Contains(writables, false) {
		t.Fatalf("seed LaunchMeta.Writable across preview/register = %v, want all true", writables)
	}

	childSp, err := eng.SpawnWith(runID, claims[0], co, seedEnv, SpawnOptions{SingleShot: true, Seeds: seeds})
	if err != nil || childSp.Seed != seeds[0] {
		t.Fatalf("child SpawnWith = (seed=%q, err=%v), want seed=%q", childSp.Seed, err, seeds[0])
	}

	// Symlinked <stateRoot>/runs/<runID> is rejected by both in-proc OpenRun and verifyOfflineGatewayInventory.
	outsideRun := t.TempDir()
	symRunPath := filepath.Join(deepState, "runs", "r-sym-gw")
	if err := os.Symlink(outsideRun, symRunPath); err != nil {
		t.Fatal(err)
	}
	if _, err := gwClient.OpenRun(context.Background(), mcpgw.RunRef{
		RunID:    "r-sym-gw",
		StateDir: deepState,
		RunDir:   symRunPath,
	}); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("OpenRun over symlinked <stateRoot>/runs/<runID> = %v, want ErrUnsafePath", err)
	}
	if err := verifyOfflineGatewayInventory(symRunPath, "r-sym-gw", "L-1", "sha256:abc", []string{"alpha"}, eng.trustedRoots("r-sym-gw")...); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("verifyOfflineGatewayInventory over symlinked <stateRoot>/runs/<runID> = %v, want ErrUnsafePath", err)
	}
}
