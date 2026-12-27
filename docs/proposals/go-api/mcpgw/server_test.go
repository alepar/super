package mcpgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

type stubResolver struct {
	catalogFn func(ctx context.Context, meta mcpgw.LaunchMeta) ([]mcpgw.Server, error)
	resolveFn func(ctx context.Context, call mcpgw.Call) (mcpgw.Reply, error)
	closeFn   func(ctx context.Context) error
}

func (r *stubResolver) Catalog(ctx context.Context, meta mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
	if r.catalogFn != nil {
		return r.catalogFn(ctx, meta)
	}
	return sampleServers(), nil
}

func (r *stubResolver) Resolve(ctx context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
	if r.resolveFn != nil {
		return r.resolveFn(ctx, call)
	}
	return mcpgw.Reply{
		Content:      []mcpgw.ContentBlock{mcpgw.TextContent(call.Server + ":" + call.Tool)},
		Completeness: mcpgw.CompletenessComplete,
		Meta:         map[string]string{"secretMeta": "never-on-wire"},
	}, nil
}

func (r *stubResolver) Close(ctx context.Context) error {
	if r.closeFn != nil {
		return r.closeFn(ctx)
	}
	return nil
}

func sampleServers() []mcpgw.Server {
	schema := json.RawMessage(`{"type":"object","properties":{"x":{"type":"string"}}}`)
	return []mcpgw.Server{
		{
			Name:         "alpha.srv",
			Version:      "2.1.0",
			Instructions: "alpha instructions",
			ReadOnlySeed: true,
			Tools: []mcpgw.Tool{
				{Name: "t1", Description: "tool 1", InputSchema: schema},
				{Name: "t2", Description: "tool 2", InputSchema: schema},
				{Name: "shared", Description: "alpha shared", InputSchema: schema},
			},
		},
		{
			Name:         "beta_srv",
			ReadOnlySeed: false, // tests unconditional IsSeed denial even when ReadOnlySeed is false
			Tools: []mcpgw.Tool{
				{Name: "shared", Description: "beta shared", InputSchema: schema},
			},
		},
	}
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func doRPC(t *testing.T, client *http.Client, method, url string, hdrs map[string]string, hostOverride string, body any) (int, http.Header, rpcEnvelope, string) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		switch v := body.(type) {
		case string:
			rdr = strings.NewReader(v)
		case []byte:
			rdr = bytes.NewReader(v)
		default:
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("marshal rpc body: %v", err)
			}
			rdr = bytes.NewReader(raw)
		}
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	if hostOverride != "" {
		req.Host = hostOverride
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("http %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	rawBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	rawStr := string(rawBytes)
	var env rpcEnvelope
	_ = json.Unmarshal(rawBytes, &env)
	return resp.StatusCode, resp.Header, env, rawStr
}

func TestStandalonePackagesHaveZeroWfOrHarnessImports(t *testing.T) {
	cmd := exec.Command("go", "list", "-f", "{{.ImportPath}}: {{range .Deps}}{{.}} {{end}}",
		"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw",
		"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw/fsstore",
		"github.com/alepar/super-workflow/docs/proposals/go-api/cmd/mcpgw",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list failed: %v\n%s", err, string(out))
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		for _, forbidden := range []string{
			"github.com/alepar/super-workflow/docs/proposals/go-api/wf",
			"github.com/alepar/super-workflow/docs/proposals/go-api/harness",
		} {
			if strings.Contains(line, forbidden) {
				t.Fatalf("forbidden dependency %q found in standalone layer:\n%s", forbidden, line)
			}
		}
	}
}

func TestServerLoopbackOnlyValidation(t *testing.T) {
	badAddrs := []string{
		"0.0.0.0:0",
		":0",
		":18080",
		"[::]:0",
		"192.168.1.10:8080",
		"example.invalid:8080",
		"127.0.0.1:99999",
		"127.0.0.1",
	}
	for _, addr := range badAddrs {
		if _, err := mcpgw.NewServer(&stubResolver{}, mcpgw.WithListenAddr(addr)); !errors.Is(err, mcpgw.ErrNonLoopbackAddr) {
			t.Errorf("NewServer(%q) err = %v, want ErrNonLoopbackAddr", addr, err)
		}
	}

	ctx := context.Background()
	srv, err := mcpgw.NewServer(&stubResolver{}, mcpgw.WithListenAddr("127.0.0.1:0"))
	if err != nil {
		t.Fatalf("NewServer loopback: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close(ctx)
	if srv.Addr() == "" {
		t.Fatal("expected non-empty Addr() after Start")
	}
}

func TestServerAuthHostOriginSessionAndSSEFraming(t *testing.T) {
	ctx := context.Background()
	srv, err := mcpgw.NewServer(&stubResolver{}, mcpgw.WithListenAddr("127.0.0.1:0"))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close(ctx)

	reg1, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L1", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch L1: %v", err)
	}
	reg2, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L2", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch L2: %v", err)
	}
	if got := srv.ActiveLaunches(); got != 2 {
		t.Fatalf("ActiveLaunches = %d, want 2", got)
	}

	// PreviewCatalog must match RegisterLaunch digest and server list without changing ActiveLaunches.
	pDigest, pServers, err := srv.PreviewCatalog(ctx, mcpgw.LaunchMeta{LaunchID: "preview", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("PreviewCatalog: %v", err)
	}
	if pDigest != reg1.CatalogDigest || len(pServers) != len(reg1.Servers) {
		t.Fatalf("PreviewCatalog = (%q, %v), want (%q, %v)", pDigest, pServers, reg1.CatalogDigest, reg1.Servers)
	}
	if got := srv.ActiveLaunches(); got != 2 {
		t.Fatalf("ActiveLaunches after PreviewCatalog = %d, want 2", got)
	}

	alphaURL := reg1.ServerURLs["alpha.srv"]
	betaURL := reg1.ServerURLs["beta_srv"]
	l2AlphaURL := reg2.ServerURLs["alpha.srv"]
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	pingReq := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"}

	// DNS rebinding Host & Origin -> 403.
	if code, _, _, _ := doRPC(t, client, http.MethodPost, alphaURL, nil, "attacker.example", pingReq); code != http.StatusForbidden {
		t.Fatalf("bad Host status = %d, want 403", code)
	}
	if code, _, _, _ := doRPC(t, client, http.MethodPost, alphaURL, nil, "127.0.0.1:1", pingReq); code != http.StatusForbidden {
		t.Fatalf("mismatched Host port status = %d, want 403", code)
	}
	if code, _, _, _ := doRPC(t, client, http.MethodPost, alphaURL, map[string]string{"Origin": "http://attacker.example"}, "", pingReq); code != http.StatusForbidden {
		t.Fatalf("bad Origin status = %d, want 403", code)
	}

	// Token authentication -> 401 on unknown, malformed, missing bearer, or mismatched dual tokens.
	if code, _, _, _ := doRPC(t, client, http.MethodPost, "http://"+srv.Addr()+"/mcp/00000000000000000000000000000000/alpha.srv", nil, "", pingReq); code != http.StatusUnauthorized {
		t.Fatalf("unknown hex token status = %d, want 401", code)
	}
	if code, _, _, _ := doRPC(t, client, http.MethodPost, "http://"+srv.Addr()+"/mcp/not-32-hex/alpha.srv", nil, "", pingReq); code != http.StatusUnauthorized {
		t.Fatalf("malformed URL token status = %d, want 401", code)
	}
	bearerAlphaURL := "http://" + srv.Addr() + "/mcp/alpha.srv"
	if code, _, _, _ := doRPC(t, client, http.MethodPost, bearerAlphaURL, nil, "", pingReq); code != http.StatusUnauthorized {
		t.Fatalf("missing bearer token status = %d, want 401", code)
	}
	if code, _, _, _ := doRPC(t, client, http.MethodPost, alphaURL, map[string]string{"Authorization": "Bearer " + reg2.Token}, "", pingReq); code != http.StatusUnauthorized {
		t.Fatalf("mismatched URL and Bearer token status = %d, want 401", code)
	}

	// Unknown server or percent-encoded path tricks -> 404 (never 301/307 redirect).
	if code, _, _, _ := doRPC(t, client, http.MethodPost, "http://"+srv.Addr()+"/mcp/"+reg1.Token+"/missing.srv", nil, "", pingReq); code != http.StatusNotFound {
		t.Fatalf("unknown server status = %d, want 404", code)
	}
	if code, _, _, _ := doRPC(t, client, http.MethodPost, "http://"+srv.Addr()+"/mcp/"+reg1.Token+"/..", nil, "", pingReq); code != http.StatusNotFound {
		t.Fatalf("dot-dot path status = %d, want 404 (no ServeMux redirect)", code)
	}
	if code, _, _, _ := doRPC(t, client, http.MethodPost, "http://"+srv.Addr()+"/mcp/"+reg1.Token+"/alpha%2Fsrv", nil, "", pingReq); code != http.StatusNotFound {
		t.Fatalf("percent-encoded slash status = %d, want 404", code)
	}

	// GET -> 405 with Allow: POST, DELETE.
	code, hdr, _, _ := doRPC(t, client, http.MethodGet, alphaURL, nil, "", nil)
	if code != http.StatusMethodNotAllowed || !strings.Contains(hdr.Get("Allow"), "POST") {
		t.Fatalf("GET = (%d, Allow=%q), want 405 with Allow POST, DELETE", code, hdr.Get("Allow"))
	}

	// Pre-initialize unknown method with empty Mcp-Session-Id -> HTTP 200 JSON-RPC -32601.
	code, _, env, raw := doRPC(t, client, http.MethodPost, alphaURL, nil, "", map[string]any{
		"jsonrpc": "2.0",
		"id":      "discover-1",
		"method":  "server/discover",
	})
	if code != http.StatusOK || env.Error == nil || env.Error.Code != -32601 {
		t.Fatalf("pre-init server/discover = (%d, %s), want 200 -32601", code, raw)
	}

	// Protocol version negotiation: supported 2024-11-05 echoed; unknown 2026-99-99 negotiated back to 2025-06-18.
	code, hdr, env, raw = doRPC(t, client, http.MethodPost, alphaURL, nil, "", map[string]any{
		"jsonrpc": "2.0",
		"id":      10,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2024-11-05"},
	})
	if code != http.StatusOK || env.Error != nil {
		t.Fatalf("initialize 2024-11-05 failed: %d %s", code, raw)
	}
	if !strings.Contains(string(env.Result), `"protocolVersion":"2024-11-05"`) || !strings.Contains(string(env.Result), `"listChanged":false`) {
		t.Fatalf("unexpected initialize result: %s", string(env.Result))
	}
	sid1 := hdr.Get("Mcp-Session-Id")
	if err := form.CheckMCPGatewayToken(sid1); err != nil {
		t.Fatalf("invalid Mcp-Session-Id %q: %v", sid1, err)
	}

	code, hdr2, env2, _ := doRPC(t, client, http.MethodPost, alphaURL, nil, "", map[string]any{
		"jsonrpc": "2.0",
		"id":      11,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2026-12-01"},
	})
	if code != http.StatusOK || !strings.Contains(string(env2.Result), `"protocolVersion":"2025-06-18"`) {
		t.Fatalf("expected negotiation back to 2025-06-18, got %s", string(env2.Result))
	}
	sid1b := hdr2.Get("Mcp-Session-Id")
	if sid1b == sid1 {
		t.Fatal("expected distinct session IDs across two initialize calls")
	}

	// notifications/initialized -> 202 Accepted empty body.
	code, _, _, raw = doRPC(t, client, http.MethodPost, alphaURL, map[string]string{"Mcp-Session-Id": sid1}, "", map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/initialized",
	})
	if code != http.StatusAccepted || raw != "" {
		t.Fatalf("notifications/initialized = (%d, %q), want (202, empty)", code, raw)
	}

	// Session isolation: sid1 is bound strictly to (L1, alpha.srv) -> 404 on (L1, beta_srv) and (L2, alpha.srv).
	if code, _, _, _ := doRPC(t, client, http.MethodPost, betaURL, map[string]string{"Mcp-Session-Id": sid1}, "", pingReq); code != http.StatusNotFound {
		t.Fatalf("cross-server Mcp-Session-Id status = %d, want 404", code)
	}
	if code, _, _, _ := doRPC(t, client, http.MethodPost, l2AlphaURL, map[string]string{"Mcp-Session-Id": sid1}, "", pingReq); code != http.StatusNotFound {
		t.Fatalf("cross-launch Mcp-Session-Id status = %d, want 404", code)
	}

	// SSE-only Accept framing vs dual Accept framing.
	code, sseHdr, _, sseRaw := doRPC(t, client, http.MethodPost, alphaURL, map[string]string{
		"Mcp-Session-Id": sid1,
		"Accept":         "text/event-stream",
	}, "", pingReq)
	if code != http.StatusOK || !strings.HasPrefix(sseHdr.Get("Content-Type"), "text/event-stream") || !strings.HasPrefix(sseRaw, "event: message\ndata: ") {
		t.Fatalf("SSE-only response = (%d, ct=%q, body=%q)", code, sseHdr.Get("Content-Type"), sseRaw)
	}
	code, jsonHdr, _, _ := doRPC(t, client, http.MethodPost, alphaURL, map[string]string{
		"Mcp-Session-Id": sid1,
		"Accept":         "application/json, text/event-stream",
	}, "", pingReq)
	if code != http.StatusOK || !strings.HasPrefix(jsonHdr.Get("Content-Type"), "application/json") {
		t.Fatalf("dual Accept response ct = %q, want application/json", jsonHdr.Get("Content-Type"))
	}

	// DELETE closes sid1 (204), and subsequent POST or DELETE with sid1 returns 404.
	code, _, _, _ = doRPC(t, client, http.MethodDelete, alphaURL, map[string]string{"Mcp-Session-Id": sid1}, "", nil)
	if code != http.StatusNoContent {
		t.Fatalf("DELETE session status = %d, want 204", code)
	}
	if code, _, _, _ := doRPC(t, client, http.MethodPost, alphaURL, map[string]string{"Mcp-Session-Id": sid1}, "", pingReq); code != http.StatusNotFound {
		t.Fatalf("POST after DELETE session status = %d, want 404", code)
	}
	if code, _, _, _ := doRPC(t, client, http.MethodDelete, alphaURL, map[string]string{"Mcp-Session-Id": sid1}, "", nil); code != http.StatusNotFound {
		t.Fatalf("second DELETE session status = %d, want 404", code)
	}
}

func TestServerConcurrentMultiSessionPaginationAndCorruption(t *testing.T) {
	ctx := context.Background()
	var invMu sync.Mutex
	var recorded []mcpgw.InventoryReceipt

	srv, err := mcpgw.NewServer(
		&stubResolver{},
		mcpgw.WithListenAddr("127.0.0.1:0"),
		mcpgw.WithPageSize(1),
		mcpgw.WithHooks(mcpgw.Hooks{
			OnInventory: func(r mcpgw.InventoryReceipt) error {
				invMu.Lock()
				recorded = append(recorded, r)
				invMu.Unlock()
				return nil
			},
		}),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close(ctx)

	client := &http.Client{}

	// Case 1: Two concurrent sessions (Codex thread/start + mcpServerStatus/list)
	// interleave PageSize=1 tools/list over 3 tools without colliding.
	reg1, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-concurrent", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch: %v", err)
	}
	u1 := reg1.ServerURLs["alpha.srv"]

	initSession := func() string {
		_, hdr, env, raw := doRPC(t, client, http.MethodPost, u1, nil, "", map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{},
		})
		if env.Error != nil {
			t.Fatalf("initialize: %s", raw)
		}
		return hdr.Get("Mcp-Session-Id")
	}
	sidA := initSession()
	sidB := initSession()

	fetchPage := func(sid, cursor string) ([]string, string) {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		code, _, env, raw := doRPC(t, client, http.MethodPost, u1, map[string]string{"Mcp-Session-Id": sid}, "", map[string]any{
			"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": params,
		})
		if code != http.StatusOK || env.Error != nil {
			t.Fatalf("tools/list sid=%s cursor=%q failed: %d %s", sid, cursor, code, raw)
		}
		var res struct {
			Tools      []mcpgw.Tool `json:"tools"`
			NextCursor string       `json:"nextCursor"`
		}
		if err := json.Unmarshal(env.Result, &res); err != nil {
			t.Fatalf("decode page: %v", err)
		}
		names := make([]string, 0, len(res.Tools))
		for _, tl := range res.Tools {
			names = append(names, tl.Name)
		}
		return names, res.NextCursor
	}

	// Strictly interleave: A page 1 -> B page 1 -> A page 2 -> B page 2 -> A page 3 -> B page 3.
	tA1, curA1 := fetchPage(sidA, "")
	tB1, curB1 := fetchPage(sidB, "")
	if curA1 == "" || curB1 == "" || curA1 == curB1 {
		t.Fatalf("expected distinct non-empty cursors: A=%q B=%q", curA1, curB1)
	}
	tA2, curA2 := fetchPage(sidA, curA1)
	tB2, curB2 := fetchPage(sidB, curB1)
	tA3, curA3 := fetchPage(sidA, curA2)
	tB3, curB3 := fetchPage(sidB, curB2)
	if curA3 != "" || curB3 != "" {
		t.Fatalf("expected final cursors empty: A=%q B=%q", curA3, curB3)
	}
	gotA := append(append(tA1, tA2...), tA3...)
	gotB := append(append(tB1, tB2...), tB3...)
	if strings.Join(gotA, ",") != "t1,t2,shared" || strings.Join(gotB, ",") != "t1,t2,shared" {
		t.Fatalf("unexpected tools: A=%v B=%v", gotA, gotB)
	}

	inv1 := srv.LaunchInventory("L-concurrent")
	if len(inv1) != 2 || inv1[0].Server != "alpha.srv" || inv1[0].Status != mcpgw.InventoryVerified {
		t.Fatalf("LaunchInventory(L-concurrent) = %+v, want alpha.srv verified", inv1)
	}

	// Clean repeat from cursor="" preserves InventoryVerified.
	_, curRepeat := fetchPage(sidA, "")
	if curRepeat == "" {
		t.Fatal("expected paginated repeat to issue cursor")
	}
	if got := srv.LaunchInventory("L-concurrent")[0].Status; got != mcpgw.InventoryVerified {
		t.Fatalf("status after clean repeat start = %q, want verified", got)
	}

	// Case 2: Session 1 corrupts its cursor (-32602 -> InventoryCorrupt), then Session 2
	// completes an intact chain -> aggregate transitions to InventoryVerified.
	reg2, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-recover", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch L-recover: %v", err)
	}
	u2 := reg2.ServerURLs["alpha.srv"]
	_, hdrBad, _, _ := doRPC(t, client, http.MethodPost, u2, nil, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	sidBad := hdrBad.Get("Mcp-Session-Id")
	code, _, badEnv, _ := doRPC(t, client, http.MethodPost, u2, map[string]string{"Mcp-Session-Id": sidBad}, "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": map[string]any{"cursor": "stale-cursor"},
	})
	if code != http.StatusOK || badEnv.Error == nil || badEnv.Error.Code != -32602 {
		t.Fatalf("expected -32602 on bogus cursor, got %d %+v", code, badEnv.Error)
	}
	if st := srv.LaunchInventory("L-recover")[0].Status; st != mcpgw.InventoryCorrupt {
		t.Fatalf("expected InventoryCorrupt before valid session finishes, got %q", st)
	}

	// Restarting mid-chain on same session records InventoryCorrupt while incomplete,
	// and recovers to InventoryVerified once the retried pass walks every page to completion (F10).
	_, hdrAborted, _, _ := doRPC(t, client, http.MethodPost, u2, nil, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	sidAborted := hdrAborted.Get("Mcp-Session-Id")
	_, _, _, _ = doRPC(t, client, http.MethodPost, u2, map[string]string{"Mcp-Session-Id": sidAborted}, "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": map[string]any{},
	})
	// Mid-chain restart at cursor="" without finishing remaining pages -> aggregate is InventoryCorrupt!
	_, _, _, _ = doRPC(t, client, http.MethodPost, u2, map[string]string{"Mcp-Session-Id": sidAborted}, "", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": map[string]any{},
	})
	if st := srv.LaunchInventory("L-recover")[0].Status; st != mcpgw.InventoryCorrupt {
		t.Fatalf("incomplete mid-chain restart must mark aggregate InventoryCorrupt, got %q", st)
	}

	// Now on sidRestart, interrupt page 1 with a fresh cursor="" retry AND walk all pages of the new pass -> recovers to InventoryVerified!
	regRetry, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-retry-same-sid", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch L-retry-same-sid: %v", err)
	}
	uRetry := regRetry.ServerURLs["alpha.srv"]
	_, hdrRestart, _, _ := doRPC(t, client, http.MethodPost, uRetry, nil, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	sidRestart := hdrRestart.Get("Mcp-Session-Id")
	_, _, _, _ = doRPC(t, client, http.MethodPost, uRetry, map[string]string{"Mcp-Session-Id": sidRestart}, "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": map[string]any{},
	})
	_, _, rEnv1, _ := doRPC(t, client, http.MethodPost, uRetry, map[string]string{"Mcp-Session-Id": sidRestart}, "", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": map[string]any{},
	})
	if st := srv.LaunchInventory("L-retry-same-sid")[0].Status; st != mcpgw.InventoryCorrupt {
		t.Fatalf("mid-chain restart before finishing retry must record InventoryCorrupt, got %q", st)
	}
	var pRes struct {
		NextCursor string `json:"nextCursor"`
	}
	_ = json.Unmarshal(rEnv1.Result, &pRes)
	for pRes.NextCursor != "" {
		_, _, rNext, _ := doRPC(t, client, http.MethodPost, uRetry, map[string]string{"Mcp-Session-Id": sidRestart}, "", map[string]any{
			"jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": map[string]any{"cursor": pRes.NextCursor},
		})
		pRes.NextCursor = ""
		_ = json.Unmarshal(rNext.Result, &pRes)
	}
	if st := srv.LaunchInventory("L-retry-same-sid")[0].Status; st != mcpgw.InventoryVerified {
		t.Fatalf("complete retry pass on same session must recover to InventoryVerified, got %q", st)
	}

	// Now a clean Session Good on L-recover completes all 3 pages -> L-recover also reaches InventoryVerified!
	_, hdrGood, _, _ := doRPC(t, client, http.MethodPost, u2, nil, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	sidGood := hdrGood.Get("Mcp-Session-Id")
	cur := ""
	for {
		params := map[string]any{}
		if cur != "" {
			params["cursor"] = cur
		}
		_, _, gEnv, raw := doRPC(t, client, http.MethodPost, u2, map[string]string{"Mcp-Session-Id": sidGood}, "", map[string]any{
			"jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": params,
		})
		if gEnv.Error != nil {
			t.Fatalf("clean session tools/list failed: %s", raw)
		}
		var page struct {
			NextCursor string `json:"nextCursor"`
		}
		_ = json.Unmarshal(gEnv.Result, &page)
		if page.NextCursor == "" {
			break
		}
		cur = page.NextCursor
	}
	if st := srv.LaunchInventory("L-recover")[0].Status; st != mcpgw.InventoryVerified {
		t.Fatalf("clean session should aggregate to InventoryVerified, got %q", st)
	}
}

func TestServerFailClosedHooksRollbackAndInternalErrors(t *testing.T) {
	ctx := context.Background()
	var failInv atomic.Bool
	var failCall atomic.Bool
	var logMu sync.Mutex
	var logs []string

	srv, err := mcpgw.NewServer(
		&stubResolver{},
		mcpgw.WithListenAddr("127.0.0.1:0"),
		mcpgw.WithPageSize(2), // 3 tools on alpha.srv -> 2 pages
		mcpgw.WithLogger(func(format string, args ...any) {
			logMu.Lock()
			logs = append(logs, format)
			logMu.Unlock()
		}),
		mcpgw.WithHooks(mcpgw.Hooks{
			OnInventory: func(mcpgw.InventoryReceipt) error {
				if failInv.Load() {
					return errors.New("disk full at /private/receipts.jsonl")
				}
				return nil
			},
			OnCallComplete: func(mcpgw.CallReceipt) error {
				if failCall.Load() {
					return errors.New("fsync EIO at /private/receipts.jsonl")
				}
				return nil
			},
		}),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close(ctx)

	reg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-hooks", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch: %v", err)
	}
	u := reg.ServerURLs["alpha.srv"]
	client := &http.Client{}

	_, hdr, _, _ := doRPC(t, client, http.MethodPost, u, nil, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	sid := hdr.Get("Mcp-Session-Id")
	sHdr := map[string]string{"Mcp-Session-Id": sid}

	// Page 1 fails OnInventory -> must NOT return HTTP 200, must return JSON-RPC -32603,
	// must NOT leak "/private/receipts.jsonl", and must roll back aggregate to InventoryPending.
	failInv.Store(true)
	code, _, env, raw := doRPC(t, client, http.MethodPost, u, sHdr, "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": map[string]any{},
	})
	if code == http.StatusOK {
		t.Fatalf("OnInventory error returned HTTP 200, want non-200: %s", raw)
	}
	if env.Error == nil || env.Error.Code != -32603 || strings.Contains(raw, "/private/receipts.jsonl") {
		t.Fatalf("expected clean -32603 error, got (%d, %s)", code, raw)
	}
	if st := srv.LaunchInventory("L-hooks")[0].Status; st != mcpgw.InventoryPending {
		t.Fatalf("expected rollback to InventoryPending, got %q", st)
	}

	// Clear error for page 1 -> succeeds and transitions to InventoryIncomplete.
	failInv.Store(false)
	code, _, env, raw = doRPC(t, client, http.MethodPost, u, sHdr, "", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": map[string]any{},
	})
	if code != http.StatusOK || env.Error != nil {
		t.Fatalf("page 1 after recovery failed: %d %s", code, raw)
	}
	var p1 struct {
		NextCursor string `json:"nextCursor"`
	}
	_ = json.Unmarshal(env.Result, &p1)
	if st := srv.LaunchInventory("L-hooks")[0].Status; st != mcpgw.InventoryIncomplete {
		t.Fatalf("expected InventoryIncomplete after page 1, got %q", st)
	}

	// Fail OnInventory on final page 2 -> rolls back both session cursor and aggregate status!
	failInv.Store(true)
	code, _, env, raw = doRPC(t, client, http.MethodPost, u, sHdr, "", map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": map[string]any{"cursor": p1.NextCursor},
	})
	if code == http.StatusOK || env.Error == nil || env.Error.Code != -32603 {
		t.Fatalf("final page OnInventory failure = (%d, %s), want non-200 -32603", code, raw)
	}
	if st := srv.LaunchInventory("L-hooks")[0].Status; st != mcpgw.InventoryIncomplete {
		t.Fatalf("expected rollback to InventoryIncomplete (never verified!), got %q", st)
	}

	// Retry page 2 with the SAME cursor p1.NextCursor once hook succeeds -> transitions to InventoryVerified!
	failInv.Store(false)
	code, _, env, raw = doRPC(t, client, http.MethodPost, u, sHdr, "", map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": map[string]any{"cursor": p1.NextCursor},
	})
	if code != http.StatusOK || env.Error != nil {
		t.Fatalf("retried final page failed: %d %s", code, raw)
	}
	if st := srv.LaunchInventory("L-hooks")[0].Status; st != mcpgw.InventoryVerified {
		t.Fatalf("expected InventoryVerified after retry, got %q", st)
	}

	// Fail OnCallComplete -> logs privately, returns non-200 + JSON-RPC -32603 without leaking error text.
	failCall.Store(true)
	code, _, env, raw = doRPC(t, client, http.MethodPost, u, sHdr, "", map[string]any{
		"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": map[string]any{"name": "t1"},
	})
	if code == http.StatusOK || env.Error == nil || env.Error.Code != -32603 || strings.Contains(raw, "EIO") {
		t.Fatalf("OnCallComplete failure = (%d, %s), want non-200 -32603 without internal text", code, raw)
	}
	if len(srv.LaunchCalls("L-hooks")) != 0 {
		t.Fatalf("unpersisted call receipt should not be committed in memory: %+v", srv.LaunchCalls("L-hooks"))
	}

	logMu.Lock()
	logCount := len(logs)
	logMu.Unlock()
	if logCount < 3 {
		t.Fatalf("expected private logger invocations for hook errors, got %d", logCount)
	}
}

func TestServerToolsCallIsSeedArgsDigestCancellationAndRevocation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cancelCallStarted := make(chan struct{})
	revokeCallStarted := make(chan struct{})
	revokeCancelled := make(chan struct{})
	allowRevokeReturn := make(chan struct{})
	var revokeResolverFinished atomic.Bool
	var seedResolveCount atomic.Int32
	var receivedEmptyArgs []byte
	var argsMu sync.Mutex

	res := &stubResolver{
		resolveFn: func(callCtx context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
			if call.Launch.IsSeed {
				seedResolveCount.Add(1)
			}
			argsMu.Lock()
			receivedEmptyArgs = append([]byte(nil), call.Arguments...)
			argsMu.Unlock()

			switch call.Tool {
			case "t1":
				return mcpgw.Reply{}, errors.New("db connection failed at /var/secret/dsn")
			case "t2":
				return mcpgw.Reply{
					Completeness:     mcpgw.CompletenessUnavailable,
					UnavailableCause: "private-upstream-down",
					Meta:             map[string]string{"internalKey": "internalVal"},
				}, nil
			case "shared":
				if call.Launch.LaunchID == "L-cancel" {
					close(cancelCallStarted)
					select {
					case <-callCtx.Done():
						return mcpgw.Reply{}, callCtx.Err()
					case <-ctx.Done():
						return mcpgw.Reply{}, errors.New("test deadline exceeded waiting for cancel")
					}
				}
				if call.Launch.LaunchID == "L-revoke" {
					close(revokeCallStarted)
					select {
					case <-callCtx.Done():
					case <-ctx.Done():
						return mcpgw.Reply{}, errors.New("test deadline exceeded waiting for revoke cancel")
					}
					close(revokeCancelled)
					select {
					case <-allowRevokeReturn:
					case <-ctx.Done():
						return mcpgw.Reply{}, errors.New("test deadline exceeded waiting for allowRevokeReturn")
					}
					revokeResolverFinished.Store(true)
					return mcpgw.Reply{}, callCtx.Err()
				}
				if call.Launch.LaunchID == "L-timeout" {
					select {
					case <-callCtx.Done():
						return mcpgw.Reply{}, callCtx.Err()
					case <-ctx.Done():
						return mcpgw.Reply{}, errors.New("test deadline exceeded waiting for per-call timeout")
					}
				}
				return mcpgw.Reply{
					Content:      []mcpgw.ContentBlock{mcpgw.TextContent("from:" + call.Server)},
					Completeness: mcpgw.CompletenessComplete,
				}, nil
			default:
				return mcpgw.Reply{}, errors.New("unexpected tool")
			}
		},
	}

	var revokedMu sync.Mutex
	revokedReasons := make(map[string]string)

	srv, err := mcpgw.NewServer(
		res,
		mcpgw.WithListenAddr("127.0.0.1:0"),
		mcpgw.WithHooks(mcpgw.Hooks{
			OnLaunchRevoked: func(launchID, reason string) {
				revokedMu.Lock()
				revokedReasons[launchID] = reason
				revokedMu.Unlock()
			},
		}),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close(ctx)

	client := &http.Client{Timeout: 5 * time.Second}

	// 1. Unconditional IsSeed denial on BOTH ReadOnlySeed=true (alpha.srv) AND ReadOnlySeed=false (beta_srv).
	seedReg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-seed", RunID: "R1", IsSeed: true}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch seed: %v", err)
	}
	normalReg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-norm", RunID: "R1", IsSeed: false}, mcpgw.ToolFilter{
		DisallowedTools: []string{"mcp__alpha_srv__t2"}, // normalized segment disallow filter!
	})
	if err != nil {
		t.Fatalf("RegisterLaunch norm: %v", err)
	}
	// Seed and unfiltered launch share identical CatalogDigest.
	fullDigest, _, _ := srv.PreviewCatalog(ctx, mcpgw.LaunchMeta{LaunchID: "L-p"}, mcpgw.ToolFilter{})
	if seedReg.CatalogDigest != fullDigest {
		t.Fatalf("seed CatalogDigest %q != non-seed %q", seedReg.CatalogDigest, fullDigest)
	}

	for _, srvName := range []string{"alpha.srv", "beta_srv"} {
		code, _, env, raw := doRPC(t, client, http.MethodPost, seedReg.ServerURLs[srvName], nil, "", map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "shared"},
		})
		if code != http.StatusOK || env.Error != nil || !strings.Contains(string(env.Result), `"isError":true`) {
			t.Fatalf("seed tools/call on %s = (%d, %s), want MCP isError:true", srvName, code, raw)
		}
	}
	if seedResolveCount.Load() != 0 {
		t.Fatalf("Resolver.Resolve called %d times on seed launch, want 0", seedResolveCount.Load())
	}
	seedCalls := srv.LaunchCalls("L-seed")
	if len(seedCalls) != 2 || seedCalls[0].Status != mcpgw.CallStatusDenied || seedCalls[1].Status != mcpgw.CallStatusDenied {
		t.Fatalf("unexpected seed CallReceipts: %+v", seedCalls)
	}

	// 2. Colliding tool name "shared" across alpha.srv vs beta_srv, filtered tool t2 (-32602),
	// omitted/null/{} ArgsDigest normalization, and generic error hiding.
	fullReg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-full", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch full: %v", err)
	}

	// Disallowed t2 on L-norm -> -32602 + CallStatusDenied.
	code, _, env, _ := doRPC(t, client, http.MethodPost, normalReg.ServerURLs["alpha.srv"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "t2"},
	})
	if code != http.StatusOK || env.Error == nil || env.Error.Code != -32602 {
		t.Fatalf("disallowed tool t2 expected -32602, got %d %+v", code, env.Error)
	}

	// Colliding tool "shared" with omitted, null, and {} arguments across servers.
	_, _, envA, _ := doRPC(t, client, http.MethodPost, fullReg.ServerURLs["alpha.srv"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": "shared"},
	})
	argsMu.Lock()
	gotOmittedArgs := string(receivedEmptyArgs)
	argsMu.Unlock()
	if gotOmittedArgs != "{}" {
		t.Fatalf("omitted arguments normalized to %q, want {}", gotOmittedArgs)
	}
	_, _, envB, _ := doRPC(t, client, http.MethodPost, fullReg.ServerURLs["beta_srv"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": map[string]any{"name": "shared", "arguments": nil},
	})
	if !strings.Contains(string(envA.Result), "from:alpha.srv") || !strings.Contains(string(envB.Result), "from:beta_srv") {
		t.Fatalf("colliding tool routing mismatch: A=%s B=%s", string(envA.Result), string(envB.Result))
	}

	// Resolver Go error hides sensitive internal message; CompletenessUnavailable hides UnavailableCause & Meta.
	_, _, errEnv, errRaw := doRPC(t, client, http.MethodPost, fullReg.ServerURLs["alpha.srv"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": map[string]any{"name": "t1", "arguments": map[string]any{}},
	})
	if strings.Contains(errRaw, "/var/secret/dsn") || !strings.Contains(string(errEnv.Result), "tool temporarily unavailable") {
		t.Fatalf("resolver Go error leaked or wrong fallback: %s", errRaw)
	}
	_, _, unavailEnv, unavailRaw := doRPC(t, client, http.MethodPost, fullReg.ServerURLs["alpha.srv"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": map[string]any{"name": "t2"},
	})
	if strings.Contains(unavailRaw, "private-upstream-down") || strings.Contains(unavailRaw, "internalKey") || !strings.Contains(string(unavailEnv.Result), `"isError":true`) {
		t.Fatalf("CompletenessUnavailable leaked private fields: %s", unavailRaw)
	}

	fullCalls := srv.LaunchCalls("L-full")
	if len(fullCalls) != 4 {
		t.Fatalf("LaunchCalls(L-full) len = %d, want 4", len(fullCalls))
	}
	emptyDigest, _ := mcpgw.CanonicalMCPArgsDigest(json.RawMessage(`{}`))
	for i, c := range fullCalls {
		if c.ArgsDigest != emptyDigest {
			t.Fatalf("call[%d] ArgsDigest = %q, want %q", i, c.ArgsDigest, emptyDigest)
		}
	}
	if fullCalls[2].Status != mcpgw.CallStatusResolverError || fullCalls[3].Status != mcpgw.CallStatusUnavailable || fullCalls[3].UnavailableCause != "private-upstream-down" {
		t.Fatalf("unexpected error/unavailable CallReceipts: %+v", fullCalls[2:])
	}

	// 3. notifications/cancelled cancels matching in-flight call on that session.
	cancelReg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-cancel", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch L-cancel: %v", err)
	}
	cURL := cancelReg.ServerURLs["alpha.srv"]
	_, cHdr, _, _ := doRPC(t, client, http.MethodPost, cURL, nil, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	cSID := cHdr.Get("Mcp-Session-Id")

	callDone := make(chan struct{})
	go func() {
		defer close(callDone)
		doRPC(t, client, http.MethodPost, cURL, map[string]string{"Mcp-Session-Id": cSID}, "", map[string]any{
			"jsonrpc": "2.0", "id": "req-cancel-99", "method": "tools/call", "params": map[string]any{"name": "shared"},
		})
	}()
	select {
	case <-cancelCallStarted:
	case <-callDone:
		t.Fatal("L-cancel call exited before entering Resolver.Resolve")
	case <-ctx.Done():
		t.Fatal("timed out waiting for L-cancel Resolver.Resolve to start")
	}
	code, _, _, _ = doRPC(t, client, http.MethodPost, cURL, map[string]string{"Mcp-Session-Id": cSID}, "", map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/cancelled",
		"params":  map[string]any{"requestId": "req-cancel-99", "reason": "user abort"},
	})
	if code != http.StatusAccepted {
		t.Fatalf("notifications/cancelled status = %d, want 202", code)
	}
	select {
	case <-callDone:
	case <-ctx.Done():
		t.Fatal("timed out waiting for L-cancel call to finish after notifications/cancelled")
	}
	cCalls := srv.LaunchCalls("L-cancel")
	if len(cCalls) != 1 || cCalls[0].Status != mcpgw.CallStatusCancelled {
		t.Fatalf("expected CallStatusCancelled receipt, got %+v", cCalls)
	}

	// 4. RevokeLaunch cancels in-flight call, drains via WaitCalls (waiting until
	// Resolve actually finishes and commits its receipt before returning), fires
	// OnLaunchRevoked, rejects subsequent requests with 401, and preserves LaunchCalls history.
	revReg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-revoke", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch L-revoke: %v", err)
	}
	rURL := revReg.ServerURLs["alpha.srv"]
	revCallDone := make(chan struct{})
	go func() {
		defer close(revCallDone)
		doRPC(t, client, http.MethodPost, rURL, nil, "", map[string]any{
			"jsonrpc": "2.0", "id": 77, "method": "tools/call", "params": map[string]any{"name": "shared"},
		})
	}()
	select {
	case <-revokeCallStarted:
	case <-revCallDone:
		t.Fatal("L-revoke call exited before entering Resolver.Resolve")
	case <-ctx.Done():
		t.Fatal("timed out waiting for L-revoke Resolver.Resolve to start")
	}
	if err := srv.RevokeLaunch("L-revoke", "attempt-ended"); err != nil {
		t.Fatalf("RevokeLaunch: %v", err)
	}
	select {
	case <-revokeCancelled:
	case <-ctx.Done():
		t.Fatal("timed out waiting for RevokeLaunch cancellation to reach Resolver.Resolve")
	}

	// Verify WaitCalls blocks while Resolve is still active post-cancellation (F20).
	shortWaitCtx, shortCancel := context.WithTimeout(ctx, 15*time.Millisecond)
	if wErr := srv.WaitCalls(shortWaitCtx, "L-revoke"); !errors.Is(wErr, context.DeadlineExceeded) {
		shortCancel()
		t.Fatalf("WaitCalls returned %v while Resolver.Resolve was still active, want DeadlineExceeded", wErr)
	}
	shortCancel()

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- srv.WaitCalls(ctx, "L-revoke")
	}()
	close(allowRevokeReturn)
	select {
	case wErr := <-waitDone:
		if wErr != nil {
			t.Fatalf("WaitCalls: %v", wErr)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for WaitCalls after releasing Resolver.Resolve")
	}
	if !revokeResolverFinished.Load() {
		t.Fatal("WaitCalls returned before Resolver.Resolve completed")
	}
	// Inspect receipts immediately after WaitCalls BEFORE waiting on revCallDone (F20).
	rCalls := srv.LaunchCalls("L-revoke")
	if len(rCalls) != 1 || rCalls[0].Status != mcpgw.CallStatusCancelled {
		t.Fatalf("expected historical cancelled CallReceipt immediately after WaitCalls, got %+v", rCalls)
	}
	select {
	case <-revCallDone:
	case <-ctx.Done():
		t.Fatal("timed out waiting for L-revoke HTTP handler to return")
	}

	revokedMu.Lock()
	gotReason := revokedReasons["L-revoke"]
	revokedMu.Unlock()
	if gotReason != "attempt-ended" {
		t.Fatalf("OnLaunchRevoked reason = %q, want attempt-ended", gotReason)
	}
	if code, _, _, _ := doRPC(t, client, http.MethodPost, rURL, nil, "", map[string]any{"jsonrpc": "2.0", "id": 78, "method": "ping"}); code != http.StatusUnauthorized {
		t.Fatalf("post-revoke status = %d, want 401", code)
	}

	// 5. Per-call timeout maps DeadlineExceeded to CallStatusTimedOut.
	toSrv, err := mcpgw.NewServer(res, mcpgw.WithListenAddr("127.0.0.1:0"), mcpgw.WithCallTimeout(10*time.Millisecond))
	if err != nil {
		t.Fatalf("NewServer timeout: %v", err)
	}
	if err := toSrv.Start(ctx); err != nil {
		t.Fatalf("Start timeout server: %v", err)
	}
	defer toSrv.Close(ctx)
	toReg, err := toSrv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-timeout", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch L-timeout: %v", err)
	}
	doRPC(t, client, http.MethodPost, toReg.ServerURLs["alpha.srv"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "shared"},
	})
	toCalls := toSrv.LaunchCalls("L-timeout")
	if len(toCalls) != 1 || toCalls[0].Status != mcpgw.CallStatusTimedOut {
		t.Fatalf("expected CallStatusTimedOut, got %+v", toCalls)
	}
}

func TestCatalogOverlappingSeparatorServerAndToolRules(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Overlapping server prefix ("a__b" with tool "x", "a" with tools "b__c" and "keep"):
	// DisallowedTools: ["mcp__a__b__c"] must deny tool "b__c" on server "a" (F3).
	overlapCatalog := []mcpgw.Server{
		{
			Name: "a",
			Tools: []mcpgw.Tool{
				{Name: "b__c", InputSchema: json.RawMessage(`{"type":"object"}`)},
				{Name: "keep", InputSchema: json.RawMessage(`{"type":"object"}`)},
			},
		},
		{
			Name: "a__b",
			Tools: []mcpgw.Tool{
				{Name: "x", InputSchema: json.RawMessage(`{"type":"object"}`)},
			},
		},
	}

	srv, err := mcpgw.NewServer(&stubResolver{
		catalogFn: func(context.Context, mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
			return overlapCatalog, nil
		},
	}, mcpgw.WithListenAddr("127.0.0.1:0"))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close(ctx)

	regDeny, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-overlap-deny", RunID: "R1"}, mcpgw.ToolFilter{
		DisallowedTools: []string{"mcp__a__b__c"},
	})
	if err != nil {
		t.Fatalf("RegisterLaunch deny: %v", err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	code, _, denyEnv, _ := doRPC(t, client, http.MethodPost, regDeny.ServerURLs["a"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "b__c"},
	})
	if code != http.StatusOK || denyEnv.Error == nil || denyEnv.Error.Code != -32602 {
		t.Fatalf("expected denied b__c on server a (-32602), got %d %+v", code, denyEnv.Error)
	}
	code, _, keepEnv, _ := doRPC(t, client, http.MethodPost, regDeny.ServerURLs["a"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": "keep"},
	})
	if code != http.StatusOK || keepEnv.Error != nil {
		t.Fatalf("expected keep tool on server a to succeed, got %d %+v", code, keepEnv.Error)
	}
	code, _, xEnv, _ := doRPC(t, client, http.MethodPost, regDeny.ServerURLs["a__b"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": map[string]any{"name": "x"},
	})
	if code != http.StatusOK || xEnv.Error != nil {
		t.Fatalf("expected tool x on server a__b to succeed, got %d %+v", code, xEnv.Error)
	}

	// AllowedTools: ["mcp__a__b__c"] keeps only server "a" with tool "b__c".
	filteredAllow, err := mcpgw.FilterCatalog(overlapCatalog, mcpgw.ToolFilter{
		AllowedTools: []string{"mcp__a__b__c"},
	})
	if err != nil {
		t.Fatalf("FilterCatalog allow: %v", err)
	}
	if len(filteredAllow) != 1 || filteredAllow[0].Name != "a" || len(filteredAllow[0].Tools) != 1 || filteredAllow[0].Tools[0].Name != "b__c" {
		t.Fatalf("unexpected FilterCatalog allow output: %+v", filteredAllow)
	}

	// 2. Ambiguous colliding catalog ("a" tool "b__c" and "a__b" tool "c", or "a" tool "b__*" with server "a__b")
	// fails validation with ErrCatalogInvalid.
	collidingTools := []mcpgw.Server{
		{Name: "a", Tools: []mcpgw.Tool{{Name: "b__c", InputSchema: json.RawMessage(`{"type":"object"}`)}}},
		{Name: "a__b", Tools: []mcpgw.Tool{{Name: "c", InputSchema: json.RawMessage(`{"type":"object"}`)}}},
	}
	if _, err := mcpgw.FilterCatalog(collidingTools, mcpgw.ToolFilter{}); !errors.Is(err, mcpgw.ErrCatalogInvalid) {
		t.Fatalf("expected ErrCatalogInvalid on cross-server rendered tool collision, got %v", err)
	}
	collidingWildcard := []mcpgw.Server{
		{Name: "a", Tools: []mcpgw.Tool{{Name: "b__*", InputSchema: json.RawMessage(`{"type":"object"}`)}}},
		{Name: "a__b", Tools: []mcpgw.Tool{{Name: "x", InputSchema: json.RawMessage(`{"type":"object"}`)}}},
	}
	if _, err := mcpgw.FilterCatalog(collidingWildcard, mcpgw.ToolFilter{}); !errors.Is(err, mcpgw.ErrCatalogInvalid) {
		t.Fatalf("expected ErrCatalogInvalid on cross-server wildcard collision, got %v", err)
	}
}

type gatedBodyReader struct {
	enteredRead chan struct{}
	releaseRead chan struct{}
	once        sync.Once
	payload     []byte
	offset      int
}

func (g *gatedBodyReader) Read(p []byte) (int, error) {
	g.once.Do(func() {
		close(g.enteredRead)
	})
	<-g.releaseRead
	if g.offset >= len(g.payload) {
		return 0, io.EOF
	}
	n := copy(p, g.payload[g.offset:])
	g.offset += n
	return n, nil
}

func TestDeleteSessionRacesWithToolsCallAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var resolveCalls atomic.Int32
	srv, err := mcpgw.NewServer(&stubResolver{
		resolveFn: func(context.Context, mcpgw.Call) (mcpgw.Reply, error) {
			resolveCalls.Add(1)
			return mcpgw.Reply{Content: []mcpgw.ContentBlock{mcpgw.TextContent("unexpected")}}, nil
		},
	}, mcpgw.WithListenAddr("127.0.0.1:0"))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close(ctx)

	reg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-del-race", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch: %v", err)
	}
	u := reg.ServerURLs["alpha.srv"]
	client := &http.Client{Timeout: 5 * time.Second}

	_, hdr, _, _ := doRPC(t, client, http.MethodPost, u, nil, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	sid := hdr.Get("Mcp-Session-Id")
	if sid == "" {
		t.Fatal("missing Mcp-Session-Id")
	}

	// Pause POST tools/call inside io.ReadAll (after handlePostRPC's initial session check),
	// execute DELETE session to completion (204), then release the POST body -> must reject 404 without calling Resolve (F9).
	bodyBytes, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": "t1"},
	})
	gated := &gatedBodyReader{
		enteredRead: make(chan struct{}),
		releaseRead: make(chan struct{}),
		payload:     bodyBytes,
	}

	postCodeCh := make(chan int, 1)
	go func() {
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, u, gated)
		if reqErr != nil {
			postCodeCh <- -1
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Mcp-Session-Id", sid)
		resp, doErr := client.Do(req)
		if doErr != nil {
			postCodeCh <- -1
			return
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		postCodeCh <- resp.StatusCode
	}()

	select {
	case <-gated.enteredRead:
	case <-ctx.Done():
		t.Fatal("timed out waiting for POST handler to enter body read")
	}

	delReq, _ := http.NewRequestWithContext(ctx, http.MethodDelete, u, nil)
	delReq.Header.Set("Mcp-Session-Id", sid)
	delResp, err := client.Do(delReq)
	if err != nil {
		t.Fatalf("DELETE session: %v", err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE session status = %d, want 204", delResp.StatusCode)
	}

	close(gated.releaseRead)
	select {
	case postCode := <-postCodeCh:
		if postCode != http.StatusNotFound {
			t.Fatalf("POST tools/call after DELETE returned %d, want 404", postCode)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for POST tools/call after DELETE")
	}
	if got := resolveCalls.Load(); got != 0 {
		t.Fatalf("Resolver.Resolve called %d times after session DELETE, want 0", got)
	}
}

func TestServerCloseDrainsInFlightCatalogAndEvictsRevokedLaunches(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	catStarted := make(chan struct{})
	catAllowFinish := make(chan struct{})
	var catDoneBeforeClose atomic.Bool
	var resolverClosed atomic.Bool
	var blockCatalog atomic.Bool

	srv, err := mcpgw.NewServer(&stubResolver{
		catalogFn: func(catCtx context.Context, meta mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
			if meta.ProofSeed != "" {
				t.Errorf("ProofSeed leaked into Resolver.Catalog: %q", meta.ProofSeed)
			}
			if blockCatalog.Load() {
				close(catStarted)
				select {
				case <-catCtx.Done():
				case <-ctx.Done():
					return nil, errors.New("Catalog context was not cancelled on Server.Close")
				}
				<-catAllowFinish
				if !resolverClosed.Load() {
					catDoneBeforeClose.Store(true)
				}
				return nil, catCtx.Err()
			}
			return sampleServers(), nil
		},
		closeFn: func(context.Context) error {
			resolverClosed.Store(true)
			return nil
		},
	}, mcpgw.WithListenAddr("127.0.0.1:0"))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Register and revoke 25 historical launches + keep 1 active launch (F18).
	for i := 0; i < 25; i++ {
		lid := fmt.Sprintf("L-hist-%02d", i)
		if _, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: lid, RunID: "R1"}, mcpgw.ToolFilter{}); err != nil {
			t.Fatalf("RegisterLaunch %s: %v", lid, err)
		}
		if err := srv.RevokeLaunch(lid, "done"); err != nil {
			t.Fatalf("RevokeLaunch %s: %v", lid, err)
		}
	}
	liveReg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-live", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch L-live: %v", err)
	}
	if srv.ActiveLaunches() != 1 || !slices.Equal(srv.ActiveLaunchIDs(), []string{"L-live"}) {
		t.Fatalf("ActiveLaunchIDs = %v (count=%d), want [L-live]", srv.ActiveLaunchIDs(), srv.ActiveLaunches())
	}
	client := &http.Client{Timeout: 5 * time.Second}
	if code, _, _, _ := doRPC(t, client, http.MethodPost, liveReg.ServerURLs["alpha.srv"], nil, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"}); code != http.StatusOK {
		t.Fatalf("L-live ping = %d, want 200", code)
	}

	// Block PreviewCatalog inside Resolver.Catalog while Close runs (F12).
	blockCatalog.Store(true)
	previewDone := make(chan error, 1)
	go func() {
		_, _, pErr := srv.PreviewCatalog(ctx, mcpgw.LaunchMeta{LaunchID: "L-preview"}, mcpgw.ToolFilter{})
		previewDone <- pErr
	}()
	select {
	case <-catStarted:
	case <-ctx.Done():
		t.Fatal("timed out waiting for PreviewCatalog to enter Resolver.Catalog")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- srv.Close(ctx)
	}()
	close(catAllowFinish)

	select {
	case cErr := <-closeDone:
		if cErr != nil {
			t.Fatalf("srv.Close: %v", cErr)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for srv.Close")
	}
	<-previewDone
	if !catDoneBeforeClose.Load() {
		t.Fatal("Resolver.Close ran before in-flight Resolver.Catalog finished (F12)")
	}
}

func TestHighPrecisionNumericRequestIDCancellationDuplicatesAndCacheFields(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Verify form.CanonicalJSONRPCID distinguishes >2^53 integers, >uint64 integers, and huge exponents (F19).
	k1, ok1 := form.CanonicalJSONRPCID(json.RawMessage(`9007199254740992.0`))
	k2, ok2 := form.CanonicalJSONRPCID(json.RawMessage(`9007199254740993.0`))
	k2Int, ok2Int := form.CanonicalJSONRPCID(json.RawMessage(`9007199254740993`))
	kBigExp, okBigExp := form.CanonicalJSONRPCID(json.RawMessage(`1e500`))
	if !ok1 || !ok2 || !ok2Int || !okBigExp || k1 == k2 || k2 != k2Int {
		t.Fatalf("CanonicalJSONRPCID precision failure: k1=%q k2=%q k2Int=%q kBigExp=%q", k1, k2, k2Int, kBigExp)
	}

	startedMu := sync.Mutex{}
	startedByTool := map[string]chan struct{}{
		"t1":     make(chan struct{}),
		"t2":     make(chan struct{}),
		"dupA":   make(chan struct{}),
		"dupB":   make(chan struct{}),
		"bigExp": make(chan struct{}),
	}

	srv, err := mcpgw.NewServer(&stubResolver{
		catalogFn: func(context.Context, mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
			return []mcpgw.Server{
				{
					Name: "num.srv",
					Tools: []mcpgw.Tool{
						{Name: "t1", InputSchema: json.RawMessage(`{"type":"object"}`)},
						{Name: "t2", InputSchema: json.RawMessage(`{"type":"object"}`)},
						{Name: "dupA", InputSchema: json.RawMessage(`{"type":"object"}`)},
						{Name: "dupB", InputSchema: json.RawMessage(`{"type":"object"}`)},
						{Name: "bigExp", InputSchema: json.RawMessage(`{"type":"object"}`)},
						{Name: "cached", InputSchema: json.RawMessage(`{"type":"object"}`)},
					},
				},
			}, nil
		},
		resolveFn: func(callCtx context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
			if call.Tool == "cached" {
				return mcpgw.Reply{
					Content:      []mcpgw.ContentBlock{mcpgw.TextContent("hit-payload")},
					Completeness: mcpgw.CompletenessComplete,
					CacheHit:     true,
					CacheEntryID: "deadbeef01234567",
				}, nil
			}
			startedMu.Lock()
			ch := startedByTool[call.Tool]
			startedMu.Unlock()
			if ch != nil {
				close(ch)
			}
			select {
			case <-callCtx.Done():
				return mcpgw.Reply{}, callCtx.Err()
			case <-ctx.Done():
				return mcpgw.Reply{}, errors.New("test timeout")
			}
		},
	}, mcpgw.WithListenAddr("127.0.0.1:0"))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close(ctx)

	reg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-num", RunID: "R1"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch: %v", err)
	}
	u := reg.ServerURLs["num.srv"]
	client := &http.Client{Timeout: 5 * time.Second}

	_, hdr, _, _ := doRPC(t, client, http.MethodPost, u, nil, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	sid := hdr.Get("Mcp-Session-Id")
	sHdr := map[string]string{"Mcp-Session-Id": sid}

	postRawJSON := func(rawBody string) int {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, strings.NewReader(rawBody))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Mcp-Session-Id", sid)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	// 1. Two calls with >2^53 adjacent IDs (9007199254740992.0 vs 9007199254740993.0) and one with 1e500:
	// cancelling 9007199254740993 must cancel ONLY t2 (leaving t1 untouched until cancelled), and cancelling 1e500 cancels bigExp!
	t1Done := make(chan struct{})
	t2Done := make(chan struct{})
	bigDone := make(chan struct{})
	go func() {
		defer close(t1Done)
		_ = postRawJSON(`{"jsonrpc":"2.0","id":9007199254740992.0,"method":"tools/call","params":{"name":"t1"}}`)
	}()
	go func() {
		defer close(t2Done)
		_ = postRawJSON(`{"jsonrpc":"2.0","id":9007199254740993.0,"method":"tools/call","params":{"name":"t2"}}`)
	}()
	go func() {
		defer close(bigDone)
		_ = postRawJSON(`{"jsonrpc":"2.0","id":1e500,"method":"tools/call","params":{"name":"bigExp"}}`)
	}()
	<-startedByTool["t1"]
	<-startedByTool["t2"]
	<-startedByTool["bigExp"]

	if code := postRawJSON(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":9007199254740993}}`); code != http.StatusAccepted {
		t.Fatalf("cancel 9007199254740993 = %d, want 202", code)
	}
	<-t2Done
	select {
	case <-t1Done:
		t.Fatal("cancelling 9007199254740993 erroneously cancelled 9007199254740992.0 due to float64 rounding!")
	default:
	}
	_ = postRawJSON(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":9007199254740992}}`)
	_ = postRawJSON(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1e500}}`)
	<-t1Done
	<-bigDone

	// 2. Duplicate concurrent request ID 42 on the same session: cancelling 42 cancels BOTH in-flight calls!
	dupADone := make(chan struct{})
	dupBDone := make(chan struct{})
	go func() {
		defer close(dupADone)
		_ = postRawJSON(`{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"dupA"}}`)
	}()
	go func() {
		defer close(dupBDone)
		_ = postRawJSON(`{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"dupB"}}`)
	}()
	<-startedByTool["dupA"]
	<-startedByTool["dupB"]
	_ = postRawJSON(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":42}}`)
	<-dupADone
	<-dupBDone

	// 3. CacheHit and CacheEntryID propagate into CallReceipt and stay private from wire output (PC1).
	code, _, _, wireRaw := doRPC(t, client, http.MethodPost, u, sHdr, "", map[string]any{
		"jsonrpc": "2.0", "id": 101, "method": "tools/call", "params": map[string]any{"name": "cached"},
	})
	if code != http.StatusOK || strings.Contains(wireRaw, "cacheHit") || strings.Contains(wireRaw, "cacheEntryId") || strings.Contains(wireRaw, "deadbeef01234567") {
		t.Fatalf("wire response leaked private cache fields: (%d, %s)", code, wireRaw)
	}
	calls := srv.LaunchCalls("L-num")
	last := calls[len(calls)-1]
	if !last.CacheHit || last.CacheEntryID != "deadbeef01234567" {
		t.Fatalf("expected CacheHit=true CacheEntryID=deadbeef01234567 in CallReceipt, got %+v", last)
	}
}

func TestGatewayServerCloseTimeoutDefersResolverCloseUntilCatalogReturns(t *testing.T) {
	testCtx, testCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer testCancel()

	for _, opKind := range []string{"preview", "register"} {
		t.Run(opKind, func(t *testing.T) {
			catalogStarted := make(chan struct{})
			allowCatalogReturn := make(chan struct{})
			var releaseOnce sync.Once
			releaseCatalog := func() {
				releaseOnce.Do(func() {
					close(allowCatalogReturn)
				})
			}
			t.Cleanup(releaseCatalog)

			resolverClosedCh := make(chan struct{})
			var catalogInFlight atomic.Bool
			var overlapDetected atomic.Bool
			var resolverCloseCalls atomic.Int32

			res := &stubResolver{
				catalogFn: func(opCtx context.Context, _ mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
					catalogInFlight.Store(true)
					close(catalogStarted)
					select {
					case <-allowCatalogReturn:
					case <-testCtx.Done():
					}
					catalogInFlight.Store(false)
					return nil, opCtx.Err()
				},
				closeFn: func(context.Context) error {
					if catalogInFlight.Load() {
						overlapDetected.Store(true)
					}
					if resolverCloseCalls.Add(1) == 1 {
						close(resolverClosedCh)
					}
					return nil
				},
			}

			srv, err := mcpgw.NewServer(res, mcpgw.WithListenAddr("127.0.0.1:0"))
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}
			if err := srv.Start(testCtx); err != nil {
				t.Fatalf("Start: %v", err)
			}

			opDone := make(chan struct{})
			go func() {
				defer close(opDone)
				if opKind == "preview" {
					_, _, _ = srv.PreviewCatalog(testCtx, mcpgw.LaunchMeta{RunID: "r-slow"}, mcpgw.ToolFilter{})
				} else {
					_, _ = srv.RegisterLaunch(testCtx, mcpgw.LaunchMeta{LaunchID: "L-slow", RunID: "r-slow"}, mcpgw.ToolFilter{})
				}
			}()

			select {
			case <-catalogStarted:
			case <-testCtx.Done():
				t.Fatalf("timed out waiting for slow Catalog(%s) to start", opKind)
			}

			shortCtx, shortCancel := context.WithTimeout(testCtx, 30*time.Millisecond)
			defer shortCancel()
			closeErr := srv.Close(shortCtx)
			if !errors.Is(closeErr, context.DeadlineExceeded) {
				t.Fatalf("Close(shortCtx) = %v, want DeadlineExceeded", closeErr)
			}
			if got := resolverCloseCalls.Load(); got != 0 {
				t.Fatalf("Resolver.Close called %d times while %s Catalog was still in flight, want 0", got, opKind)
			}

			releaseCatalog()
			select {
			case <-opDone:
			case <-testCtx.Done():
				t.Fatalf("timed out waiting for %s operation to finish", opKind)
			}
			select {
			case <-resolverClosedCh:
			case <-testCtx.Done():
				t.Fatalf("timed out waiting for deferred Resolver.Close after %s finished", opKind)
			}
			if overlapDetected.Load() {
				t.Fatalf("Resolver.Close overlapped with active %s Catalog execution", opKind)
			}
			if got := resolverCloseCalls.Load(); got != 1 {
				t.Fatalf("Resolver.Close call count = %d, want 1", got)
			}
			if err := srv.Close(testCtx); err != nil {
				t.Fatalf("second Close after drain = %v, want nil", err)
			}
		})
	}
}
