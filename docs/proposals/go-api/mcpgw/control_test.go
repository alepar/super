package mcpgw_test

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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

func ctrlReq(t *testing.T, client *http.Client, method, url, bearer, hostOverride string, payload any) (int, []byte) {
	t.Helper()
	var rdr io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal payload: %v", err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if hostOverride != "" {
		req.Host = hostOverride
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("http %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp.StatusCode, raw
}

func TestControlFileReadWriteAndValidation(t *testing.T) {
	dir := t.TempDir()
	tok, err := mcpgw.MintToken()
	if err != nil {
		t.Fatalf("MintToken: %v", err)
	}
	cfPath := filepath.Join(dir, "sub", "ctrl.json")
	want := mcpgw.ControlFile{
		Endpoint:   "http://127.0.0.1:18080",
		AdminToken: tok,
		DefName:    "demo-def",
		PID:        4242,
	}
	if err := mcpgw.WriteControlFile(cfPath, want); err != nil {
		t.Fatalf("WriteControlFile: %v", err)
	}
	st, err := os.Stat(cfPath)
	if err != nil {
		t.Fatalf("stat control file: %v", err)
	}
	if perm := st.Mode().Perm(); perm != 0o600 {
		t.Fatalf("control file mode = %o, want 0600", perm)
	}
	got, err := mcpgw.ReadControlFile(cfPath)
	if err != nil {
		t.Fatalf("ReadControlFile: %v", err)
	}
	if got != want {
		t.Fatalf("ReadControlFile = %+v, want %+v", got, want)
	}

	if err := mcpgw.WriteControlFile(cfPath, mcpgw.ControlFile{Endpoint: "http://127.0.0.1:1", AdminToken: "bad"}); !errors.Is(err, mcpgw.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for malformed token, got %v", err)
	}
}

func TestControlServerMultiRunMultiplexingFallbacksAndEviction(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	defaultStateDir := filepath.Join(tmpDir, "default-state")
	run1Dir := filepath.Join(tmpDir, "runs", "r1")

	adminToken, err := mcpgw.MintToken()
	if err != nil {
		t.Fatalf("MintToken: %v", err)
	}

	// Constructor validation: bad token -> ErrUnauthorized, non-loopback -> ErrNonLoopbackAddr.
	if _, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
		AdminToken: "invalid-token",
		Factory:    func(context.Context, mcpgw.RunRef) (mcpgw.Resolver, error) { return &stubResolver{}, nil },
	}); !errors.Is(err, mcpgw.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized on bad AdminToken, got %v", err)
	}
	if _, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
		AdminToken: adminToken,
		Factory:    func(context.Context, mcpgw.RunRef) (mcpgw.Resolver, error) { return &stubResolver{}, nil },
		ListenAddr: "0.0.0.0:0",
	}); !errors.Is(err, mcpgw.ErrNonLoopbackAddr) {
		t.Fatalf("expected ErrNonLoopbackAddr on 0.0.0.0:0, got %v", err)
	}

	var mu sync.Mutex
	openedRefs := make(map[string]mcpgw.RunRef)
	closedRuns := make(map[string]int)
	var factoryCalls atomic.Int32

	cs, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
		AdminToken:      adminToken,
		ListenAddr:      "127.0.0.1:0",
		DefaultBinding:  json.RawMessage(`{"mode":"fallback","v":1}`),
		DefaultStateDir: defaultStateDir,
		ServerOptions:   []mcpgw.ServerOption{mcpgw.WithPageSize(2)},
		Factory: func(_ context.Context, ref mcpgw.RunRef) (mcpgw.Resolver, error) {
			factoryCalls.Add(1)
			mu.Lock()
			openedRefs[ref.RunID] = ref
			mu.Unlock()
			runID := ref.RunID
			return &stubResolver{
				resolveFn: func(_ context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
					return mcpgw.Reply{
						Content:      []mcpgw.ContentBlock{mcpgw.TextContent("run=" + runID + ":" + call.Tool)},
						Completeness: mcpgw.CompletenessComplete,
					}, nil
				},
				closeFn: func(context.Context) error {
					mu.Lock()
					closedRuns[runID]++
					mu.Unlock()
					return nil
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewControlServer: %v", err)
	}
	if err := cs.Start(ctx); err != nil {
		t.Fatalf("ControlServer.Start: %v", err)
	}
	defer cs.Close(ctx)

	base := "http://" + cs.Addr()
	client := &http.Client{}

	// Control plane security guards: 403 on bad Host/Origin, 401 on missing/wrong admin bearer,
	// 405 on wrong method, and 404 on /_control/v1/launch-inventory (no /launch-inventory endpoint).
	if code, _ := ctrlReq(t, client, http.MethodGet, base+"/_control/v1/health", adminToken, "evil.example", nil); code != http.StatusForbidden {
		t.Fatalf("bad Host health = %d, want 403", code)
	}
	if code, _ := ctrlReq(t, client, http.MethodGet, base+"/_control/v1/health", "", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("missing bearer health = %d, want 401", code)
	}
	if code, _ := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/health", adminToken, "", map[string]any{}); code != http.StatusMethodNotAllowed {
		t.Fatalf("POST health = %d, want 405", code)
	}
	if code, _ := ctrlReq(t, client, http.MethodGet, base+"/_control/v1/launch-inventory", "", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("unauth /launch-inventory = %d, want 401", code)
	}
	if code, _ := ctrlReq(t, client, http.MethodGet, base+"/_control/v1/launch-inventory", adminToken, "", nil); code != http.StatusNotFound {
		t.Fatalf("auth /launch-inventory = %d, want 404", code)
	}

	// Open run r1 with explicit Binding and RunDir (must override DefaultBinding and DefaultStateDir).
	code, raw := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{
		RunID:    "r1",
		StateDir: filepath.Join(tmpDir, "state-root"),
		RunDir:   run1Dir,
		Required: true,
		Binding:  json.RawMessage(`{"z":2,"a":1}`),
	})
	if code != http.StatusOK {
		t.Fatalf("open-run r1 = %d %s", code, string(raw))
	}

	// Idempotent open-run with canonically equivalent binding -> 200 without invoking Factory again.
	code, raw = ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{
		RunID:    "r1",
		StateDir: filepath.Join(tmpDir, "state-root"),
		RunDir:   run1Dir,
		Required: true,
		Binding:  json.RawMessage(`{ "a": 1, "z": 2 }`),
	})
	if code != http.StatusOK || factoryCalls.Load() != 1 {
		t.Fatalf("idempotent open-run = (%d, factoryCalls=%d): %s", code, factoryCalls.Load(), string(raw))
	}

	// Conflicting open-run (different binding or Required flag) -> 409 Conflict.
	code, _ = ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{
		RunID:    "r1",
		RunDir:   run1Dir,
		Required: true,
		Binding:  json.RawMessage(`{"a":999}`),
	})
	if code != http.StatusConflict {
		t.Fatalf("conflicting binding open-run = %d, want 409", code)
	}
	code, _ = ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{
		RunID:    "r1",
		RunDir:   run1Dir,
		Required: false,
		Binding:  json.RawMessage(`{"a":1,"z":2}`),
	})
	if code != http.StatusConflict {
		t.Fatalf("conflicting Required open-run = %d, want 409", code)
	}

	// Open run r2 with empty Binding and empty StateDir -> receives DefaultBinding and DefaultStateDir fallbacks!
	code, raw = ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{
		RunID: "r2",
	})
	if code != http.StatusOK {
		t.Fatalf("open-run r2 = %d %s", code, string(raw))
	}
	mu.Lock()
	r2Ref := openedRefs["r2"]
	mu.Unlock()
	if r2Ref.StateDir != defaultStateDir || string(r2Ref.Binding) != `{"mode":"fallback","v":1}` {
		t.Fatalf("r2 fallback RunRef = %+v (binding=%s)", r2Ref, string(r2Ref.Binding))
	}

	// Preview catalog & register launches across both runs.
	code, pRaw := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/preview-catalog", adminToken, "", map[string]any{
		"runId":  "r1",
		"meta":   mcpgw.LaunchMeta{LaunchID: "L1", RunID: "r1"},
		"filter": mcpgw.ToolFilter{},
	})
	if code != http.StatusOK {
		t.Fatalf("preview-catalog r1 = %d %s", code, string(pRaw))
	}
	var previewResp struct {
		CatalogDigest string   `json:"catalogDigest"`
		Servers       []string `json:"servers"`
	}
	_ = json.Unmarshal(pRaw, &previewResp)

	var reg1, reg2 mcpgw.LaunchRegistration
	code, raw = ctrlReq(t, client, http.MethodPost, base+"/_control/v1/register-launch", adminToken, "", map[string]any{
		"runId":  "r1",
		"meta":   mcpgw.LaunchMeta{LaunchID: "L-r1", RunID: "r1"},
		"filter": mcpgw.ToolFilter{},
	})
	if code != http.StatusOK || json.Unmarshal(raw, &reg1) != nil {
		t.Fatalf("register-launch r1 = %d %s", code, string(raw))
	}
	if reg1.CatalogDigest != previewResp.CatalogDigest {
		t.Fatalf("register-launch digest %q != preview %q", reg1.CatalogDigest, previewResp.CatalogDigest)
	}

	code, raw = ctrlReq(t, client, http.MethodPost, base+"/_control/v1/register-launch", adminToken, "", map[string]any{
		"runId":  "r2",
		"meta":   mcpgw.LaunchMeta{LaunchID: "L-r2", RunID: "r2"},
		"filter": mcpgw.ToolFilter{},
	})
	if code != http.StatusOK || json.Unmarshal(raw, &reg2) != nil {
		t.Fatalf("register-launch r2 = %d %s", code, string(raw))
	}

	// Verify GatewayHealth global and per-run counts (no Epoch field).
	code, raw = ctrlReq(t, client, http.MethodGet, base+"/_control/v1/health", adminToken, "", nil)
	if code != http.StatusOK {
		t.Fatalf("global health = %d", code)
	}
	var gh mcpgw.GatewayHealth
	_ = json.Unmarshal(raw, &gh)
	if !gh.RunOpen || gh.ActiveLaunches != 2 {
		t.Fatalf("global GatewayHealth = %+v, want {RunOpen:true, ActiveLaunches:2}", gh)
	}

	// Multiplexed MCP calls hit the exact owning run's Resolver and flush separate per-run ReceiptLogs.
	code, r1CallRaw := ctrlReq(t, client, http.MethodPost, reg1.ServerURLs["alpha.srv"], "", "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "t1"},
	})
	if code != http.StatusOK || !bytes.Contains(r1CallRaw, []byte("run=r1:t1")) {
		t.Fatalf("r1 MCP call = %d %s", code, string(r1CallRaw))
	}
	// Bearer path route on ControlServer for r2.
	code, r2CallRaw := ctrlReq(t, client, http.MethodPost, base+"/mcp/alpha.srv", reg2.Token, "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": "t2"},
	})
	if code != http.StatusOK || !bytes.Contains(r2CallRaw, []byte("run=r2:t2")) {
		t.Fatalf("r2 Bearer MCP call = %d %s", code, string(r2CallRaw))
	}

	recs1, ok1, trunc1, err1 := mcpgw.ReadReceiptLog(filepath.Join(run1Dir, "mcpgw", "receipts.jsonl"))
	if err1 != nil || !ok1 || trunc1 || len(recs1) != 2 || recs1[0].Call == nil || recs1[0].Call.RunID != "r1" ||
		recs1[1].Delivery == nil || recs1[1].Delivery.CallID != recs1[0].Call.CallID || !recs1[1].Delivery.WriteOK {
		t.Fatalf("r1 receipt log = (%+v, ok=%v, trunc=%v, err=%v)", recs1, ok1, trunc1, err1)
	}
	recs2, ok2, trunc2, err2 := mcpgw.ReadReceiptLog(filepath.Join(defaultStateDir, "runs", "r2", "mcpgw", "receipts.jsonl"))
	if err2 != nil || !ok2 || trunc2 || len(recs2) != 2 || recs2[0].Call == nil || recs2[0].Call.RunID != "r2" ||
		recs2[1].Delivery == nil || recs2[1].Delivery.CallID != recs2[0].Call.CallID || !recs2[1].Delivery.WriteOK {
		t.Fatalf("r2 per-run fallback receipt log = (%+v, ok=%v, trunc=%v, err=%v)", recs2, ok2, trunc2, err2)
	}
	if _, sharedExists, _, _ := mcpgw.ReadReceiptLog(filepath.Join(defaultStateDir, "mcpgw", "receipts.jsonl")); sharedExists {
		t.Fatal("StateDir-only run unexpectedly wrote to shared <stateDir>/mcpgw/receipts.jsonl instead of <stateDir>/runs/<runId>/mcpgw/receipts.jsonl")
	}

	// revoke-launch WITHOUT explicit runId resolves owning run via launchToRun!
	code, raw = ctrlReq(t, client, http.MethodPost, base+"/_control/v1/revoke-launch", adminToken, "", map[string]any{
		"launchId": "L-r2",
		"reason":   "finished",
	})
	if code != http.StatusOK {
		t.Fatalf("revoke-launch without runId = %d %s", code, string(raw))
	}
	if code, _ := ctrlReq(t, client, http.MethodPost, reg2.ServerURLs["alpha.srv"], "", "", map[string]any{"jsonrpc": "2.0", "id": 3, "method": "ping"}); code != http.StatusUnauthorized {
		t.Fatalf("revoked r2 token returned %d, want 401", code)
	}

	// close-run evicts r1, revokes L-r1, closes r1's Resolver, while leaving r2 open!
	code, raw = ctrlReq(t, client, http.MethodPost, base+"/_control/v1/close-run", adminToken, "", map[string]any{"runId": "r1"})
	if code != http.StatusOK {
		t.Fatalf("close-run r1 = %d %s", code, string(raw))
	}
	if code, _ := ctrlReq(t, client, http.MethodPost, reg1.ServerURLs["alpha.srv"], "", "", map[string]any{"jsonrpc": "2.0", "id": 4, "method": "ping"}); code != http.StatusUnauthorized {
		t.Fatalf("evicted r1 token returned %d, want 401", code)
	}
	code, raw = ctrlReq(t, client, http.MethodGet, base+"/_control/v1/health?runId=r1", adminToken, "", nil)
	_ = json.Unmarshal(raw, &gh)
	if code != http.StatusOK || gh.RunOpen {
		t.Fatalf("health?runId=r1 after close-run = %+v", gh)
	}
	code, raw = ctrlReq(t, client, http.MethodGet, base+"/_control/v1/health?runId=r2", adminToken, "", nil)
	_ = json.Unmarshal(raw, &gh)
	if code != http.StatusOK || !gh.RunOpen {
		t.Fatalf("sibling r2 should remain open after closing r1, got %+v", gh)
	}

	mu.Lock()
	r1Closed := closedRuns["r1"]
	mu.Unlock()
	if r1Closed != 1 {
		t.Fatalf("r1 Resolver.Close count = %d, want 1", r1Closed)
	}
}

func TestControlServerHookOrderSharedReceiptDrainStateDirIsolationAndFastClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	adminToken, err := mcpgw.MintToken()
	if err != nil {
		t.Fatalf("MintToken: %v", err)
	}
	stateDir := filepath.Join(t.TempDir(), "state")

	// 1. Secondary OnInventory hook failure must NOT leave a durable InventoryVerified line in receipts.jsonl (F4),
	// and two StateDir-only runs write separate <stateDir>/runs/<id>/mcpgw/receipts.jsonl files (F6).
	var failVerifiedHook atomic.Bool
	drainCallStarted := make(chan struct{})
	drainCallCancelled := make(chan struct{})
	allowDrainCallFinish := make(chan struct{})
	var finishDrainOnce sync.Once
	releaseDrainCall := func() {
		finishDrainOnce.Do(func() {
			close(allowDrainCallFinish)
		})
	}
	shutdownCallStarted := make(chan struct{})
	waitCh := func(ch <-chan struct{}, label string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", label, ctx.Err())
		}
	}

	factory := mcpgw.ResolverFactory(func(_ context.Context, ref mcpgw.RunRef) (mcpgw.Resolver, error) {
		return &stubResolver{
			catalogFn: func(context.Context, mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
				return []mcpgw.Server{
					{
						Name: "alpha",
						Tools: []mcpgw.Tool{
							{Name: "t1", InputSchema: json.RawMessage(`{"type":"object"}`)},
							{Name: "t2", InputSchema: json.RawMessage(`{"type":"object"}`)},
						},
					},
				}, nil
			},
			resolveFn: func(callCtx context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
				if ref.RunID == "r-drain" && call.Launch.LaunchID == "L-old" {
					close(drainCallStarted)
					select {
					case <-callCtx.Done():
						close(drainCallCancelled)
					case <-ctx.Done():
						return mcpgw.Reply{}, ctx.Err()
					}
					select {
					case <-allowDrainCallFinish:
					case <-ctx.Done():
					}
					return mcpgw.Reply{}, callCtx.Err()
				}
				if ref.RunID == "r-shut" {
					close(shutdownCallStarted)
					select {
					case <-callCtx.Done():
					case <-ctx.Done():
					}
					return mcpgw.Reply{}, callCtx.Err()
				}
				return mcpgw.Reply{
					Content:      []mcpgw.ContentBlock{mcpgw.TextContent(ref.RunID + ":" + call.Launch.LaunchID)},
					Completeness: mcpgw.CompletenessComplete,
				}, nil
			},
		}, nil
	})

	cs, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
		AdminToken:      adminToken,
		Factory:         factory,
		ListenAddr:      "127.0.0.1:0",
		DefaultStateDir: stateDir,
		ServerOptions: []mcpgw.ServerOption{
			mcpgw.WithPageSize(1),
			mcpgw.WithHooks(mcpgw.Hooks{
				OnInventory: func(r mcpgw.InventoryReceipt) error {
					if failVerifiedHook.Load() && r.Status == mcpgw.InventoryVerified {
						return errors.New("secondary inventory hook rejected verified receipt")
					}
					return nil
				},
			}),
		},
	})
	if err != nil {
		t.Fatalf("NewControlServer: %v", err)
	}
	if err := cs.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		releaseDrainCall()
		cctx, ccancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer ccancel()
		_ = cs.Close(cctx)
	})
	t.Cleanup(releaseDrainCall)

	base := "http://" + cs.Addr()
	client := &http.Client{Timeout: 5 * time.Second}

	// Open two StateDir-only runs (omitting StateDir & RunDir in RunRef) -> isolated per-run receipt logs (F6).
	for _, rid := range []string{"r-hook", "r-iso"} {
		if code, raw := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{RunID: rid}); code != http.StatusOK {
			t.Fatalf("open-run %s = %d %s", rid, code, string(raw))
		}
	}
	var regHook, regIso mcpgw.LaunchRegistration
	_, rawHook := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/register-launch", adminToken, "", map[string]any{
		"runId": "r-hook", "meta": mcpgw.LaunchMeta{LaunchID: "L-hook", RunID: "r-hook"},
	})
	_ = json.Unmarshal(rawHook, &regHook)
	_, rawIso := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/register-launch", adminToken, "", map[string]any{
		"runId": "r-iso", "meta": mcpgw.LaunchMeta{LaunchID: "L-iso", RunID: "r-iso"},
	})
	_ = json.Unmarshal(rawIso, &regIso)

	// Fail secondary hook on terminal page 2 of r-hook -> must return 500 and NOT persist InventoryVerified (F4).
	failVerifiedHook.Store(true)
	_, hdr, _, _ := doRPC(t, client, http.MethodPost, regHook.ServerURLs["alpha"], nil, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	sid := hdr.Get("Mcp-Session-Id")
	sHdr := map[string]string{"Mcp-Session-Id": sid}
	_, _, p1Env, _ := doRPC(t, client, http.MethodPost, regHook.ServerURLs["alpha"], sHdr, "", map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
	var p1 struct {
		NextCursor string `json:"nextCursor"`
	}
	_ = json.Unmarshal(p1Env.Result, &p1)
	codeP2, _, _, _ := doRPC(t, client, http.MethodPost, regHook.ServerURLs["alpha"], sHdr, "", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": map[string]any{"cursor": p1.NextCursor},
	})
	if codeP2 == http.StatusOK {
		t.Fatalf("expected non-200 on failing secondary OnInventory hook, got %d", codeP2)
	}
	hookReceiptPath := filepath.Join(stateDir, "runs", "r-hook", "mcpgw", "receipts.jsonl")
	recsHook, existedHook, truncHook, errHook := mcpgw.ReadReceiptLog(hookReceiptPath)
	if errHook != nil || !existedHook || truncHook {
		t.Fatalf("ReadReceiptLog(r-hook) = (%+v, existed=%v, trunc=%v, err=%v)", recsHook, existedHook, truncHook, errHook)
	}
	for _, rec := range recsHook {
		if rec.Inventory != nil && rec.Inventory.Status == mcpgw.InventoryVerified {
			t.Fatalf("failing secondary hook left durable InventoryVerified receipt on disk (F4): %+v", rec.Inventory)
		}
	}
	failVerifiedHook.Store(false)

	// Call r-iso -> writes to <stateDir>/runs/r-iso/mcpgw/receipts.jsonl without touching r-hook's log (F6).
	ctrlReq(t, client, http.MethodPost, regIso.ServerURLs["alpha"], "", "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "t1"},
	})
	recsIso, existedIso, _, errIso := mcpgw.ReadReceiptLog(filepath.Join(stateDir, "runs", "r-iso", "mcpgw", "receipts.jsonl"))
	if errIso != nil || !existedIso || len(recsIso) != 2 || recsIso[0].Call == nil || recsIso[0].Call.RunID != "r-iso" ||
		recsIso[1].Delivery == nil || recsIso[1].Delivery.CallID != recsIso[0].Call.CallID || !recsIso[1].Delivery.WriteOK {
		t.Fatalf("expected isolated r-iso receipt log, got (%+v, existed=%v, err=%v)", recsIso, existedIso, errIso)
	}

	// 2. Concurrent CloseRun + reopen OpenRun while old call is still draining post-cancellation
	// shares one ReceiptLog writer and preserves both receipts without clobbering (F5).
	ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{RunID: "r-drain"})
	var regOld mcpgw.LaunchRegistration
	_, rawOld := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/register-launch", adminToken, "", map[string]any{
		"runId": "r-drain", "meta": mcpgw.LaunchMeta{LaunchID: "L-old", RunID: "r-drain"},
	})
	_ = json.Unmarshal(rawOld, &regOld)

	oldCallDone := make(chan struct{})
	go func() {
		defer close(oldCallDone)
		ctrlReq(t, client, http.MethodPost, regOld.ServerURLs["alpha"], "", "", map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": "t1"},
		})
	}()
	waitCh(drainCallStarted, "drainCallStarted")

	closeRunDone := make(chan struct{})
	go func() {
		defer close(closeRunDone)
		ctrlReq(t, client, http.MethodPost, base+"/_control/v1/close-run", adminToken, "", map[string]any{"runId": "r-drain"})
	}()
	waitCh(drainCallCancelled, "drainCallCancelled")

	// Reopen r-drain WHILE old server is still draining inside handleCloseRun!
	if code, raw := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{RunID: "r-drain"}); code != http.StatusOK {
		t.Fatalf("concurrent reopen r-drain = %d %s", code, string(raw))
	}
	var regNew mcpgw.LaunchRegistration
	_, rawNew := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/register-launch", adminToken, "", map[string]any{
		"runId": "r-drain", "meta": mcpgw.LaunchMeta{LaunchID: "L-new", RunID: "r-drain"},
	})
	_ = json.Unmarshal(rawNew, &regNew)
	ctrlReq(t, client, http.MethodPost, regNew.ServerURLs["alpha"], "", "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": "t2"},
	})

	// Now let the draining old call finish and append its receipt!
	releaseDrainCall()
	waitCh(oldCallDone, "oldCallDone")
	waitCh(closeRunDone, "closeRunDone")

	recsDrain, existedDrain, truncDrain, errDrain := mcpgw.ReadReceiptLog(filepath.Join(stateDir, "runs", "r-drain", "mcpgw", "receipts.jsonl"))
	var drainCalls int
	for _, rec := range recsDrain {
		if rec.Kind == mcpgw.ReceiptKindCall && rec.Call != nil {
			drainCalls++
		}
	}
	if errDrain != nil || !existedDrain || truncDrain || drainCalls != 2 {
		t.Fatalf("concurrent CloseRun/OpenRun clobbered receipts (F5): recs=%+v existed=%v trunc=%v err=%v", recsDrain, existedDrain, truncDrain, errDrain)
	}

	// 3. ControlServer.Close cancels active resolver work BEFORE httpSrv.Shutdown waits on active handlers (F13).
	ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{RunID: "r-shut"})
	var regShut mcpgw.LaunchRegistration
	_, rawShut := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/register-launch", adminToken, "", map[string]any{
		"runId": "r-shut", "meta": mcpgw.LaunchMeta{LaunchID: "L-shut", RunID: "r-shut"},
	})
	_ = json.Unmarshal(rawShut, &regShut)

	shutCallDone := make(chan struct{})
	go func() {
		defer close(shutCallDone)
		ctrlReq(t, client, http.MethodPost, regShut.ServerURLs["alpha"], "", "", map[string]any{
			"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": map[string]any{"name": "t1"},
		})
	}()
	waitCh(shutdownCallStarted, "shutdownCallStarted")

	shutCtx, shutCancel := context.WithTimeout(ctx, 2*time.Second)
	defer shutCancel()
	if err := cs.Close(shutCtx); err != nil {
		t.Fatalf("ControlServer.Close exhausted shutdown grace instead of cancelling resolver first (F13): %v", err)
	}
	waitCh(shutCallDone, "shutCallDone")
	recsShut, existedShut, truncShut, errShut := mcpgw.ReadReceiptLog(filepath.Join(stateDir, "runs", "r-shut", "mcpgw", "receipts.jsonl"))
	var shutCalls []*mcpgw.CallReceipt
	for _, rec := range recsShut {
		if rec.Kind == mcpgw.ReceiptKindCall && rec.Call != nil {
			shutCalls = append(shutCalls, rec.Call)
		}
	}
	if errShut != nil || !existedShut || truncShut || len(shutCalls) != 1 || shutCalls[0].Status != mcpgw.CallStatusCancelled {
		t.Fatalf("expected persisted CallStatusCancelled receipt on ControlServer.Close, got (%+v, err=%v)", recsShut, errShut)
	}
}

func TestControlServerCloseCancelsInProgressFactoryOpenRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	adminToken, err := mcpgw.MintToken()
	if err != nil {
		t.Fatalf("MintToken: %v", err)
	}

	factoryEntered := make(chan struct{})
	factoryCancelled := make(chan error, 1)
	factory := mcpgw.ResolverFactory(func(openCtx context.Context, _ mcpgw.RunRef) (mcpgw.Resolver, error) {
		close(factoryEntered)
		select {
		case <-openCtx.Done():
			factoryCancelled <- openCtx.Err()
			return nil, openCtx.Err()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})

	cs, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
		AdminToken: adminToken,
		Factory:    factory,
		ListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewControlServer: %v", err)
	}
	if err := cs.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), time.Second)
		defer ccancel()
		_ = cs.Close(cctx)
	})

	base := "http://" + cs.Addr()
	client := &http.Client{Timeout: 5 * time.Second}
	openReqDone := make(chan struct{})
	go func() {
		defer close(openReqDone)
		payload, _ := json.Marshal(mcpgw.RunRef{RunID: "r-blocked-open"})
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, base+"/_control/v1/open-run", bytes.NewReader(payload))
		if reqErr != nil {
			return
		}
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")
		resp, doErr := client.Do(req)
		if doErr == nil {
			_ = resp.Body.Close()
		}
	}()

	select {
	case <-factoryEntered:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for Factory.OpenRun to enter: %v", ctx.Err())
	}

	startClose := time.Now()
	shutCtx, shutCancel := context.WithTimeout(ctx, 3*time.Second)
	defer shutCancel()
	if err := cs.Close(shutCtx); err != nil {
		t.Fatalf("ControlServer.Close while Factory.OpenRun blocked = %v, want nil", err)
	}
	if elapsed := time.Since(startClose); elapsed >= 2*time.Second {
		t.Fatalf("ControlServer.Close took %v instead of cancelling Factory.OpenRun promptly", elapsed)
	}

	select {
	case ferr := <-factoryCancelled:
		if !errors.Is(ferr, context.Canceled) {
			t.Fatalf("Factory.OpenRun ctx err = %v, want context.Canceled", ferr)
		}
	case <-ctx.Done():
		t.Fatalf("Factory.OpenRun did not observe cancellation on ControlServer.Close")
	}

	select {
	case <-openReqDone:
	case <-ctx.Done():
		t.Fatalf("open-run HTTP handler did not return after ControlServer.Close")
	}
}

func TestControlServerReceiptsDirInventoryProofsAndLiveProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stateDir := filepath.Join(t.TempDir(), "state")
	privateReceiptsDir := filepath.Join(t.TempDir(), "private-receipts")
	adminToken, err := mcpgw.MintToken()
	if err != nil {
		t.Fatalf("MintToken: %v", err)
	}

	schema := json.RawMessage(`{"type":"object"}`)
	factory := mcpgw.ResolverFactory(func(_ context.Context, _ mcpgw.RunRef) (mcpgw.Resolver, error) {
		return &stubResolver{
			catalogFn: func(context.Context, mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
				return []mcpgw.Server{{
					Name:  "alpha",
					Tools: []mcpgw.Tool{{Name: "secret_tool", InputSchema: schema}},
				}}, nil
			},
			resolveFn: func(_ context.Context, _ mcpgw.Call) (mcpgw.Reply, error) {
				return mcpgw.Reply{
					Content:      []mcpgw.ContentBlock{mcpgw.TextContent("ok")},
					Completeness: mcpgw.CompletenessComplete,
					Meta:         map[string]string{"privateAudit": "top-secret"},
				}, nil
			},
		}, nil
	})

	cs, err := mcpgw.NewControlServer(mcpgw.ControlServerConfig{
		AdminToken:         adminToken,
		Factory:            factory,
		ListenAddr:         "127.0.0.1:0",
		DefaultStateDir:    stateDir,
		ReceiptsDir:        privateReceiptsDir,
		InventoryProofMode: 0o640,
	})
	if err != nil {
		t.Fatalf("NewControlServer: %v", err)
	}
	if err := cs.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close(context.Background()) })

	client := &http.Client{Timeout: 5 * time.Second}
	base := "http://" + cs.Addr()

	// Health returns InstanceID.
	code, rawHealth := ctrlReq(t, client, http.MethodGet, base+"/_control/v1/health", adminToken, "", nil)
	if code != http.StatusOK {
		t.Fatalf("health = %d %s", code, string(rawHealth))
	}
	var health mcpgw.GatewayHealth
	if err := json.Unmarshal(rawHealth, &health); err != nil || health.InstanceID != cs.InstanceID() {
		t.Fatalf("GatewayHealth = (%+v, %v), want InstanceID=%q", health, err, cs.InstanceID())
	}

	if code, raw := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{RunID: "run-priv"}); code != http.StatusOK {
		t.Fatalf("open-run = %d %s", code, string(raw))
	}

	// Preview catalog to derive committed LaunchID.
	code, rawPrev := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/preview-catalog", adminToken, "", map[string]any{
		"runId": "run-priv",
	})
	if code != http.StatusOK {
		t.Fatalf("preview-catalog = %d %s", code, string(rawPrev))
	}
	var prev struct {
		CatalogDigest string   `json:"catalogDigest"`
		Servers       []string `json:"servers"`
	}
	_ = json.Unmarshal(rawPrev, &prev)
	launchID, seed, err := mcpgw.MintCommittedLaunch(prev.CatalogDigest, prev.Servers)
	if err != nil {
		t.Fatalf("MintCommittedLaunch: %v", err)
	}

	code, rawReg := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/register-launch", adminToken, "", map[string]any{
		"runId": "run-priv",
		"meta": mcpgw.LaunchMeta{
			LaunchID:  launchID,
			RunID:     "run-priv",
			ProofSeed: seed,
		},
	})
	if code != http.StatusOK {
		t.Fatalf("register-launch = %d %s", code, string(rawReg))
	}
	var reg mcpgw.LaunchRegistration
	if err := json.Unmarshal(rawReg, &reg); err != nil {
		t.Fatalf("unmarshal reg: %v", err)
	}
	if reg.InstanceID != cs.InstanceID() || reg.LiveAddr != cs.Addr() {
		t.Fatalf("reg live fields = (%q, %q), want (%q, %q)", reg.InstanceID, reg.LiveAddr, cs.InstanceID(), cs.Addr())
	}

	// Unauthenticated loopback /_live succeeds while active.
	code, rawLive := ctrlReq(t, client, http.MethodGet, fmt.Sprintf("%s/_live?launchId=%s&instanceId=%s", base, launchID, reg.InstanceID), "", "", nil)
	var liveResp mcpgw.LiveProbeResponse
	_ = json.Unmarshal(rawLive, &liveResp)
	if code != http.StatusOK || !liveResp.Live || liveResp.InstanceID != cs.InstanceID() {
		t.Fatalf("/_live active = (%d, %+v)", code, liveResp)
	}

	// Exercise tools/list and tools/call.
	ctrlReq(t, client, http.MethodPost, reg.ServerURLs["alpha"], "", "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/list",
	})
	ctrlReq(t, client, http.MethodPost, reg.ServerURLs["alpha"], "", "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{"name": "secret_tool"},
	})

	// Zero receipts.jsonl inside stateDir!
	inStateReceipt := filepath.Join(stateDir, "runs", "run-priv", "mcpgw", "receipts.jsonl")
	if _, err := os.Stat(inStateReceipt); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no receipts.jsonl in stateDir, stat err = %v", err)
	}

	// Public inventory proof exists inside <runDir>/mcpgw/inventory/<launchID>.json with zero private data.
	runDir := filepath.Join(stateDir, "runs", "run-priv")
	invDir := filepath.Join(runDir, "mcpgw", "inventory")
	doc, found, err := mcpgw.ReadLaunchInventoryProof(runDir, invDir, launchID)
	if err != nil || !found || doc.Revoked {
		t.Fatalf("ReadLaunchInventoryProof = (%+v, found=%v, err=%v)", doc, found, err)
	}
	if !mcpgw.VerifyCommittedInventoryProofs(launchID, prev.CatalogDigest, prev.Servers, map[string]string{
		"alpha": doc.Servers["alpha"].InventoryProof,
	}) {
		t.Fatal("VerifyCommittedInventoryProofs returned false")
	}
	proofPath, _ := mcpgw.InventoryProofPath(invDir, launchID)
	rawProofBytes, err := os.ReadFile(proofPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", proofPath, err)
	}
	if bytes.Contains(rawProofBytes, []byte("top-secret")) || bytes.Contains(rawProofBytes, []byte("privateAudit")) {
		t.Fatalf("inventory proof leaked private call metadata: %s", string(rawProofBytes))
	}

	// Revoke launch -> /_live reports false, proof doc marks Revoked, and private receipts.jsonl has inventory + call + launch_event.
	if code, raw := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/revoke-launch", adminToken, "", map[string]any{
		"runId":    "run-priv",
		"launchId": launchID,
		"reason":   "operator revoke",
	}); code != http.StatusOK {
		t.Fatalf("revoke-launch = %d %s", code, string(raw))
	}
	code, rawLiveAfter := ctrlReq(t, client, http.MethodGet, fmt.Sprintf("%s/_live?launchId=%s&instanceId=%s", base, launchID, reg.InstanceID), "", "", nil)
	var liveAfter mcpgw.LiveProbeResponse
	_ = json.Unmarshal(rawLiveAfter, &liveAfter)
	if code != http.StatusOK || liveAfter.Live {
		t.Fatalf("/_live after revoke = (%d, %+v), want live=false", code, liveAfter)
	}

	docAfter, found, err := mcpgw.ReadLaunchInventoryProof(runDir, invDir, launchID)
	if err != nil || !found || !docAfter.Revoked || docAfter.RevokeReason != "operator revoke" {
		t.Fatalf("ReadLaunchInventoryProof after revoke = (%+v, found=%v, err=%v)", docAfter, found, err)
	}

	privReceiptPath := filepath.Join(privateReceiptsDir, "run-priv", "receipts.jsonl")
	recs, existed, trunc, err := mcpgw.ReadReceiptLogAnchored(privateReceiptsDir, privReceiptPath)
	if err != nil || !existed || trunc || len(recs) != 4 {
		t.Fatalf("private receipts.jsonl = (%+v, existed=%v, trunc=%v, err=%v), want 4 records", recs, existed, trunc, err)
	}
	if recs[1].Kind != mcpgw.ReceiptKindCall || recs[1].Call.Meta["privateAudit"] != "top-secret" {
		t.Fatalf("private CallReceipt missing Meta: %+v", recs[1])
	}
	if recs[2].Kind != mcpgw.ReceiptKindDelivery || recs[2].Delivery == nil || recs[2].Delivery.CallID != recs[1].Call.CallID || !recs[2].Delivery.WriteOK {
		t.Fatalf("private DeliveryReceipt = %+v", recs[2])
	}
	if recs[3].Kind != mcpgw.ReceiptKindLaunchEvent || recs[3].LaunchEvent.Reason != "operator revoke" {
		t.Fatalf("private LaunchEventReceipt = %+v", recs[3])
	}

	// Symlinked <stateDir>/runs/<runID> never writes inventory proofs outside stateDir (with private ReceiptsDir)
	// and is rejected immediately on open-run when using legacy <runDir>/mcpgw/receipts.jsonl.
	outsideTarget := t.TempDir()
	symRun := filepath.Join(stateDir, "runs", "run-sym-ctrl")
	if err := os.Symlink(outsideTarget, symRun); err != nil {
		t.Fatal(err)
	}
	if code, raw := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/open-run", adminToken, "", mcpgw.RunRef{
		RunID:    "run-sym-ctrl",
		StateDir: stateDir,
		RunDir:   symRun,
	}); code != http.StatusOK {
		t.Fatalf("open-run (private receipts): %d %s", code, string(raw))
	}
	_, rawSymReg := ctrlReq(t, client, http.MethodPost, base+"/_control/v1/register-launch", adminToken, "", map[string]any{
		"runId": "run-sym-ctrl",
		"meta":  map[string]any{"runId": "run-sym-ctrl", "launchId": "L-sym-ctrl"},
	})
	var symReg mcpgw.LaunchRegistration
	_ = json.Unmarshal(rawSymReg, &symReg)
	doRPC(t, client, http.MethodPost, symReg.ServerURLs["alpha"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/list",
	})
	ctrlReq(t, client, http.MethodPost, base+"/_control/v1/revoke-launch", adminToken, "", map[string]any{
		"runId": "run-sym-ctrl", "launchId": "L-sym-ctrl", "reason": "test",
	})
	if entries, _ := os.ReadDir(outsideTarget); len(entries) != 0 {
		t.Fatalf("symlinked runDir wrote inventory proof into outside target: %v", entries)
	}
}
