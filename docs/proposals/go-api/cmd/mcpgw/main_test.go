package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw/fsstore"
)

func TestCLILiveTrialStoreReceiptsAndSeedMode(t *testing.T) {
	tmpDir := t.TempDir()
	catalogPath := filepath.Join(tmpDir, "catalog.json")
	storeDir := filepath.Join(tmpDir, "store")
	receiptsPath := filepath.Join(tmpDir, "receipts.jsonl")

	catalogJSON := `{
  "servers": [
    {
      "name": "cli-trial",
      "version": "1.2.3",
      "tools": [
        {
          "name": "echo",
          "description": "echoes payload",
          "inputSchema": {"type": "object", "properties": {"msg": {"type": "string"}}}
        },
        {
          "name": "ping",
          "description": "pong check",
          "inputSchema": {"type": "object"}
        }
      ]
    }
  ]
}`
	if err := os.WriteFile(catalogPath, []byte(catalogJSON), 0o600); err != nil {
		t.Fatalf("write catalog: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pr, pw := io.Pipe()
	var errBuf bytes.Buffer
	exitCh := make(chan int, 1)

	go func() {
		code := runCLI(ctx, []string{
			"--listen", "127.0.0.1:0",
			"--catalog", catalogPath,
			"--store-dir", storeDir,
			"--receipts", receiptsPath,
			"--page-size", "1",
			"--launch-id", "L-cli-1",
			"--print-launch-json",
		}, pw, &errBuf)
		_ = pw.Close()
		exitCh <- code
	}()

	line, err := bufio.NewReader(pr).ReadBytes('\n')
	if err != nil {
		t.Fatalf("read launch JSON from stdout: %v (stderr=%s)", err, errBuf.String())
	}
	var reg mcpgw.LaunchRegistration
	if err := json.Unmarshal(line, &reg); err != nil {
		t.Fatalf("decode LaunchRegistration %q: %v", string(line), err)
	}
	srvURL := reg.ServerURLs["cli-trial"]
	if srvURL == "" {
		t.Fatalf("missing cli-trial URL in %+v", reg)
	}

	client := &http.Client{}
	post := func(hdrs map[string]string, hostOverride string, payload any) (int, http.Header, map[string]any) {
		raw, _ := json.Marshal(payload)
		req, err := http.NewRequest(http.MethodPost, srvURL, bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		if hostOverride != "" {
			req.Host = hostOverride
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		var out map[string]any
		_ = json.Unmarshal(b, &out)
		return resp.StatusCode, resp.Header, out
	}

	// Host rebinding guard -> 403.
	if code, _, _ := post(nil, "evil.invalid", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"}); code != http.StatusForbidden {
		t.Fatalf("bad Host status = %d, want 403", code)
	}

	// initialize -> Mcp-Session-Id.
	code, hdr, _ := post(nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": "2025-06-18"},
	})
	if code != http.StatusOK {
		t.Fatalf("initialize status = %d", code)
	}
	sid := hdr.Get("Mcp-Session-Id")
	if sid == "" {
		t.Fatal("missing Mcp-Session-Id")
	}
	sHdr := map[string]string{"Mcp-Session-Id": sid}

	// 2-page tools/list.
	code, _, list1 := post(sHdr, "", map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
	if code != http.StatusOK {
		t.Fatalf("tools/list p1 = %d", code)
	}
	cur := list1["result"].(map[string]any)["nextCursor"].(string)
	if cur == "" {
		t.Fatal("expected nextCursor on page 1")
	}
	code, _, list2 := post(sHdr, "", map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": map[string]any{"cursor": cur}})
	if code != http.StatusOK {
		t.Fatalf("tools/list p2 = %d", code)
	}
	if _, hasNext := list2["result"].(map[string]any)["nextCursor"]; hasNext {
		t.Fatalf("unexpected nextCursor on final page: %+v", list2)
	}

	// tools/call populates fsstore and receipts.jsonl.
	code, _, callOut := post(sHdr, "", map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "echo", "arguments": map[string]any{"msg": "trial-ok"}},
	})
	if code != http.StatusOK {
		t.Fatalf("tools/call = %d", code)
	}
	rawCall, _ := json.Marshal(callOut)
	if !strings.Contains(string(rawCall), "trial-ok") {
		t.Fatalf("unexpected tools/call payload: %s", string(rawCall))
	}

	cancel()
	if exitCode := <-exitCh; exitCode != 0 {
		t.Fatalf("runCLI exited %d, want 0 (stderr=%s)", exitCode, errBuf.String())
	}

	// Verify fsstore cached the reply and receipts.jsonl recorded inventory + call.
	store, err := fsstore.Open(storeDir)
	if err != nil {
		t.Fatalf("fsstore.Open: %v", err)
	}
	argsDigest, _ := mcpgw.CanonicalMCPArgsDigest(json.RawMessage(`{"msg":"trial-ok"}`))
	if _, found, err := store.Lookup(context.Background(), trialStoreNamespace, "cli-trial/echo/"+argsDigest); err != nil || !found {
		t.Fatalf("expected cached entry in fsstore: found=%v err=%v", found, err)
	}

	recs, existed, truncated, err := mcpgw.ReadReceiptLog(receiptsPath)
	if err != nil || !existed || truncated || len(recs) < 3 {
		t.Fatalf("ReadReceiptLog = (len=%d, existed=%v, trunc=%v, err=%v)", len(recs), existed, truncated, err)
	}

	// Flag errors return exit code 2.
	var out2, err2 bytes.Buffer
	if code := runCLI(context.Background(), []string{"--listen", "0.0.0.0:0"}, &out2, &err2); code != 2 {
		t.Fatalf("non-loopback listen exited %d, want 2", code)
	}
}

func TestCLICacheObservabilityAcrossRestartStartupGuidanceAndLimitFlags(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Negative operator limit flags return exit 2 naming the flag before opening a listener (PC5).
	for _, tc := range []struct {
		args []string
		flag string
	}{
		{[]string{"--page-size", "-1"}, "--page-size"},
		{[]string{"--max-body-bytes", "-1"}, "--max-body-bytes"},
		{[]string{"--call-timeout", "-2s"}, "--call-timeout"},
	} {
		var outBuf, errBuf bytes.Buffer
		code := runCLI(ctx, tc.args, &outBuf, &errBuf)
		if code != 2 || !strings.Contains(errBuf.String(), tc.flag) || strings.Contains(errBuf.String(), "listening") {
			t.Fatalf("runCLI(%v) = (code=%d, stderr=%q), want exit 2 naming %s", tc.args, code, errBuf.String(), tc.flag)
		}
	}

	// 2. Documented zero values remain valid, and bare default startup stderr mentions --print-launch-json without exposing credentials (PC4, PC5).
	bareCtx, bareCancel := context.WithCancel(ctx)
	defer bareCancel()
	errPipeR, errPipeW := io.Pipe()
	var bareOut bytes.Buffer
	bareExit := make(chan int, 1)
	go func() {
		code := runCLI(bareCtx, []string{
			"--listen", "127.0.0.1:0",
			"--page-size", "0",
			"--max-body-bytes", "0",
			"--call-timeout", "0s",
		}, &bareOut, errPipeW)
		_ = errPipeW.Close()
		bareExit <- code
	}()
	listenLine, err := bufio.NewReader(errPipeR).ReadString('\n')
	if err != nil {
		t.Fatalf("read default startup line: %v", err)
	}
	bareCancel()
	if code := <-bareExit; code != 0 {
		t.Fatalf("bare runCLI exited %d, want 0", code)
	}
	if !strings.Contains(listenLine, "--print-launch-json") || strings.Contains(listenLine, "/mcp/") {
		t.Fatalf("default startup message should mention --print-launch-json without exposing secret token URL, got %q", listenLine)
	}

	// 3. Cache observability on A, B, A and across CLI restarts with --store-dir and --receipts (PC1).
	tmpDir := t.TempDir()
	storeDir := filepath.Join(tmpDir, "store")
	receiptsPath := filepath.Join(tmpDir, "receipts.jsonl")

	runSessionCalls := func(launchID string, nums []int) {
		t.Helper()
		sCtx, sCancel := context.WithCancel(ctx)
		defer sCancel()
		pr, pw := io.Pipe()
		var eBuf bytes.Buffer
		done := make(chan int, 1)
		go func() {
			c := runCLI(sCtx, []string{
				"--listen", "127.0.0.1:0",
				"--store-dir", storeDir,
				"--receipts", receiptsPath,
				"--launch-id", launchID,
				"--print-launch-json",
			}, pw, &eBuf)
			_ = pw.Close()
			done <- c
		}()
		line, rErr := bufio.NewReader(pr).ReadBytes('\n')
		if rErr != nil {
			t.Fatalf("read launch JSON: %v (stderr=%s)", rErr, eBuf.String())
		}
		var reg mcpgw.LaunchRegistration
		if uErr := json.Unmarshal(line, &reg); uErr != nil {
			t.Fatalf("decode LaunchRegistration: %v", uErr)
		}
		srvURL := reg.ServerURLs["trial"]
		client := &http.Client{Timeout: 5 * time.Second}
		for i, n := range nums {
			body, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      i + 1,
				"method":  "tools/call",
				"params": map[string]any{
					"name":      "echo",
					"arguments": map[string]any{"n": n},
				},
			})
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srvURL, bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			resp, dErr := client.Do(req)
			if dErr != nil {
				t.Fatalf("tools/call n=%d: %v", n, dErr)
			}
			rawResp, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK || bytes.Contains(rawResp, []byte("cacheHit")) || bytes.Contains(rawResp, []byte("cacheEntryId")) {
				t.Fatalf("unexpected tools/call response for n=%d: status=%d body=%s", n, resp.StatusCode, string(rawResp))
			}
		}
		sCancel()
		if exit := <-done; exit != 0 {
			t.Fatalf("runCLI(%s) exited %d: %s", launchID, exit, eBuf.String())
		}
	}

	// Instance 1: A=10 (miss), B=20 (miss), A=10 (hit).
	runSessionCalls("L-cache-1", []int{10, 20, 10})
	// Instance 2 (restart): B=20 (hit), C=30 (miss).
	runSessionCalls("L-cache-2", []int{20, 30})

	recs, existed, trunc, err := mcpgw.ReadReceiptLog(receiptsPath)
	if err != nil || !existed || trunc {
		t.Fatalf("ReadReceiptLog: existed=%v trunc=%v err=%v", existed, trunc, err)
	}
	var calls []mcpgw.CallReceipt
	for _, r := range recs {
		if r.Call != nil {
			calls = append(calls, *r.Call)
		}
	}
	if len(calls) != 5 {
		t.Fatalf("expected 5 CallReceipts across restart, got %d: %+v", len(calls), calls)
	}
	wantHits := []bool{false, false, true, true, false}
	for i, want := range wantHits {
		if calls[i].CacheHit != want {
			t.Fatalf("call[%d] CacheHit = %v, want %v (receipt=%+v)", i, calls[i].CacheHit, want, calls[i])
		}
		if want && calls[i].CacheEntryID == "" {
			t.Fatalf("call[%d] expected non-empty CacheEntryID on hit, got %+v", i, calls[i])
		}
		if !want && calls[i].CacheEntryID != "" {
			t.Fatalf("call[%d] expected empty CacheEntryID on miss, got %+v", i, calls[i])
		}
	}
}
