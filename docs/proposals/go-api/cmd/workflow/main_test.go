package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
	"github.com/alepar/super-workflow/docs/proposals/go-api/wf"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type gatewayServeProcess struct {
	cmd      *exec.Cmd
	stderr   syncBuffer
	readDone chan struct{}
	waitDone chan struct{}
	waitErr  error
}

func (p *gatewayServeProcess) wait(timeout time.Duration) (err error, timedOut bool) {
	select {
	case <-p.waitDone:
		return p.waitErr, false
	case <-time.After(timeout):
		return nil, true
	}
}

func (p *gatewayServeProcess) stopAndWait(timeout time.Duration) (err error, timedOut bool) {
	select {
	case <-p.waitDone:
		return p.waitErr, false
	default:
	}
	if p.cmd.Process != nil {
		_ = p.cmd.Process.Kill()
	}
	return p.wait(timeout)
}

func startGatewayServe(ctx context.Context, bin string, args ...string) (*gatewayServeProcess, string, error) {
	cmd := exec.Command(bin, args...)
	cmd.Env = append(os.Environ(), "WORKFLOW_TEST_CLI=1")
	return startGatewayServeCmd(ctx, cmd)
}

func startGatewayServeCmd(ctx context.Context, cmd *exec.Cmd) (*gatewayServeProcess, string, error) {
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		return nil, "", err
	}
	proc := &gatewayServeProcess{
		cmd:      cmd,
		readDone: make(chan struct{}),
		waitDone: make(chan struct{}),
	}
	cmd.Stdout = stdoutW
	cmd.Stderr = &proc.stderr
	if err := cmd.Start(); err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return nil, "", err
	}
	_ = stdoutW.Close()

	go func() {
		proc.waitErr = cmd.Wait()
		<-proc.readDone
		_ = stdoutR.Close()
		close(proc.waitDone)
	}()

	readyCh := make(chan string, 1)
	readErrCh := make(chan error, 1)
	go func() {
		defer close(proc.readDone)
		line, rerr := bufio.NewReader(stdoutR).ReadString('\n')
		if rerr != nil {
			readErrCh <- rerr
			return
		}
		readyCh <- line
	}()

	select {
	case readyLine := <-readyCh:
		return proc, readyLine, nil
	case rerr := <-readErrCh:
		_, _ = proc.stopAndWait(5 * time.Second)
		return nil, "", fmt.Errorf("reading gateway serve ready stdout: %w (stderr: %s)", rerr, proc.stderr.String())
	case <-ctx.Done():
		_, _ = proc.stopAndWait(5 * time.Second)
		return nil, "", fmt.Errorf("timed out waiting for gateway serve ready stdout: %w (stderr: %s)", ctx.Err(), proc.stderr.String())
	}
}

// TestRegistersEveryRuntime: each of fsx, shell, git, gh and bd is served. A
// tool missing from PATH is "unavailable", which is not the same as "no
// runtime for this op".
func TestRegistersEveryRuntime(t *testing.T) {
	reg := registry()
	for _, op := range []string{"fsx.exists", "shell.run", "git.head", "gh.issue_view", "bd.ready"} {
		adapter, name, _ := strings.Cut(op, ".")
		_, err := reg.Read(t.TempDir(), wf.ObservationDesc{Adapter: adapter, Op: name})
		if err != nil && strings.Contains(err.Error(), "no runtime for") {
			t.Errorf("%s: %v", op, err)
		}
	}
	if _, err := reg.Read(t.TempDir(), wf.ObservationDesc{Adapter: "nope", Op: "x"}); err == nil || !strings.Contains(err.Error(), "no runtime for") {
		t.Errorf("an unregistered op should report no runtime, got %v", err)
	}
}

func TestGatewayServeMCPGWDemo(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	scratch := t.TempDir()

	// 1. Definition without ResolverFactory must exit 2 cleanly.
	badCmd := exec.Command(bin, "gateway", "serve", "agentless", "--listen", "127.0.0.1:0", "--control-file", filepath.Join(scratch, "bad.json"))
	badCmd.Env = append(os.Environ(), "WORKFLOW_TEST_CLI=1")
	var badErr bytes.Buffer
	badCmd.Stderr = &badErr
	err = badCmd.Run()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 {
		t.Fatalf("gateway serve agentless err = %v (stderr: %s), want exit 2", err, badErr.String())
	}

	// 2. Shipped mcpgw-demo registration starts loopback daemon, writes 0600 control file,
	// serves control-plane health + MCP initialize/tools/list/tools/call, and cleans up on SIGINT.
	ctrlPath := filepath.Join(scratch, "mcpgw-demo-ctrl.json")
	stateDir := filepath.Join(scratch, "gw-state")
	startCtx, cancelStart := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelStart()
	proc, readyLine, err := startGatewayServe(
		startCtx,
		bin,
		"gateway", "serve", "mcpgw-demo",
		"--listen", "127.0.0.1:0",
		"--control-file", ctrlPath,
		"--state-dir", stateDir,
		"--binding", `{"demo":true}`,
		"--page-size", "1",
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = proc.stopAndWait(5 * time.Second)
	})

	var readyInfo struct {
		Endpoint string `json:"endpoint"`
		DefName  string `json:"defName"`
		PID      int    `json:"pid"`
	}
	if err := json.Unmarshal([]byte(readyLine), &readyInfo); err != nil {
		t.Fatalf("unmarshal ready line %q: %v", readyLine, err)
	}
	if readyInfo.DefName != "mcpgw-demo" || !strings.HasPrefix(readyInfo.Endpoint, "http://127.0.0.1:") {
		t.Fatalf("unexpected ready payload: %+v", readyInfo)
	}

	info, err := os.Stat(ctrlPath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("control file stat = (%v, %v), want mode 0600", info, err)
	}
	cf, err := mcpgw.ReadControlFile(ctrlPath)
	if err != nil {
		t.Fatalf("ReadControlFile: %v", err)
	}
	if cf.Endpoint != readyInfo.Endpoint || cf.DefName != "mcpgw-demo" || len(cf.AdminToken) != 32 {
		t.Fatalf("unexpected ControlFile: %+v", cf)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	doAdmin := func(method, path string, body any) (int, []byte) {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			raw, merr := json.Marshal(body)
			if merr != nil {
				t.Fatal(merr)
			}
			rdr = bytes.NewReader(raw)
		}
		req, rerr := http.NewRequest(method, cf.Endpoint+path, rdr)
		if rerr != nil {
			t.Fatal(rerr)
		}
		req.Header.Set("Authorization", "Bearer "+cf.AdminToken)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, derr := client.Do(req)
		if derr != nil {
			t.Fatal(derr)
		}
		defer resp.Body.Close()
		respBytes, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, respBytes
	}

	status, healthBody := doAdmin(http.MethodGet, "/_control/v1/health", nil)
	if status != http.StatusOK || !strings.Contains(string(healthBody), `"runOpen"`) || strings.Contains(string(healthBody), `"epoch"`) {
		t.Fatalf("health = (%d, %s)", status, string(healthBody))
	}

	runDir := filepath.Join(stateDir, "runs", "r-demo")
	status, openBody := doAdmin(http.MethodPost, "/_control/v1/open-run", mcpgw.RunRef{
		RunID:    "r-demo",
		DefName:  "mcpgw-demo",
		StateDir: stateDir,
		RunDir:   runDir,
		Binding:  json.RawMessage(`{"demo":true}`),
	})
	if status != http.StatusOK {
		t.Fatalf("open-run = (%d, %s)", status, string(openBody))
	}

	status, regBody := doAdmin(http.MethodPost, "/_control/v1/register-launch", map[string]any{
		"runId": "r-demo",
		"meta": mcpgw.LaunchMeta{
			LaunchID: "L-demo-1",
			RunID:    "r-demo",
			Unit:     "Probe#1",
			State:    "mcpgw-demo/Probe",
			Attempt:  1,
		},
		"filter": mcpgw.ToolFilter{},
	})
	if status != http.StatusOK {
		t.Fatalf("register-launch = (%d, %s)", status, string(regBody))
	}
	var regResp mcpgw.LaunchRegistration
	if err := json.Unmarshal(regBody, &regResp); err != nil {
		t.Fatalf("decode register-launch: %v (%s)", err, string(regBody))
	}
	demoURL := regResp.ServerURLs["demo"]
	if demoURL == "" {
		t.Fatalf("register-launch missing demo server URL: %+v", regResp)
	}

	doMCP := func(sessionID string, rpc map[string]any) (*http.Response, []byte) {
		t.Helper()
		raw, merr := json.Marshal(rpc)
		if merr != nil {
			t.Fatal(merr)
		}
		req, rerr := http.NewRequest(http.MethodPost, demoURL, bytes.NewReader(raw))
		if rerr != nil {
			t.Fatal(rerr)
		}
		req.Header.Set("Content-Type", "application/json")
		if sessionID != "" {
			req.Header.Set("Mcp-Session-Id", sessionID)
		}
		resp, derr := client.Do(req)
		if derr != nil {
			t.Fatal(derr)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp, b
	}

	initResp, initBytes := doMCP("", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-06-18",
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "demo-test", "version": "1.0.0"},
		},
	})
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("MCP initialize = (%d, %s)", initResp.StatusCode, string(initBytes))
	}
	sessID := initResp.Header.Get("Mcp-Session-Id")
	if sessID == "" {
		t.Fatal("MCP initialize missing Mcp-Session-Id header")
	}

	_, listBytes := doMCP(sessID, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/list",
	})
	if !strings.Contains(string(listBytes), `"echo"`) {
		t.Fatalf("MCP tools/list missing echo tool: %s", string(listBytes))
	}

	_, callBytes := doMCP(sessID, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "echo",
			"arguments": map[string]any{"message": "hello-mcpgw"},
		},
	})
	if !strings.Contains(string(callBytes), "hello-mcpgw") {
		t.Fatalf("MCP tools/call unexpected response: %s", string(callBytes))
	}

	if err := proc.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatalf("SIGINT gateway serve: %v", err)
	}
	werr, timedOut := proc.wait(10 * time.Second)
	if timedOut {
		_, _ = proc.stopAndWait(5 * time.Second)
		t.Fatalf("timed out waiting for gateway serve shutdown after SIGINT (stderr: %s)", proc.stderr.String())
	}
	if werr != nil {
		t.Fatalf("gateway serve exit after SIGINT: %v (stderr: %s)", werr, proc.stderr.String())
	}
	if _, err := os.Stat(ctrlPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("control file still present after graceful shutdown: err=%v", err)
	}
}

func TestGatewayServeStartupFailureWaitsForStderr(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("early_exit_drains_stderr", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		_, _, err := startGatewayServe(ctx, bin, "gateway", "serve", "mcpgw-demo", "--listen", "0.0.0.0:0")
		if err == nil {
			t.Fatal("expected non-loopback gateway serve startup to fail")
		}
		if !strings.Contains(err.Error(), "reading gateway serve ready stdout") {
			t.Fatalf("unexpected startup error wrapper: %v", err)
		}
		if !strings.Contains(err.Error(), "gateway serve:") {
			t.Fatalf("expected child stderr diagnostic in startup error, got: %v", err)
		}
	})

	t.Run("readiness_timeout_waits_for_streaming_stderr", func(t *testing.T) {
		sigR, sigW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer sigR.Close()

		stdinR, stdinW, err := os.Pipe()
		if err != nil {
			_ = sigW.Close()
			t.Fatal(err)
		}
		defer stdinR.Close()
		defer stdinW.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sigDone := make(chan struct{})
		go func() {
			defer close(sigDone)
			var b [1]byte
			if _, rerr := sigR.Read(b[:]); rerr == nil {
				cancel()
			}
		}()

		hungCmd := exec.Command(
			"sh", "-c",
			`echo "stderr-before-timeout" >&2; printf x >&3; i=0; while [ "$i" -lt 2000 ]; do echo "stderr-during-timeout" >&2 || exit 0; i=$((i+1)); done; read -r _`,
		)
		hungCmd.Stdin = stdinR
		hungCmd.ExtraFiles = []*os.File{sigW}
		_, _, err = startGatewayServeCmd(ctx, hungCmd)
		_ = sigW.Close()
		<-sigDone

		if err == nil {
			t.Fatal("expected readiness timeout error")
		}
		if !strings.Contains(err.Error(), "timed out waiting for gateway serve ready stdout") {
			t.Fatalf("unexpected timeout error wrapper: %v", err)
		}
		if !strings.Contains(err.Error(), "stderr-before-timeout") {
			t.Fatalf("expected child stderr diagnostic in timeout error, got: %v", err)
		}
	})
}
