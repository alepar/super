package wf

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/alepar/super/form"
	"github.com/alepar/super/harness"
	"github.com/alepar/super/internal/safefs"
)

// A reader in another PID namespace (re-executed under unshare by
// TestHeadlessSupervisorAcrossPIDNamespaces): it prints the state it reads
// of the child, whether it can see the child's pid, and its PID namespace,
// then with WF_TEST_HEADLESS_STOP=1 asks for the stop, as a sandboxed
// coordinator's verbs do.
func init() {
	if os.Getenv("WF_TEST_FAKE_CODEX_STANDIN") == "1" {
		switch filepath.Base(os.Args[0]) {
		case "codex-code-mode-host":
			runFakeCodeModeHost()
			os.Exit(0)
		case "codex":
			if len(os.Args) <= 1 || os.Args[1] != HeadlessSupervisorVerb {
				runFakeCodexStandinCLI(os.Args[1:])
				os.Exit(0)
			}
		}
	}
	if len(os.Args) > 1 && os.Args[1] == "--wf-test-fake-app-server" {
		runFakeSupervisorAppServer(os.Args[2:])
		os.Exit(0)
	}
	status := os.Getenv("WF_TEST_HEADLESS_READER")
	if status == "" {
		return
	}
	h := HeadlessStartedData{Status: status}
	h.Pid, _ = strconv.Atoi(os.Getenv("WF_TEST_HEADLESS_PID"))
	_, err := os.Stat("/proc/" + strconv.Itoa(h.Pid))
	ns, _ := os.Readlink("/proc/self/ns/pid")
	fmt.Printf("state=%d sees_pid=%v ns=%s\n", (osProcess{}).State(h), err == nil, ns)
	if os.Getenv("WF_TEST_HEADLESS_STOP") == "1" {
		if err := (osProcess{}).Stop(h); err != nil {
			fmt.Println("stop:", err)
			os.Exit(1)
		}
	}
	os.Exit(0)
}

// startTestChild starts argv under the supervisor with its files in a
// temporary directory, and returns the record a spawn would journal.
func startTestChild(t *testing.T, argv ...string) HeadlessStartedData {
	t.Helper()
	dir := t.TempDir()
	base := filepath.Join(dir, "wf-c0ffee")
	if err := os.WriteFile(base+".brief", []byte("brief\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h := HeadlessStartedData{ErrLog: base + ".stderr", Out: base + ".stdout", Status: base + ".status"}
	pid, start, err := (osProcess{}).Start(argv, os.Environ(), dir, base+".brief", h.Out, h.ErrLog, h.Status)
	if err != nil {
		t.Fatal(err)
	}
	h.Pid, h.Start = pid, start
	t.Cleanup(func() { _ = syscall.Kill(-pid, syscall.SIGKILL) })
	return h
}

// waitState waits for the child's state to become want.
func waitState(t *testing.T, h HeadlessStartedData, want HeadlessState) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for (osProcess{}).State(h) != want {
		if time.Now().After(deadline) {
			b, _ := os.ReadFile(h.ErrLog)
			t.Fatalf("state %d, want %d; stderr:\n%s", (osProcess{}).State(h), want, b)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The coordinator's verbs may run in another PID namespace than the child
// (Codex's sandbox), where its pid means nothing: a reader there still sees
// the child running through the supervisor's files, and its stop request
// ends the child's whole process group, which the supervisor signals.
func TestHeadlessSupervisorAcrossPIDNamespaces(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("PID namespaces are Linux's")
	}
	if err := exec.Command("unshare", "-Urpf", "--mount-proc", "true").Run(); err != nil {
		t.Skipf("unprivileged unshare is not available here: %v", err)
	}
	h := startTestChild(t, "sh", "-c", "sleep 60 & sleep 60 & wait")
	waitState(t, h, HeadlessRunning)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	read := func(stop bool) string {
		cmd := exec.Command("unshare", "-Urpf", "--mount-proc", exe, "-test.run=^$")
		cmd.Env = append(os.Environ(), "WF_TEST_HEADLESS_READER="+h.Status, "WF_TEST_HEADLESS_PID="+strconv.Itoa(h.Pid))
		if stop {
			cmd.Env = append(cmd.Env, "WF_TEST_HEADLESS_STOP=1")
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("the reader in another PID namespace: %v\n%s", err, out)
		}
		return string(out)
	}
	ownNS, _ := os.Readlink("/proc/self/ns/pid")
	out := read(false)
	if !strings.Contains(out, fmt.Sprintf("state=%d ", HeadlessRunning)) || !strings.Contains(out, "sees_pid=false") || strings.Contains(out, "ns="+ownNS) {
		t.Fatalf("want the child running, its pid invisible, from another namespace (ours %s): %s", ownNS, out)
	}
	read(true)
	waitState(t, h, HeadlessExited)
	deadline := time.Now().Add(killGrace + 5*time.Second)
	for groupMembers(h.Pid) && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if groupMembers(h.Pid) {
		t.Fatal("the child's tool processes outlived the stop request")
	}
	st, err := readHeadlessStatus(h.Status)
	if err != nil || !st.Exited || st.Code != 128+int(syscall.SIGTERM) || st.Pid != h.Pid {
		t.Errorf("status %+v %v: want the child's exit by SIGTERM", st, err)
	}
	if out := read(false); !strings.Contains(out, fmt.Sprintf("state=%d ", HeadlessExited)) {
		t.Errorf("the other namespace does not see the exit: %s", out)
	}
}

// The supervisor records the child's exit code; a child that cannot start
// is the spawn's error, naming why.
func TestHeadlessSupervisorExitAndStartFailure(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("process sessions are POSIX")
	}
	h := startTestChild(t, "sh", "-c", "echo out; echo err >&2; exit 7")
	waitState(t, h, HeadlessExited)
	if st, err := readHeadlessStatus(h.Status); err != nil || st.Code != 7 {
		t.Errorf("status %+v %v: want exit 7", st, err)
	}
	if b, _ := os.ReadFile(h.Out); string(b) != "out\n" {
		t.Errorf("stdout %q", b)
	}
	if b, _ := os.ReadFile(h.ErrLog); !strings.Contains(string(b), "err\n") {
		t.Errorf("stderr %q", b)
	}
	dir := t.TempDir()
	base := filepath.Join(dir, "wf-dead")
	_ = os.WriteFile(base+".brief", nil, 0o600)
	_, _, err := (osProcess{}).Start([]string{filepath.Join(dir, "no-such-cli")}, os.Environ(), dir, base+".brief", base+".stdout", base+".stderr", base+".status")
	if err == nil || !strings.Contains(err.Error(), filepath.Join(dir, "no-such-cli")) {
		t.Errorf("want the start failure named, got %v", err)
	}
}

// State is read from the files alone: no status file is gone, a recorded
// exit is exited, a fresh heartbeat is running, and a stale heartbeat with
// no exit is unknown, never dead.
func TestHeadlessStateFromFiles(t *testing.T) {
	status := filepath.Join(t.TempDir(), "wf-x.status")
	h := HeadlessStartedData{Pid: 1 << 22, Status: status} // a pid nobody here has
	if got := (osProcess{}).State(h); got != HeadlessExited {
		t.Errorf("no status file: %d, want exited", got)
	}
	if err := writeHeadlessStatus(status, headlessStatus{Pid: h.Pid}); err != nil {
		t.Fatal(err)
	}
	if err := touch(headlessAlivePath(status)); err != nil {
		t.Fatal(err)
	}
	if got := (osProcess{}).State(h); got != HeadlessRunning {
		t.Errorf("fresh heartbeat, pid invisible: %d, want running", got)
	}
	old := time.Now().Add(-headlessStaleBeats*headlessBeat - time.Second)
	if err := os.Chtimes(headlessAlivePath(status), old, old); err != nil {
		t.Fatal(err)
	}
	if got := (osProcess{}).State(h); got != HeadlessUnknown {
		t.Errorf("stale heartbeat, no exit: %d, want unknown", got)
	}
	if err := writeHeadlessStatus(status, headlessStatus{Pid: h.Pid, Exited: true, Code: 0, At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if got := (osProcess{}).State(h); got != HeadlessExited {
		t.Errorf("recorded exit: %d, want exited", got)
	}
	if err := (osProcess{}).Stop(h); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(headlessStopPath(status)); err != nil {
		t.Errorf("Stop wrote no request: %v", err)
	}
}

func startTestChildWithMCP(t *testing.T, mcpHarness string, argv ...string) HeadlessStartedData {
	t.Helper()
	dir := t.TempDir()
	base := filepath.Join(dir, "wf-mcp")
	if err := os.WriteFile(base+".brief", []byte("brief\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	h := HeadlessStartedData{
		Harness:    mcpHarness,
		ErrLog:     base + ".stderr",
		Out:        base + ".stdout",
		Status:     base + ".status",
		SingleShot: true,
		MCPCheck:   mcpHarness != "",
	}
	pid, start, err := (osProcess{mcpHarness: mcpHarness}).Start(argv, os.Environ(), dir, base+".brief", h.Out, h.ErrLog, h.Status)
	if err != nil {
		t.Fatal(err)
	}
	h.Pid, h.Start = pid, start
	t.Cleanup(func() { _ = syscall.Kill(-pid, syscall.SIGKILL) })
	return h
}

func TestHeadlessSupervisorMCPHealthCheckKillsFailedInit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("process sessions are POSIX")
	}

	t.Run("failed MCP server in init kills process group fast and records MCPFailed", func(t *testing.T) {
		script := `printf '%s\n' '{"type":"system","subtype":"init","mcp_servers":[{"name":"ok","status":"connected"},{"name":"herdr","status":"failed"}]}'
exec sleep 60`
		started := time.Now()
		h := startTestChildWithMCP(t, "claude", "sh", "-c", script)
		waitState(t, h, HeadlessExited)
		if elapsed := time.Since(started); elapsed > 5*time.Second {
			t.Errorf("supervisor took %s to terminate failed-MCP child, want fast kill", elapsed)
		}
		st, err := readHeadlessStatus(h.Status)
		if err != nil {
			t.Fatal(err)
		}
		want := []harness.HeadlessMCPServer{{Name: "herdr", Status: "failed"}}
		if !st.Exited || !st.Quiet || !slices.Equal(st.MCPFailed, want) {
			t.Fatalf("status = %+v, want Exited=true Quiet=true MCPFailed=%+v", st, want)
		}
		errBytes, _ := os.ReadFile(h.ErrLog)
		if !strings.Contains(string(errBytes), "herdr (failed)") {
			t.Errorf("supervisor stderr lacks failed MCP diagnostic:\n%s", errBytes)
		}
	})

	t.Run("healthy MCP servers stay running until normal stop", func(t *testing.T) {
		script := `printf '%s\n' '{"type":"system","subtype":"init","mcp_servers":[{"name":"ok","status":"connected"},{"name":"off","status":"disabled"}]}'
sleep 60`
		h := startTestChildWithMCP(t, "claude", "sh", "-c", script)
		time.Sleep(2 * headlessPoll)
		if got := (osProcess{}).State(h); got != HeadlessRunning {
			b, _ := os.ReadFile(h.ErrLog)
			t.Fatalf("healthy child exited early: state=%d stderr=%s", got, b)
		}
		if err := (osProcess{}).Stop(h); err != nil {
			t.Fatal(err)
		}
		waitState(t, h, HeadlessExited)
		st, err := readHeadlessStatus(h.Status)
		if err != nil {
			t.Fatal(err)
		}
		if len(st.MCPFailed) != 0 {
			t.Errorf("healthy child recorded MCPFailed: %+v", st.MCPFailed)
		}
	})
}

func runFakeCodeModeHost() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	eofCh := make(chan struct{})
	go func() {
		defer close(eofCh)
		sc := bufio.NewScanner(os.Stdin)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if grandFile, ok := strings.CutPrefix(line, "SPAWN_CMD "); ok && grandFile != "" {
				c := exec.Command("sh", "-c", `sleep 120 & echo $! > "$1"; wait`, "sh", grandFile)
				c.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
				if c.Start() == nil {
					go func() { _ = c.Wait() }()
					_, _ = fmt.Fprintf(os.Stdout, "%d\n", c.Process.Pid)
				} else {
					_, _ = fmt.Fprintln(os.Stdout, "0")
				}
			}
		}
	}()
	select {
	case <-eofCh:
	case <-sigCh:
	}
}

func runFakeCodexStandinCLI(args []string) {
	if len(args) == 0 {
		os.Exit(0)
	}
	switch args[0] {
	case "--version":
		fmt.Println("codex 0.180.0")
	case "login":
		fmt.Println("Logged in using ChatGPT")
	case "exec":
		for _, a := range args[1:] {
			if a == "--help" {
				fmt.Println("Usage: codex exec [fork|resume] --ephemeral --json")
				return
			}
		}
		fmt.Println("[]")
	case "app-server":
		for _, a := range args[1:] {
			if a == "--help" {
				fmt.Println("Usage: codex app-server --stdio")
				return
			}
		}
		runFakeSupervisorAppServer([]string{"--mode", "live-mailbox"})
	default:
		fmt.Println("[]")
	}
}

func runFakeSupervisorAppServer(args []string) {
	mode := "clean-hang-after-eof"
	var methodLog, controlDir, drainMode string
	for i := 0; i+1 < len(args); i += 2 {
		switch args[i] {
		case "--mode":
			mode = args[i+1]
		case "--method-log":
			methodLog = args[i+1]
		case "--control-dir":
			controlDir = args[i+1]
		case "--drain-mode":
			drainMode = args[i+1]
		}
	}
	if controlDir == "" {
		controlDir = os.Getenv("WF_TEST_FAKE_CODEX_CONTROL_DIR")
	}
	if drainMode == "" {
		drainMode = os.Getenv("WF_TEST_FAKE_CODEX_DRAIN_MODE")
	}
	handle := os.Getenv(harness.HandleVar)
	pidTag := strconv.Itoa(os.Getpid())
	if controlDir != "" && methodLog == "" {
		methodLog = filepath.Join(controlDir, pidTag+".methods.log")
	}
	threadID := "019b0000-0000-7000-8000-000000000777"
	if controlDir != "" && len(handle) >= 12 {
		threadID = "019b0000-0000-7000-8000-" + handle[len(handle)-12:]
	}

	type fakeProcState struct {
		Handle             string   `json:"handle"`
		ThreadID           string   `json:"threadId"`
		AppPid             int      `json:"appPid"`
		MCPPid             int      `json:"mcpPid"`
		CodeModePid        int      `json:"codeModePid,omitempty"`
		CmdPid             int      `json:"cmdPid"`
		CmdParentPid       int      `json:"cmdParentPid,omitempty"`
		CmdGrandchildPid   int      `json:"cmdGrandchildPid"`
		TurnStarts         int      `json:"turnStarts"`
		TurnTexts          []string `json:"turnTexts"`
		ResumedThreadID    string   `json:"resumedThreadId,omitempty"`
		ForkedFromThreadID string   `json:"forkedFromThreadId,omitempty"`
		ForkEphemeral      bool     `json:"forkEphemeral,omitempty"`
	}
	var stateMu sync.Mutex
	procState := fakeProcState{
		Handle:   handle,
		ThreadID: threadID,
		AppPid:   os.Getpid(),
	}
	writeProcState := func() {
		if controlDir == "" {
			return
		}
		stateMu.Lock()
		raw, err := json.Marshal(procState)
		stateMu.Unlock()
		if err != nil {
			return
		}
		tmp := filepath.Join(controlDir, "."+pidTag+".state.json.tmp")
		dst := filepath.Join(controlDir, pidTag+".state.json")
		if os.WriteFile(tmp, raw, 0o600) == nil {
			_ = os.Rename(tmp, dst)
		}
	}

	var mcpCmd *exec.Cmd
	var codeModeCmd *exec.Cmd
	var codeModeIn io.WriteCloser
	var codeModeOut *bufio.Reader
	defer func() {
		if codeModeIn != nil {
			_ = codeModeIn.Close()
		}
	}()
	hasActiveCmd := false
	cmdTerminated := false

	sigIntCh := make(chan os.Signal, 1)
	signal.Notify(sigIntCh, syscall.SIGINT)

	appendMethod := func(m string) {
		if methodLog == "" || m == "" {
			return
		}
		f, err := os.OpenFile(methodLog, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return
		}
		_, _ = f.WriteString(m + "\n")
		_ = f.Close()
	}
	writeOut := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}

	br := bufio.NewReader(os.Stdin)
	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			if err != nil {
				break
			}
			continue
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal(trimmed, &req) != nil {
			continue
		}
		appendMethod(req.Method)
		switch req.Method {
		case "initialize":
			writeOut(map[string]any{"id": req.ID, "result": map[string]any{"userAgent": "fake/0.179.0"}})
		case "thread/start":
			writeProcState()
			writeOut(map[string]any{
				"id":     req.ID,
				"result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": threadID}},
			})
		case "thread/fork":
			var fp struct {
				ThreadID  string `json:"threadId"`
				Ephemeral bool   `json:"ephemeral"`
			}
			_ = json.Unmarshal(req.Params, &fp)
			stateMu.Lock()
			procState.ForkedFromThreadID = strings.TrimSpace(fp.ThreadID)
			procState.ForkEphemeral = fp.Ephemeral
			stateMu.Unlock()
			writeProcState()
			writeOut(map[string]any{
				"id":     req.ID,
				"result": map[string]any{"model": "gpt-6.2-sol", "thread": map[string]any{"id": threadID}},
			})
		case "thread/resume":
			var p struct {
				ThreadID string `json:"threadId"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if strings.TrimSpace(p.ThreadID) != "" {
				threadID = strings.TrimSpace(p.ThreadID)
				stateMu.Lock()
				procState.ThreadID = threadID
				procState.ResumedThreadID = threadID
				stateMu.Unlock()
			}
			writeProcState()
			writeOut(map[string]any{
				"id":     req.ID,
				"result": map[string]any{"model": "gpt-6.3-astra", "thread": map[string]any{"id": threadID}},
			})
		case "mcpServerStatus/list":
			if controlDir != "" && mcpCmd == nil {
				c := exec.Command("sleep", "120")
				if c.Start() == nil {
					mcpCmd = c
					go func() { _ = c.Wait() }()
					stateMu.Lock()
					procState.MCPPid = c.Process.Pid
					stateMu.Unlock()
					writeProcState()
				}
			}
			if mode == "oversized-mcp" {
				tools := make(map[string]any, 7000)
				for i := range 7000 {
					name := fmt.Sprintf("tool_%05d_%s", i, strings.Repeat("x", 90))
					tools[name] = map[string]any{"name": name}
				}
				writeOut(map[string]any{
					"id": req.ID,
					"result": map[string]any{
						"data": []any{
							map[string]any{
								"name":          "good_srv",
								"runtimeStatus": "connected",
								"tools":         tools,
							},
						},
					},
				})
			} else if mode == "bad-mcp" {
				writeOut(map[string]any{
					"id": req.ID,
					"result": map[string]any{
						"data": []any{
							map[string]any{
								"name":          "good_srv",
								"runtimeStatus": "connected",
								"tools":         map[string]any{"ping": map[string]any{"name": "ping"}},
							},
							map[string]any{
								"name":          "bad_srv",
								"runtimeStatus": "failed",
								"tools":         map[string]any{},
								"toolsError":    "handshake failed",
							},
						},
					},
				})
			} else {
				writeOut(map[string]any{
					"id": req.ID,
					"result": map[string]any{
						"data": []any{
							map[string]any{
								"name":          "good_srv",
								"runtimeStatus": "connected",
								"tools": map[string]any{
									"ping":  map[string]any{"name": "ping"},
									"query": map[string]any{"name": "query"},
								},
							},
						},
					},
				})
			}
		case "turn/start":
			var tp struct {
				Input []struct {
					Text string `json:"text"`
				} `json:"input"`
			}
			_ = json.Unmarshal(req.Params, &tp)
			turnTxt := ""
			if len(tp.Input) > 0 {
				turnTxt = tp.Input[0].Text
			}
			stateMu.Lock()
			procState.TurnStarts++
			turnSeq := procState.TurnStarts
			procState.TurnTexts = append(procState.TurnTexts, turnTxt)
			stateMu.Unlock()
			curTurnID := fmt.Sprintf("turn-sup-%d", turnSeq)
			writeOut(map[string]any{"id": req.ID, "result": map[string]any{"turn": map[string]any{"id": curTurnID}}})
			writeOut(map[string]any{
				"method": "thread/tokenUsage/updated",
				"params": map[string]any{
					"threadId": threadID,
					"turnId":   curTurnID,
					"tokenUsage": map[string]any{
						"last":  map[string]any{"inputTokens": 6000, "cachedInputTokens": 5000, "outputTokens": 45, "reasoningOutputTokens": 15, "totalTokens": 6045},
						"total": map[string]any{"inputTokens": int64(6000 * turnSeq), "cachedInputTokens": int64(5000 * turnSeq), "outputTokens": int64(45 * turnSeq), "reasoningOutputTokens": int64(15 * turnSeq), "totalTokens": int64(6045 * turnSeq)},
					},
				},
			})
			if mode == "block-in-turn" {
				// Block mid-turn until SIGINT arrives from supervisor stop.
				<-sigIntCh
				os.Exit(130)
			}
			if mode == "live-mailbox" {
				if os.Getenv("WF_TEST_FAKE_CODEX_SPAWN_CODE_MODE") == "1" && codeModeCmd == nil {
					if selfExe, eerr := os.Executable(); eerr == nil {
						hostExe := filepath.Join(filepath.Dir(selfExe), "codex-code-mode-host")
						hc := exec.Command(hostExe, "--listen", "grpc+stdio://")
						hc.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
						inPipe, ierr := hc.StdinPipe()
						outPipe, oerr := hc.StdoutPipe()
						if ierr == nil && oerr == nil && hc.Start() == nil {
							codeModeCmd = hc
							codeModeIn = inPipe
							codeModeOut = bufio.NewReader(outPipe)
							go func() { _ = hc.Wait() }()
							stateMu.Lock()
							procState.CodeModePid = hc.Process.Pid
							stateMu.Unlock()
							writeProcState()
						}
					}
				}
				if controlDir != "" && turnSeq == 1 && procState.ResumedThreadID == "" && os.Getenv("WF_TEST_FAKE_CODEX_HELPER_ONLY") != "1" {
					grandFile := filepath.Join(controlDir, pidTag+".grandpid")
					_ = os.Remove(grandFile)
					spawnedCmdPid := 0
					cmdParent := os.Getpid()
					if os.Getenv("WF_TEST_FAKE_CODEX_CMD_PARENT") == "helper" && codeModeIn != nil && codeModeOut != nil {
						if _, werr := fmt.Fprintf(codeModeIn, "SPAWN_CMD %s\n", grandFile); werr == nil {
							if line, rerr := codeModeOut.ReadString('\n'); rerr == nil {
								spawnedCmdPid, _ = strconv.Atoi(strings.TrimSpace(line))
								cmdParent = procState.CodeModePid
							}
						}
					} else {
						c := exec.Command("sh", "-c", `sleep 120 & echo $! > "$1"; wait`, "sh", grandFile)
						if c.Start() == nil {
							go func() { _ = c.Wait() }()
							spawnedCmdPid = c.Process.Pid
						}
					}
					if spawnedCmdPid > 0 {
						hasActiveCmd = true
						cmdTerminated = false
						grandPid := 0
						for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
							if rawG, rerr := os.ReadFile(grandFile); rerr == nil {
								if gp, perr := strconv.Atoi(strings.TrimSpace(string(rawG))); perr == nil && gp > 0 {
									grandPid = gp
									break
								}
							}
						}
						stateMu.Lock()
						procState.CmdPid = spawnedCmdPid
						procState.CmdParentPid = cmdParent
						procState.CmdGrandchildPid = grandPid
						stateMu.Unlock()
						writeProcState()
						writeOut(map[string]any{
							"method": "item/started",
							"params": map[string]any{
								"threadId": threadID,
								"turnId":   curTurnID,
								"item": map[string]any{
									"id":        "cmd-live-1",
									"type":      "commandExecution",
									"processId": "proc-live-1",
									"command":   "sleep 120",
									"status":    "inProgress",
								},
							},
						})
					}
				} else {
					writeProcState()
				}
				continue
			}
			writeProcState()
			writeOut(map[string]any{
				"method": "item/completed",
				"params": map[string]any{"item": map[string]any{"id": "m1", "type": "agentMessage", "text": "ALL_GREEN"}},
			})
			writeOut(map[string]any{
				"method": "turn/completed",
				"params": map[string]any{"turn": map[string]any{"id": curTurnID, "status": "completed", "items": []any{}}},
			})
		case "turn/steer":
			var p struct {
				ExpectedTurnID string `json:"expectedTurnId"`
				Input          []struct {
					Text string `json:"text"`
				} `json:"input"`
			}
			_ = json.Unmarshal(req.Params, &p)
			txt := ""
			if len(p.Input) > 0 {
				txt = p.Input[0].Text
			}
			appendMethod("steer-text:" + txt)
			if txt == "EXIT_MID_SEND" {
				os.Exit(0)
			}
			if txt == "HOLD_NO_REPLY_UNTIL_EXIT" {
				// Block without writing an RPC reply until p.Stop terminates the child.
				time.Sleep(5 * time.Second)
				os.Exit(0)
			}
			steerTurnID := cmp.Or(strings.TrimSpace(p.ExpectedTurnID), "turn-sup-1")
			writeOut(map[string]any{"id": req.ID, "result": map[string]any{"turnId": steerTurnID}})
			if txt == "FINISH_TURN" {
				writeOut(map[string]any{
					"method": "item/completed",
					"params": map[string]any{"item": map[string]any{"id": "m-done", "type": "agentMessage", "text": "FINISHED_AFTER_STEER"}},
				})
				writeOut(map[string]any{
					"method": "turn/completed",
					"params": map[string]any{"turn": map[string]any{"id": steerTurnID, "status": "completed", "items": []any{}}},
				})
			}
		case "turn/interrupt":
			if drainMode == "delayed-ack" && controlDir != "" {
				_ = os.WriteFile(filepath.Join(controlDir, pidTag+".dispatched"), []byte("1\n"), 0o600)
			}
			var ip struct {
				TurnID string `json:"turnId"`
			}
			_ = json.Unmarshal(req.Params, &ip)
			intTurnID := cmp.Or(strings.TrimSpace(ip.TurnID), "turn-sup-1")
			writeOut(map[string]any{"id": req.ID, "result": map[string]any{}})
			writeOut(map[string]any{
				"method": "turn/completed",
				"params": map[string]any{"threadId": threadID, "turn": map[string]any{"id": intTurnID, "status": "interrupted", "items": []any{}}},
			})
		case "thread/backgroundTerminals/list":
			if drainMode == "unsupported" {
				writeOut(map[string]any{"id": req.ID, "error": map[string]any{"code": -32601, "message": "Method not found"}})
				continue
			}
			stateMu.Lock()
			cPid := procState.CmdPid
			term := cmdTerminated
			stateMu.Unlock()
			var data []any
			if hasActiveCmd && !term && cPid > 0 {
				data = []any{
					map[string]any{
						"itemId":    "cmd-live-1",
						"processId": "proc-live-1",
						"command":   "sleep 120",
						"osPid":     cPid,
					},
				}
			}
			writeOut(map[string]any{"id": req.ID, "result": map[string]any{"data": data}})
		case "thread/backgroundTerminals/terminate":
			if drainMode == "unsupported" {
				writeOut(map[string]any{"id": req.ID, "error": map[string]any{"code": -32601, "message": "Method not found"}})
				continue
			}
			if drainMode == "delayed-ack" && controlDir != "" {
				relPath := filepath.Join(controlDir, pidTag+".release")
				for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
					if _, serr := os.Stat(relPath); serr == nil {
						break
					}
				}
			}
			stateMu.Lock()
			cmdTerminated = true
			cPid := procState.CmdPid
			gPid := procState.CmdGrandchildPid
			stateMu.Unlock()
			killDelay := 60 * time.Millisecond
			if drainMode == "delayed-ack" {
				killDelay = 10 * time.Millisecond
			}
			if cPid > 0 || gPid > 0 {
				time.AfterFunc(killDelay, func() {
					if gPid > 0 {
						_ = syscall.Kill(gPid, syscall.SIGKILL)
					}
					if cPid > 0 {
						_ = syscall.Kill(cPid, syscall.SIGKILL)
					}
				})
			}
			writeOut(map[string]any{"id": req.ID, "result": map[string]any{"terminated": true}})
		case "thread/backgroundTerminals/clean":
			if drainMode == "unsupported" {
				writeOut(map[string]any{"id": req.ID, "error": map[string]any{"code": -32601, "message": "Method not found"}})
				continue
			}
			writeOut(map[string]any{"id": req.ID, "result": map[string]any{}})
		case "thread/unsubscribe":
			writeOut(map[string]any{"id": req.ID, "result": map[string]any{"status": "unsubscribed"}})
		}
		if err != nil {
			break
		}
	}

	if mode == "clean-hang-after-eof" {
		// Simulate codex 0.179.0's 5s stdin-EOF delay that exits fast on SIGINT.
		select {
		case <-sigIntCh:
			os.Exit(130)
		case <-time.After(10 * time.Second):
			os.Exit(0)
		}
	}
}

func TestHeadlessSupervisorDrivenCodexAppServerLifecycle(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("process sessions are POSIX")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cx := harness.HeadlessFor("codex")

	startDriven := func(t *testing.T, mode string, pol supervisorInitPolicy) (HeadlessStartedData, string) {
		t.Helper()
		dir := t.TempDir()
		base := filepath.Join(dir, "wf-driven")
		methodLog := filepath.Join(dir, "methods.log")
		if err := os.WriteFile(base+".brief", []byte("Execute unit work.\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		statusPath := base + ".status"
		policyPath := ""
		if pol.active() {
			if err := writeInitPolicy(statusPath, pol); err != nil {
				t.Fatal(err)
			}
			policyPath = headlessInitPolicyPath(statusPath)
		}
		drv := harness.LaunchDriver{
			Harness: "codex",
			Kind:    "codex-app-server-v2",
			Config:  json.RawMessage(`{"mode":"start","model":"gpt-6.3-astra"}`),
		}
		if err := writeLaunchDriver(statusPath, drv); err != nil {
			t.Fatal(err)
		}
		driverPath := headlessDriverPath(statusPath)

		h := HeadlessStartedData{
			Harness:    "codex",
			ErrLog:     base + ".stderr",
			Out:        base + ".stdout",
			Status:     statusPath,
			SingleShot: true,
			MCPCheck:   pol.active(),
		}
		argv := []string{exe, "--wf-test-fake-app-server", "--mode", mode, "--method-log", methodLog}
		p := osProcess{mcpHarness: pol.Harness, initPolicyPath: policyPath, driverPath: driverPath}
		pid, start, err := p.Start(argv, os.Environ(), dir, base+".brief", h.Out, h.ErrLog, h.Status)
		if err != nil {
			t.Fatal(err)
		}
		h.Pid, h.Start = pid, start
		t.Cleanup(func() { _ = syscall.Kill(-pid, syscall.SIGKILL) })
		return h, methodLog
	}

	t.Run("oversized init must not bypass policy", func(t *testing.T) {
		pol := supervisorInitPolicy{
			Harness:     "codex",
			CheckFailed: true,
			MinMCPTools: map[string]int{"missing_srv": 1},
		}
		h, methodLog := startDriven(t, "oversized-mcp", pol)
		waitState(t, h, HeadlessExited)

		rawMethods, err := os.ReadFile(methodLog)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(rawMethods), "turn/start") {
			t.Fatal("OnInit accepted oversized init despite missing required MCP server")
		}
		st, err := readHeadlessStatus(h.Status)
		if err != nil {
			t.Fatal(err)
		}
		if !st.Exited || !st.Quiet || st.Code == 0 {
			t.Fatalf("status = %+v, want Exited=true Quiet=true non-zero Code", st)
		}
		if len(st.MCPToolViolations) != 1 || st.MCPToolViolations[0].Server != "missing_srv" {
			t.Fatalf("MCPToolViolations = %+v, want missing_srv violation", st.MCPToolViolations)
		}
		initAfter := cx.ReadInit(h.Out)
		if !initAfter.Observed || !initAfter.ToolsObserved || initAfter.MCPToolCounts["good_srv"] != 7000 {
			t.Fatalf("ReadInit on ~700 KB thread.init = (Observed=%v, ToolsObserved=%v, count=%d), want 7000",
				initAfter.Observed, initAfter.ToolsObserved, initAfter.MCPToolCounts["good_srv"])
		}
	})

	t.Run("synchronous OnInit policy fault aborts before turn/start with zero tokens spent", func(t *testing.T) {
		pol := supervisorInitPolicy{
			Harness:     "codex",
			CheckFailed: true,
			MinMCPTools: map[string]int{"good_srv": 2, "bad_srv": 1},
		}
		h, methodLog := startDriven(t, "bad-mcp", pol)
		waitState(t, h, HeadlessExited)

		st, err := readHeadlessStatus(h.Status)
		if err != nil {
			t.Fatal(err)
		}
		if !st.Exited || !st.Quiet || st.Code == 0 {
			t.Fatalf("status = %+v, want Exited=true Quiet=true non-zero Code", st)
		}
		if !slices.Equal(st.MCPFailed, []harness.HeadlessMCPServer{{Name: "bad_srv", Status: "failed"}}) {
			t.Fatalf("MCPFailed = %+v", st.MCPFailed)
		}
		if len(st.MCPToolViolations) != 2 {
			t.Fatalf("MCPToolViolations = %+v, want 2 violations (good_srv 1<2 and bad_srv failed)", st.MCPToolViolations)
		}

		rawMethods, _ := os.ReadFile(methodLog)
		methods := strings.Split(strings.TrimSpace(string(rawMethods)), "\n")
		if slices.Contains(methods, "turn/start") {
			t.Fatalf("turn/start MUST NOT be sent when OnInit fails! methods=%v", methods)
		}
	})

	t.Run("clean completion nudges lingering stdin-EOF child with SIGINT and preserves Code 0", func(t *testing.T) {
		pol := supervisorInitPolicy{
			Harness:     "codex",
			CheckFailed: true,
			MinMCPTools: map[string]int{"good_srv": 2},
		}
		startedAt := time.Now()
		h, methodLog := startDriven(t, "clean-hang-after-eof", pol)
		waitState(t, h, HeadlessExited)
		if elapsed := time.Since(startedAt); elapsed > 4*time.Second {
			t.Errorf("clean driven shutdown took %s, expected fast exit after driverExitGrace SIGINT nudge", elapsed)
		}

		st, err := readHeadlessStatus(h.Status)
		if err != nil {
			t.Fatal(err)
		}
		if !st.Exited || !st.Quiet || st.Code != 0 || len(st.MCPFailed) != 0 || len(st.MCPToolViolations) != 0 {
			t.Fatalf("status = %+v, want Exited=true Quiet=true Code=0", st)
		}
		reading := cx.ReadStream(harness.StreamReadContext{}, h.Out)
		if reading.End != harness.HeadlessEndTurn || reading.LastMessage != "ALL_GREEN" || !reading.PerCallTurnUsage ||
			reading.Usage.InputTokens != 1000 || reading.Usage.CacheReadTokens != 5000 || reading.Usage.OutputTokens != 45 {
			t.Fatalf("ReadStream = %+v", reading)
		}
		rawMethods, _ := os.ReadFile(methodLog)
		if !strings.Contains(string(rawMethods), "thread/unsubscribe") {
			t.Errorf("expected thread/unsubscribe before shutdown, got:\n%s", rawMethods)
		}
	})

	t.Run("external stop file mid-turn terminates process group and flushes partial token_usage", func(t *testing.T) {
		pol := supervisorInitPolicy{
			Harness:     "codex",
			CheckFailed: true,
		}
		h, _ := startDriven(t, "block-in-turn", pol)
		// Wait until Call 1 token_usage is flushed to .stdout while child is still running.
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if cx.ReadStream(harness.StreamReadContext{}, h.Out).Usage.TotalTokens > 0 {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if err := (osProcess{}).Stop(h); err != nil {
			t.Fatal(err)
		}
		waitState(t, h, HeadlessExited)
		reading := cx.ReadStream(harness.StreamReadContext{}, h.Out)
		if !reading.PerCallTurnUsage || reading.Usage.InputTokens != 1000 || reading.Usage.CacheReadTokens != 5000 || reading.Usage.OutputTokens != 45 {
			t.Fatalf("partial usage lost on mid-turn stop: %+v", reading)
		}
	})
}

func TestEvalMandatoryInitPolicyFailsClosedWhenUnobserved(t *testing.T) {
	unobserved := harness.HeadlessInit{Observed: false}

	t.Run("MinMCPTools fails closed without observed init", func(t *testing.T) {
		pol := supervisorInitPolicy{
			Harness:     "codex",
			MinMCPTools: map[string]int{"required_srv": 2},
		}
		res := evalMandatoryInitPolicy(pol, unobserved)
		if !res.hasFault() || len(res.ToolViolations) != 1 || res.ToolViolations[0].Server != "required_srv" || res.ToolViolations[0].Status != "missing" {
			t.Fatalf("evalMandatoryInitPolicy(MinMCPTools, unobserved) = %+v, want required_srv missing fault", res)
		}
	})

	t.Run("ExpectedInit fork parity fails closed without observed init", func(t *testing.T) {
		pol := supervisorInitPolicy{
			Harness:    "codex",
			ExpectKind: "fork",
			ExpectedInit: &harness.InitSnapshot{
				Observed:      true,
				ConnectedMCP:  []string{"herdr"},
				ToolsObserved: true,
				ToolCount:     2,
				ToolsDigest:   "deadbeef",
				MCPToolCounts: map[string]int{"herdr": 2},
			},
		}
		res := evalMandatoryInitPolicy(pol, unobserved)
		if !res.hasFault() || res.ParityMismatch == nil || !slices.Equal(res.ParityMismatch.MissingServers, []string{"herdr"}) {
			t.Fatalf("evalMandatoryInitPolicy(ExpectedInit, unobserved) = %+v, want MissingServers=[herdr]", res)
		}
	})

	t.Run("CheckFailed alone fails closed with synthetic unobserved fault", func(t *testing.T) {
		pol := supervisorInitPolicy{
			Harness:     "codex",
			CheckFailed: true,
		}
		res := evalMandatoryInitPolicy(pol, unobserved)
		want := []harness.HeadlessMCPServer{{Name: "(init)", Status: "unobserved"}}
		if !res.hasFault() || !slices.Equal(res.Failed, want) {
			t.Fatalf("evalMandatoryInitPolicy(CheckFailed, unobserved) = %+v, want Failed=%+v", res, want)
		}
	})
}

func TestHeadlessSupervisorControlMailboxFIFOExitSweepAndSymlinkGuard(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("process sessions are POSIX")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	startLiveChild := func(t *testing.T) (HeadlessStartedData, osProcess, string) {
		t.Helper()
		dir := t.TempDir()
		base := filepath.Join(dir, "wf-live")
		methodLog := filepath.Join(dir, "methods.log")
		if err := os.WriteFile(base+".brief", []byte("Initial task.\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		statusPath := base + ".status"
		drv := harness.LaunchDriver{
			Harness:     "codex",
			Kind:        "codex-app-server-v2",
			Config:      json.RawMessage(`{"mode":"start","model":"gpt-6.3-astra"}`),
			LiveMessage: true,
		}
		if err := writeLaunchDriver(statusPath, drv); err != nil {
			t.Fatal(err)
		}
		p := osProcess{driverPath: headlessDriverPath(statusPath), roots: []string{dir}}
		h := HeadlessStartedData{
			Harness:    "codex",
			ErrLog:     base + ".stderr",
			Out:        base + ".stdout",
			Status:     statusPath,
			SingleShot: true,
		}
		argv := []string{exe, "--wf-test-fake-app-server", "--mode", "live-mailbox", "--method-log", methodLog}
		pid, start, err := p.Start(argv, os.Environ(), dir, base+".brief", h.Out, h.ErrLog, h.Status)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		h.Pid, h.Start = pid, start
		t.Cleanup(func() { _ = syscall.Kill(-pid, syscall.SIGKILL) })

		// Wait until turn/start is recorded in methodLog so Turn 1 is active.
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if raw, rerr := os.ReadFile(methodLog); rerr == nil && strings.Contains(string(raw), "turn/start\n") {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		return h, p, methodLog
	}

	t.Run("rapid messages dispatched in strict FIFO order", func(t *testing.T) {
		h, p, methodLog := startLiveChild(t)
		if !p.CanMessage(h) {
			t.Fatal("expected p.CanMessage(h) == true for LiveMessage=true driven launch")
		}
		texts := []string{"msg-1", "msg-2", "msg-3", "msg-4", "FINISH_TURN"}
		for _, txt := range texts {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			ack, err := p.SendMessage(ctx, h, harness.DriveMessage{Text: txt})
			cancel()
			if err != nil {
				t.Fatalf("SendMessage(%q): %v", txt, err)
			}
			if !ack.OK || ack.Delivery != "steered" || ack.ID == "" {
				t.Fatalf("SendMessage(%q) ack = %+v, want OK=true Delivery=steered", txt, ack)
			}
		}
		waitState(t, h, HeadlessExited)

		rawLog, err := os.ReadFile(methodLog)
		if err != nil {
			t.Fatal(err)
		}
		var steered []string
		for _, line := range strings.Split(strings.TrimSpace(string(rawLog)), "\n") {
			if after, ok := strings.CutPrefix(line, "steer-text:"); ok {
				steered = append(steered, after)
			}
		}
		if !slices.Equal(steered, texts) {
			t.Fatalf("observed steer order = %v, want FIFO %v", steered, texts)
		}
	})

	t.Run("worker exits mid-send returns instant Code ended ack", func(t *testing.T) {
		h, p, _ := startLiveChild(t)
		started := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ack, err := p.SendMessage(ctx, h, harness.DriveMessage{Text: "EXIT_MID_SEND"})
		elapsed := time.Since(started)
		if err != nil {
			t.Fatalf("SendMessage(EXIT_MID_SEND) err = %v, want nil with ended ack", err)
		}
		if ack.OK || ack.Code != "ended" || ack.Undelivered {
			t.Fatalf("ack = %+v, want OK=false Code=ended Undelivered=false (post-write EOF)", ack)
		}
		if elapsed > 3*time.Second {
			t.Errorf("mid-send exit took %s, expected fast ended ack without 15s timeout", elapsed)
		}
		waitState(t, h, HeadlessExited)
		if p.CanMessage(h) {
			t.Fatal("expected CanMessage == false after exit")
		}
	})

	t.Run("inFlight request excluded from undelivered sweep and classified unknown when unacknowledged while queued request is certified undelivered", func(t *testing.T) {
		// 1. Direct unit check of sweepEndedControlReqs skipID exclusion + unacknowledged inFlight classification.
		dir := t.TempDir()
		ctlDir, err := safefs.OpenDir(dir, filepath.Join(dir, "ctl"), true, 0o700)
		if err != nil {
			t.Fatal(err)
		}
		defer ctlDir.Close()

		idDispatched := "m-0000000000000a01"
		idQueued := "m-0000000000000a02"
		reqDispatched := form.FormatControlReqName(100, idDispatched)
		reqQueued := form.FormatControlReqName(200, idQueued)
		raw1, _ := json.Marshal(harness.DriveMessage{ID: idDispatched, Text: "dispatched"})
		raw2, _ := json.Marshal(harness.DriveMessage{ID: idQueued, Text: "queued"})
		if err := ctlDir.WriteFileAtomic(reqDispatched, raw1, 0o600, false); err != nil {
			t.Fatal(err)
		}
		if err := ctlDir.WriteFileAtomic(reqQueued, raw2, 0o600, false); err != nil {
			t.Fatal(err)
		}

		// Sweep during exit/stop tick while idDispatched is still inFlight:
		// idQueued must be swept as ended+Undelivered=true, while idDispatched must NOT be swept!
		sweepEndedControlReqs(ctlDir, idDispatched)
		if _, err := ctlDir.ReadFileNoFollow(form.FormatControlAckName(idDispatched)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("sweepEndedControlReqs must skip inFlight id %s, got err=%v", idDispatched, err)
		}
		if _, err := ctlDir.ReadFileNoFollow(reqDispatched); err != nil {
			t.Fatalf("inFlight request file %s must remain untouched during sweep: %v", reqDispatched, err)
		}
		rawQueuedAck, err := ctlDir.ReadFileNoFollow(form.FormatControlAckName(idQueued))
		if err != nil {
			t.Fatalf("expected queued ack for %s: %v", idQueued, err)
		}
		var qAck harness.DriveMessageAck
		if err := json.Unmarshal(rawQueuedAck, &qAck); err != nil {
			t.Fatal(err)
		}
		if qAck.OK || qAck.Code != "ended" || !qAck.Undelivered {
			t.Fatalf("queued ack = %+v, want OK=false Code=ended Undelivered=true", qAck)
		}

		// Now finishControlMailbox (drainControlOnEnd) with no driver response on replyCh
		// and another newly queued request idQueued2: idDispatched must be classified
		// Code=="unknown" Undelivered==false, while idQueued2 is certified Code=="ended" Undelivered==true!
		idQueued2 := "m-0000000000000a03"
		reqQueued2 := form.FormatControlReqName(300, idQueued2)
		raw3, _ := json.Marshal(harness.DriveMessage{ID: idQueued2, Text: "queued-2"})
		if err := ctlDir.WriteFileAtomic(reqQueued2, raw3, 0o600, false); err != nil {
			t.Fatal(err)
		}
		emptyReplyCh := make(chan harness.DriveMessageAck, 1)
		finishControlMailbox(ctlDir, &inFlightControlReq{
			reqName: reqDispatched,
			id:      idDispatched,
			replyCh: emptyReplyCh,
		})
		rawDispAck, err := ctlDir.ReadFileNoFollow(form.FormatControlAckName(idDispatched))
		if err != nil {
			t.Fatalf("expected unknown ack for unacknowledged inFlight %s: %v", idDispatched, err)
		}
		var dAck harness.DriveMessageAck
		if err := json.Unmarshal(rawDispAck, &dAck); err != nil {
			t.Fatal(err)
		}
		if dAck.OK || dAck.Code != "unknown" || dAck.Undelivered {
			t.Fatalf("unacknowledged dispatched ack = %+v, want OK=false Code=unknown Undelivered=false", dAck)
		}
		if _, err := ctlDir.ReadFileNoFollow(reqDispatched); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %s removed after finishControlMailbox, err=%v", reqDispatched, err)
		}
		rawQueued2Ack, err := ctlDir.ReadFileNoFollow(form.FormatControlAckName(idQueued2))
		if err != nil {
			t.Fatalf("expected queued ack for %s: %v", idQueued2, err)
		}
		var q2Ack harness.DriveMessageAck
		if err := json.Unmarshal(rawQueued2Ack, &q2Ack); err != nil {
			t.Fatal(err)
		}
		if q2Ack.OK || q2Ack.Code != "ended" || !q2Ack.Undelivered {
			t.Fatalf("queued-2 ack = %+v, want OK=false Code=ended Undelivered=true", q2Ack)
		}

		// 2. End-to-end supervised check: dispatched request in flight during stop/exit is never certified
		// Undelivered=true, whereas a second request queued behind it IS certified Code=ended Undelivered=true!
		h, p, methodLog := startLiveChild(t)
		type sendRes struct {
			ack harness.DriveMessageAck
			err error
		}
		res1Ch := make(chan sendRes, 1)
		res2Ch := make(chan sendRes, 1)
		go func() {
			ctx1, cancel1 := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel1()
			ack, serr := p.SendMessage(ctx1, h, harness.DriveMessage{Text: "HOLD_NO_REPLY_UNTIL_EXIT"})
			res1Ch <- sendRes{ack: ack, err: serr}
		}()
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if raw, rerr := os.ReadFile(methodLog); rerr == nil && strings.Contains(string(raw), "steer-text:HOLD_NO_REPLY_UNTIL_EXIT") {
				break
			}
		}
		go func() {
			ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel2()
			ack, serr := p.SendMessage(ctx2, h, harness.DriveMessage{Text: "QUEUED_BEHIND_INFLIGHT"})
			res2Ch <- sendRes{ack: ack, err: serr}
		}()
		// Wait until Request 2's req-*.json file is visibly queued alongside Request 1
		// in <status>.ctl/ before requesting stop!
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			reqs, _ := filepath.Glob(filepath.Join(headlessControlDirPath(h.Status), "req-*.json"))
			if len(reqs) >= 2 {
				break
			}
		}
		if err := p.Stop(h); err != nil {
			t.Fatal(err)
		}
		r1 := <-res1Ch
		r2 := <-res2Ch
		if r1.err != nil {
			t.Fatalf("dispatched SendMessage err = %v", r1.err)
		}
		if r1.ack.OK || r1.ack.Undelivered {
			t.Fatalf("dispatched inFlight ack must NEVER be certified Undelivered=true: %+v", r1.ack)
		}
		if r2.err != nil {
			t.Fatalf("queued SendMessage err = %v", r2.err)
		}
		if r2.ack.OK || r2.ack.Code != "ended" || !r2.ack.Undelivered {
			t.Fatalf("queued ack = %+v, want OK=false Code=ended Undelivered=true", r2.ack)
		}
		waitState(t, h, HeadlessExited)
	})

	t.Run("symlink planted at status.ctl refused by safefs on supervisor launch and SendMessage", func(t *testing.T) {
		// 1. Direct supervisor invocation refuses a pre-planted symlink at <status>.ctl without touching target.
		outside := t.TempDir()
		sentinel := filepath.Join(outside, "keep.txt")
		if err := os.WriteFile(sentinel, []byte("keep\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		base := filepath.Join(dir, "wf-sym")
		if err := os.WriteFile(base+".brief", []byte("brief\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		statusPath := base + ".status"
		drv := harness.LaunchDriver{
			Harness:     "codex",
			Kind:        "codex-app-server-v2",
			Config:      json.RawMessage(`{"mode":"start"}`),
			LiveMessage: true,
		}
		if err := writeLaunchDriver(statusPath, drv); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, headlessControlDirPath(statusPath)); err != nil {
			t.Fatal(err)
		}
		var supErr bytes.Buffer
		code := RunHeadlessSupervisor([]string{
			"--root", dir,
			"--status", statusPath,
			"--dir", dir,
			"--stdin", base + ".brief",
			"--stdout", base + ".stdout",
			"--stderr", base + ".stderr",
			"--driver", headlessDriverPath(statusPath),
			"--", exe, "--wf-test-fake-app-server", "--mode", "live-mailbox",
		}, &supErr)
		if code != 0 {
			t.Fatalf("RunHeadlessSupervisor code = %d, stderr=%s", code, supErr.String())
		}
		st, err := readHeadlessStatus(statusPath, dir)
		if err != nil {
			t.Fatal(err)
		}
		if !st.Exited || st.Err == "" {
			t.Fatalf("expected recorded unsafe-path launch failure, got %+v", st)
		}

		// 2. Live child whose <status>.ctl is replaced with a symlink mid-run is refused by CanMessage and SendMessage.
		h, p, _ := startLiveChild(t)
		ctlPath := headlessControlDirPath(h.Status)
		if err := os.RemoveAll(ctlPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, ctlPath); err != nil {
			t.Fatal(err)
		}
		if p.CanMessage(h) {
			t.Fatal("CanMessage must return false when <status>.ctl is a symlink")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := p.SendMessage(ctx, h, harness.DriveMessage{Text: "attack"}); !errors.Is(err, safefs.ErrUnsafePath) {
			t.Fatalf("SendMessage over symlinked <status>.ctl = %v, want safefs.ErrUnsafePath", err)
		}
		entries, err := os.ReadDir(outside)
		if err != nil || len(entries) != 1 || entries[0].Name() != "keep.txt" {
			t.Fatalf("outside symlink target directory was modified: %v, %v", entries, err)
		}
		_ = p.Stop(h)
		waitState(t, h, HeadlessExited)
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if st, rerr := readHeadlessStatus(h.Status, filepath.Dir(h.Status)); rerr == nil && st.Quiet {
				break
			}
		}
	})
}

func TestProcExeOSGenerationCheckAndLinuxProvenance(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux /proc/<pid>/exe generation-checked provenance test")
	}
	selfPid := os.Getpid()
	selfStart := procStart(selfPid)
	if selfStart == 0 {
		t.Fatalf("procStart(%d) = 0, want non-zero Linux start generation", selfPid)
	}
	selfExe, ok := procExeOS(selfPid, selfStart)
	if !ok || !filepath.IsAbs(selfExe) {
		t.Fatalf("procExeOS(self, %d) = (%q, %v), want absolute path", selfStart, selfExe, ok)
	}
	if _, zeroOK := procExeOS(selfPid, 0); zeroOK {
		t.Fatal("procExeOS must reject zero start generation")
	}
	if _, wrongOK := procExeOS(selfPid, selfStart+1); wrongOK {
		t.Fatal("procExeOS must reject mismatched start generation (PID reuse guard)")
	}
	if _, negOK := procExeOS(0, selfStart); negOK {
		t.Fatal("procExeOS must reject non-positive pid")
	}

	child := exec.Command("sleep", "30")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	cPid := child.Process.Pid
	cStart := procStart(cPid)
	if cStart == 0 {
		_ = child.Process.Kill()
		_ = child.Wait()
		t.Fatalf("procStart(child %d) = 0", cPid)
	}
	cExe, cOK := procExeOS(cPid, cStart)
	if !cOK || !filepath.IsAbs(cExe) {
		_ = child.Process.Kill()
		_ = child.Wait()
		t.Fatalf("procExeOS(child %d, %d) = (%q, %v), want absolute sleep executable", cPid, cStart, cExe, cOK)
	}

	// Kill without Wait first so child becomes a zombie ('Z'), and verify procExeOS rejects zombies.
	_ = child.Process.Kill()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		raw, rerr := os.ReadFile("/proc/" + strconv.Itoa(cPid) + "/stat")
		if rerr != nil {
			break
		}
		if st, perr := form.ParseLinuxProcStat(string(raw)); perr == nil && st.State == 'Z' {
			break
		}
	}
	if _, zombieOK := procExeOS(cPid, cStart); zombieOK {
		_ = child.Wait()
		t.Fatal("procExeOS must reject zombie process")
	}
	_ = child.Wait()
	if _, exitedOK := procExeOS(cPid, cStart); exitedOK {
		t.Fatal("procExeOS must reject reaped/exited process")
	}

	// Unlinked running executable (" (deleted)" in /proc/<pid>/exe) must fail closed.
	sleepSrc, err := exec.LookPath("sleep")
	if err != nil {
		t.Fatal(err)
	}
	rawSleep, err := os.ReadFile(sleepSrc)
	if err != nil {
		t.Fatal(err)
	}
	tmpBin := filepath.Join(t.TempDir(), "unlinked-sleep")
	if err := os.WriteFile(tmpBin, rawSleep, 0o755); err != nil {
		t.Fatal(err)
	}
	delChild := exec.Command(tmpBin, "30")
	if err := delChild.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = delChild.Process.Kill()
		_ = delChild.Wait()
	}()
	delPid := delChild.Process.Pid
	delStart := procStart(delPid)
	if _, liveOK := procExeOS(delPid, delStart); !liveOK {
		t.Fatalf("procExeOS(before unlink) = false, want true")
	}
	if err := os.Remove(tmpBin); err != nil {
		t.Fatal(err)
	}
	if _, deletedOK := procExeOS(delPid, delStart); deletedOK {
		t.Fatal("procExeOS must fail closed when running executable was unlinked on disk")
	}
}
