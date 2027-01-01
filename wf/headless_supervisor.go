package wf

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/alepar/super/childenv"
	"github.com/alepar/super/form"
	"github.com/alepar/super/harness"
	"github.com/alepar/super/internal/safefs"
)

// HeadlessSupervisorVerb is the hidden subcommand the spawn verb re-executes
// the workflow binary as: the supervisor of one headless child. CLIWithEnv
// runs it before anything else; a binary whose main is not MainWith or CLI
// dispatches it with RunHeadlessSupervisor. It is not listed in usage.
const HeadlessSupervisorVerb = "__headless-supervisor"

// headlessBeat is how often the supervisor touches its heartbeat file (a
// var: a test seam). The starter hands it to the supervisor, so the readers
// in this binary and the supervisor agree. A heartbeat older than
// headlessStaleBeats beats with no exit recorded is HeadlessUnknown.
var headlessBeat = 5 * time.Second

const headlessStaleBeats = 4

// headlessStartWait is how long the spawn verb waits for the supervisor to
// record the child's start (a var: a test seam).
var headlessStartWait = 10 * time.Second

// headlessPoll is how often the supervisor checks for a stop request and the
// end of the child's group.
const headlessPoll = 200 * time.Millisecond

// headlessControlPoll is how often the supervisor checks <status>.ctl for
// inbound live coordinator messages when LiveMessage is active (a var: a test
// seam).
var headlessControlPoll = 50 * time.Millisecond

// driverExitGrace is how long the supervisor waits for a protocol-driven child
// process to exit on its own after its driver closes stdin cleanly before
// nudging it with SIGINT (a var: a test seam).
var driverExitGrace = 500 * time.Millisecond

var errInitPolicyFailed = errors.New("headless child failed MCP initialization policy")

// headlessStatus is the supervisor's status file: the child's pid and start
// time once it runs, then its exit. Err is why the child could not start.
type headlessStatus struct {
	// Starting: a supervisor holds the launch and has not started the child
	// yet. Whoever creates the status file owns the launch (claimHeadlessLaunch).
	Starting bool      `json:",omitempty"`
	Pid      int       `json:",omitempty"`
	Start    uint64    `json:",omitempty"`
	Exited   bool      `json:",omitempty"`
	Code     int       `json:",omitempty"`
	At       time.Time `json:",omitzero"`
	Err      string    `json:",omitempty"`
	// Quiet: nothing of this launch runs or can start any more. The child
	// exited and its process group is empty, or no child was ever started.
	// Exited alone says only that the child itself exited: its tool
	// processes may still run, while the supervisor stops them.
	Quiet bool `json:",omitempty"`
	// LiveMessage reports that this supervised child runs under a protocol
	// driver with an active <status>.ctl live-message mailbox.
	LiveMessage bool `json:",omitempty"`
	// MCPFailed records MCP servers that failed initialization in the child's
	// byte-0 init event when init health checking is enabled.
	MCPFailed []harness.HeadlessMCPServer `json:",omitempty"`
	// MCPToolViolations records per-server minimum MCP tool count violations
	// observed in the child's byte-0 init event.
	MCPToolViolations []harness.MCPToolCountViolation `json:",omitempty"`
	// MCPParityMismatch records any discrepancy between a forked or resumed
	// child's byte-0 init event and its expected parent/prior InitSnapshot.
	MCPParityMismatch *harness.ForkMCPParityDiff `json:",omitempty"`
}

// supervisorInitPolicy is written beside a child's status file
// (<status>.init-policy.json) and passed to HeadlessSupervisorVerb via
// --init-policy whenever byte-0 MCP or tool parity checks apply.
type supervisorInitPolicy struct {
	Harness      string                `json:"harness"`
	CheckFailed  bool                  `json:"checkFailed,omitempty"`
	MinMCPTools  map[string]int        `json:"minMCPTools,omitempty"`
	ExpectedInit *harness.InitSnapshot `json:"expectedInit,omitempty"`
	ExpectKind   string                `json:"expectKind,omitempty"` // "fork" or "resume"
	CrossModel   bool                  `json:"crossModel,omitempty"`
}

func (p supervisorInitPolicy) active() bool {
	return p.Harness != "" && (p.CheckFailed || len(p.MinMCPTools) > 0 || (p.ExpectedInit != nil && p.ExpectedInit.Observed))
}

type initEvalResult struct {
	Failed         []harness.HeadlessMCPServer
	ToolViolations []harness.MCPToolCountViolation
	ParityMismatch *harness.ForkMCPParityDiff
}

func (r initEvalResult) hasFault() bool {
	return len(r.Failed) > 0 || len(r.ToolViolations) > 0 || r.ParityMismatch != nil
}

func evalInitPolicy(pol supervisorInitPolicy, init harness.HeadlessInit) initEvalResult {
	if !init.Observed {
		return initEvalResult{}
	}
	var res initEvalResult
	if pol.CheckFailed {
		res.Failed = init.FailedMCP()
	}
	if len(pol.MinMCPTools) > 0 {
		res.ToolViolations = init.MinToolViolations(pol.MinMCPTools)
	}
	if pol.ExpectedInit != nil && pol.ExpectedInit.Observed {
		res.ParityMismatch = init.CompareParityWith(*pol.ExpectedInit, !pol.CrossModel)
	}
	return res
}

func evalMandatoryInitPolicy(pol supervisorInitPolicy, init harness.HeadlessInit) initEvalResult {
	if init.Observed {
		return evalInitPolicy(pol, init)
	}
	if !pol.active() {
		return initEvalResult{}
	}
	res := evalInitPolicy(pol, harness.HeadlessInit{Observed: true})
	if !res.hasFault() {
		res.Failed = []harness.HeadlessMCPServer{{Name: "(init)", Status: "unobserved"}}
	}
	return res
}

func formatToolViolations(vs []harness.MCPToolCountViolation) string {
	var b strings.Builder
	for i, v := range vs {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(escapeControl(v.Server))
		b.WriteString(" (got ")
		b.WriteString(strconv.Itoa(v.GotCount))
		b.WriteString(" tools, want >= ")
		b.WriteString(strconv.Itoa(v.WantMin))
		if v.Status != "" {
			b.WriteString(", status: ")
			b.WriteString(escapeControl(v.Status))
		}
		b.WriteByte(')')
	}
	return b.String()
}

func formatParityDiff(expectKind string, d *harness.ForkMCPParityDiff) string {
	if d == nil {
		return ""
	}
	baselineLabel := "parent"
	if expectKind == "resume" {
		baselineLabel = "prior"
	}
	var b strings.Builder
	appendPart := func(part string) {
		if part == "" {
			return
		}
		if b.Len() > 0 {
			b.WriteString("; ")
		}
		b.WriteString(part)
	}
	if len(d.MissingServers) > 0 {
		var sb strings.Builder
		sb.WriteString("missing connected MCP server(s): ")
		for i, s := range d.MissingServers {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(escapeControl(s))
		}
		appendPart(sb.String())
	}
	if len(d.ExtraServers) > 0 {
		var sb strings.Builder
		sb.WriteString("unexpected connected MCP server(s): ")
		for i, s := range d.ExtraServers {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(escapeControl(s))
		}
		appendPart(sb.String())
	}
	if len(d.ToolCountDiffs) > 0 {
		var sb strings.Builder
		sb.WriteString("MCP tool count changed: ")
		for i, cd := range d.ToolCountDiffs {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(escapeControl(cd.Server))
			sb.WriteString(" (")
			sb.WriteString(baselineLabel)
			sb.WriteByte(' ')
			sb.WriteString(strconv.Itoa(cd.ParentCount))
			sb.WriteString(" -> child ")
			sb.WriteString(strconv.Itoa(cd.ChildCount))
			sb.WriteByte(')')
		}
		appendPart(sb.String())
	}
	if d.ToolsDigestDiff {
		appendPart(fmt.Sprintf("tool inventory changed (%s %d tools -> child %d tools)", baselineLabel, d.ParentToolCount, d.ChildToolCount))
	}
	return b.String()
}

func formatInitEvalFault(expectKind string, eval initEvalResult) string {
	var b strings.Builder
	appendPart := func(part string) {
		if part == "" {
			return
		}
		if b.Len() > 0 {
			b.WriteString("; ")
		}
		b.WriteString(part)
	}
	if len(eval.Failed) > 0 {
		appendPart(formatFailedMCP(eval.Failed))
	}
	if len(eval.ToolViolations) > 0 {
		appendPart("minimum MCP tools not met: " + formatToolViolations(eval.ToolViolations))
	}
	if eval.ParityMismatch != nil {
		appendPart(formatParityDiff(expectKind, eval.ParityMismatch))
	}
	return b.String()
}

func headlessInitPolicyPath(status string) string { return status + ".init-policy.json" }

func readInitPolicy(path string) (supervisorInitPolicy, error) {
	return readInitPolicyIn(filepath.Dir(filepath.Clean(path)), path)
}

func readInitPolicyIn(root, path string) (supervisorInitPolicy, error) {
	var pol supervisorInitPolicy
	b, err := safefs.ReadFileNoFollow(root, path)
	if err != nil {
		return pol, err
	}
	return pol, json.Unmarshal(b, &pol)
}

func writeInitPolicy(status string, pol supervisorInitPolicy) error {
	return writeInitPolicyIn(filepath.Dir(filepath.Clean(status)), status, pol)
}

func writeInitPolicyIn(root, status string, pol supervisorInitPolicy) error {
	b, err := json.Marshal(pol)
	if err != nil {
		return err
	}
	path := headlessInitPolicyPath(status)
	return safefs.WriteFileAtomic(safefs.AnchorRoot(path, root), path, b, 0o600, 0o755, true)
}

func headlessDriverPath(status string) string { return status + ".driver.json" }

func readLaunchDriver(path string) (harness.LaunchDriver, error) {
	return readLaunchDriverIn(filepath.Dir(filepath.Clean(path)), path)
}

func readLaunchDriverIn(root, path string) (harness.LaunchDriver, error) {
	var drv harness.LaunchDriver
	b, err := safefs.ReadFileNoFollow(root, path)
	if err != nil {
		return drv, err
	}
	return drv, json.Unmarshal(b, &drv)
}

func writeLaunchDriver(status string, drv harness.LaunchDriver) error {
	return writeLaunchDriverIn(filepath.Dir(filepath.Clean(status)), status, drv)
}

func writeLaunchDriverIn(root, status string, drv harness.LaunchDriver) error {
	b, err := json.Marshal(drv)
	if err != nil {
		return err
	}
	path := headlessDriverPath(status)
	return safefs.WriteFileAtomic(safefs.AnchorRoot(path, root), path, b, 0o600, 0o755, true)
}

// headlessAlivePath is the supervisor's heartbeat file, beside its status
// file, so any process that shares the filesystem can judge it in whatever
// PID namespace it runs.
func headlessAlivePath(status string) string { return status + ".alive" }

// headlessStopPath is the stop request the supervisor watches.
func headlessStopPath(status string) string { return status + ".stop" }

// headlessSettledPath is the clean early-settle marker written after wf done
// or terminal wf failed commits, watched by early-settle hooks/drivers.
func headlessSettledPath(status string) string { return status + ".settled" }

// headlessControlDirPath is the supervisor's live-message mailbox directory
// (<status>.ctl), created when LaunchDriver.LiveMessage is true.
func headlessControlDirPath(status string) string { return status + ".ctl" }

type controlReqEntry struct {
	reqName string
	id      string
}

type inFlightControlReq struct {
	reqName string
	id      string
	replyCh chan harness.DriveMessageAck
}

func listPendingControlReqs(ctlDir *safefs.Dir) ([]controlReqEntry, error) {
	names, err := ctlDir.Readdirnames()
	if err != nil {
		return nil, err
	}
	var entries []controlReqEntry
	for _, name := range names {
		_, id, err := form.ParseControlReqName(name)
		if err != nil {
			continue
		}
		entries = append(entries, controlReqEntry{reqName: name, id: id})
	}
	slices.SortFunc(entries, func(a, b controlReqEntry) int {
		return cmp.Compare(a.reqName, b.reqName)
	})
	return entries, nil
}

func writeControlAck(ctlDir *safefs.Dir, id string, ack harness.DriveMessageAck) error {
	ack.ID = cmp.Or(ack.ID, id)
	raw, err := json.Marshal(ack)
	if err != nil {
		return err
	}
	return ctlDir.WriteFileAtomic(form.FormatControlAckName(id), raw, 0o600, false)
}

func finishControlMailbox(ctlDir *safefs.Dir, inFlight *inFlightControlReq) {
	if ctlDir == nil {
		return
	}
	if inFlight != nil {
		select {
		case ack := <-inFlight.replyCh:
			_ = writeControlAck(ctlDir, inFlight.id, ack)
		default:
			_ = writeControlAck(ctlDir, inFlight.id, harness.DriveMessageAck{
				ID:          inFlight.id,
				OK:          false,
				Code:        "unknown",
				Undelivered: false,
				Error:       "headless child ended after message was dispatched without driver acknowledgement",
			})
		}
		_ = ctlDir.Remove(inFlight.reqName)
	}
	sweepEndedControlReqs(ctlDir, "")
}

func sweepEndedControlReqs(ctlDir *safefs.Dir, skipID string) {
	if ctlDir == nil {
		return
	}
	entries, err := listPendingControlReqs(ctlDir)
	if err != nil {
		return
	}
	for _, ent := range entries {
		if skipID != "" && ent.id == skipID {
			continue
		}
		_ = writeControlAck(ctlDir, ent.id, harness.DriveMessageAck{
			ID:          ent.id,
			OK:          false,
			Code:        "ended",
			Undelivered: true,
			Error:       "headless child already ended",
		})
		_ = ctlDir.Remove(ent.reqName)
	}
}

// startSupervised starts this binary as the supervisor of argv in its own
// session, its diagnostics appended to the child's stderr file, and waits
// for it to record the child's start.
func startSupervised(argv, env []string, dir, stdin, stdout, stderr, status string) (int, uint64, error) {
	return startSupervisedWithPolicy(argv, env, dir, stdin, stdout, stderr, status, "", "")
}

func startSupervisedWithMCP(argv, env []string, dir, stdin, stdout, stderr, status, mcpHarness string) (int, uint64, error) {
	return startSupervisedWithPolicy(argv, env, dir, stdin, stdout, stderr, status, mcpHarness, "")
}

func startSupervisedWithPolicy(argv, env []string, dir, stdin, stdout, stderr, status, mcpHarness, initPolicyPath string) (int, uint64, error) {
	return startSupervisedWithLaunch(argv, env, dir, stdin, stdout, stderr, status, mcpHarness, initPolicyPath, "")
}

func startSupervisedWithLaunch(argv, env []string, dir, stdin, stdout, stderr, status, mcpHarness, initPolicyPath, driverPath string) (int, uint64, error) {
	return startSupervisedWithRoots(argv, env, dir, stdin, stdout, stderr, status, mcpHarness, initPolicyPath, driverPath, nil)
}

func startSupervisedWithRoots(argv, env []string, dir, stdin, stdout, stderr, status, mcpHarness, initPolicyPath, driverPath string, roots []string) (int, uint64, error) {
	return startSupervisedWithCleanup(argv, env, dir, stdin, stdout, stderr, status, mcpHarness, initPolicyPath, driverPath, "", roots)
}

func startSupervisedWithCleanup(argv, env []string, dir, stdin, stdout, stderr, status, mcpHarness, initPolicyPath, driverPath, cleanupTmpDir string, roots []string) (int, uint64, error) {
	exe, err := os.Executable()
	if err != nil {
		return 0, 0, err
	}
	statusRoot := safefs.AnchorRoot(status, roots...)
	supDir, statusBase, err := safefs.OpenParent(statusRoot, status, false, 0o755)
	if err != nil {
		return 0, 0, err
	}
	defer supDir.Close()

	for _, name := range []string{statusBase, statusBase + ".alive", statusBase + ".stop", statusBase + ".settled", statusBase + ".ctl"} {
		if err := supDir.RemoveTree(name); err != nil {
			return 0, 0, err
		}
	}
	null, err := os.Open(os.DevNull)
	if err != nil {
		return 0, 0, err
	}
	defer null.Close()

	var log *os.File
	if filepath.Dir(filepath.Clean(stderr)) == filepath.Dir(filepath.Clean(status)) {
		log, err = supDir.OpenFileNoFollow(filepath.Base(stderr), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	} else {
		log, err = safefs.OpenFileNoFollow(safefs.AnchorRoot(stderr, roots...), stderr, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600, 0o755)
	}
	if err != nil {
		return 0, 0, err
	}
	defer log.Close()

	args := []string{HeadlessSupervisorVerb, "--root", statusRoot, "--status", status, "--dir", dir, "--stdin", stdin, "--stdout", stdout, "--stderr", stderr, "--beat", headlessBeat.String()}
	if initPolicyPath != "" {
		args = append(args, "--init-policy", initPolicyPath)
	} else if mcpHarness != "" {
		args = append(args, "--check-mcp-harness", mcpHarness)
	}
	if driverPath != "" {
		args = append(args, "--driver", driverPath)
	}
	if cleanupTmpDir != "" {
		args = append(args, "--cleanup-tmp-dir", cleanupTmpDir)
	}
	args = append(append(args, "--"), argv...)
	cmd := exec.Command(exe, args...)
	// The supervisor passes its environment to the child unchanged, so it is
	// started with the child's.
	cmd.Env, cmd.Stdin, cmd.Stdout, cmd.Stderr = childenv.For(childenv.Command, env), null, log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return 0, 0, err
	}
	sup := cmd.Process.Pid
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }() // reaped if it ends while this process lives
	for deadline := time.Now().Add(headlessStartWait); ; {
		if st, err := readHeadlessStatusDir(supDir, statusBase); err == nil {
			switch {
			case st.Err != "":
				return 0, 0, errors.New(st.Err) // the caller names what it started
			case st.Pid > 0:
				return st.Pid, st.Start, nil
			}
		}
		select {
		case <-exited:
			if st, err := readHeadlessStatusDir(supDir, statusBase); err == nil && (st.Pid > 0 || st.Err != "") {
				continue // it wrote the status just before it ended
			}
			return 0, 0, fmt.Errorf("the headless supervisor (%s %s) ended before starting %s; see %s", exe, HeadlessSupervisorVerb, argv[0], stderr)
		case <-time.After(headlessPoll / 4):
		}
		if time.Now().After(deadline) {
			_ = syscall.Kill(-sup, syscall.SIGKILL)
			return 0, 0, fmt.Errorf("the headless supervisor did not start %s within %s; see %s", argv[0], headlessStartWait, stderr)
		}
	}
}

// supervisedState is a supervised child's state from its supervisor's files:
// exited when it recorded the exit or its status file is gone, running on a
// fresh heartbeat (a supervisor that holds the launch and has not started
// the child yet among them), else unknown.
func supervisedState(status string) HeadlessState {
	return supervisedStateIn(filepath.Dir(filepath.Clean(status)), status)
}

func supervisedStateIn(root, status string) HeadlessState {
	st, err := readHeadlessStatusIn(root, status)
	switch {
	case errors.Is(err, os.ErrNotExist) && !errors.Is(err, ErrUnsafePath):
		return HeadlessExited
	case err != nil:
		return HeadlessUnknown
	case st.Exited || st.Err != "":
		return HeadlessExited
	}
	if supervisorBeatsIn(root, status) {
		return HeadlessRunning
	}
	return HeadlessUnknown
}

// supervisorBeats reports whether the supervisor of status touched its
// heartbeat file within the stale bound: it is still there.
func supervisorBeats(status string) bool {
	return supervisorBeatsIn(filepath.Dir(filepath.Clean(status)), status)
}

func supervisorBeatsIn(root, status string) bool {
	alive := headlessAlivePath(status)
	_, modTime, ok, err := safefs.LstatRegular(safefs.AnchorRoot(alive, root), alive)
	return err == nil && ok && time.Since(modTime) <= headlessStaleBeats*headlessBeat
}

// supervisedQuiet reports whether the supervisor of status said nothing of
// its launch runs or can start any more (headlessStatus.Quiet). It is the
// supervisor's word alone: a reader that cannot see the child's pids, or a
// supervisor that died before it said so, gets false.
func supervisedQuiet(status string) bool {
	return supervisedQuietIn(filepath.Dir(filepath.Clean(status)), status)
}

func supervisedQuietIn(root, status string) bool {
	st, err := readHeadlessStatusIn(root, status)
	return err == nil && st.Quiet
}

func readHeadlessStatus(path string, roots ...string) (headlessStatus, error) {
	return readHeadlessStatusIn(safefs.AnchorRoot(path, roots...), path)
}

func readHeadlessStatusIn(root, path string) (headlessStatus, error) {
	var st headlessStatus
	b, err := safefs.ReadFileNoFollow(safefs.AnchorRoot(path, root), path)
	if err != nil {
		return st, err
	}
	return st, json.Unmarshal(b, &st)
}

func readHeadlessStatusDir(d *safefs.Dir, base string) (headlessStatus, error) {
	var st headlessStatus
	b, err := d.ReadFileNoFollow(base)
	if err != nil {
		return st, err
	}
	return st, json.Unmarshal(b, &st)
}

// writeHeadlessStatus replaces path atomically: a temporary file, fsync,
// rename, so a reader sees the old status or the new one.
func writeHeadlessStatus(path string, st headlessStatus) error {
	return writeHeadlessStatusIn(filepath.Dir(filepath.Clean(path)), path, st)
}

func writeHeadlessStatusIn(root, path string, st headlessStatus) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return safefs.WriteFileAtomic(safefs.AnchorRoot(path, root), path, b, 0o600, 0o755, true)
}

func writeHeadlessStatusDir(d *safefs.Dir, base string, st headlessStatus) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return d.WriteFileAtomic(base, b, 0o600, true)
}

// claimHeadlessLaunch creates the status file path holding st, and reports
// false when it already exists. The file's creation is the fence of one
// launch: a supervisor creates it before it starts the child, and a verb
// that gives the launch up creates it instead (abandonHeadlessLaunch), so
// exactly one of them holds the launch and a supervisor that comes second
// starts nothing. The file is linked into place whole, so no reader sees it
// empty.
func claimHeadlessLaunch(path string, st headlessStatus) (bool, error) {
	return claimHeadlessLaunchIn(filepath.Dir(filepath.Clean(path)), path, st)
}

func claimHeadlessLaunchIn(root, path string, st headlessStatus) (bool, error) {
	b, err := json.Marshal(st)
	if err != nil {
		return false, err
	}
	return safefs.ClaimFileAtomic(safefs.AnchorRoot(path, root), path, b, 0o600, 0o755, true)
}

func claimHeadlessLaunchDir(d *safefs.Dir, base string, st headlessStatus) (bool, error) {
	b, err := json.Marshal(st)
	if err != nil {
		return false, err
	}
	return d.ClaimFileAtomic(base, b, 0o600, true)
}

// headlessAbandoned is the Err of a launch given up before any supervisor
// held it.
const headlessAbandoned = "the launch was given up before its supervisor started a child"

// abandonHeadlessLaunch gives up the launch of status if no supervisor holds
// it yet: after it, a supervisor of that launch starts no child. It does
// nothing to a launch a supervisor holds, which the stop request reaches.
func abandonHeadlessLaunch(status string) error {
	return abandonHeadlessLaunchIn(filepath.Dir(filepath.Clean(status)), status)
}

func abandonHeadlessLaunchIn(root, status string) error {
	_, err := claimHeadlessLaunchIn(root, status, headlessStatus{Exited: true, Code: 127, At: time.Now(), Err: headlessAbandoned, Quiet: true})
	return err
}

// touch sets path's modification time to now, creating it if need be, without
// following symlinks.
func touch(path string) error {
	d, base, err := safefs.OpenParent(filepath.Dir(filepath.Clean(path)), path, true, 0o755)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Touch(base, 0o600)
}

// RunHeadlessSupervisor is the hidden verb: it starts `-- argv...` in --dir
// in its own session, stdin from --stdin, stdout and stderr appended to
// their files, and supervises it. It records the child's pid and start
// time in --status, touches the heartbeat file every --beat, and on a stop
// request sends the child's process group SIGTERM, then SIGKILL after
// killGrace. When the child exits it records the exit code and time, then
// stays while any of the child's group remains, so a stop still reaches its
// tool processes. A child that cannot start is recorded with Err. It exits
// 0 once it is done, 2 on a usage or write error (reported on stderr, the
// child's log).
func RunHeadlessSupervisor(args []string, stderr io.Writer) int {
	code := runHeadlessSupervisor(args, stderr)
	if code != 0 {
		fmt.Fprintf(stderr, "%s exited %d\n", HeadlessSupervisorVerb, code)
	}
	return code
}

func runHeadlessSupervisor(args []string, stderr io.Writer) int {
	var root, status, dir, stdin, stdout, errPath, mcpHarness, initPolicyPath, driverPath, cleanupTmpDir string
	var argv []string
	beat := headlessBeat
	for i := 0; i < len(args); i++ {
		if args[i] == "--" {
			argv = args[i+1:]
			break
		}
		if i+1 >= len(args) {
			fmt.Fprintf(stderr, "%s: %s needs a value\n", HeadlessSupervisorVerb, args[i])
			return 2
		}
		v := args[i+1]
		switch args[i] {
		case "--root":
			root = v
		case "--status":
			status = v
		case "--dir":
			dir = v
		case "--stdin":
			stdin = v
		case "--stdout":
			stdout = v
		case "--stderr":
			errPath = v
		case "--check-mcp-harness":
			mcpHarness = v
		case "--init-policy":
			initPolicyPath = v
		case "--driver":
			driverPath = v
		case "--cleanup-tmp-dir":
			cleanupTmpDir = v
		case "--beat":
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				fmt.Fprintf(stderr, "%s: --beat %q: want a positive duration\n", HeadlessSupervisorVerb, v)
				return 2
			}
			beat = d
		default:
			fmt.Fprintf(stderr, "%s: unexpected argument %q\n", HeadlessSupervisorVerb, args[i])
			return 2
		}
		i++
	}
	if status == "" || stdin == "" || stdout == "" || errPath == "" || len(argv) == 0 {
		fmt.Fprintf(stderr, "usage: %s [--root <dir>] --status <path> --dir <dir> --stdin <path> --stdout <path> --stderr <path> [--beat <d>] -- argv...\n", HeadlessSupervisorVerb)
		return 2
	}
	if cleanupTmpDir != "" {
		if !filepath.IsAbs(cleanupTmpDir) || filepath.Clean(cleanupTmpDir) == "/" {
			fmt.Fprintf(stderr, "%s: --cleanup-tmp-dir %q: want a non-root absolute path\n", HeadlessSupervisorVerb, cleanupTmpDir)
			return 2
		}
		cleanupTmpDir = filepath.Clean(cleanupTmpDir)
	}
	cleanupTmp := func() {
		if cleanupTmpDir != "" {
			_ = os.RemoveAll(cleanupTmpDir)
			cleanupTmpDir = ""
		}
	}
	defer cleanupTmp()
	if root == "" {
		root = filepath.Dir(filepath.Clean(status))
	}
	statusRoot := safefs.AnchorRoot(status, root)
	supDir, statusBase, err := safefs.OpenParent(statusRoot, status, false, 0o755)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", HeadlessSupervisorVerb, err)
		return 2
	}
	defer supDir.Close()

	statusParentClean := filepath.Dir(filepath.Clean(status))
	openSupervisedFile := func(target string, flags int, perm os.FileMode) (*os.File, error) {
		if target == os.DevNull {
			return os.OpenFile(os.DevNull, flags, 0)
		}
		if filepath.Dir(filepath.Clean(target)) == statusParentClean {
			return supDir.OpenFileNoFollow(filepath.Base(target), flags, perm)
		}
		return safefs.OpenFileNoFollow(safefs.AnchorRoot(target, root), target, flags, perm, 0o755)
	}
	readSupervisedBytes := func(target string) ([]byte, error) {
		if filepath.Dir(filepath.Clean(target)) == statusParentClean {
			return supDir.ReadFileNoFollow(filepath.Base(target))
		}
		return safefs.ReadFileNoFollow(safefs.AnchorRoot(target, root), target)
	}

	var pol supervisorInitPolicy
	switch {
	case initPolicyPath != "":
		rawPol, err := readSupervisedBytes(initPolicyPath)
		if err != nil {
			fmt.Fprintf(stderr, "%s: --init-policy %s: %v\n", HeadlessSupervisorVerb, initPolicyPath, err)
			return 2
		}
		if err := json.Unmarshal(rawPol, &pol); err != nil {
			fmt.Fprintf(stderr, "%s: --init-policy %s: %v\n", HeadlessSupervisorVerb, initPolicyPath, err)
			return 2
		}
	case mcpHarness != "":
		pol = supervisorInitPolicy{Harness: mcpHarness, CheckFailed: true}
	}
	var drv harness.LaunchDriver
	var driverHL harness.Headless
	if driverPath != "" {
		rawDrv, err := readSupervisedBytes(driverPath)
		if err != nil {
			fmt.Fprintf(stderr, "%s: --driver %s: %v\n", HeadlessSupervisorVerb, driverPath, err)
			return 2
		}
		if err := json.Unmarshal(rawDrv, &drv); err != nil {
			fmt.Fprintf(stderr, "%s: --driver %s: %v\n", HeadlessSupervisorVerb, driverPath, err)
			return 2
		}
		driverHL = harness.HeadlessFor(normalizeHarness(drv.Harness))
		if driverHL == nil {
			fmt.Fprintf(stderr, "%s: --driver %s: unknown headless harness %q\n", HeadlessSupervisorVerb, driverPath, drv.Harness)
			return 2
		}
	}
	aliveBase := statusBase + ".alive"
	stopBase := statusBase + ".stop"
	// The launch is this supervisor's only once it created the status file:
	// one given up meanwhile, or held by another supervisor, starts nothing.
	_ = supDir.Touch(aliveBase, 0o600)
	if mine, err := claimHeadlessLaunchDir(supDir, statusBase, headlessStatus{Starting: true}); err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", HeadlessSupervisorVerb, err)
		return 2
	} else if !mine {
		fmt.Fprintf(stderr, "%s: the launch of %s is given up or held by another supervisor: starting nothing\n", HeadlessSupervisorVerb, status)
		return 0
	}
	fail := func(err error) int {
		cleanupTmp()
		if werr := writeHeadlessStatusDir(supDir, statusBase, headlessStatus{Exited: true, Code: 127, At: time.Now(), Err: err.Error(), Quiet: true}); werr != nil {
			fmt.Fprintf(stderr, "%s: %v\n", HeadlessSupervisorVerb, werr)
			return 2
		}
		return 0
	}
	in, err := openSupervisedFile(stdin, os.O_RDONLY, 0)
	if err != nil {
		return fail(err)
	}
	defer in.Close()
	out, err := openSupervisedFile(stdout, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fail(err)
	}
	defer out.Close()
	errf, err := openSupervisedFile(errPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fail(err)
	}
	defer errf.Close()

	var ctlDir *safefs.Dir
	var driverMsgCh chan harness.DriveMessageDelivery
	if driverHL != nil && drv.LiveMessage {
		ctlDir, err = safefs.OpenDir(statusRoot, headlessControlDirPath(status), true, 0o700)
		if err != nil {
			return fail(err)
		}
		defer ctlDir.Close()
		driverMsgCh = make(chan harness.DriveMessageDelivery, 1)
	}

	var inR, inW, outR, outW *os.File
	var closeStdinOnce sync.Once
	closeChildStdin := func() {
		closeStdinOnce.Do(func() {
			if inW != nil {
				_ = inW.Close()
			}
		})
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir = dir
	cmd.Stderr = errf
	if driverHL != nil {
		inR, inW, err = os.Pipe()
		if err != nil {
			return fail(err)
		}
		outR, outW, err = os.Pipe()
		if err != nil {
			_ = inR.Close()
			closeChildStdin()
			return fail(err)
		}
		cmd.Stdin = inR
		cmd.Stdout = outW
	} else {
		cmd.Stdin = in
		cmd.Stdout = out
	}
	cmd.Env = childenv.InDir(childenv.For(childenv.Command, os.Environ()), dir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		if driverHL != nil {
			_ = inR.Close()
			closeChildStdin()
			_ = outR.Close()
			_ = outW.Close()
		}
		return fail(err)
	}
	if driverHL != nil {
		_ = inR.Close()
		_ = outW.Close()
	}
	pid := cmd.Process.Pid
	running := headlessStatus{Pid: pid, Start: procStart(pid), LiveMessage: ctlDir != nil}
	_ = supDir.Touch(aliveBase, 0o600)
	if err := writeHeadlessStatusDir(supDir, statusBase, running); err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", HeadlessSupervisorVerb, err)
		if driverHL != nil {
			closeChildStdin()
			_ = outR.Close()
		}
		_ = syscall.Kill(-pid, syscall.SIGKILL) // unrecorded, it would run unwatched
		_ = cmd.Wait()
		return 2
	}
	done := make(chan int, 1)
	go func() { done <- exitCode(cmd.Wait(), cmd.ProcessState) }()

	type initCheckReq struct {
		init  harness.HeadlessInit
		reply chan error
	}
	driverCtx, cancelDriver := context.WithCancel(context.Background())
	defer cancelDriver()
	initCheckCh := make(chan initCheckReq, 1)
	var driverDone chan error
	driverFinished := true
	if driverHL != nil {
		driverFinished = false
		driverDone = make(chan error, 1)
		syncOnInit := func(hi harness.HeadlessInit) error {
			reply := make(chan error, 1)
			select {
			case initCheckCh <- initCheckReq{init: hi, reply: reply}:
			case <-driverCtx.Done():
				return driverCtx.Err()
			}
			select {
			case err := <-reply:
				return err
			case <-driverCtx.Done():
				return driverCtx.Err()
			}
		}
		go func() {
			defer closeChildStdin()
			defer outR.Close()
			driverDone <- driverHL.DriveLaunch(driverCtx, harness.HeadlessDriveIO{
				Kind:           drv.Kind,
				Config:         drv.Config,
				Brief:          in,
				ChildStdin:     inW,
				ChildStdout:    outR,
				StreamOut:      out,
				Log:            errf,
				SettledPath:    headlessSettledPath(status),
				Messages:       driverMsgCh,
				ChildPid:       pid,
				ObserveProcs:   listLiveProcs,
				ObserveProcExe: procExe,
				OnInit:         syncOnInit,
			})
		}()
	}

	tick := time.NewTicker(headlessPoll)
	defer tick.Stop()
	var ctlTick *time.Ticker
	var ctlTickCh <-chan time.Time
	if ctlDir != nil {
		ctlTick = time.NewTicker(headlessControlPoll)
		defer ctlTick.Stop()
		ctlTickCh = ctlTick.C
	}
	var inFlight *inFlightControlReq
	var inFlightReplyCh <-chan harness.DriveMessageAck
	var idleCtlModTime time.Time
	hasIdleCtlModTime := false

	childExited, exitRecorded, lastBeat := false, false, time.Now()
	childCode := 0
	var driverErr error
	cleanDriverExit := false
	nudgeSent := false
	stopRequested := false
	initFaulted := false
	initChecked := !pol.active()
	var end headlessStatus
	var termAt time.Time
	var graceTimer *time.Timer
	var graceCh <-chan time.Time
	defer func() {
		if graceTimer != nil {
			graceTimer.Stop()
		}
	}()

	drainControlOnEnd := func() {
		finishControlMailbox(ctlDir, inFlight)
		inFlight = nil
		inFlightReplyCh = nil
	}

	dispatchNextControlReq := func(forceScan bool) {
		if ctlDir == nil || driverMsgCh == nil || inFlight != nil || driverFinished || childExited || !termAt.IsZero() {
			return
		}
		modTime, modErr := ctlDir.ModTime()
		if !forceScan && modErr == nil && hasIdleCtlModTime && modTime.Equal(idleCtlModTime) {
			return
		}
		hasIdleCtlModTime = false
		entries, err := listPendingControlReqs(ctlDir)
		if err != nil {
			return
		}
		for _, ent := range entries {
			raw, rerr := ctlDir.ReadFileNoFollow(ent.reqName)
			if errors.Is(rerr, os.ErrNotExist) && !errors.Is(rerr, safefs.ErrUnsafePath) {
				continue
			}
			if rerr != nil {
				_ = writeControlAck(ctlDir, ent.id, harness.DriveMessageAck{
					ID:          ent.id,
					OK:          false,
					Code:        "invalid_request",
					Undelivered: true,
					Error:       rerr.Error(),
				})
				_ = ctlDir.Remove(ent.reqName)
				continue
			}
			var msg harness.DriveMessage
			if jerr := json.Unmarshal(raw, &msg); jerr != nil {
				_ = writeControlAck(ctlDir, ent.id, harness.DriveMessageAck{
					ID:          ent.id,
					OK:          false,
					Code:        "invalid_request",
					Undelivered: true,
					Error:       jerr.Error(),
				})
				_ = ctlDir.Remove(ent.reqName)
				continue
			}
			msg.ID = ent.id
			replyCh := make(chan harness.DriveMessageAck, 1)
			driverMsgCh <- harness.DriveMessageDelivery{Message: msg, Reply: replyCh}
			inFlight = &inFlightControlReq{reqName: ent.reqName, id: ent.id, replyCh: replyCh}
			inFlightReplyCh = replyCh
			return
		}
		if modErr == nil && time.Since(modTime) > 20*time.Millisecond {
			idleCtlModTime = modTime
			hasIdleCtlModTime = true
		}
	}

	stopChild := func() {
		cancelDriver()
		closeChildStdin()
		if !termAt.IsZero() {
			return
		}
		termAt = time.Now()
		if driverHL != nil && !childExited {
			_ = syscall.Kill(pid, syscall.SIGINT)
		}
		_ = syscall.Kill(-pid, syscall.SIGTERM)
	}

	applyInitEval := func(eval initEvalResult, fromDriverGate bool) bool {
		if !eval.hasFault() {
			return false
		}
		initFaulted = true
		running.MCPFailed = eval.Failed
		running.MCPToolViolations = eval.ToolViolations
		running.MCPParityMismatch = eval.ParityMismatch
		_ = writeHeadlessStatusDir(supDir, statusBase, running)
		if len(eval.Failed) > 0 && len(eval.ToolViolations) == 0 && eval.ParityMismatch == nil {
			fmt.Fprintf(stderr, "%s: child (pid %d) failed MCP server init: %s\n", HeadlessSupervisorVerb, pid, formatFailedMCP(eval.Failed))
		} else {
			fmt.Fprintf(stderr, "%s: child (pid %d) failed MCP init policy: %s\n", HeadlessSupervisorVerb, pid, formatInitEvalFault(pol.ExpectKind, eval))
		}
		if !childExited && !fromDriverGate {
			stopChild()
		}
		return true
	}

	checkDriverInit := func(init harness.HeadlessInit, fromDriverGate bool) bool {
		if initChecked {
			return initFaulted
		}
		initChecked = true
		return applyInitEval(evalMandatoryInitPolicy(pol, init), fromDriverGate)
	}

	checkStreamInit := func() bool {
		if initChecked {
			return initFaulted
		}
		hl := harness.HeadlessFor(normalizeHarness(pol.Harness))
		if hl == nil {
			initChecked = true
			return false
		}
		init := hl.ReadInit(stdout)
		if !init.Observed {
			return false
		}
		initChecked = true
		return applyInitEval(evalInitPolicy(pol, init), false)
	}

	recordExitIfReady := func() {
		if exitRecorded || !childExited || !driverFinished {
			return
		}
		if graceTimer != nil {
			graceTimer.Stop()
			graceCh = nil
		}
		if driverHL != nil {
			if !initChecked && pol.active() && !stopRequested && driverErr == nil {
				checkDriverInit(driverHL.ReadInit(stdout), false)
				cleanDriverExit = false
			}
		} else {
			checkStreamInit()
		}
		finalCode := childCode
		if driverHL != nil {
			switch {
			case cleanDriverExit && nudgeSent && !stopRequested && !initFaulted &&
				(finalCode == 128+int(syscall.SIGINT) || finalCode == 128+int(syscall.SIGTERM)):
				finalCode = 0
			case (driverErr != nil || initFaulted) && finalCode == 0:
				finalCode = 1
			}
		}
		end = running
		end.Exited, end.Code, end.At = true, finalCode, time.Now()
		exitRecorded = true
		drainControlOnEnd()
		if err := writeHeadlessStatusDir(supDir, statusBase, end); err != nil {
			fmt.Fprintf(stderr, "%s: %v\n", HeadlessSupervisorVerb, err)
		}
	}

	for {
		select {
		case req := <-initCheckCh:
			if checkDriverInit(req.init, true) {
				req.reply <- errInitPolicyFailed
			} else {
				req.reply <- nil
			}
		case ack := <-inFlightReplyCh:
			if inFlight != nil && ctlDir != nil {
				_ = writeControlAck(ctlDir, inFlight.id, ack)
				_ = ctlDir.Remove(inFlight.reqName)
			}
			inFlight = nil
			inFlightReplyCh = nil
			dispatchNextControlReq(true)
		case <-ctlTickCh:
			if driverFinished || childExited || !termAt.IsZero() {
				skipID := ""
				if inFlight != nil {
					skipID = inFlight.id
				}
				sweepEndedControlReqs(ctlDir, skipID)
			} else {
				dispatchNextControlReq(false)
			}
		case code := <-done:
			done = nil
			childExited = true
			childCode = code
			recordExitIfReady()
		case err := <-driverDone:
			driverDone = nil
			driverFinished = true
			driverErr = err
			closeChildStdin()
			drainControlOnEnd()
			if err == nil && !initChecked && pol.active() && !stopRequested {
				checkDriverInit(driverHL.ReadInit(stdout), true)
			}
			if err == nil && !initFaulted && !stopRequested {
				cleanDriverExit = true
				if !childExited {
					graceTimer = time.NewTimer(driverExitGrace)
					graceCh = graceTimer.C
				}
			} else if !childExited {
				stopChild()
			}
			recordExitIfReady()
		case <-graceCh:
			graceCh = nil
			if !childExited {
				nudgeSent = true
				_ = syscall.Kill(pid, syscall.SIGINT)
				if termAt.IsZero() {
					termAt = time.Now()
				}
			}
		case <-tick.C:
			if !childExited && driverHL == nil {
				checkStreamInit()
			}
		}
		if exitRecorded && !groupMembers(pid) {
			// The whole group is gone, by an observation that succeeded
			// (groupMembers is true for a group that could not be
			// observed): only now is the launch quiet.
			drainControlOnEnd()
			cleanupTmp()
			end.Quiet = true
			if err := writeHeadlessStatusDir(supDir, statusBase, end); err != nil {
				fmt.Fprintf(stderr, "%s: %v\n", HeadlessSupervisorVerb, err)
			}
			return 0
		}
		if now := time.Now(); now.Sub(lastBeat) >= beat {
			_ = supDir.Touch(aliveBase, 0o600)
			lastBeat = now
		}
		if termAt.IsZero() {
			if ok, err := supDir.ExistsNoFollow(stopBase); err == nil && ok {
				stopRequested = true
				stopChild()
			}
		} else if time.Since(termAt) >= killGrace {
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	}
}

// exitCode is a finished command's exit code: 128 plus the signal for one a
// signal ended.
func exitCode(err error, ps *os.ProcessState) int {
	if err == nil || ps == nil {
		if err != nil {
			return 1
		}
		return 0
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return ps.ExitCode()
}
