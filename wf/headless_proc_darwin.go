//go:build darwin

package wf

import (
	"os"
	"strings"
	"syscall"

	"github.com/alepar/super/form"
	"github.com/alepar/super/harness"
	"golang.org/x/sys/unix"
)

// headlessGroupVerified: the supervisor lists a process group through
// sysctl kern.proc.pgrp.
var headlessGroupVerified = true // a var: a test seam

// darwinSZOMB is XNU's p_stat of a zombie (bsd/sys/proc.h).
const darwinSZOMB = 5

// procStart is not read on macOS.
func procStart(int) uint64 { return 0 }

// procLive reports whether pid runs; a reused pid is not told apart.
func procLive(pid int, _ uint64) bool { return pid > 0 && syscall.Kill(pid, 0) == nil }

// sandboxedOS reports the per-command sandbox this process runs inside on
// macOS, "" when none is detected. Pure-Go probe (no CGO): inspects the
// Seatbelt and App Sandbox environment markers set by macOS sandboxes.
func sandboxedOS() string {
	return darwinSandboxed(os.Getenv)
}

func darwinSandboxed(getenv func(string) string) string {
	if sb := strings.TrimSpace(getenv("CODEX_SANDBOX")); sb != "" {
		return sb
	}
	if net := strings.TrimSpace(getenv("CODEX_SANDBOX_NETWORK_DISABLED")); net != "" && net != "0" {
		return "seatbelt"
	}
	if strings.TrimSpace(getenv("APP_SANDBOX_CONTAINER_ID")) != "" {
		return "app-sandbox"
	}
	return ""
}

// listGroupOS reports, from the kernel's list of process group pgid, whether
// a process other than its leader belongs to it. A zombie is no member: it
// runs nothing. ok is false when the list could not be read: nothing was
// observed.
func listGroupOS(pgid int) (members, ok bool) {
	kps, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
	if err != nil {
		return false, false
	}
	for _, kp := range kps {
		if int(kp.Proc.P_pid) != pgid && kp.Proc.P_stat != darwinSZOMB {
			return true, true
		}
	}
	return false, true
}

func darwinStartMicros(kp unix.KinfoProc) uint64 {
	if kp.Proc.P_starttime.Sec < 0 || kp.Proc.P_starttime.Usec < 0 {
		return 0
	}
	return uint64(kp.Proc.P_starttime.Sec)*1_000_000 + uint64(kp.Proc.P_starttime.Usec)
}

// listLiveProcsOS snapshots every live non-zombie process from sysctl kern.proc.all.
func listLiveProcsOS() ([]harness.SupervisedProc, bool) {
	kps, err := unix.SysctlKinfoProcSlice("kern.proc.all")
	if err != nil {
		return nil, false
	}
	procs := make([]harness.SupervisedProc, 0, len(kps))
	for _, kp := range kps {
		if kp.Proc.P_stat == darwinSZOMB || kp.Proc.P_pid <= 0 {
			continue
		}
		procs = append(procs, harness.SupervisedProc{
			Pid:   int(kp.Proc.P_pid),
			Ppid:  int(kp.Eproc.Ppid),
			Pgrp:  int(kp.Eproc.Pgid),
			Start: darwinStartMicros(kp),
		})
	}
	return procs, true
}

// procExeOS resolves the executable path of live non-zombie process (pid, start)
// via sysctl kern.procargs2, querying only same-UID processes, discarding argv
// and environment bytes after exec_path, and verifying the process start
// generation before and after lookup so PID reuse cannot attach another
// process's executable identity.
func procExeOS(pid int, start uint64) (string, bool) {
	if pid <= 0 || start == 0 {
		return "", false
	}
	kpBefore, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil || kpBefore == nil || kpBefore.Proc.P_stat == darwinSZOMB || int(kpBefore.Proc.P_pid) != pid {
		return "", false
	}
	if darwinStartMicros(*kpBefore) != start {
		return "", false
	}
	if uid := os.Getuid(); uid >= 0 && int(kpBefore.Eproc.Ucred.Uid) != uid && int(kpBefore.Eproc.Pcred.P_ruid) != uid {
		return "", false
	}
	raw, err := unix.SysctlRaw("kern.procargs2", pid)
	defer clear(raw)
	if err != nil || len(raw) == 0 {
		return "", false
	}
	exe, err := form.ParseDarwinProcArgs2ExecPath(raw)
	if err != nil {
		return "", false
	}
	kpAfter, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil || kpAfter == nil || kpAfter.Proc.P_stat == darwinSZOMB || int(kpAfter.Proc.P_pid) != pid {
		return "", false
	}
	if darwinStartMicros(*kpAfter) != start {
		return "", false
	}
	return exe, true
}
