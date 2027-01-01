package form

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ErrNotLinuxProcStat refuses a string that is not a valid single-line Linux
// /proc/<pid>/stat record.
var ErrNotLinuxProcStat = errors.New("want single-line Linux /proc/<pid>/stat record")

// ErrNotLinuxProcExe refuses a string that is not a valid single-line absolute
// Linux /proc/<pid>/exe symlink target.
var ErrNotLinuxProcExe = errors.New("want single-line absolute Linux /proc/<pid>/exe target")

// ErrNotDarwinProcArgs2 refuses a byte slice that does not start with a valid
// Darwin sysctl kern.procargs2 argc header and NUL-terminated absolute exec_path.
var ErrNotDarwinProcArgs2 = errors.New("want Darwin kern.procargs2 record with absolute exec_path")

const linuxProcExeDeletedSuffix = " (deleted)"

// LinuxProcStat holds the parsed process ancestry and lifecycle fields from one
// Linux /proc/<pid>/stat record.
type LinuxProcStat struct {
	Pid       int
	Comm      string
	State     byte
	Ppid      int
	Pgrp      int
	StartTime uint64
}

// LinuxProcStatRecord is the registered form grammar for a single-line Linux
// /proc/<pid>/stat record.
type LinuxProcStatRecord struct{}

func (LinuxProcStatRecord) Name() string { return "linux-proc-stat" }
func (LinuxProcStatRecord) Samples() []string {
	return []string{
		FormatLinuxProcStat(LinuxProcStat{Pid: 1, Comm: "systemd", State: 'S', Ppid: 0, Pgrp: 1, StartTime: 2}),
		FormatLinuxProcStat(LinuxProcStat{Pid: 4242, Comm: "codex (worker 1)", State: 'R', Ppid: 100, Pgrp: 4242, StartTime: 987654321}),
	}
}
func (LinuxProcStatRecord) Check(s string) error {
	_, err := ParseLinuxProcStat(s)
	return err
}

func isUnsignedASCIIInt(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isSignedASCIIInt(s string) bool {
	if len(s) == 0 {
		return false
	}
	if s[0] == '-' {
		return len(s) > 1 && isUnsignedASCIIInt(s[1:])
	}
	return isUnsignedASCIIInt(s)
}

func isLinuxProcStateByte(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

// FormatLinuxProcStat formats st as a canonical 22-field /proc/<pid>/stat
// record (zeros for unused intermediate numeric fields 6..21) that round-trips
// through ParseLinuxProcStat.
func FormatLinuxProcStat(st LinuxProcStat) string {
	return fmt.Sprintf("%d (%s) %c %d %d 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 %d",
		st.Pid, st.Comm, st.State, st.Ppid, st.Pgrp, st.StartTime)
}

// ParseLinuxProcStat parses a single-line Linux /proc/<pid>/stat record
// (accepting an optional single trailing '\n').
func ParseLinuxProcStat(raw string) (LinuxProcStat, error) {
	line := strings.TrimSuffix(raw, "\n")
	if line == "" {
		return LinuxProcStat{}, fmt.Errorf("%w: empty input", ErrNotLinuxProcStat)
	}
	if strings.IndexAny(line, "\r\n\x00") >= 0 {
		return LinuxProcStat{}, fmt.Errorf("%w: multi-line or NUL byte", ErrNotLinuxProcStat)
	}
	openIdx := strings.IndexByte(line, '(')
	if openIdx < 2 || line[openIdx-1] != ' ' {
		return LinuxProcStat{}, fmt.Errorf("%w: missing '<pid> (' header", ErrNotLinuxProcStat)
	}
	pidRaw := line[:openIdx-1]
	if !isUnsignedASCIIInt(pidRaw) {
		return LinuxProcStat{}, fmt.Errorf("%w: invalid pid %q", ErrNotLinuxProcStat, pidRaw)
	}
	pid, err := strconv.Atoi(pidRaw)
	if err != nil || pid <= 0 {
		return LinuxProcStat{}, fmt.Errorf("%w: non-positive pid %q", ErrNotLinuxProcStat, pidRaw)
	}

	closeIdx := strings.LastIndexByte(line, ')')
	if closeIdx <= openIdx {
		return LinuxProcStat{}, fmt.Errorf("%w: missing closing ')' for comm", ErrNotLinuxProcStat)
	}
	comm := line[openIdx+1 : closeIdx]
	if closeIdx+2 >= len(line) || line[closeIdx+1] != ' ' {
		return LinuxProcStat{}, fmt.Errorf("%w: missing fields after comm", ErrNotLinuxProcStat)
	}

	fields := strings.Split(line[closeIdx+2:], " ")
	if len(fields) < 20 {
		return LinuxProcStat{}, fmt.Errorf("%w: got %d post-comm fields, want >= 20", ErrNotLinuxProcStat, len(fields))
	}
	if len(fields[0]) != 1 || !isLinuxProcStateByte(fields[0][0]) {
		return LinuxProcStat{}, fmt.Errorf("%w: invalid state %q", ErrNotLinuxProcStat, fields[0])
	}
	state := fields[0][0]

	if !isUnsignedASCIIInt(fields[1]) {
		return LinuxProcStat{}, fmt.Errorf("%w: invalid ppid %q", ErrNotLinuxProcStat, fields[1])
	}
	ppid, err := strconv.Atoi(fields[1])
	if err != nil || ppid < 0 {
		return LinuxProcStat{}, fmt.Errorf("%w: invalid ppid %q", ErrNotLinuxProcStat, fields[1])
	}

	if !isUnsignedASCIIInt(fields[2]) {
		return LinuxProcStat{}, fmt.Errorf("%w: invalid pgrp %q", ErrNotLinuxProcStat, fields[2])
	}
	pgrp, err := strconv.Atoi(fields[2])
	if err != nil || pgrp < 0 {
		return LinuxProcStat{}, fmt.Errorf("%w: invalid pgrp %q", ErrNotLinuxProcStat, fields[2])
	}

	for i := 3; i < len(fields); i++ {
		if i == 19 {
			continue
		}
		if !isSignedASCIIInt(fields[i]) {
			return LinuxProcStat{}, fmt.Errorf("%w: non-integer field[%d] %q", ErrNotLinuxProcStat, i+3, fields[i])
		}
	}

	if !isUnsignedASCIIInt(fields[19]) {
		return LinuxProcStat{}, fmt.Errorf("%w: invalid starttime %q", ErrNotLinuxProcStat, fields[19])
	}
	startTime, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return LinuxProcStat{}, fmt.Errorf("%w: invalid starttime %q: %v", ErrNotLinuxProcStat, fields[19], err)
	}

	return LinuxProcStat{
		Pid:       pid,
		Comm:      comm,
		State:     state,
		Ppid:      ppid,
		Pgrp:      pgrp,
		StartTime: startTime,
	}, nil
}

// LinuxProcExe holds the parsed filesystem executable path and deletion state
// from one Linux /proc/<pid>/exe readlink target.
type LinuxProcExe struct {
	Path    string
	Deleted bool
}

// LinuxProcExeRecord is the registered form grammar for a Linux
// /proc/<pid>/exe readlink target.
type LinuxProcExeRecord struct{}

func (LinuxProcExeRecord) Name() string { return "linux-proc-exe" }
func (LinuxProcExeRecord) Samples() []string {
	return []string{
		FormatLinuxProcExe(LinuxProcExe{Path: "/usr/local/bin/codex"}),
		FormatLinuxProcExe(LinuxProcExe{Path: "/opt/codex/bin/codex-code-mode-host", Deleted: true}),
	}
}
func (LinuxProcExeRecord) Check(s string) error {
	_, err := ParseLinuxProcExe(s)
	return err
}

// FormatLinuxProcExe formats st as a Linux /proc/<pid>/exe readlink target.
func FormatLinuxProcExe(st LinuxProcExe) string {
	if st.Deleted {
		return st.Path + linuxProcExeDeletedSuffix
	}
	return st.Path
}

func validateKernelExecPath(path string) error {
	if len(path) <= 1 || path[0] != '/' || path[len(path)-1] == '/' {
		return errors.New("want absolute non-directory path")
	}
	if strings.HasPrefix(path, "/memfd:") {
		return errors.New("anonymous memfd target is not a filesystem executable")
	}
	rest := path[1:]
	for {
		seg, after, hasSlash := strings.Cut(rest, "/")
		if seg == "" || seg == "." || seg == ".." {
			return errors.New("non-canonical empty or dot segment in executable path")
		}
		if !hasSlash {
			break
		}
		rest = after
	}
	return nil
}

// ParseLinuxProcExe parses one Linux /proc/<pid>/exe readlink target, stripping
// the kernel's " (deleted)" suffix when the on-disk inode was unlinked while
// rejecting non-filesystem targets (such as /memfd:, memfd:, pipe:, or socket:),
// non-canonical dot/empty segments, root or directory paths, and control/newline/NUL bytes.
func ParseLinuxProcExe(raw string) (LinuxProcExe, error) {
	if raw == "" {
		return LinuxProcExe{}, fmt.Errorf("%w: empty input", ErrNotLinuxProcExe)
	}
	if strings.IndexAny(raw, "\r\n\x00") >= 0 {
		return LinuxProcExe{}, fmt.Errorf("%w: multi-line or NUL byte", ErrNotLinuxProcExe)
	}
	path, deleted := strings.CutSuffix(raw, linuxProcExeDeletedSuffix)
	if err := validateKernelExecPath(path); err != nil {
		return LinuxProcExe{}, fmt.Errorf("%w: %v", ErrNotLinuxProcExe, err)
	}
	return LinuxProcExe{
		Path:    path,
		Deleted: deleted,
	}, nil
}

// FormatDarwinProcArgs2ExecPath formats a minimal Darwin sysctl kern.procargs2
// buffer containing a 4-byte little-endian argc header (0) and NUL-terminated
// execPath.
func FormatDarwinProcArgs2ExecPath(execPath string) []byte {
	buf := make([]byte, 4+len(execPath)+1)
	binary.LittleEndian.PutUint32(buf[:4], 0)
	copy(buf[4:], execPath)
	return buf
}

// ParseDarwinProcArgs2ExecPath extracts only the first NUL-terminated absolute
// executable path following the 4-byte little-endian argc header of a Darwin
// sysctl kern.procargs2 buffer, discarding any trailing argv or environment
// bytes without inspecting or copying them.
func ParseDarwinProcArgs2ExecPath(raw []byte) (string, error) {
	if len(raw) < 6 {
		return "", fmt.Errorf("%w: truncated buffer (%d bytes)", ErrNotDarwinProcArgs2, len(raw))
	}
	argc := int32(binary.LittleEndian.Uint32(raw[:4]))
	if argc < 0 {
		return "", fmt.Errorf("%w: negative argc %d", ErrNotDarwinProcArgs2, argc)
	}
	end := bytes.IndexByte(raw[4:], 0)
	if end < 0 {
		return "", fmt.Errorf("%w: missing NUL terminator after exec_path", ErrNotDarwinProcArgs2)
	}
	execBytes := raw[4 : 4+end]
	if bytes.IndexAny(execBytes, "\r\n") >= 0 {
		return "", fmt.Errorf("%w: newline in exec_path", ErrNotDarwinProcArgs2)
	}
	execPath := string(execBytes)
	if err := validateKernelExecPath(execPath); err != nil {
		return "", fmt.Errorf("%w: %v", ErrNotDarwinProcArgs2, err)
	}
	return execPath, nil
}

func init() {
	Register[LinuxProcStatRecord]()
	Register[LinuxProcExeRecord]()
}
