package form

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ErrNotLinuxProcStat refuses a string that is not a valid single-line Linux
// /proc/<pid>/stat record.
var ErrNotLinuxProcStat = errors.New("want single-line Linux /proc/<pid>/stat record")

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

func init() {
	Register[LinuxProcStatRecord]()
}
