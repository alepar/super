package form_test

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/alepar/super/form"
)

func TestLinuxProcStatRoundTripNestedCommZombiesAndRejections(t *testing.T) {
	cases := []struct {
		name string
		st   form.LinuxProcStat
	}{
		{
			name: "init process ppid 0",
			st: form.LinuxProcStat{
				Pid:       1,
				Comm:      "systemd",
				State:     'S',
				Ppid:      0,
				Pgrp:      1,
				StartTime: 4,
			},
		},
		{
			name: "comm with spaces and nested parentheses",
			st: form.LinuxProcStat{
				Pid:       28451,
				Comm:      "my worker (sub (2)) ) (end",
				State:     'R',
				Ppid:      1992,
				Pgrp:      28450,
				StartTime: 9876543210,
			},
		},
		{
			name: "zombie state Z and max uint64 starttime",
			st: form.LinuxProcStat{
				Pid:       65535,
				Comm:      "defunct-child",
				State:     'Z',
				Ppid:      1,
				Pgrp:      0,
				StartTime: math.MaxUint64,
			},
		},
		{
			name: "tracing stop lowercase state t",
			st: form.LinuxProcStat{
				Pid:       314,
				Comm:      "tracee",
				State:     't',
				Ppid:      300,
				Pgrp:      300,
				StartTime: 12345,
			},
		},
		{
			name: "empty comm via PR_SET_NAME",
			st: form.LinuxProcStat{
				Pid:       512,
				Comm:      "",
				State:     'S',
				Ppid:      500,
				Pgrp:      500,
				StartTime: 999,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			formatted := form.FormatLinuxProcStat(tc.st)
			got, err := form.ParseLinuxProcStat(formatted)
			if err != nil {
				t.Fatalf("ParseLinuxProcStat(%q): %v", formatted, err)
			}
			if got != tc.st {
				t.Fatalf("round-trip mismatch: got %+v, want %+v", got, tc.st)
			}

			// Single trailing newline from /proc/<pid>/stat is accepted and preserved by Of[LinuxProcStatRecord].
			withNL := formatted + "\n"
			gotNL, err := form.ParseLinuxProcStat(withNL)
			if err != nil || gotNL != tc.st {
				t.Fatalf("ParseLinuxProcStat(with trailing newline) = (%+v, %v), want %+v", gotNL, err, tc.st)
			}
			rec, err := form.Parse[form.LinuxProcStatRecord](withNL)
			if err != nil || rec.String() != withNL {
				t.Fatalf("form.Parse[LinuxProcStatRecord] = (%q, %v), want %q", rec.String(), err, withNL)
			}
		})
	}

	// Real 52-field Linux /proc/<pid>/stat line with negative tty/tpgid/nice and uint64 max rsslim.
	fullKernelLine := "4321 (bash (subshell) 1) S 4300 4321 4300 34816 -1 4194304 210 0 0 0 5 2 0 0 20 -5 1 0 77889900 14569472 912 18446744073709551615 9421000 9429000 14072800 0 0 0 65536 3686404 1266761467 1 0 0 17 3 0 0 0 0 0 9431000 9432000 9450000 14072900 14072950 14072950 14073000 0\n"
	parsedFull, err := form.ParseLinuxProcStat(fullKernelLine)
	if err != nil {
		t.Fatalf("ParseLinuxProcStat(52-field kernel line): %v", err)
	}
	wantFull := form.LinuxProcStat{
		Pid:       4321,
		Comm:      "bash (subshell) 1",
		State:     'S',
		Ppid:      4300,
		Pgrp:      4321,
		StartTime: 77889900,
	}
	if parsedFull != wantFull {
		t.Fatalf("52-field parse = %+v, want %+v", parsedFull, wantFull)
	}

	badInputs := []string{
		"",
		"\n",
		"1 (systemd) S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2\n\n",
		"1 (systemd) S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2\n2 (kthreadd) S 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"1 (multi\nline) S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"1 (cr\rhere) S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"0 (zero) S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"-5 (negpid) S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"+5 (pluspid) S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123(nospace) S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123 )reversed( S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123 (unclosed S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123 (sh)S 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123 (sh) SS 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123 (sh) 9 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123 (sh) S -1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123 (sh) S 1 -1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123 (sh) S 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 -2",
		"123 (sh) S 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0", // truncated: 19 post-comm fields (< 20)
		"123 (sh) S 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2 ",
		"123 (sh) S  1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123 (sh) S 1 1 0 0 bad 0 0 0 0 0 0 0 0 0 0 0 0 0 2",
		"123 (sh) S 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 99999999999999999999999999",
	}
	for _, raw := range badInputs {
		if got, err := form.ParseLinuxProcStat(raw); err == nil {
			t.Errorf("ParseLinuxProcStat(%q) unexpectedly succeeded: %+v", raw, got)
		} else if !errors.Is(err, form.ErrNotLinuxProcStat) {
			t.Errorf("ParseLinuxProcStat(%q) err = %v, want ErrNotLinuxProcStat", raw, err)
		}
	}
}

func TestLinuxProcExeRoundTripDeletedAndRejections(t *testing.T) {
	cases := []struct {
		name string
		exe  form.LinuxProcExe
	}{
		{
			name: "regular binary path",
			exe:  form.LinuxProcExe{Path: "/usr/local/bin/codex"},
		},
		{
			name: "path with spaces",
			exe:  form.LinuxProcExe{Path: "/opt/OpenAI Codex/bin/codex-code-mode-host"},
		},
		{
			name: "unlinked running binary with deleted suffix",
			exe:  form.LinuxProcExe{Path: "/opt/codex/packages/standalone/0.180.0/bin/codex-code-mode-host", Deleted: true},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := form.FormatLinuxProcExe(tc.exe)
			got, err := form.ParseLinuxProcExe(raw)
			if err != nil {
				t.Fatalf("ParseLinuxProcExe(%q): %v", raw, err)
			}
			if got != tc.exe {
				t.Fatalf("round-trip mismatch: got %+v, want %+v", got, tc.exe)
			}
			rec, err := form.Parse[form.LinuxProcExeRecord](raw)
			if err != nil || rec.String() != raw {
				t.Fatalf("form.Parse[LinuxProcExeRecord](%q) = (%q, %v)", raw, rec.String(), err)
			}
		})
	}

	bad := []string{
		"",
		"/",
		" (deleted)",
		"/ (deleted)",
		"/opt/codex/bin/",
		"/opt/codex/bin/ (deleted)",
		"codex-code-mode-host",
		"./codex-code-mode-host",
		"bin/codex-code-mode-host",
		"memfd:codex-jit (deleted)",
		"/memfd:codex-jit (deleted)",
		"/memfd:/../../opt/codex/bin/codex-code-mode-host (deleted)",
		"/opt/codex//bin/codex-code-mode-host",
		"/opt/codex/./bin/codex-code-mode-host",
		"/opt/codex/../bin/codex-code-mode-host",
		"pipe:[12345]",
		"socket:[67890]",
		"/opt/codex/bin/codex\n",
		"/opt/codex/bin/codex\r",
		"/opt/codex/bin/codex\x00/bin/sh",
	}
	for _, raw := range bad {
		if got, err := form.ParseLinuxProcExe(raw); err == nil {
			t.Errorf("ParseLinuxProcExe(%q) unexpectedly succeeded: %+v", raw, got)
		} else if !errors.Is(err, form.ErrNotLinuxProcExe) {
			t.Errorf("ParseLinuxProcExe(%q) err = %v, want ErrNotLinuxProcExe", raw, err)
		}
	}
}

func TestDarwinProcArgs2ExecPathExtractsOnlyExecPathAndRejectsMalformed(t *testing.T) {
	const wantPath = "/Users/alice/.codex/packages/standalone/0.180.0/bin/codex-code-mode-host"
	minimal := form.FormatDarwinProcArgs2ExecPath(wantPath)
	gotMin, err := form.ParseDarwinProcArgs2ExecPath(minimal)
	if err != nil || gotMin != wantPath {
		t.Fatalf("ParseDarwinProcArgs2ExecPath(Format) = (%q, %v), want %q", gotMin, err, wantPath)
	}

	// Build a full XNU kern.procargs2 layout: int32 argc + exec_path + NUL padding + argv + envp.
	const sentinelEnv = "FAKE_ENV_MARKER_DO_NOT_PARSE=synthetic_value"
	var full []byte
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], 3)
	full = append(full, hdr[:]...)
	full = append(full, wantPath...)
	full = append(full, 0, 0, 0, 0) // NUL terminator + alignment padding
	full = append(full, "codex-code-mode-host\x00--listen\x00grpc+stdio://\x00"...)
	full = append(full, sentinelEnv+"\x00HOME=/Users/alice\x00"...)

	gotFull, err := form.ParseDarwinProcArgs2ExecPath(full)
	if err != nil || gotFull != wantPath {
		t.Fatalf("ParseDarwinProcArgs2ExecPath(full) = (%q, %v), want %q", gotFull, err, wantPath)
	}

	negArgc := make([]byte, 4+len(wantPath)+1)
	negArgc[0], negArgc[1], negArgc[2], negArgc[3] = 0xff, 0xff, 0xff, 0xff
	copy(negArgc[4:], wantPath)

	noNul := make([]byte, 4+len(wantPath))
	binary.LittleEndian.PutUint32(noNul[:4], 1)
	copy(noNul[4:], wantPath)

	withNewlineAndEnv := append(form.FormatDarwinProcArgs2ExecPath("/opt/codex/\n/codex"), sentinelEnv+"\x00"...)

	bad := []struct {
		name string
		raw  []byte
	}{
		{"empty", nil},
		{"too_short_5_bytes", []byte{0, 0, 0, 0, '/'}},
		{"negative_argc", negArgc},
		{"missing_nul", noNul},
		{"relative_path", form.FormatDarwinProcArgs2ExecPath("codex-code-mode-host")},
		{"root_only", form.FormatDarwinProcArgs2ExecPath("/")},
		{"trailing_slash_dir", form.FormatDarwinProcArgs2ExecPath("/opt/codex/bin/")},
		{"memfd_prefix", form.FormatDarwinProcArgs2ExecPath("/memfd:jit")},
		{"double_slash", form.FormatDarwinProcArgs2ExecPath("/opt//codex/bin/codex")},
		{"dot_segment", form.FormatDarwinProcArgs2ExecPath("/opt/./codex/bin/codex")},
		{"dotdot_segment", form.FormatDarwinProcArgs2ExecPath("/opt/codex/../bin/codex")},
		{"newline_in_path", withNewlineAndEnv},
		{"cr_in_path", form.FormatDarwinProcArgs2ExecPath("/opt/codex/\r/codex")},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			got, err := form.ParseDarwinProcArgs2ExecPath(tc.raw)
			if err == nil {
				t.Fatalf("ParseDarwinProcArgs2ExecPath(%s) unexpectedly succeeded: %q", tc.name, got)
			}
			if !errors.Is(err, form.ErrNotDarwinProcArgs2) {
				t.Fatalf("ParseDarwinProcArgs2ExecPath(%s) err = %v, want ErrNotDarwinProcArgs2", tc.name, err)
			}
			if got != "" {
				t.Fatalf("expected empty path on error, got %q", got)
			}
		})
	}
}
