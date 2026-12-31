package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeTempLines(t *testing.T, lines ...string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "stream.jsonl")
	body := strings.Join(lines, "\n")
	if len(lines) > 0 {
		body += "\n"
	}
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestHeadlessClaudeReadActivity(t *testing.T) {
	hl := HeadlessFor("claude")
	cases := []struct {
		name  string
		lines []string
		want  TurnActivity
	}{
		{
			name: "empty file",
			want: ActivityUnknown,
		},
		{
			name:  "init alone is setup not model turn",
			lines: []string{`{"type":"system","subtype":"init","session_id":"s1"}`},
			want:  ActivityUnknown,
		},
		{
			name: "streaming model tokens",
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"s1"}`,
				`{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"hi"}}}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "open tool_use is tool activity",
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"s1"}`,
				`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"tu1","name":"Bash","input":{"command":"go test ./..."}}]}}`,
			},
			want: ActivityTool,
		},
		{
			name: "parallel tool_use with one remaining stays tool activity",
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"s1"}`,
				`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"tu1","name":"Bash"},{"type":"tool_use","id":"tu2","name":"Read"}]}}`,
				`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu2","content":"ok"}]}}`,
			},
			want: ActivityTool,
		},
		{
			name: "all tool_results returned resumes model turn",
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"s1"}`,
				`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"tu1","name":"Bash"}]}}`,
				`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu1","content":"ok"}]}}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "server_tool_use stays model turn",
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"s1"}`,
				`{"type":"assistant","message":{"role":"assistant","content":[{"type":"server_tool_use","id":"srv1","name":"web_search"}]}}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "background task_started and task_progress stay tool until notification",
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"s1"}`,
				`{"type":"system","subtype":"task_started","task_id":"bg1"}`,
				`{"type":"system","subtype":"task_progress","task_id":"bg1","last_tool_name":"Bash"}`,
			},
			want: ActivityTool,
		},
		{
			name: "task_notification returns to model turn",
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"s1"}`,
				`{"type":"system","subtype":"task_started","task_id":"bg1"}`,
				`{"type":"system","subtype":"task_notification","task_id":"bg1"}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "string user content is model turn",
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"s1"}`,
				`{"type":"user","message":{"role":"user","content":"start work"}}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "result ends stream",
			lines: []string{
				`{"type":"system","subtype":"init","session_id":"s1"}`,
				`{"type":"result","subtype":"success","is_error":false}`,
			},
			want: ActivityEnded,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := writeTempLines(t, tc.lines...)
			if got := hl.ReadActivity(p); got != tc.want {
				t.Fatalf("ReadActivity = %v, want %v", got, tc.want)
			}
		})
	}
	if got := hl.ReadActivity(filepath.Join(t.TempDir(), "missing.jsonl")); got != ActivityUnknown {
		t.Fatalf("missing file ReadActivity = %v, want unknown", got)
	}
}

func TestHeadlessCodexReadActivity(t *testing.T) {
	hl := HeadlessFor("codex")
	cases := []struct {
		name  string
		lines []string
		want  TurnActivity
	}{
		{
			name: "empty",
			want: ActivityUnknown,
		},
		{
			name: "thread started before turn started is unknown",
			lines: []string{
				`{"type":"thread.init","model":"gpt-6.2-sol"}`,
				`{"type":"thread.started","thread_id":"th-ephemeral-1"}`,
			},
			want: ActivityUnknown,
		},
		{
			name: "turn started is model turn",
			lines: []string{
				`{"type":"thread.started","thread_id":"th-ephemeral-1"}`,
				`{"type":"turn.started"}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "reasoning and agent_message items stay model turn",
			lines: []string{
				`{"type":"thread.started","thread_id":"th-1"}`,
				`{"type":"turn.started"}`,
				`{"type":"item.started","item":{"id":"r1","type":"reasoning"}}`,
				`{"type":"item.started","item":{"id":"m1","type":"agent_message"}}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "open command_execution is tool activity",
			lines: []string{
				`{"type":"thread.started","thread_id":"th-1"}`,
				`{"type":"turn.started"}`,
				`{"type":"item.started","item":{"id":"cmd1","type":"command_execution","command":"go test ./..."}}`,
			},
			want: ActivityTool,
		},
		{
			name: "open mcp_tool_call is tool activity",
			lines: []string{
				`{"type":"turn.started"}`,
				`{"type":"item.started","item":{"id":"mcp1","type":"mcp_tool_call","server":"docs","tool":"search"}}`,
			},
			want: ActivityTool,
		},
		{
			name: "parallel tool items stay tool until all completed",
			lines: []string{
				`{"type":"turn.started"}`,
				`{"type":"item.started","item":{"id":"cmd1","type":"command_execution"}}`,
				`{"type":"item.started","item":{"id":"fc1","type":"file_change"}}`,
				`{"type":"item.completed","item":{"id":"fc1","type":"file_change"}}`,
			},
			want: ActivityTool,
		},
		{
			name: "completed command_execution returns to model turn",
			lines: []string{
				`{"type":"turn.started"}`,
				`{"type":"item.started","item":{"id":"cmd1","type":"command_execution"}}`,
				`{"type":"item.updated","item":{"id":"cmd1","type":"command_execution"}}`,
				`{"type":"item.completed","item":{"id":"cmd1","type":"command_execution"}}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "turn completed ends stream",
			lines: []string{
				`{"type":"turn.started"}`,
				`{"type":"turn.completed"}`,
			},
			want: ActivityEnded,
		},
		{
			name: "turn failed ends stream",
			lines: []string{
				`{"type":"turn.started"}`,
				`{"type":"turn.failed","error":{"message":"boom"}}`,
			},
			want: ActivityEnded,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := writeTempLines(t, tc.lines...)
			if got := hl.ReadActivity(p); got != tc.want {
				t.Fatalf("ReadActivity = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestHeadlessAgyReadActivity(t *testing.T) {
	hl := HeadlessFor("agy")
	cases := []struct {
		name  string
		lines []string
		want  TurnActivity
	}{
		{
			name: "empty",
			want: ActivityUnknown,
		},
		{
			name:  "init alone is setup not model turn",
			lines: []string{`{"event":"init","conversation_id":"c1"}`},
			want:  ActivityUnknown,
		},
		{
			name: "checkpoint step alone is setup not model turn",
			lines: []string{
				`{"event":"init","conversation_id":"c1"}`,
				`{"event":"step_update","step_update":{"step_index":0,"state":"DONE","step_type":"checkpoint"}}`,
			},
			want: ActivityUnknown,
		},
		{
			name: "user_input step starts model turn",
			lines: []string{
				`{"event":"init","conversation_id":"c1"}`,
				`{"event":"step_update","step_update":{"step_index":1,"state":"DONE","step_type":"user_input"}}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "active tool step is tool activity",
			lines: []string{
				`{"event":"init","conversation_id":"c1"}`,
				`{"event":"step_update","step_update":{"step_index":4,"state":"ACTIVE","step_type":"tool","tool_name":"run_command"}}`,
			},
			want: ActivityTool,
		},
		{
			name: "parallel tool steps stay tool until all DONE",
			lines: []string{
				`{"event":"init","conversation_id":"c1"}`,
				`{"event":"step_update","step_update":{"step_index":4,"state":"ACTIVE","step_type":"tool","tool_name":"run_command"}}`,
				`{"event":"step_update","step_update":{"step_index":5,"state":"ACTIVE","step_type":"tool","tool_name":"read_file"}}`,
				`{"event":"step_update","step_update":{"step_index":5,"state":"DONE","step_type":"tool","tool_name":"read_file"}}`,
			},
			want: ActivityTool,
		},
		{
			name: "completed tool returns to model turn",
			lines: []string{
				`{"event":"init","conversation_id":"c1"}`,
				`{"event":"step_update","step_update":{"step_index":4,"state":"ACTIVE","step_type":"tool","tool_name":"run_command"}}`,
				`{"event":"step_update","step_update":{"step_index":4,"state":"DONE","step_type":"tool","tool_name":"run_command"}}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "active agent_response is model turn",
			lines: []string{
				`{"event":"init","conversation_id":"c1"}`,
				`{"event":"step_update","step_update":{"step_index":5,"state":"ACTIVE","step_type":"agent_response","text_delta":"thinking"}}`,
			},
			want: ActivityModelTurn,
		},
		{
			name: "result ends stream",
			lines: []string{
				`{"event":"init","conversation_id":"c1"}`,
				`{"event":"result","result":{"status":"SUCCESS"}}`,
			},
			want: ActivityEnded,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := writeTempLines(t, tc.lines...)
			if got := hl.ReadActivity(p); got != tc.want {
				t.Fatalf("ReadActivity = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNativeTranscriptTurnActivity(t *testing.T) {
	t.Run("claude fixtures", func(t *testing.T) {
		tr := For("claude").Transcripts()
		if got := tr.TurnActivity(filepath.Join("testdata", "ended", "claude-mid-tool-use.jsonl")); got != ActivityTool {
			t.Fatalf("claude-mid-tool-use = %v, want tool", got)
		}
		if got := tr.TurnActivity(filepath.Join("testdata", "ended", "claude-mid-tool-result.jsonl")); got != ActivityModelTurn {
			t.Fatalf("claude-mid-tool-result = %v, want model", got)
		}
		if got := tr.TurnActivity(filepath.Join("testdata", "ended", "claude-handback.jsonl")); got != ActivityEnded {
			t.Fatalf("claude-handback = %v, want ended", got)
		}
		if got := tr.TurnActivity(filepath.Join("testdata", "ended", "claude-resumed-after-handback.jsonl")); got != ActivityModelTurn {
			t.Fatalf("claude-resumed-after-handback = %v, want model", got)
		}
		multiChunk := writeTempLines(t,
			`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"thinking","thinking":"plan"}]}}`,
			`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"text","text":"running"}]}}`,
			`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"tu1","name":"Bash"}]}}`,
			`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu1","content":"ok"}]}}`,
		)
		if got := tr.TurnActivity(multiChunk); got != ActivityModelTurn {
			t.Fatalf("claude multi-chunk thinking+text+tool_use after tool_result = %v, want model", got)
		}
		p := writeTempLines(t, `{"type":"user","message":{"role":"user","content":"initial prompt"}}`)
		if got := tr.TurnActivity(p); got != ActivityModelTurn {
			t.Fatalf("claude string user prompt = %v, want model", got)
		}
		setupOnly := writeTempLines(t,
			`{"type":"file-history-snapshot","messageId":"m1"}`,
			`{"type":"queue-operation","operation":"enqueue"}`,
			`{"type":"attachment"}`,
			`{"type":"system","subtype":"init","session_id":"s1"}`,
		)
		if got := tr.TurnActivity(setupOnly); got != ActivityUnknown {
			t.Fatalf("claude setup-only transcript = %v, want unknown", got)
		}
	})

	t.Run("codex fixtures", func(t *testing.T) {
		tr := For("codex").Transcripts()
		if got := tr.TurnActivity(filepath.Join("testdata", "ended", "codex-killed-mid-turn.jsonl")); got != ActivityModelTurn {
			t.Fatalf("codex-killed-mid-turn = %v, want model", got)
		}
		if got := tr.TurnActivity(filepath.Join("testdata", "ended", "codex-task-complete.jsonl")); got != ActivityEnded {
			t.Fatalf("codex-task-complete = %v, want ended", got)
		}
		metaOnly := writeTempLines(t,
			`{"type":"session_meta","payload":{"id":"session"}}`,
			`{"type":"turn_context","payload":{"cwd":"/work"}}`,
			`{"type":"event_msg","payload":{"type":"context_compacted"}}`,
		)
		if got := tr.TurnActivity(metaOnly); got != ActivityUnknown {
			t.Fatalf("codex header/setup-only rollout = %v, want unknown", got)
		}
		openCall := writeTempLines(t,
			`{"type":"event_msg","payload":{"type":"task_started"}}`,
			`{"type":"response_item","payload":{"type":"custom_tool_call","call_id":"c1","name":"exec","input":"go test ./..."}}`,
		)
		if got := tr.TurnActivity(openCall); got != ActivityTool {
			t.Fatalf("codex open custom_tool_call = %v, want tool", got)
		}
		closedCall := writeTempLines(t,
			`{"type":"event_msg","payload":{"type":"task_started"}}`,
			`{"type":"response_item","payload":{"type":"custom_tool_call","call_id":"c1","name":"exec","input":"go test ./..."}}`,
			`{"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"c1","output":"ok"}}`,
		)
		if got := tr.TurnActivity(closedCall); got != ActivityModelTurn {
			t.Fatalf("codex closed custom_tool_call = %v, want model", got)
		}
	})

	t.Run("agy foreground tool and background task", func(t *testing.T) {
		tr := For("agy").Transcripts()
		fgTool := writeTempLines(t,
			`{"step_index":0,"source":"USER","type":"USER_INPUT","status":"DONE","content":"go"}`,
			`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"go test ./..."}}]}`,
		)
		if got := tr.TurnActivity(fgTool); got != ActivityTool {
			t.Fatalf("agy foreground tool = %v, want tool", got)
		}
		afterTool := writeTempLines(t,
			`{"step_index":0,"source":"USER","type":"USER_INPUT","status":"DONE","content":"go"}`,
			`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"go test ./..."}}]}`,
			`{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","content":"ok"}`,
		)
		if got := tr.TurnActivity(afterTool); got != ActivityModelTurn {
			t.Fatalf("agy after tool = %v, want model", got)
		}
		if got := tr.TurnActivity(filepath.Join("testdata", "agy", "edge", "running-far-back.jsonl")); got != ActivityTool {
			t.Fatalf("agy running-far-back = %v, want tool", got)
		}
		setupOnly := writeTempLines(t,
			`{"step_index":0,"source":"SYSTEM_SDK","type":"SYSTEM_MESSAGE","status":"DONE","content":"sdk bootstrap"}`,
			`{"step_index":1,"source":"SYSTEM","type":"CHECKPOINT","status":"DONE","content":""}`,
		)
		if got := tr.TurnActivity(setupOnly); got != ActivityUnknown {
			t.Fatalf("agy setup-only transcript = %v, want unknown", got)
		}
	})

	t.Run("pi fixtures", func(t *testing.T) {
		tr := For("pi").Transcripts()
		if got := tr.TurnActivity(filepath.Join("testdata", "ended", "pi-aborted.jsonl")); got != ActivityEnded {
			t.Fatalf("pi-aborted = %v, want ended", got)
		}
		if got := tr.TurnActivity(filepath.Join("testdata", "ended", "pi-length-recovery.jsonl")); got != ActivityTool {
			t.Fatalf("pi-length-recovery (trailing toolCall) = %v, want tool", got)
		}
		setupOnly := writeTempLines(t,
			`{"type":"session","version":3,"id":"s1"}`,
			`{"type":"model_change","provider":"anthropic","modelId":"claude"}`,
			`{"type":"thinking_level_change","thinkingLevel":"high"}`,
			`{"type":"label","label":"init"}`,
		)
		if got := tr.TurnActivity(setupOnly); got != ActivityUnknown {
			t.Fatalf("pi header/setup-only session = %v, want unknown", got)
		}
		resolved := writeTempLines(t,
			`{"type":"session","version":3,"id":"s1"}`,
			`{"type":"message","id":"a1","message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"go test"}}]}}`,
			`{"type":"message","id":"tr1","message":{"role":"toolResult","toolCallId":"c1","content":[{"type":"text","text":"ok"}]}}`,
		)
		if got := tr.TurnActivity(resolved); got != ActivityModelTurn {
			t.Fatalf("pi after toolResult = %v, want model", got)
		}
	})

	t.Run("hermes fixtures", func(t *testing.T) {
		tr := For("hermes").Transcripts()
		if got := tr.TurnActivity(filepath.Join("testdata", "hermes", "task-midrun.log")); got != ActivityModelTurn {
			t.Fatalf("hermes task-midrun = %v, want model", got)
		}
		if got := tr.TurnActivity(filepath.Join("testdata", "hermes", "task-ended.log")); got != ActivityEnded {
			t.Fatalf("hermes task-ended = %v, want ended", got)
		}
		if got := tr.TurnActivity(filepath.Join("testdata", "hermes", "task-failed-turn.log")); got != ActivityEnded {
			t.Fatalf("hermes task-failed-turn = %v, want ended", got)
		}
		openTool := writeTempLines(t,
			`=== Hermes subagent live transcript ===`,
			`00:00:01 user     | kickoff: do work`,
			`00:00:02 tool     | -> terminal(go test ./...)`,
		)
		if got := tr.TurnActivity(openTool); got != ActivityTool {
			t.Fatalf("hermes open tool = %v, want tool", got)
		}
		setupOnly := writeTempLines(t,
			`=== Hermes subagent live transcript ===`,
			`delegation: deleg_1   task: 0`,
			`started: 2026-12-26T18:00:00Z`,
			`========================================`,
			`00:00:00 meta     | initialized`,
		)
		if got := tr.TurnActivity(setupOnly); got != ActivityUnknown {
			t.Fatalf("hermes header/meta-only transcript = %v, want unknown", got)
		}
	})

	t.Run("opencode and generic have no transcript reader", func(t *testing.T) {
		if For("opencode").Transcripts() != nil {
			t.Fatal("opencode unexpectedly has a TranscriptReader")
		}
		if For("generic").Transcripts() != nil {
			t.Fatal("generic unexpectedly has a TranscriptReader")
		}
	})
}

func TestCodexAppServerDeltaTouchesStreamMtime(t *testing.T) {
	origInterval := codexDeltaTouchInterval
	codexDeltaTouchInterval = 5 * time.Millisecond
	t.Cleanup(func() { codexDeltaTouchInterval = origInterval })

	streamPath := filepath.Join(t.TempDir(), "codex.stdout")
	streamFile, err := os.OpenFile(streamPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer streamFile.Close()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	cfgBytes, _ := json.Marshal(codexAppServerConfig{
		Mode: "start",
		Cwd:  t.TempDir(),
	})

	serverDone := make(chan error, 1)
	go func() {
		defer outW.Close()
		dec := json.NewDecoder(inR)
		enc := json.NewEncoder(outW)
		for {
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if err := dec.Decode(&req); err != nil {
				serverDone <- nil
				return
			}
			switch req.Method {
			case "initialize":
				_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})
			case "thread/start":
				_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"thread": map[string]any{"id": "th-delta"}}})
			case "mcpServerStatus/list":
				_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"data": []any{}}})
			case "turn/start":
				_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"turn": map[string]any{"id": "turn-1"}}})
				// Backdate mtime so the delta touch must visibly advance it.
				old := time.Now().Add(-10 * time.Minute)
				_ = os.Chtimes(streamPath, old, old)
				time.Sleep(15 * time.Millisecond)
				_ = enc.Encode(map[string]any{
					"jsonrpc": "2.0",
					"method":  "item/reasoning/summaryTextDelta",
					"params":  map[string]any{"threadId": "th-delta", "turnId": "turn-1", "delta": "thinking..."},
				})
				time.Sleep(25 * time.Millisecond)
				// Verify mtime advanced before turn/completed is sent.
				fi, statErr := os.Stat(streamPath)
				if statErr != nil || !fi.ModTime().After(old.Add(time.Minute)) {
					serverDone <- io.ErrUnexpectedEOF
					return
				}
				_ = enc.Encode(map[string]any{
					"jsonrpc": "2.0",
					"method":  "turn/completed",
					"params":  map[string]any{"threadId": "th-delta", "turn": map[string]any{"id": "turn-1", "status": "completed"}},
				})
			case "thread/unsubscribe":
				_ = enc.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})
				serverDone <- nil
				return
			}
		}
	}()

	err = driveCodexAppServer(context.Background(), HeadlessDriveIO{
		Kind:        codexDriverKindAppServer,
		Config:      cfgBytes,
		Brief:       strings.NewReader("do work"),
		ChildStdin:  inW,
		ChildStdout: outR,
		StreamOut:   streamFile,
		Log:         &bytes.Buffer{},
	})
	if err != nil {
		t.Fatalf("driveCodexAppServer: %v", err)
	}
	if serr := <-serverDone; serr != nil {
		t.Fatalf("delta notification did not advance stream mtime: %v", serr)
	}
	// Ensure delta frames were NOT bloated into stdout JSONL.
	raw, err := os.ReadFile(streamPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "summaryTextDelta") {
		t.Fatalf("stdout should not contain raw delta notifications: %s", raw)
	}
}

func TestClaudeToolProgressHeartbeatActivityDetail(t *testing.T) {
	prefix := []string{
		`{"type":"system","subtype":"init","session_id":"sess-1"}`,
		`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{"command":"sleep 121"}}]}}`,
		`{"type":"system","subtype":"task_started","task_type":"local_bash","tool_use_id":"toolu_1"}`,
	}
	p := writeTempLines(t, prefix...)
	fiPrefix, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	wantPrefixBytes := fiPrefix.Size()

	baseDet := ReadHeadlessActivityDetail("claude", p)
	if baseDet.Activity != ActivityTool || baseDet.TrailingHeartbeat || baseDet.SubstantiveBytes != wantPrefixBytes || baseDet.TrailingIdle != 0 {
		t.Fatalf("before heartbeats ReadActivityDetail = %+v, want ActivityTool SubstantiveBytes=%d TrailingHeartbeat=false", baseDet, wantPrefixBytes)
	}

	// Append 30s, 60s, 90s, 120s heartbeat-only rows from Claude Code 2.1.358 fixture.
	hbRows := []string{
		`{"type":"tool_progress","tool_use_id":"toolu_1-heartbeat-0","tool_name":"Bash","parent_tool_use_id":"toolu_1","elapsed_time_seconds":30,"heartbeat":true,"description":"Sleep 121 seconds","session_id":"sess-1","uuid":"u-3","written_at":"2026-01-01T00:00:30.000Z"}`,
		`{"type":"tool_progress","tool_use_id":"toolu_1-heartbeat-1","tool_name":"Bash","parent_tool_use_id":"toolu_1","elapsed_time_seconds":60,"heartbeat":true,"description":"Sleep 121 seconds","session_id":"sess-1","uuid":"u-4","written_at":"2026-01-01T00:01:00.000Z"}`,
		`{"type":"tool_progress","tool_use_id":"toolu_1-heartbeat-2","tool_name":"Bash","parent_tool_use_id":"toolu_1","elapsed_time_seconds":90,"heartbeat":true,"description":"Sleep 121 seconds","session_id":"sess-1","uuid":"u-5","written_at":"2026-01-01T00:01:30.000Z"}`,
		`{"type":"tool_progress","tool_use_id":"toolu_1-heartbeat-3","tool_name":"Bash","parent_tool_use_id":"toolu_1","elapsed_time_seconds":120,"heartbeat":true,"description":"Sleep 121 seconds","session_id":"sess-1","uuid":"u-6","written_at":"2026-01-01T00:02:00.000Z"}`,
	}
	for i := range hbRows {
		lines := append(append([]string(nil), prefix...), hbRows[:i+1]...)
		hp := writeTempLines(t, lines...)
		wantIdle := time.Duration((i+1)*30) * time.Second
		for label, det := range map[string]ActivityDetail{
			"headless":   ReadHeadlessActivityDetail("claude", hp),
			"transcript": ReadTranscriptActivityDetail("claude", hp),
		} {
			if det.Activity != ActivityTool || !det.TrailingHeartbeat || det.SubstantiveBytes != wantPrefixBytes || det.TrailingIdle != wantIdle {
				t.Fatalf("%s at %ds: detail = %+v, want ActivityTool SubstantiveBytes=%d TrailingHeartbeat=true TrailingIdle=%v",
					label, (i+1)*30, det, wantPrefixBytes, wantIdle)
			}
		}
	}

	// Parallel tools: toolu_2 completes after toolu_1's 30s heartbeat; toolu_1's 60s heartbeat reports 30s idle since toolu_2's substantive completion.
	parLines := []string{
		`{"type":"system","subtype":"init","session_id":"sess-par"}`,
		`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_1","name":"Bash"},{"type":"tool_use","id":"toolu_2","name":"Read"}]}}`,
		`{"type":"tool_progress","tool_use_id":"toolu_1-heartbeat-0","tool_name":"Bash","parent_tool_use_id":"toolu_1","elapsed_time_seconds":30,"heartbeat":true}`,
		`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_2","content":"ok"}]}}`,
		`{"type":"tool_progress","tool_use_id":"toolu_1-heartbeat-1","tool_name":"Bash","parent_tool_use_id":"toolu_1","elapsed_time_seconds":60,"heartbeat":true}`,
	}
	parPath := writeTempLines(t, parLines...)
	parDet := ReadHeadlessActivityDetail("claude", parPath)
	if parDet.Activity != ActivityTool || !parDet.TrailingHeartbeat || parDet.TrailingIdle != 30*time.Second {
		t.Fatalf("parallel tool detail = %+v, want ActivityTool TrailingHeartbeat=true TrailingIdle=30s", parDet)
	}

	// Sequential inner tools inside an Agent subagent sharing parent_tool_use_id:
	// finishing inner child_1 after 90s resets parent_tool_use_id's elapsed baseline so child_2's 30s heartbeat reports 30s, not 0s.
	subLines := []string{
		`{"type":"system","subtype":"init","session_id":"sess-sub"}`,
		`{"type":"assistant","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_agent_1","name":"Agent"}]}}`,
		`{"type":"assistant","parent_tool_use_id":"toolu_agent_1","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_child_1","name":"Bash"}]}}`,
		`{"type":"tool_progress","tool_use_id":"toolu_child_1-hb","tool_name":"Bash","parent_tool_use_id":"toolu_agent_1","elapsed_time_seconds":90,"heartbeat":true}`,
		`{"type":"user","parent_tool_use_id":"toolu_agent_1","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_child_1","content":"done"}]}}`,
		`{"type":"assistant","parent_tool_use_id":"toolu_agent_1","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","id":"toolu_child_2","name":"Bash"}]}}`,
		`{"type":"tool_progress","tool_use_id":"toolu_child_2-hb","tool_name":"Bash","parent_tool_use_id":"toolu_agent_1","elapsed_time_seconds":30,"heartbeat":true}`,
	}
	subPath := writeTempLines(t, subLines...)
	subDet := ReadHeadlessActivityDetail("claude", subPath)
	if subDet.Activity != ActivityTool || !subDet.TrailingHeartbeat || subDet.TrailingIdle != 30*time.Second {
		t.Fatalf("subagent sequential inner tool detail = %+v, want ActivityTool TrailingHeartbeat=true TrailingIdle=30s", subDet)
	}

	// Mid-write partial trailing JSON line (no '\n') after a heartbeat does not falsely become substantive.
	partialPath := filepath.Join(t.TempDir(), "partial.jsonl")
	partialBody := strings.Join(append(append([]string(nil), prefix...), hbRows[0]), "\n") + "\n" + `{"type":"tool_progress","heartbeat":tr`
	if err := os.WriteFile(partialPath, []byte(partialBody), 0o600); err != nil {
		t.Fatal(err)
	}
	partialDet := ReadHeadlessActivityDetail("claude", partialPath)
	if partialDet.Activity != ActivityTool || !partialDet.TrailingHeartbeat || partialDet.SubstantiveBytes != wantPrefixBytes {
		t.Fatalf("partial trailing line detail = %+v, want SubstantiveBytes=%d TrailingHeartbeat=true", partialDet, wantPrefixBytes)
	}

	// Completion (system/task_notification + user/tool_result) clears TrailingHeartbeat and returns ActivityModelTurn.
	doneLines := append(append([]string(nil), prefix...), hbRows...)
	doneLines = append(doneLines,
		`{"type":"system","subtype":"task_notification","task_type":"local_bash","tool_use_id":"toolu_1"}`,
		`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":"done"}]}}`,
	)
	donePath := writeTempLines(t, doneLines...)
	doneFi, _ := os.Stat(donePath)
	doneDet := ReadHeadlessActivityDetail("claude", donePath)
	if doneDet.Activity != ActivityModelTurn || doneDet.TrailingHeartbeat || doneDet.SubstantiveBytes != doneFi.Size() {
		t.Fatalf("completed tool detail = %+v, want ActivityModelTurn TrailingHeartbeat=false SubstantiveBytes=%d", doneDet, doneFi.Size())
	}
}
