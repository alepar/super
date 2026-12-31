package harness

import (
	"bytes"
	"cmp"
	"encoding/json"
	"maps"
	"math"
	"os"
	"reflect"
	"strconv"
	"time"
)

// TurnActivity classifies what a live child is doing according to its latest
// public headless event stream or driven session transcript.
type TurnActivity uint8

const (
	// ActivityUnknown means the engine cannot tell whether the child is in a
	// model turn or running a tool (missing/unreadable file, unknown format,
	// or before the first turn event).
	ActivityUnknown TurnActivity = iota
	// ActivityModelTurn means the child is waiting on or streaming a model
	// response, with no open tool call or pending background task.
	ActivityModelTurn
	// ActivityTool means the child is executing a tool call, command, MCP call,
	// or waiting on a background task — not a model turn.
	ActivityTool
	// ActivityEnded means the stream or transcript recorded its terminal end
	// event; exit/end handling owns it.
	ActivityEnded
)

// String returns the lower-case activity name.
func (a TurnActivity) String() string {
	switch a {
	case ActivityModelTurn:
		return "model"
	case ActivityTool:
		return "tool"
	case ActivityEnded:
		return "ended"
	default:
		return "unknown"
	}
}

// ActivityDetail pairs a stream or transcript's TurnActivity phase with its
// substantive write boundary so periodic heartbeat-only frames that carry no
// model or tool output do not masquerade as substantive progress.
type ActivityDetail struct {
	Activity          TurnActivity
	SubstantiveBytes  int64         // byte offset after the last non-heartbeat record
	TrailingHeartbeat bool          // true when one or more heartbeat-only records trail the last substantive record
	TrailingIdle      time.Duration // idle span reported by trailing heartbeat records when > 0
}

func statActivityDetail(path string, act TurnActivity) ActivityDetail {
	var size int64
	if path != "" {
		if fi, err := os.Stat(path); err == nil {
			size = fi.Size()
		}
	}
	return ActivityDetail{Activity: act, SubstantiveBytes: size}
}

// ReadHeadlessActivityDetail classifies a headless event stream for the named
// harness, using HeadlessSpec.ReadActivityDetail when declared (surviving
// Unwrap() decorators) and falling back to Headless.ReadActivity plus file size
// for adapters implementing only the v0.52.0 Headless interface.
func ReadHeadlessActivityDetail(name, stdout string) ActivityDetail {
	a := For(Canonical(name))
	var firstHL Headless
	for range maxUnwrapDepth {
		if a == nil {
			break
		}
		if hl := a.Headless(); hl != nil {
			if firstHL == nil {
				firstHL = hl
			} else if reflect.TypeOf(hl) != reflect.TypeOf(firstHL) {
				break
			}
			if fn := hl.Spec().ReadActivityDetail; fn != nil {
				return fn(stdout)
			}
		}
		u, ok := a.(adapterUnwrapper)
		if !ok {
			break
		}
		a = u.Unwrap()
	}
	if firstHL != nil {
		return statActivityDetail(stdout, firstHL.ReadActivity(stdout))
	}
	return statActivityDetail(stdout, ActivityUnknown)
}

// ReadTranscriptActivityDetail classifies a driven session transcript for the
// named harness, using CoordinatorSpec.TurnActivityDetail when declared
// (surviving Unwrap() decorators) and falling back to
// TranscriptReader.TurnActivity plus file size for adapters implementing only
// the v0.52.0 TranscriptReader interface.
func ReadTranscriptActivityDetail(name, transcript string) ActivityDetail {
	a := For(Canonical(name))
	var firstTR TranscriptReader
	for range maxUnwrapDepth {
		if a == nil {
			break
		}
		tr := a.Transcripts()
		if tr != nil {
			if firstTR == nil {
				firstTR = tr
			} else if reflect.TypeOf(tr) != reflect.TypeOf(firstTR) {
				break
			}
		}
		if fn := a.Coordinator().TurnActivityDetail; fn != nil && firstTR != nil {
			return fn(transcript)
		}
		u, ok := a.(adapterUnwrapper)
		if !ok {
			break
		}
		a = u.Unwrap()
	}
	if firstTR != nil {
		return statActivityDetail(transcript, firstTR.TurnActivity(transcript))
	}
	return statActivityDetail(transcript, ActivityUnknown)
}

func hasSubstantiveJSONPayload(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return false
	}
	switch string(trimmed) {
	case "null", `""`, "[]", "{}":
		return false
	default:
		return true
	}
}

// claudeHeadlessReadActivity classifies a headless `claude -p --output-format
// stream-json` stdout file as model turn, tool execution, ended, or unknown.
func claudeHeadlessReadActivity(stdout string) TurnActivity {
	return claudeHeadlessReadActivityDetail(stdout).Activity
}

func claudeHeadlessReadActivityDetail(stdout string) ActivityDetail {
	return claudeReadActivityDetail(stdout, false)
}

func claudeReadActivityDetail(path string, transcript bool) ActivityDetail {
	if path == "" {
		return ActivityDetail{}
	}
	var (
		inTurn, ended, inTaskProgress bool
		seenJSON                      bool
		offset                        int64
		substantiveBytes              int64
		trailingHeartbeat             bool
		lastHeartbeatKey              string
		lastHeartbeatElapsed          float64
		hasLastHeartbeatElapsed       bool
	)
	openTools := map[string]bool{}
	openTasks := map[string]bool{}
	liveToolElapsed := map[string]float64{}
	baseToolElapsed := map[string]float64{}
	unnamedTools := 0

	markSubstantive := func(endOffset int64) {
		substantiveBytes = endOffset
		trailingHeartbeat = false
		lastHeartbeatKey = ""
		lastHeartbeatElapsed = 0
		hasLastHeartbeatElapsed = false
		clear(baseToolElapsed)
		maps.Copy(baseToolElapsed, liveToolElapsed)
	}

	ok := eachLine(path, func(line []byte) {
		lineEnd := offset + int64(len(line))
		offset = lineEnd
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			return
		}
		var e struct {
			Type            string          `json:"type"`
			Subtype         string          `json:"subtype"`
			TaskID          string          `json:"task_id"`
			ToolUseID       string          `json:"tool_use_id"`
			ParentToolUseID string          `json:"parent_tool_use_id"`
			ElapsedSeconds  *float64        `json:"elapsed_time_seconds"`
			Heartbeat       bool            `json:"heartbeat"`
			WFSuperseded    bool            `json:"wf_superseded"`
			ToolEndsTurn    bool            `json:"toolEndsTurn"`
			Output          json.RawMessage `json:"output"`
			Stdout          json.RawMessage `json:"stdout"`
			Stderr          json.RawMessage `json:"stderr"`
			Content         json.RawMessage `json:"content"`
			Delta           json.RawMessage `json:"delta"`
			Data            json.RawMessage `json:"data"`
			Message         struct {
				StopReason string          `json:"stop_reason"`
				Content    json.RawMessage `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(trimmed, &e) != nil || e.Type == "" {
			if seenJSON && line[len(line)-1] != '\n' {
				return
			}
			markSubstantive(lineEnd)
			return
		}
		seenJSON = true

		if e.Type == "tool_progress" {
			toolKey := cmp.Or(e.ParentToolUseID, e.ToolUseID)
			if e.ToolUseID != "" && openTools[e.ToolUseID] {
				toolKey = e.ToolUseID
			}
			var elapsed float64
			hasElapsed := false
			if e.ElapsedSeconds != nil && !math.IsNaN(*e.ElapsedSeconds) && !math.IsInf(*e.ElapsedSeconds, 0) && *e.ElapsedSeconds >= 0 {
				elapsed = *e.ElapsedSeconds
				hasElapsed = true
				if toolKey != "" {
					liveToolElapsed[toolKey] = elapsed
				}
			}
			hasPayload := hasSubstantiveJSONPayload(e.Output) ||
				hasSubstantiveJSONPayload(e.Stdout) ||
				hasSubstantiveJSONPayload(e.Stderr) ||
				hasSubstantiveJSONPayload(e.Content) ||
				hasSubstantiveJSONPayload(e.Delta) ||
				hasSubstantiveJSONPayload(e.Data)
			if e.Heartbeat && !hasPayload {
				trailingHeartbeat = true
				lastHeartbeatKey = toolKey
				lastHeartbeatElapsed = elapsed
				hasLastHeartbeatElapsed = hasElapsed
				return
			}
			markSubstantive(lineEnd)
			return
		}

		switch e.Type {
		case "system":
			switch e.Subtype {
			case "init":
				// Setup/init metadata alone does not prove a model turn started.
			case "task_started", "task_progress":
				inTurn = true
				ended = false
				if e.TaskID != "" {
					openTasks[e.TaskID] = true
				} else {
					inTaskProgress = true
				}
			case "task_notification":
				inTurn = true
				ended = false
				if e.TaskID != "" {
					delete(openTasks, e.TaskID)
				}
				inTaskProgress = false
			}
		case "api-request":
			if transcript {
				inTurn = true
				ended = false
				inTaskProgress = false
			}
		case "stream_event":
			inTurn = true
			ended = false
			inTaskProgress = false
		case "assistant":
			inTurn = true
			ended = false
			inTaskProgress = false
			var blocks []struct {
				Type string `json:"type"`
				ID   string `json:"id"`
			}
			addedTool := false
			if json.Unmarshal(e.Message.Content, &blocks) == nil {
				for _, c := range blocks {
					if c.Type == "tool_use" {
						addedTool = true
						if c.ID != "" {
							openTools[c.ID] = true
							delete(liveToolElapsed, c.ID)
						} else {
							unnamedTools++
						}
					}
				}
			}
			if addedTool && e.ParentToolUseID != "" {
				delete(liveToolElapsed, e.ParentToolUseID)
			}
			if !addedTool && len(blocks) == 0 && e.Message.StopReason == "tool_use" {
				unnamedTools++
			}
		case "user":
			inTurn = true
			if transcript {
				ended = e.ToolEndsTurn
			} else {
				ended = false
			}
			var blocks []struct {
				Type      string `json:"type"`
				ToolUseID string `json:"tool_use_id"`
			}
			if json.Unmarshal(e.Message.Content, &blocks) == nil {
				closedAny := false
				for _, c := range blocks {
					if c.Type != "tool_result" {
						continue
					}
					closedAny = true
					if c.ToolUseID != "" {
						delete(openTools, c.ToolUseID)
						delete(liveToolElapsed, c.ToolUseID)
					} else {
						clear(openTools)
						clear(liveToolElapsed)
						unnamedTools = 0
					}
					if unnamedTools > 0 {
						unnamedTools--
					}
				}
				if closedAny && e.ParentToolUseID != "" {
					delete(liveToolElapsed, e.ParentToolUseID)
				}
			}
		case "result":
			if !transcript {
				clear(openTools)
				clear(openTasks)
				clear(liveToolElapsed)
				unnamedTools = 0
				inTaskProgress = false
				if e.WFSuperseded {
					inTurn = true
					ended = false
				} else {
					ended = true
					inTurn = false
				}
			}
		case "error":
			if !transcript {
				ended = true
				inTurn = false
				clear(openTools)
				clear(openTasks)
				clear(liveToolElapsed)
				unnamedTools = 0
				inTaskProgress = false
			}
		}
		markSubstantive(lineEnd)
	})
	if !ok {
		return ActivityDetail{}
	}
	act := ActivityUnknown
	switch {
	case ended:
		act = ActivityEnded
	case len(openTools) > 0 || unnamedTools > 0 || len(openTasks) > 0 || inTaskProgress:
		act = ActivityTool
	case inTurn:
		act = ActivityModelTurn
	}
	var trailingIdle time.Duration
	if trailingHeartbeat && hasLastHeartbeatElapsed {
		idleSec := lastHeartbeatElapsed - baseToolElapsed[lastHeartbeatKey]
		if idleSec > 0 {
			trailingIdle = time.Duration(idleSec * float64(time.Second))
		}
	}
	return ActivityDetail{
		Activity:          act,
		SubstantiveBytes:  substantiveBytes,
		TrailingHeartbeat: trailingHeartbeat,
		TrailingIdle:      trailingIdle,
	}
}

// codexItemIsTool reports whether a Codex ThreadEvent item.type represents a
// tool/command/external action rather than model output.
func codexItemIsTool(itemType string) bool {
	switch itemType {
	case "", "agent_message", "agentMessage", "reasoning", "plan", "error", "user_message", "userMessage", "hookPrompt", "hook_prompt":
		return false
	default:
		return true
	}
}

// codexHeadlessReadActivity classifies a Codex headless stdout stream (both
// `codex app-server --stdio` normalized JSONL and `codex exec --json`,
// including fresh, persistent forks, ephemeral forks, and resumes).
func codexHeadlessReadActivity(stdout string) TurnActivity {
	if stdout == "" {
		return ActivityUnknown
	}
	var seen, inTurn, ended bool
	openTools := map[string]bool{}

	ok := eachLine(stdout, func(line []byte) {
		var e struct {
			Type string `json:"type"`
			Item struct {
				ID   string `json:"id"`
				Type string `json:"type"`
			} `json:"item"`
		}
		if json.Unmarshal(line, &e) != nil || e.Type == "" {
			return
		}
		switch e.Type {
		case "thread.init", "thread.started":
			seen = true
		case "turn.started":
			seen = true
			inTurn = true
			ended = false
			clear(openTools)
		case "item.started", "item.updated":
			seen = true
			inTurn = true
			ended = false
			if codexItemIsTool(e.Item.Type) {
				openTools[cmp.Or(e.Item.ID, e.Item.Type)] = true
			}
		case "item.completed":
			seen = true
			inTurn = true
			ended = false
			if codexItemIsTool(e.Item.Type) {
				delete(openTools, cmp.Or(e.Item.ID, e.Item.Type))
			}
		case "token_usage":
			seen = true
			inTurn = true
			ended = false
		case "turn.completed", "turn.failed", "error":
			seen = true
			ended = true
			inTurn = false
			clear(openTools)
		}
	})
	if !ok || !seen {
		return ActivityUnknown
	}
	if ended {
		return ActivityEnded
	}
	if len(openTools) > 0 {
		return ActivityTool
	}
	if inTurn {
		return ActivityModelTurn
	}
	return ActivityUnknown
}

// agyHeadlessReadActivity classifies a headless `agy --output-format
// stream-json` stdout file as model turn, tool execution, ended, or unknown.
func agyHeadlessReadActivity(stdout string) TurnActivity {
	if stdout == "" {
		return ActivityUnknown
	}
	var inTurn, ended bool
	openTools := map[int]bool{}

	ok := eachLine(stdout, func(line []byte) {
		var e agyStreamEvent
		if json.Unmarshal(line, &e) != nil || e.Event == "" {
			return
		}
		switch e.Event {
		case "init":
			// Init alone is session setup before any turn step begins.
		case "result":
			ended = true
			inTurn = false
			clear(openTools)
		case "step_update":
			su := e.StepUpdate
			if su == nil {
				return
			}
			switch su.StepType {
			case "tool":
				inTurn = true
				ended = false
				idx := -1
				if su.StepIndex != nil {
					idx = *su.StepIndex
				}
				switch su.State {
				case "ACTIVE", "RUNNING", "PENDING":
					openTools[idx] = true
				case "DONE", "FAILED", "CANCELLED", "ERROR":
					delete(openTools, idx)
				}
			case "user_input", "agent_response", "thinking", "thought", "error_message":
				inTurn = true
				ended = false
			default:
				if su.TextDelta != "" || su.Usage != nil || su.ToolName != "" {
					inTurn = true
					ended = false
				}
			}
		}
	})
	if !ok {
		return ActivityUnknown
	}
	if ended {
		return ActivityEnded
	}
	if len(openTools) > 0 {
		return ActivityTool
	}
	if inTurn {
		return ActivityModelTurn
	}
	return ActivityUnknown
}

// claudeTranscriptActivity classifies a native Claude Code subagent JSONL
// transcript (agent-*.jsonl) as model turn, tool execution, ended, or unknown.
func claudeTranscriptActivity(transcript string) TurnActivity {
	return claudeTranscriptActivityDetail(transcript).Activity
}

func claudeTranscriptActivityDetail(transcript string) ActivityDetail {
	return claudeReadActivityDetail(transcript, true)
}

// codexTranscriptActivity classifies a native Codex rollout JSONL transcript
// as model turn, tool execution, ended, or unknown.
func codexTranscriptActivity(transcript string) TurnActivity {
	if transcript == "" {
		return ActivityUnknown
	}
	var inTurn, ended bool
	openCalls := map[string]bool{}

	ok := eachLine(transcript, func(line []byte) {
		var e struct {
			Type    string `json:"type"`
			Payload struct {
				Type   string `json:"type"`
				ID     string `json:"id"`
				CallID string `json:"call_id"`
			} `json:"payload"`
		}
		if json.Unmarshal(line, &e) != nil || e.Type == "" {
			return
		}
		switch e.Type {
		case "session_meta", "turn_context":
			// Header/setup records alone do not establish that a turn started.
		case "token_usage_record":
			inTurn = true
			ended = false
		case "event_msg":
			switch e.Payload.Type {
			case "task_started":
				inTurn = true
				ended = false
				clear(openCalls)
			case "task_complete":
				ended = true
				inTurn = false
				clear(openCalls)
			case "agent_message", "agent_reasoning", "user_message", "token_count", "item_completed":
				inTurn = true
				ended = false
			}
		case "response_item":
			inTurn = true
			ended = false
			switch e.Payload.Type {
			case "function_call", "custom_tool_call", "local_shell_call", "mcp_tool_call", "web_search_call":
				openCalls[cmp.Or(e.Payload.CallID, e.Payload.ID, e.Payload.Type)] = true
			case "function_call_output":
				delete(openCalls, cmp.Or(e.Payload.CallID, e.Payload.ID, "function_call"))
			case "custom_tool_call_output":
				delete(openCalls, cmp.Or(e.Payload.CallID, e.Payload.ID, "custom_tool_call"))
			case "local_shell_call_output":
				delete(openCalls, cmp.Or(e.Payload.CallID, e.Payload.ID, "local_shell_call"))
			case "mcp_tool_call_output":
				delete(openCalls, cmp.Or(e.Payload.CallID, e.Payload.ID, "mcp_tool_call"))
			case "web_search_call_output":
				delete(openCalls, cmp.Or(e.Payload.CallID, e.Payload.ID, "web_search_call"))
			}
		}
	})
	if !ok {
		return ActivityUnknown
	}
	if ended {
		return ActivityEnded
	}
	if len(openCalls) > 0 {
		return ActivityTool
	}
	if inTurn {
		return ActivityModelTurn
	}
	return ActivityUnknown
}

// agyTranscriptActivity classifies a native agy subagent transcript
// (transcript_full.jsonl) as model turn, tool execution, ended, or unknown.
func agyTranscriptActivity(transcript string) TurnActivity {
	if transcript == "" {
		return ActivityUnknown
	}
	end := newAgyEnd()
	var inTurn bool
	openCalls := 0
	pendingTasks := map[string]bool{}

	ok := agySteps(transcript, func(s agyStep) {
		end.step(s)
		switch s.Type {
		case agyUser:
			inTurn = true
		case agyResponse:
			inTurn = true
			openCalls = len(s.Calls)
		case agyGeneric:
			inTurn = true
			if openCalls > 0 {
				openCalls--
			}
			if s.Status == "RUNNING" {
				id := s.taskID()
				if id == "" {
					id = "step-" + strconv.Itoa(s.Index)
				}
				pendingTasks[id] = true
			}
		case agySystem:
			if d, ok := agyWrapper(s.Content); ok {
				inTurn = true
				delete(pendingTasks, d.Sender)
			}
		}
	}, end.bad)
	if !ok {
		return ActivityUnknown
	}
	if end.ended() {
		return ActivityEnded
	}
	if openCalls > 0 || len(pendingTasks) > 0 {
		return ActivityTool
	}
	if inTurn {
		return ActivityModelTurn
	}
	return ActivityUnknown
}

// piTranscriptActivity classifies a native pi session JSONL transcript as
// model turn, tool execution, ended, or unknown.
func piTranscriptActivity(transcript string) TurnActivity {
	if transcript == "" {
		return ActivityUnknown
	}
	var inTurn bool
	openTools := map[string]bool{}
	unnamedTools := 0

	ok := eachLine(transcript, func(line []byte) {
		var r struct {
			Type    string `json:"type"`
			Message struct {
				Role       string          `json:"role"`
				StopReason string          `json:"stopReason"`
				ToolCallID string          `json:"toolCallId"`
				Content    json.RawMessage `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(line, &r) != nil || r.Type == "" {
			return
		}
		if r.Type != "message" {
			// session, model_change, thinking_level_change, label, custom, etc.
			// are header/setup records and do not start a turn.
			return
		}
		switch r.Message.Role {
		case "assistant":
			inTurn = true
			clear(openTools)
			unnamedTools = 0
			var blocks []struct {
				Type string `json:"type"`
				ID   string `json:"id"`
				Name string `json:"name"`
			}
			if json.Unmarshal(r.Message.Content, &blocks) == nil {
				for _, b := range blocks {
					if b.Type != "toolCall" {
						continue
					}
					if k := cmp.Or(b.ID, b.Name); k != "" {
						openTools[k] = true
					} else {
						unnamedTools++
					}
				}
			}
			if len(openTools) == 0 && unnamedTools == 0 && r.Message.StopReason == "toolUse" {
				unnamedTools = 1
			}
		case "toolResult":
			inTurn = true
			if r.Message.ToolCallID != "" {
				delete(openTools, r.Message.ToolCallID)
			} else if len(openTools) == 1 {
				clear(openTools)
			} else if len(openTools) > 0 {
				for k := range openTools {
					delete(openTools, k)
					break
				}
			}
			if unnamedTools > 0 {
				unnamedTools--
			}
		case "user":
			inTurn = true
			clear(openTools)
			unnamedTools = 0
		}
	})
	if !ok {
		return ActivityUnknown
	}
	if (pi{}).EndVerdict(transcript) == EndYes {
		return ActivityEnded
	}
	if len(openTools) > 0 || unnamedTools > 0 {
		return ActivityTool
	}
	if inTurn {
		return ActivityModelTurn
	}
	return ActivityUnknown
}

// hermesLineEventKind extracts the event kind word from a Hermes delegation
// log line of the form "<timestamp> <kind> | ..." without regex or strings.Split.
func hermesLineEventKind(line []byte) (string, bool) {
	i, n := 0, len(line)
	for i < n && (line[i] == ' ' || line[i] == '\t') {
		i++
	}
	tsStart := i
	for i < n && line[i] != ' ' && line[i] != '\t' && line[i] != '\r' && line[i] != '\n' {
		i++
	}
	if i == tsStart || i >= n || (line[i] != ' ' && line[i] != '\t') {
		return "", false
	}
	for i < n && (line[i] == ' ' || line[i] == '\t') {
		i++
	}
	kindStart := i
	for i < n && line[i] >= 'a' && line[i] <= 'z' {
		i++
	}
	if i == kindStart {
		return "", false
	}
	kindEnd := i
	for i < n && (line[i] == ' ' || line[i] == '\t') {
		i++
	}
	if i >= n || line[i] != '|' {
		return "", false
	}
	return string(line[kindStart:kindEnd]), true
}

// hermesTranscriptActivity classifies a Hermes delegate_task live log as model
// turn, tool execution, ended, or unknown.
func hermesTranscriptActivity(transcript string) TurnActivity {
	if transcript == "" {
		return ActivityUnknown
	}
	var inTurn, ended bool
	openTools := 0

	ok := eachLine(transcript, func(line []byte) {
		kind, ok := hermesLineEventKind(line)
		if !ok {
			return
		}
		switch kind {
		case "tool":
			inTurn = true
			ended = false
			openTools++
		case "result":
			inTurn = true
			ended = false
			if openTools > 0 {
				openTools--
			}
		case "final":
			ended = true
			inTurn = false
			openTools = 0
		case "user":
			inTurn = true
			ended = false
			openTools = 0
		case "assistant", "thought", "thinking", "error":
			inTurn = true
			ended = false
		}
	})
	if !ok {
		return ActivityUnknown
	}
	if ended {
		return ActivityEnded
	}
	if openTools > 0 {
		return ActivityTool
	}
	if inTurn {
		return ActivityModelTurn
	}
	return ActivityUnknown
}
