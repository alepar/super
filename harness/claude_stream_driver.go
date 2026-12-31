package harness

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
	"strings"
	"sync"
	"syscall"
	"time"
)

// ClaudeTransportVar selects the headless Claude transport: "auto" (default:
// probes `claude --help` for `--input-format` and `--replay-user-messages`,
// falling back to one-shot stdin pipe mode when unavailable), "stream-json",
// or "pipe".
const ClaudeTransportVar = "SUPER_WF_CLAUDE_TRANSPORT"

const (
	claudeDriverKindStreamJSON = "claude-stream-json-v1"
	claudeProbeCacheMax        = 64
	claudeStreamMaxLineBytes   = 32 << 20 // 32 MiB safety bound per NDJSON line
)

// claudeMessageInterruptTimeout bounds how long driveClaudeStreamJSON waits for
// control_response or an interrupted result after sending control_request
// interrupt for a live --interrupt message (a var: a test seam).
var claudeMessageInterruptTimeout = 10 * time.Second

var errClaudeChildEnded = errors.New("claude stream-json child closed stdout")

func claudeLiveMessageErrCode(err error, ctx context.Context) string {
	if ctx.Err() != nil ||
		errors.Is(err, errClaudeChildEnded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, os.ErrClosed) ||
		errors.Is(err, syscall.EPIPE) {
		return "ended"
	}
	return "rpc_error"
}

type claudeStreamInputProbeKey struct {
	bin   string
	mtime int64
	size  int64
}

var (
	claudeStreamInputProbeMu    sync.Mutex
	claudeStreamInputProbeCache = map[claudeStreamInputProbeKey]bool{}
)

// ResetClaudeStreamInputProbeCache clears the in-process `claude --help`
// stream-json input capability cache (used in tests).
func ResetClaudeStreamInputProbeCache() {
	claudeStreamInputProbeMu.Lock()
	clear(claudeStreamInputProbeCache)
	claudeStreamInputProbeMu.Unlock()
}

func probeClaudeStreamInput(ctx LaunchContext, fallbackBin string) bool {
	if ctx.RunCheck == nil {
		return false
	}
	exe := cmp.Or(ctx.Bin, fallbackBin, "claude")
	var key claudeStreamInputProbeKey
	cacheable := false
	if st, err := os.Stat(exe); err == nil {
		key = claudeStreamInputProbeKey{
			bin:   exe,
			mtime: st.ModTime().UnixNano(),
			size:  st.Size(),
		}
		cacheable = true
		claudeStreamInputProbeMu.Lock()
		if ok, hit := claudeStreamInputProbeCache[key]; hit {
			claudeStreamInputProbeMu.Unlock()
			return ok
		}
		claudeStreamInputProbeMu.Unlock()
	}
	out, exit := ctx.RunCheck([]string{exe, "--help"}, ctx.Env, ctx.Dir)
	supported := exit == 0 &&
		bytes.Contains(out, []byte("--input-format")) &&
		bytes.Contains(out, []byte("--replay-user-messages"))
	if cacheable {
		claudeStreamInputProbeMu.Lock()
		if len(claudeStreamInputProbeCache) >= claudeProbeCacheMax {
			clear(claudeStreamInputProbeCache)
		}
		claudeStreamInputProbeCache[key] = supported
		claudeStreamInputProbeMu.Unlock()
	}
	return supported
}

func selectClaudeTransport(ctx LaunchContext, req HeadlessSpawn, bin string) (bool, error) {
	raw := strings.ToLower(strings.TrimSpace(envSliceValue(ctx.Env, ClaudeTransportVar)))
	if req.Mode == LaunchBridgeSeed {
		switch raw {
		case "", "auto", "stream-json", "pipe":
			return false, nil
		default:
			return false, fmt.Errorf("invalid %s=%q (want: auto, stream-json, pipe)", ClaudeTransportVar, raw)
		}
	}
	switch raw {
	case "pipe":
		return false, nil
	case "stream-json":
		if ctx.NoDriver {
			return false, errors.New("claude stream-json transport requires a supervisor protocol driver, which is unavailable with a custom HeadlessProcess; unset SUPER_WF_CLAUDE_TRANSPORT or use pipe")
		}
		if ctx.RunCheck != nil && !probeClaudeStreamInput(ctx, bin) {
			return false, errors.New("claude CLI does not support --input-format stream-json and --replay-user-messages; unset SUPER_WF_CLAUDE_TRANSPORT or use pipe")
		}
		return true, nil
	case "", "auto":
		if ctx.NoDriver || ctx.RunCheck == nil {
			return false, nil
		}
		return probeClaudeStreamInput(ctx, bin), nil
	default:
		return false, fmt.Errorf("invalid %s=%q (want: auto, stream-json, pipe)", ClaudeTransportVar, raw)
	}
}

func driveClaudeLaunch(ctx context.Context, dio HeadlessDriveIO) error {
	switch dio.Kind {
	case "", claudeDriverKindStreamJSON:
		return driveClaudeStreamJSON(ctx, dio)
	default:
		return fmt.Errorf("unknown claude launch driver kind %q", dio.Kind)
	}
}

func statExists(path string) bool {
	if path == "" {
		return false
	}
	_, err := os.Stat(path)
	return err == nil
}

func injectClaudeWFSuperseded(rawLine []byte) ([]byte, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(bytes.TrimSpace(rawLine), &obj); err != nil {
		return nil, err
	}
	obj["wf_superseded"] = json.RawMessage("true")
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	return append(out, '\n'), nil
}

type claudeQueuedUserMsg struct {
	text    string
	initial bool
}

func driveClaudeStreamJSON(ctx context.Context, dio HeadlessDriveIO) error {
	if dio.ChildStdin == nil || dio.ChildStdout == nil || dio.StreamOut == nil {
		return errors.New("claude stream-json driver requires non-nil ChildStdin, ChildStdout, and StreamOut")
	}
	defer drainUnreadLiveMessages(dio.Messages)
	var closeOnce sync.Once
	closeStdin := func() {
		closeOnce.Do(func() { _ = dio.ChildStdin.Close() })
	}
	defer closeStdin()

	var briefBytes []byte
	if dio.Brief != nil {
		var err error
		briefBytes, err = io.ReadAll(dio.Brief)
		if err != nil {
			return fmt.Errorf("read claude brief: %w", err)
		}
	}

	writeJSONLine := func(w io.Writer, v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		_, err = w.Write(b)
		return err
	}
	writeRawLine := func(line []byte) error {
		if len(line) == 0 {
			return nil
		}
		if line[len(line)-1] == '\n' {
			_, err := dio.StreamOut.Write(line)
			return err
		}
		buf := make([]byte, len(line)+1)
		copy(buf, line)
		buf[len(line)] = '\n'
		_, err := dio.StreamOut.Write(buf)
		return err
	}

	type claudeUserInputBody struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}
	type claudeUserInputFrame struct {
		Type    string              `json:"type"`
		Message claudeUserInputBody `json:"message"`
	}
	writeUserMessage := func(text string) error {
		return writeJSONLine(dio.ChildStdin, claudeUserInputFrame{
			Type: "user",
			Message: claudeUserInputBody{
				Role:    "user",
				Content: text,
			},
		})
	}

	type claudeControlReqBody struct {
		Subtype string `json:"subtype"`
	}
	type claudeControlReqFrame struct {
		Type      string               `json:"type"`
		RequestID string               `json:"request_id"`
		Request   claudeControlReqBody `json:"request"`
	}
	sendControlInterrupt := func() (string, error) {
		reqID := newUUID()
		err := writeJSONLine(dio.ChildStdin, claudeControlReqFrame{
			Type:      "control_request",
			RequestID: reqID,
			Request:   claudeControlReqBody{Subtype: "interrupt"},
		})
		return reqID, err
	}

	// Write Turn 1 prompt over NDJSON stdin while keeping ChildStdin open for
	// subsequent live steer/interrupt user messages.
	briefText := string(briefBytes)
	if err := writeUserMessage(briefText); err != nil {
		return fmt.Errorf("write claude initial user message: %w", err)
	}
	unreplayedMsgs := []claudeQueuedUserMsg{{text: briefText, initial: true}}

	readCh := make(chan codexReadItem, 32)
	go func() {
		defer close(readCh)
		br := bufio.NewReaderSize(dio.ChildStdout, 64<<10)
		for {
			line, err := readBoundedJSONRPCLine(br, claudeStreamMaxLineBytes)
			if len(line) > 0 {
				readCh <- codexReadItem{line: line}
			}
			if err != nil {
				if !errors.Is(err, io.EOF) {
					readCh <- codexReadItem{err: err}
				}
				return
			}
		}
	}()

	isSettled := func() bool {
		return dio.SettledPath != "" && statExists(dio.SettledPath)
	}

	initChecked := false
	pendingInterrupt := false
	finished := false
	supersededCount := 0
	ackedControlReqs := map[string]bool{}

	cancelAndClose := func() {
		if !finished {
			_, _ = sendControlInterrupt()
		}
		closeStdin()
	}

	processStdoutLine := func(line []byte) error {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			return nil
		}
		if trimmed[0] != '{' {
			return writeRawLine(line)
		}
		var env struct {
			Type            string              `json:"type"`
			Subtype         string              `json:"subtype"`
			IsReplay        bool                `json:"isReplay"`
			ParentToolUseID *string             `json:"parent_tool_use_id"`
			MCPServers      []HeadlessMCPServer `json:"mcp_servers"`
			RawTools        json.RawMessage     `json:"tools"`
			Message         struct {
				Content json.RawMessage `json:"content"`
			} `json:"message"`
			Response struct {
				RequestID string `json:"request_id"`
			} `json:"response"`
		}
		if json.Unmarshal(trimmed, &env) != nil {
			return writeRawLine(line)
		}

		switch env.Type {
		case "control_response":
			if reqID := strings.TrimSpace(env.Response.RequestID); reqID != "" {
				ackedControlReqs[reqID] = true
			}
			return nil

		case "system":
			if err := writeRawLine(line); err != nil {
				return err
			}
			if env.Subtype == "init" && !initChecked {
				initChecked = true
				if dio.OnInit != nil {
					hi := parseHeadlessInitEvent(env.MCPServers, env.RawTools)
					if initErr := dio.OnInit(hi); initErr != nil {
						_, _ = sendControlInterrupt()
						closeStdin()
						return initErr
					}
				}
			}
			return nil

		case "user":
			if len(unreplayedMsgs) > 0 && (env.ParentToolUseID == nil || *env.ParentToolUseID == "") {
				trimmedContent := bytes.TrimSpace(env.Message.Content)
				if len(trimmedContent) > 0 && trimmedContent[0] == '"' {
					var contentStr string
					if json.Unmarshal(trimmedContent, &contentStr) == nil {
						switch {
						case contentStr == unreplayedMsgs[0].text || (env.IsReplay && !unreplayedMsgs[0].initial):
							unreplayedMsgs = unreplayedMsgs[1:]
						case unreplayedMsgs[0].initial && len(unreplayedMsgs) > 1 && contentStr == unreplayedMsgs[1].text:
							unreplayedMsgs = unreplayedMsgs[2:]
						case env.IsReplay && len(unreplayedMsgs) == 1:
							unreplayedMsgs = nil
						}
					}
				}
			}
			return writeRawLine(line)

		case "result":
			if len(unreplayedMsgs) > 0 && unreplayedMsgs[0].initial {
				unreplayedMsgs = unreplayedMsgs[1:]
			}
			settled := isSettled()
			if !settled && (len(unreplayedMsgs) > 0 || pendingInterrupt) {
				pendingInterrupt = false
				supersededCount++
				supersededLine, err := injectClaudeWFSuperseded(trimmed)
				if err != nil {
					return writeRawLine(line)
				}
				return writeRawLine(supersededLine)
			}
			pendingInterrupt = false
			finished = true
			if err := writeRawLine(line); err != nil {
				return err
			}
			closeStdin()
			return nil

		default:
			return writeRawLine(line)
		}
	}

	handleLiveMessage := func(del DriveMessageDelivery) error {
		if finished || isSettled() {
			del.Respond(DriveMessageAck{
				ID:          del.Message.ID,
				OK:          false,
				Code:        "ended",
				Undelivered: true,
				Error:       "unit already settled",
			})
			return nil
		}
		if !del.Message.Interrupt {
			if err := writeUserMessage(del.Message.Text); err != nil {
				del.Respond(DriveMessageAck{
					ID:    del.Message.ID,
					OK:    false,
					Code:  claudeLiveMessageErrCode(err, ctx),
					Error: err.Error(),
				})
				return err
			}
			unreplayedMsgs = append(unreplayedMsgs, claudeQueuedUserMsg{text: del.Message.Text})
			del.Respond(DriveMessageAck{
				ID:       del.Message.ID,
				OK:       true,
				Delivery: "queued",
			})
			return nil
		}

		// In-process --interrupt: enqueue follow-up user message first so
		// Claude's stdin loop sees a queued turn when Turn 1 aborts, then send
		// control_request: interrupt and await control_response or Turn 1's
		// superseded result.
		if err := writeUserMessage(del.Message.Text); err != nil {
			del.Respond(DriveMessageAck{
				ID:    del.Message.ID,
				OK:    false,
				Code:  claudeLiveMessageErrCode(err, ctx),
				Error: err.Error(),
			})
			return err
		}
		unreplayedMsgs = append(unreplayedMsgs, claudeQueuedUserMsg{text: del.Message.Text})
		pendingInterrupt = true
		prevSuperseded := supersededCount
		reqID, err := sendControlInterrupt()
		if err != nil {
			del.Respond(DriveMessageAck{
				ID:    del.Message.ID,
				OK:    false,
				Code:  claudeLiveMessageErrCode(err, ctx),
				Error: err.Error(),
			})
			return err
		}

		timer := time.NewTimer(claudeMessageInterruptTimeout)
		defer timer.Stop()
		for {
			if ackedControlReqs[reqID] || supersededCount > prevSuperseded {
				delete(ackedControlReqs, reqID)
				del.Respond(DriveMessageAck{
					ID:       del.Message.ID,
					OK:       true,
					Delivery: "interrupted_and_sent",
				})
				return nil
			}
			if finished {
				del.Respond(DriveMessageAck{
					ID:    del.Message.ID,
					OK:    false,
					Code:  "ended",
					Error: "unit already ended",
				})
				return nil
			}
			select {
			case <-ctx.Done():
				cancelAndClose()
				del.Respond(DriveMessageAck{
					ID:    del.Message.ID,
					OK:    false,
					Code:  "ended",
					Error: ctx.Err().Error(),
				})
				return ctx.Err()
			case <-timer.C:
				del.Respond(DriveMessageAck{
					ID:    del.Message.ID,
					OK:    false,
					Code:  "timeout",
					Error: "timed out awaiting interrupt acknowledgement from claude",
				})
				return nil
			case item, ok := <-readCh:
				if !ok {
					if isSettled() {
						finished = true
						del.Respond(DriveMessageAck{
							ID:    del.Message.ID,
							OK:    false,
							Code:  "ended",
							Error: "unit already settled",
						})
						return nil
					}
					del.Respond(DriveMessageAck{
						ID:    del.Message.ID,
						OK:    false,
						Code:  "ended",
						Error: errClaudeChildEnded.Error(),
					})
					return errClaudeChildEnded
				}
				if item.err != nil {
					del.Respond(DriveMessageAck{
						ID:    del.Message.ID,
						OK:    false,
						Code:  claudeLiveMessageErrCode(item.err, ctx),
						Error: item.err.Error(),
					})
					return item.err
				}
				if err := processStdoutLine(item.line); err != nil {
					del.Respond(DriveMessageAck{
						ID:    del.Message.ID,
						OK:    false,
						Code:  claudeLiveMessageErrCode(err, ctx),
						Error: err.Error(),
					})
					return err
				}
			}
		}
	}

	msgCh := dio.Messages
	for !finished {
		select {
		case <-ctx.Done():
			cancelAndClose()
			return ctx.Err()
		case del, ok := <-msgCh:
			if !ok {
				msgCh = nil
				continue
			}
			if err := handleLiveMessage(del); err != nil {
				return err
			}
		case item, ok := <-readCh:
			if !ok {
				if isSettled() {
					return nil
				}
				return errClaudeChildEnded
			}
			if item.err != nil {
				return item.err
			}
			if err := processStdoutLine(item.line); err != nil {
				return err
			}
		}
	}
	return nil
}
