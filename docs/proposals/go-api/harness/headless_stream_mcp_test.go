package harness_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/harness"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

func writeStreamLines(t *testing.T, name string, lines ...string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestClaudeStreamMCPCallsDeduplicationAndReverseMapping(t *testing.T) {
	cl := harness.HeadlessFor("claude")

	// Exercises:
	// 1. system/init reverse-mapping for dotted ('my.server') and '__'+'.' ('my__srv.v2') server names.
	// 2. --include-partial-messages repeated assistant snapshots sharing message/tool_use IDs,
	//    including upgrading an initial partial input {} to the finalized input {"query":"alpha","n":2}.
	// 3. Built-in tool_use ('Read') ignored in MCPCalls.
	// 4. user tool_result completion, error (is_error=true), and mid-turn in_progress call.
	streamPath := writeStreamLines(t, "claude-mcp.jsonl",
		`{"type":"system","subtype":"init","session_id":"s-mcp-1","mcp_servers":[{"name":"my.server","status":"connected"},{"name":"my__srv.v2","status":"connected"}],"tools":["Read","mcp__my_server__fetch","mcp__my__srv_v2__mutate","mcp__my_server__pending"]}`,
		// Partial assistant snapshot 1: tu_1 has empty {} input while streaming input_json_delta.
		`{"type":"assistant","timestamp":"2026-12-26T12:00:01Z","message":{"id":"m1","role":"assistant","content":[{"type":"tool_use","id":"tu_1","name":"mcp__my_server__fetch","input":{}}]}}`,
		// Partial assistant snapshot 2: tu_1 finalized input + built-in Read + second parallel MCP call tu_2.
		`{"type":"assistant","timestamp":"2026-12-26T12:00:02Z","message":{"id":"m1","role":"assistant","content":[{"type":"tool_use","id":"tu_1","name":"mcp__my_server__fetch","input":{"n":2,"query":"alpha"}},{"type":"tool_use","id":"tu_builtin","name":"Read","input":{"file_path":"/tmp/x"}},{"type":"tool_use","id":"tu_2","name":"mcp__my__srv_v2__mutate","input":{}}]}}`,
		// Repeated identical final assistant snapshot must not append duplicate entries or shift SeqIndex.
		`{"type":"assistant","timestamp":"2026-12-26T12:00:02Z","message":{"id":"m1","role":"assistant","content":[{"type":"tool_use","id":"tu_1","name":"mcp__my_server__fetch","input":{"query":"alpha","n":2}},{"type":"tool_use","id":"tu_builtin","name":"Read","input":{"file_path":"/tmp/x"}},{"type":"tool_use","id":"tu_2","name":"mcp__my__srv_v2__mutate","input":{}}]}}`,
		`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_1","content":[{"type":"text","text":"fetched_ok"}]},{"type":"tool_result","tool_use_id":"tu_builtin","content":"file body"},{"type":"tool_result","tool_use_id":"tu_2","is_error":true,"content":"mutation refused"}]}}`,
		// Turn 2 starts tu_3 and stream ends mid-call before tool_result -> remains in_progress.
		`{"type":"assistant","message":{"id":"m2","role":"assistant","content":[{"type":"tool_use","id":"tu_3","name":"mcp__my_server__pending","input":null}]}}`,
	)

	reading := cl.ReadStream(harness.StreamReadContext{}, streamPath)
	if len(reading.MCPCalls) != 3 {
		t.Fatalf("MCPCalls count = %d, want 3: %+v", len(reading.MCPCalls), reading.MCPCalls)
	}

	wantArgs1, err := mcpgw.CanonicalMCPArgsDigest(json.RawMessage(`{"n":2,"query":"alpha"}`))
	if err != nil {
		t.Fatal(err)
	}
	wantRes1, err := mcpgw.CanonicalJSONDigest(json.RawMessage(`[{"type":"text","text":"fetched_ok"}]`))
	if err != nil {
		t.Fatal(err)
	}
	wantEmptyArgs, err := mcpgw.CanonicalMCPArgsDigest(nil)
	if err != nil {
		t.Fatal(err)
	}
	wantRes2, err := mcpgw.CanonicalJSONDigest(json.RawMessage(`"mutation refused"`))
	if err != nil {
		t.Fatal(err)
	}

	c0 := reading.MCPCalls[0]
	if c0.StreamCallID != "tu_1" || c0.Server != "my.server" || c0.Tool != "fetch" ||
		c0.ArgsDigest != wantArgs1 || c0.Status != "completed" || c0.ResultDigest != wantRes1 ||
		c0.SeqIndex != 0 || !c0.Timestamp.Equal(time.Date(2026, 12, 26, 12, 0, 1, 0, time.UTC)) {
		t.Errorf("MCPCalls[0] = %+v", c0)
	}

	c1 := reading.MCPCalls[1]
	if c1.StreamCallID != "tu_2" || c1.Server != "my__srv.v2" || c1.Tool != "mutate" ||
		c1.ArgsDigest != wantEmptyArgs || c1.Status != "error" || c1.ResultDigest != wantRes2 ||
		c1.SeqIndex != 1 {
		t.Errorf("MCPCalls[1] = %+v", c1)
	}

	c2 := reading.MCPCalls[2]
	if c2.StreamCallID != "tu_3" || c2.Server != "my.server" || c2.Tool != "pending" ||
		c2.ArgsDigest != wantEmptyArgs || c2.Status != "in_progress" || c2.ResultDigest != "" ||
		c2.SeqIndex != 2 {
		t.Errorf("MCPCalls[2] = %+v", c2)
	}
}

func TestCodexStreamMCPCallsZeroArgsIsErrorStatusAndSpillFallback(t *testing.T) {
	cx := harness.HeadlessFor("codex")

	wantEmptyArgs, err := mcpgw.CanonicalMCPArgsDigest(json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	formEmpty, err := form.CanonicalMCPArgsDigest(nil)
	if err != nil || formEmpty != wantEmptyArgs {
		t.Fatalf("form vs mcpgw empty args digest mismatch: %q vs %q (%v)", formEmpty, wantEmptyArgs, err)
	}

	wantPopulatedArgs, _ := mcpgw.CanonicalMCPArgsDigest(json.RawMessage(`{"b":2,"a":1}`))
	wantIsErrRes, _ := mcpgw.CanonicalJSONDigest(json.RawMessage(`{"content":[{"type":"text","text":"simulated_tool_error"}],"structuredContent":null}`))

	// Exercises:
	// 1. Zero-arg calls with {}, null, and omitted arguments all producing identical empty-object ArgsDigest ([R5]).
	// 2. MCP isError:true where Codex emits status:"failed", result != null, and error:null -> Status:"error" ([R6]).
	// 3. JSON-RPC error where Codex emits status:"failed", result:null, and error:{"message":"..."} -> Status:"error".
	// 4. Spilled arguments/results using canonicalSha256 (and fallback to sha256 when canonicalSha256 is absent).
	// 5. Anonymous (id == "") started -> completed pairing.
	streamPath := writeStreamLines(t, "codex-mcp.jsonl",
		`{"type":"thread.started","thread_id":"019d-mcp"}`,
		`{"type":"thread.init","thread_id":"019d-mcp","mcp_servers":[{"name":"my.server","status":"connected"}],"tools":["mcp__my.server__zero_omitted","mcp__my.server__is_error_tool"]}`,
		`{"type":"turn.started"}`,
		// Call 0: omitted arguments (as when codexNormalizedItem strips null arguments).
		`{"type":"item.started","item":{"id":"c0","type":"mcp_tool_call","server":"my.server","tool":"zero_omitted","status":"inProgress"}}`,
		`{"type":"item.completed","item":{"id":"c0","type":"mcp_tool_call","server":"my.server","tool":"zero_omitted","status":"completed","result":{"content":[{"type":"text","text":"ok"}]}}}`,
		// Call 1: MCP isError=true (status="failed", error=null, result!=null).
		`{"type":"item.started","item":{"id":"c1","type":"mcp_tool_call","server":"my.server","tool":"is_error_tool","status":"inProgress","arguments":{"a":1,"b":2}}}`,
		`{"type":"item.completed","item":{"id":"c1","type":"mcp_tool_call","server":"my.server","tool":"is_error_tool","status":"failed","arguments":{"b":2,"a":1},"result":{"content":[{"type":"text","text":"simulated_tool_error"}],"structuredContent":null},"error":null}}`,
		// Call 2: JSON-RPC transport/approval error (error!=null, result=null).
		`{"type":"item.completed","item":{"id":"c2","type":"mcp_tool_call","server":"my.server","tool":"rpc_fail","status":"failed","arguments":null,"result":null,"error":{"message":"-32602 invalid params"}}}`,
		// Call 3: Spilled arguments (canonicalSha256) and spilled result (fallback to sha256 when canonicalSha256 omitted).
		`{"type":"item.completed","item":{"id":"c3","type":"mcp_tool_call","server":"my.server","tool":"spilled","status":"completed","arguments_spill":{"spillRef":"raw1.json","sha256":"raw_args_sha","canonicalSha256":"canon_args_sha","bytes":300000},"result_spill":{"spillRef":"raw2.json","sha256":"raw_res_sha_fallback","bytes":400000}}}`,
		// Call 4: Anonymous (id == "") started + completed pair.
		`{"type":"item.started","item":{"type":"mcp_tool_call","server":"my.server","tool":"anon_ping","arguments":{}}}`,
		`{"type":"item.completed","item":{"type":"mcp_tool_call","server":"my.server","tool":"anon_ping","status":"completed","arguments":{}}}`,
		`{"type":"turn.completed","usage":{"input_tokens":100,"cached_input_tokens":20,"output_tokens":10}}`,
	)

	hi := cx.ReadInit(streamPath)
	if hi.MCPToolCounts["my.server"] != 2 {
		t.Fatalf("Codex ReadInit MCPToolCounts = %+v, want my.server=2", hi.MCPToolCounts)
	}

	reading := cx.ReadStream(harness.StreamReadContext{}, streamPath)
	if len(reading.MCPCalls) != 5 {
		t.Fatalf("Codex MCPCalls count = %d, want 5: %+v", len(reading.MCPCalls), reading.MCPCalls)
	}

	if c := reading.MCPCalls[0]; c.StreamCallID != "c0" || c.ArgsDigest != wantEmptyArgs || c.Status != "completed" || c.SeqIndex != 0 {
		t.Errorf("MCPCalls[0] (omitted zero-arg) = %+v, want ArgsDigest=%s", c, wantEmptyArgs)
	}
	if c := reading.MCPCalls[1]; c.StreamCallID != "c1" || c.ArgsDigest != wantPopulatedArgs || c.Status != "error" || c.ResultDigest != wantIsErrRes || c.SeqIndex != 1 {
		t.Errorf("MCPCalls[1] (MCP isError:true status:failed error:null) = %+v", c)
	}
	if c := reading.MCPCalls[2]; c.StreamCallID != "c2" || c.ArgsDigest != wantEmptyArgs || c.Status != "error" || c.ResultDigest != "" || c.SeqIndex != 2 {
		t.Errorf("MCPCalls[2] (JSON-RPC error) = %+v", c)
	}
	if c := reading.MCPCalls[3]; c.StreamCallID != "c3" || c.ArgsDigest != "canon_args_sha" || c.ResultDigest != "raw_res_sha_fallback" || c.Status != "completed" || c.SeqIndex != 3 {
		t.Errorf("MCPCalls[3] (spill ref fallback) = %+v", c)
	}
	if c := reading.MCPCalls[4]; c.StreamCallID != "" || c.Tool != "anon_ping" || c.ArgsDigest != wantEmptyArgs || c.Status != "completed" || c.SeqIndex != 4 {
		t.Errorf("MCPCalls[4] (anonymous paired call) = %+v", c)
	}
}

func TestCodexExecStreamLargeInlineMCPPayloadsOver256KiB(t *testing.T) {
	cx := harness.HeadlessFor("codex")

	// Construct >256 KiB inline arguments and >256 KiB inline result JSON as emitted
	// by the codex exec --json fallback (which writes full inline JSONL rather than
	// app-server spill files).
	largeArgBlob := strings.Repeat("A", 300*1024)
	largeResBlob := strings.Repeat("R", 320*1024)

	argsJSON, err := json.Marshal(map[string]any{
		"blob": largeArgBlob,
		"seq":  1,
	})
	if err != nil {
		t.Fatal(err)
	}
	resJSON, err := json.Marshal(map[string]any{
		"content": []map[string]any{
			{"type": "text", "text": largeResBlob},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	itemCompleted, err := json.Marshal(map[string]any{
		"type": "item.completed",
		"item": map[string]any{
			"id":        "c-large-inline",
			"type":      "mcp_tool_call",
			"server":    "my.server",
			"tool":      "bulk_transfer",
			"status":    "completed",
			"arguments": json.RawMessage(argsJSON),
			"result":    json.RawMessage(resJSON),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	streamPath := writeStreamLines(t, "codex-exec-large-inline.jsonl",
		`{"type":"thread.started","thread_id":"019d-large"}`,
		`{"type":"turn.started"}`,
		string(itemCompleted),
		`{"type":"turn.completed","usage":{"input_tokens":500,"cached_input_tokens":0,"output_tokens":50}}`,
	)

	wantArgsDigest, err := mcpgw.CanonicalMCPArgsDigest(argsJSON)
	if err != nil {
		t.Fatal(err)
	}
	wantResDigest, err := mcpgw.CanonicalJSONDigest(resJSON)
	if err != nil {
		t.Fatal(err)
	}

	reading := cx.ReadStream(harness.StreamReadContext{}, streamPath)
	if reading.End != harness.HeadlessEndTurn {
		t.Fatalf("End = %q, want %q", reading.End, harness.HeadlessEndTurn)
	}
	if len(reading.MCPCalls) != 1 {
		t.Fatalf("MCPCalls len = %d, want 1", len(reading.MCPCalls))
	}
	got := reading.MCPCalls[0]
	if got.StreamCallID != "c-large-inline" || got.Server != "my.server" || got.Tool != "bulk_transfer" || got.Status != "completed" {
		t.Fatalf("MCPCalls[0] identity/status = %+v", got)
	}
	if got.ArgsDigest != wantArgsDigest {
		t.Errorf("ArgsDigest = %s, want %s (>256 KiB inline payload truncated?)", got.ArgsDigest, wantArgsDigest)
	}
	if got.ResultDigest != wantResDigest {
		t.Errorf("ResultDigest = %s, want %s (>256 KiB inline payload truncated?)", got.ResultDigest, wantResDigest)
	}
}
