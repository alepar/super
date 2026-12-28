package mcpgw_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

func TestValidateJSONSchemaSubsetRefsAndCycles(t *testing.T) {
	schema := json.RawMessage(`{
		"type": "object",
		"required": ["id", "count", "mode", "tags", "tree"],
		"additionalProperties": false,
		"properties": {
			"id": {
				"type": "string",
				"minLength": 2,
				"maxLength": 16,
				"pattern": "^[a-z][a-z0-9_-]+$"
			},
			"count": {
				"type": "integer",
				"minimum": 1,
				"exclusiveMaximum": 100
			},
			"ratio": {
				"type": ["number", "null"],
				"exclusiveMinimum": 0,
				"maximum": 1.0
			},
			"mode": {
				"enum": ["fast", "strict"]
			},
			"version": {
				"const": 2
			},
			"tags": {
				"type": "array",
				"minItems": 1,
				"maxItems": 3,
				"items": {
					"type": "string",
					"not": {"const": "forbidden"}
				}
			},
			"choice": {
				"oneOf": [
					{"type": "string", "minLength": 3},
					{"type": "integer", "minimum": 10}
				]
			},
			"either": {
				"anyOf": [
					{"const": "alpha"},
					{"const": "beta"}
				]
			},
			"both": {
				"allOf": [
					{"type": "integer", "minimum": 5},
					{"maximum": 10}
				]
			},
			"meta": {
				"type": "object",
				"additionalProperties": {"type": "string"}
			},
			"tree": {
				"$ref": "#/$defs/node~1item"
			}
		},
		"$defs": {
			"node/item": {
				"type": "object",
				"required": ["label"],
				"properties": {
					"label": {"type": "string"},
					"child": {"$ref": "#/$defs/node~1item"}
				},
				"additionalProperties": false
			}
		}
	}`)

	validDoc := json.RawMessage(`{
		"id": "job_1",
		"count": 42,
		"ratio": 0.5,
		"mode": "strict",
		"version": 2.0,
		"tags": ["unit", "smoke"],
		"choice": 12,
		"either": "beta",
		"both": 7,
		"meta": {"owner": "ci"},
		"tree": {
			"label": "root",
			"child": {"label": "leaf"}
		}
	}`)
	if err := mcpgw.ValidateJSONSchema(schema, validDoc); err != nil {
		t.Fatalf("ValidateJSONSchema(validDoc) = %v, want nil", err)
	}

	invalidCases := []struct {
		name string
		doc  string
		want string
	}{
		{"missing required", `{"id":"ab","count":1,"mode":"fast","tags":["x"]}`, `missing required property "tree"`},
		{"extra property", `{"id":"ab","count":1,"mode":"fast","tags":["x"],"tree":{"label":"r"},"extra":1}`, `additional property "extra"`},
		{"float for integer", `{"id":"ab","count":1.5,"mode":"fast","tags":["x"],"tree":{"label":"r"}}`, `want type integer, got number`},
		{"exclusiveMaximum", `{"id":"ab","count":100,"mode":"fast","tags":["x"],"tree":{"label":"r"}}`, `>= exclusiveMaximum 100`},
		{"pattern fail", `{"id":"1bad","count":1,"mode":"fast","tags":["x"],"tree":{"label":"r"}}`, `does not match pattern`},
		{"not fail", `{"id":"ab","count":1,"mode":"fast","tags":["forbidden"],"tree":{"label":"r"}}`, `excluded "not" schema`},
		{"additionalProperties subschema fail", `{"id":"ab","count":1,"mode":"fast","tags":["x"],"tree":{"label":"r"},"meta":{"bad":123}}`, `want type string, got integer`},
		{"recursive ref child fail", `{"id":"ab","count":1,"mode":"fast","tags":["x"],"tree":{"label":"r","child":{"label":99}}}`, `/tree/child/label: want type string`},
	}
	for _, tc := range invalidCases {
		if err := mcpgw.ValidateJSONSchema(schema, json.RawMessage(tc.doc)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want substring %q", tc.name, err, tc.want)
		}
	}

	// Direct $ref cycle at the same document node fails cleanly without stack overflow.
	cyclicSchema := json.RawMessage(`{
		"$ref": "#/definitions/a",
		"definitions": {
			"a": {"$ref": "#/definitions/b"},
			"b": {"$ref": "#/definitions/a"}
		}
	}`)
	if err := mcpgw.ValidateJSONSchema(cyclicSchema, json.RawMessage(`{}`)); err == nil || !strings.Contains(err.Error(), "cyclic $ref") {
		t.Fatalf("cyclic schema = %v, want cyclic $ref error", err)
	}

	// Non-local $ref is rejected.
	extRefSchema := json.RawMessage(`{"$ref": "https://example.com/schema.json"}`)
	if err := mcpgw.ValidateJSONSchema(extRefSchema, json.RawMessage(`{}`)); err == nil || !strings.Contains(err.Error(), "unsupported non-local $ref") {
		t.Fatalf("external $ref = %v, want unsupported non-local $ref", err)
	}

	// Huge JSON exponents (|exp| > 10000) are rejected before big.Rat allocation.
	numSchema := json.RawMessage(`{"type":"object","properties":{"x":{"type":"number"}},"required":["x"]}`)
	for _, okDoc := range []string{`{"x":1e10000}`, `{"x":1e-10000}`, `{"x":-2.5E+10000}`} {
		if err := mcpgw.ValidateJSONSchema(numSchema, json.RawMessage(okDoc)); err != nil {
			t.Fatalf("ValidateJSONSchema(%s) = %v, want nil", okDoc, err)
		}
	}
	for _, badDoc := range []string{`{"x":1e10001}`, `{"x":1e-10001}`, `{"x":1e10000000}`, `{"x":-1E-10000000}`} {
		if err := mcpgw.ValidateJSONSchema(numSchema, json.RawMessage(badDoc)); !errors.Is(err, form.ErrJSONSchemaValidation) {
			t.Fatalf("ValidateJSONSchema(%s) = %v, want ErrJSONSchemaValidation", badDoc, err)
		}
	}
	if err := mcpgw.ValidateJSONSchema(json.RawMessage(`{}`), json.RawMessage(`1e10000000`)); !errors.Is(err, form.ErrJSONSchemaValidation) {
		t.Fatalf("ValidateJSONSchema(untyped huge exponent) = %v, want ErrJSONSchemaValidation", err)
	}
	if err := mcpgw.ValidateJSONSchema(json.RawMessage(`{"additionalProperties":{}}`), json.RawMessage(`{"x":1e10000000}`)); !errors.Is(err, form.ErrJSONSchemaValidation) {
		t.Fatalf("ValidateJSONSchema(additionalProperties huge exponent) = %v, want ErrJSONSchemaValidation", err)
	}
	if err := mcpgw.ValidateJSONSchema(json.RawMessage(`{"type":"number","minimum":1e10000000}`), json.RawMessage(`1`)); !errors.Is(err, form.ErrInvalidJSONSchema) {
		t.Fatalf("ValidateJSONSchema(schema minimum huge exponent) = %v, want ErrInvalidJSONSchema", err)
	}
}

func TestGatewayServerToolInputAndOutputSchemaValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var resolveCalls atomic.Int32
	res := &stubResolver{
		catalogFn: func(context.Context, mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
			return []mcpgw.Server{{
				Name: "typed",
				Tools: []mcpgw.Tool{{
					Name:        "compute",
					InputSchema: json.RawMessage(`{"type":"object","required":["x"],"additionalProperties":false,"properties":{"x":{"type":"integer","minimum":1},"mode":{"type":"string"}}}`),
					OutputSchema: json.RawMessage(`{
						"type":"object",
						"required":["answer"],
						"additionalProperties":false,
						"properties":{"answer":{"type":"integer"}}
					}`),
				}},
			}}, nil
		},
		resolveFn: func(_ context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
			resolveCalls.Add(1)
			var args struct {
				X    int    `json:"x"`
				Mode string `json:"mode"`
			}
			_ = json.Unmarshal(call.Arguments, &args)
			switch args.Mode {
			case "bad_output":
				return mcpgw.Reply{
					Content:           []mcpgw.ContentBlock{mcpgw.TextContent("secret bad structured payload")},
					StructuredContent: json.RawMessage(`{"answer":"wrong-type"}`),
				}, nil
			case "missing_output":
				return mcpgw.Reply{
					Content: []mcpgw.ContentBlock{mcpgw.TextContent("omitted structuredContent")},
				}, nil
			case "tool_error":
				return mcpgw.Reply{
					Content: []mcpgw.ContentBlock{mcpgw.TextContent("domain error allowed without outputSchema match")},
					IsError: true,
				}, nil
			default:
				return mcpgw.Reply{
					Content:           []mcpgw.ContentBlock{mcpgw.TextContent("ok")},
					StructuredContent: json.RawMessage(`{"answer":42}`),
				}, nil
			}
		},
	}

	srv, err := mcpgw.NewServer(
		res,
		mcpgw.WithListenAddr("127.0.0.1:0"),
		mcpgw.WithValidateToolInputs(true),
		mcpgw.WithValidateToolOutputs(true),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close(context.Background()) })

	reg, err := srv.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-schema", RunID: "R-schema"}, mcpgw.ToolFilter{})
	if err != nil {
		t.Fatalf("RegisterLaunch: %v", err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	u := reg.ServerURLs["typed"]

	// 1. Invalid input arguments -> JSON-RPC -32602, Resolver.Resolve NOT called, CallStatusDenied + "invalid-arguments".
	code, _, rpcResp, _ := doRPC(t, client, http.MethodPost, u, nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": "compute", "arguments": map[string]any{"x": 0}},
	})
	if code != http.StatusOK || rpcResp.Error == nil || rpcResp.Error.Code != -32602 {
		t.Fatalf("invalid input RPC = (%d, %+v), want -32602", code, rpcResp)
	}
	if resolveCalls.Load() != 0 {
		t.Fatalf("Resolver.Resolve called %d times on invalid input, want 0", resolveCalls.Load())
	}

	// 2. Valid input + valid structured output -> succeeds.
	code, _, rpcResp, wireOK := doRPC(t, client, http.MethodPost, u, nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{"name": "compute", "arguments": map[string]any{"x": 5}},
	})
	if code != http.StatusOK || rpcResp.Error != nil || !strings.Contains(wireOK, `"answer":42`) {
		t.Fatalf("valid input/output RPC = (%d, %s)", code, wireOK)
	}

	// 3. Resolver output mismatching OutputSchema -> masked from client, CallStatusResolverError + "output-schema-mismatch".
	code, _, _, wireBadOut := doRPC(t, client, http.MethodPost, u, nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "compute", "arguments": map[string]any{"x": 5, "mode": "bad_output"}},
	})
	if code != http.StatusOK || strings.Contains(wireBadOut, "wrong-type") || strings.Contains(wireBadOut, "secret bad") || !strings.Contains(wireBadOut, "tool temporarily unavailable") {
		t.Fatalf("bad outputSchema response leaked payload: (%d, %s)", code, wireBadOut)
	}

	// 4. Missing StructuredContent when OutputSchema is declared on non-error reply -> masked + "output-schema-mismatch".
	_, _, _, wireMissingOut := doRPC(t, client, http.MethodPost, u, nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "compute", "arguments": map[string]any{"x": 5, "mode": "missing_output"}},
	})
	if !strings.Contains(wireMissingOut, "tool temporarily unavailable") {
		t.Fatalf("missing structuredContent response = %s", wireMissingOut)
	}

	// 5. Domain tool error (IsError: true) bypasses OutputSchema enforcement cleanly.
	_, _, _, wireToolErr := doRPC(t, client, http.MethodPost, u, nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call",
		"params": map[string]any{"name": "compute", "arguments": map[string]any{"x": 5, "mode": "tool_error"}},
	})
	if !strings.Contains(wireToolErr, "domain error allowed") {
		t.Fatalf("tool_error reply unexpectedly masked: %s", wireToolErr)
	}

	calls := srv.LaunchCalls("L-schema")
	if len(calls) != 5 {
		t.Fatalf("LaunchCalls len = %d, want 5", len(calls))
	}
	if calls[0].Status != mcpgw.CallStatusDenied || calls[0].UnavailableCause != "invalid-arguments" {
		t.Errorf("calls[0] = %+v", calls[0])
	}
	if calls[1].Status != mcpgw.CallStatusOK {
		t.Errorf("calls[1] = %+v", calls[1])
	}
	if calls[2].Status != mcpgw.CallStatusResolverError || calls[2].UnavailableCause != "output-schema-mismatch" {
		t.Errorf("calls[2] = %+v", calls[2])
	}
	if calls[3].Status != mcpgw.CallStatusResolverError || calls[3].UnavailableCause != "output-schema-mismatch" {
		t.Errorf("calls[3] = %+v", calls[3])
	}
	if calls[4].Status != mcpgw.CallStatusToolError {
		t.Errorf("calls[4] = %+v", calls[4])
	}

	// 6. Custom WithSchemaValidator hook overrides built-in validation.
	customErr := errors.New("custom schema rejection")
	srvCustom, err := mcpgw.NewServer(
		res,
		mcpgw.WithListenAddr("127.0.0.1:0"),
		mcpgw.WithValidateToolInputs(true),
		mcpgw.WithSchemaValidator(func(_, _ json.RawMessage) error { return customErr }),
	)
	if err != nil {
		t.Fatalf("NewServer(custom): %v", err)
	}
	if err := srvCustom.Start(ctx); err != nil {
		t.Fatalf("Start(custom): %v", err)
	}
	t.Cleanup(func() { _ = srvCustom.Close(context.Background()) })
	regCustom, _ := srvCustom.RegisterLaunch(ctx, mcpgw.LaunchMeta{LaunchID: "L-cust"}, mcpgw.ToolFilter{})
	_, _, customResp, _ := doRPC(t, client, http.MethodPost, regCustom.ServerURLs["typed"], nil, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": "compute", "arguments": map[string]any{"x": 5}},
	})
	if customResp.Error == nil || !strings.Contains(customResp.Error.Message, "custom schema rejection") {
		t.Fatalf("custom schema validator response = %+v", customResp)
	}
}
