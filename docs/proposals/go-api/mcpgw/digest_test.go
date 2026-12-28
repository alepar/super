package mcpgw_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
)

func TestCatalogDigestOrderMetaAndPageSizeInvariance(t *testing.T) {
	c1 := []mcpgw.Server{
		{
			Name:     "beta",
			Version:  "1.0",
			PageSize: 0,
			Tools: []mcpgw.Tool{
				{
					Name:        "z_tool",
					Description: "z",
					InputSchema: json.RawMessage(`{ "type": "object", "properties": { "b": {"type":"string"}, "a": {"type":"integer"} } }`),
					Annotations: json.RawMessage(`{"readOnlyHint": true, "destructiveHint": false}`),
					Meta:        json.RawMessage(`{ "ui": { "order": 2 }, "vendor": "acme" }`),
				},
				{
					Name:        "a_tool",
					Description: "a",
					InputSchema: json.RawMessage(`{"type":"object"}`),
				},
			},
		},
		{
			Name:         "alpha.v1",
			Instructions: "use carefully",
			PageSize:     2,
			Tools: []mcpgw.Tool{
				{
					Name:         "ping",
					InputSchema:  json.RawMessage(`{"type":"object"}`),
					OutputSchema: json.RawMessage(`null`),
					Meta:         json.RawMessage(`null`),
				},
			},
		},
	}

	c2 := []mcpgw.Server{
		{
			Name:         "alpha.v1",
			Instructions: "use carefully",
			PageSize:     50, // excluded from CatalogDigest
			Tools: []mcpgw.Tool{
				{
					Name:        "ping",
					InputSchema: json.RawMessage(`{ "type" : "object" }`),
				},
			},
		},
		{
			Name:     "beta",
			Version:  "1.0",
			PageSize: 10, // excluded from CatalogDigest
			Tools: []mcpgw.Tool{
				{
					Name:        "a_tool",
					Description: "a",
					InputSchema: json.RawMessage(`{"type":"object"}`),
				},
				{
					Name:        "z_tool",
					Description: "z",
					InputSchema: json.RawMessage(`{"properties":{"a":{"type":"integer"},"b":{"type":"string"}},"type":"object"}`),
					Annotations: json.RawMessage(`{"destructiveHint":false,"readOnlyHint":true}`),
					Meta:        json.RawMessage(`{"vendor":"acme","ui":{"order":2}}`),
				},
			},
		},
	}

	d1, err := mcpgw.CatalogDigest(c1)
	if err != nil {
		t.Fatalf("CatalogDigest(c1) = %v", err)
	}
	d2, err := mcpgw.CatalogDigest(c2)
	if err != nil {
		t.Fatalf("CatalogDigest(c2) = %v", err)
	}
	if d1 != d2 {
		t.Fatalf("CatalogDigest mismatch: %q vs %q", d1, d2)
	}

	// Changing Tool.Meta must change CatalogDigest.
	c2[1].Tools[1].Meta = json.RawMessage(`{"vendor":"acme","ui":{"order":3}}`)
	dMeta, err := mcpgw.CatalogDigest(c2)
	if err != nil {
		t.Fatal(err)
	}
	if dMeta == d1 {
		t.Fatal("CatalogDigest did not change when Tool.Meta changed")
	}

	// Changing a tool schema/description must change CatalogDigest.
	c2[1].Tools[0].Description = "changed"
	d3, err := mcpgw.CatalogDigest(c2)
	if err != nil {
		t.Fatal(err)
	}
	if d3 == d1 || d3 == dMeta {
		t.Fatal("CatalogDigest did not change when tool description changed")
	}
}

func TestFilterCatalogValidationAndClaudeCollisions(t *testing.T) {
	validTool := mcpgw.Tool{Name: "ping", InputSchema: json.RawMessage(`{"type":"object"}`)}

	invalidCases := []struct {
		name    string
		servers []mcpgw.Server
	}{
		{
			name:    "slash_in_server",
			servers: []mcpgw.Server{{Name: "a/b", Tools: []mcpgw.Tool{validTool}}},
		},
		{
			name:    "dot_server",
			servers: []mcpgw.Server{{Name: ".", Tools: []mcpgw.Tool{validTool}}},
		},
		{
			name:    "dotdot_server",
			servers: []mcpgw.Server{{Name: "..", Tools: []mcpgw.Tool{validTool}}},
		},
		{
			name:    "percent_in_server",
			servers: []mcpgw.Server{{Name: "a%2Fb", Tools: []mcpgw.Tool{validTool}}},
		},
		{
			name: "duplicate_server",
			servers: []mcpgw.Server{
				{Name: "gh", Tools: []mcpgw.Tool{validTool}},
				{Name: "gh", Tools: []mcpgw.Tool{validTool}},
			},
		},
		{
			name: "claude_normalized_collision",
			servers: []mcpgw.Server{
				{Name: "a.b", Tools: []mcpgw.Tool{validTool}},
				{Name: "a_b", Tools: []mcpgw.Tool{validTool}},
			},
		},
		{
			name: "duplicate_tool",
			servers: []mcpgw.Server{
				{Name: "gh", Tools: []mcpgw.Tool{validTool, validTool}},
			},
		},
		{
			name: "wildcard_tool_name",
			servers: []mcpgw.Server{
				{Name: "gh", Tools: []mcpgw.Tool{{Name: "*", InputSchema: json.RawMessage(`{"type":"object"}`)}}},
			},
		},
		{
			name: "non_object_input_schema",
			servers: []mcpgw.Server{
				{Name: "gh", Tools: []mcpgw.Tool{{Name: "ping", InputSchema: json.RawMessage(`[]`)}}},
			},
		},
		{
			name: "empty_input_schema",
			servers: []mcpgw.Server{
				{Name: "gh", Tools: []mcpgw.Tool{{Name: "ping"}}},
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := mcpgw.FilterCatalog(tc.servers, mcpgw.ToolFilter{}); !errors.Is(err, mcpgw.ErrCatalogInvalid) {
				t.Errorf("FilterCatalog = %v, want ErrCatalogInvalid", err)
			}
			if _, err := mcpgw.CatalogDigest(tc.servers); !errors.Is(err, mcpgw.ErrCatalogInvalid) {
				t.Errorf("CatalogDigest = %v, want ErrCatalogInvalid", err)
			}
		})
	}
}

func TestFilterCatalogRulesAndEmptyServerHandling(t *testing.T) {
	obj := json.RawMessage(`{"type":"object"}`)
	catalog := []mcpgw.Server{
		{
			Name: "my__srv.v2",
			Tools: []mcpgw.Tool{
				{Name: "alpha", InputSchema: obj},
				{Name: "beta", InputSchema: obj},
			},
		},
		{
			Name: "github",
			Tools: []mcpgw.Tool{
				{Name: "get_issue", InputSchema: obj},
				{Name: "delete_repo", InputSchema: obj},
			},
		},
		{
			Name:  "empty_srv",
			Tools: nil,
		},
	}

	// Builtin-only allowlists must NOT strip MCP tools; originally empty servers stay.
	got, err := mcpgw.FilterCatalog(catalog, mcpgw.ToolFilter{
		AllowedTools:    []string{"Read", "Grep", "Bash(git status *)"},
		DisallowedTools: []string{"mcp__github__delete_repo"},
	})
	if err != nil {
		t.Fatalf("FilterCatalog builtin allow = %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("len(got) = %d, want 3", len(got))
	}
	if len(got[1].Tools) != 1 || got[1].Tools[0].Name != "get_issue" {
		t.Fatalf("github tools = %+v, want [get_issue]", got[1].Tools)
	}

	// Claude-normalized rules for dotted + "__" server names resolve unambiguously;
	// servers left with 0 tools after filtering are omitted.
	got2, err := mcpgw.FilterCatalog(catalog, mcpgw.ToolFilter{
		AllowedTools:    []string{"Read", "mcp__my__srv_v2__*"},
		DisallowedTools: []string{"mcp__my__srv.v2__beta"},
	})
	if err != nil {
		t.Fatalf("FilterCatalog normalized MCP allow = %v", err)
	}
	if len(got2) != 1 || got2[0].Name != "my__srv.v2" || len(got2[0].Tools) != 1 || got2[0].Tools[0].Name != "alpha" {
		t.Fatalf("got2 = %+v, want only my__srv.v2[alpha]", got2)
	}

	// Canonical digest delegation parity with form.
	raw := json.RawMessage(`{"b":1,"a":2}`)
	dForm, _ := form.CanonicalJSONDigest(raw)
	dGW, err := mcpgw.CanonicalJSONDigest(raw)
	if err != nil || dGW != dForm {
		t.Fatalf("CanonicalJSONDigest = (%q, %v), want %q", dGW, err, dForm)
	}
	aForm, _ := form.CanonicalMCPArgsDigest(nil)
	aGW, err := mcpgw.CanonicalMCPArgsDigest(json.RawMessage(`null`))
	if err != nil || aGW != aForm {
		t.Fatalf("CanonicalMCPArgsDigest = (%q, %v), want %q", aGW, err, aForm)
	}
}

func TestFilterCatalogLeadingDoubleUnderscoreServerRules(t *testing.T) {
	obj := json.RawMessage(`{"type":"object"}`)
	catalog := []mcpgw.Server{
		{
			Name: "__svc",
			Tools: []mcpgw.Tool{
				{Name: "ping", InputSchema: obj},
				{Name: "drop", InputSchema: obj},
			},
		},
		{
			Name: "___svc",
			Tools: []mcpgw.Tool{
				{Name: "status", InputSchema: obj},
			},
		},
		{
			Name: "alpha",
			Tools: []mcpgw.Tool{
				{Name: "echo", InputSchema: obj},
			},
		},
	}

	// Exact allowlist targeting "__svc".
	exactAllow, err := mcpgw.FilterCatalog(catalog, mcpgw.ToolFilter{
		AllowedTools: []string{"mcp____svc__ping"},
	})
	if err != nil {
		t.Fatalf("FilterCatalog exact allow on __svc: %v", err)
	}
	if len(exactAllow) != 1 || exactAllow[0].Name != "__svc" || len(exactAllow[0].Tools) != 1 || exactAllow[0].Tools[0].Name != "ping" {
		t.Fatalf("exact allow on __svc = %+v, want [__svc[ping]]", exactAllow)
	}

	// Wildcard allowlist + exact denylist on "__svc".
	wildAllowDenyOne, err := mcpgw.FilterCatalog(catalog, mcpgw.ToolFilter{
		AllowedTools:    []string{"mcp____svc__*"},
		DisallowedTools: []string{"mcp____svc__drop"},
	})
	if err != nil {
		t.Fatalf("FilterCatalog wildcard allow + exact deny on __svc: %v", err)
	}
	if len(wildAllowDenyOne) != 1 || wildAllowDenyOne[0].Name != "__svc" || len(wildAllowDenyOne[0].Tools) != 1 || wildAllowDenyOne[0].Tools[0].Name != "ping" {
		t.Fatalf("wildcard allow + exact deny on __svc = %+v, want [__svc[ping]]", wildAllowDenyOne)
	}

	// Exact denylist without allowlist strips only "__svc.drop".
	exactDeny, err := mcpgw.FilterCatalog(catalog, mcpgw.ToolFilter{
		DisallowedTools: []string{"mcp____svc__drop"},
	})
	if err != nil {
		t.Fatalf("FilterCatalog exact deny on __svc: %v", err)
	}
	if len(exactDeny) != 3 || len(exactDeny[0].Tools) != 1 || exactDeny[0].Tools[0].Name != "ping" {
		t.Fatalf("exact deny on __svc = %+v, want __svc[ping] + ___svc + alpha", exactDeny)
	}

	// Wildcard denylist on "__svc" and "___svc" leaves only "alpha".
	wildDeny, err := mcpgw.FilterCatalog(catalog, mcpgw.ToolFilter{
		DisallowedTools: []string{"mcp____svc__*", "mcp_____svc__*"},
	})
	if err != nil {
		t.Fatalf("FilterCatalog wildcard deny on __svc/___svc: %v", err)
	}
	if len(wildDeny) != 1 || wildDeny[0].Name != "alpha" {
		t.Fatalf("wildcard deny on __svc/___svc = %+v, want [alpha]", wildDeny)
	}

	// Allowlist targeting a non-present "__"-prefixed server must still activate MCP allowlist filtering.
	unknownAllow, err := mcpgw.FilterCatalog(catalog, mcpgw.ToolFilter{
		AllowedTools: []string{"mcp____missing__ping"},
	})
	if err != nil {
		t.Fatalf("FilterCatalog unknown __missing allow: %v", err)
	}
	if len(unknownAllow) != 0 {
		t.Fatalf("unknown __missing allow = %+v, want empty catalog", unknownAllow)
	}
}

func TestCatalogDigestToolMetaAndServerPageSize(t *testing.T) {
	schema := json.RawMessage(`{"type":"object"}`)
	base := []mcpgw.Server{
		{
			Name:     "alpha",
			PageSize: 1,
			Tools: []mcpgw.Tool{
				{
					Name:        "search",
					InputSchema: schema,
					Meta:        json.RawMessage(`{"b":2,"a":1}`),
				},
			},
		},
	}
	reorderedAndRepaged := []mcpgw.Server{
		{
			Name:     "alpha",
			PageSize: 50, // transport-only pagination size must not perturb CatalogDigest
			Tools: []mcpgw.Tool{
				{
					Name:        "search",
					InputSchema: schema,
					Meta:        json.RawMessage(`{ "a" : 1 , "b" : 2 }`),
				},
			},
		},
	}
	changedMeta := []mcpgw.Server{
		{
			Name: "alpha",
			Tools: []mcpgw.Tool{
				{
					Name:        "search",
					InputSchema: schema,
					Meta:        json.RawMessage(`{"a":1,"b":3}`),
				},
			},
		},
	}

	dBase, err := mcpgw.CatalogDigest(base)
	if err != nil {
		t.Fatalf("CatalogDigest(base): %v", err)
	}
	dRepaged, err := mcpgw.CatalogDigest(reorderedAndRepaged)
	if err != nil {
		t.Fatalf("CatalogDigest(reorderedAndRepaged): %v", err)
	}
	if dBase != dRepaged {
		t.Fatalf("CatalogDigest changed across canonical Tool.Meta or Server.PageSize: %q vs %q", dBase, dRepaged)
	}

	dChanged, err := mcpgw.CatalogDigest(changedMeta)
	if err != nil {
		t.Fatalf("CatalogDigest(changedMeta): %v", err)
	}
	if dBase == dChanged {
		t.Fatalf("CatalogDigest ignored Tool.Meta change: %q", dBase)
	}

	// Non-object Tool.Meta must fail catalog validation.
	badMeta := []mcpgw.Server{
		{
			Name: "alpha",
			Tools: []mcpgw.Tool{
				{
					Name:        "search",
					InputSchema: schema,
					Meta:        json.RawMessage(`["not-an-object"]`),
				},
			},
		},
	}
	if _, err := mcpgw.CatalogDigest(badMeta); !errors.Is(err, mcpgw.ErrCatalogInvalid) {
		t.Fatalf("CatalogDigest(non-object Tool.Meta) = %v, want ErrCatalogInvalid", err)
	}
}
