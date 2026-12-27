package sink_test

import (
	"testing"

	"github.com/alepar/super-workflow/docs/proposals/go-api/sink"
)

func TestRedactMCPGatewayURL(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "plain_url_32_hex",
			in:   "http://127.0.0.1:54321/mcp/0123456789abcdef0123456789abcdef/github",
			want: "http://127.0.0.1:54321/mcp/<redacted>/github",
		},
		{
			name: "plain_url_custom_token",
			in:   "http://127.0.0.1:54321/mcp/tok_custom_123/my__srv.v2",
			want: "http://127.0.0.1:54321/mcp/<redacted>/my__srv.v2",
		},
		{
			name: "ipv6_json_embedded",
			in:   `{"mcpServers":{"gh":{"type":"http","url":"http://[::1]:9000/mcp/deadbeefcafebabe0011223344556677/gh"}}}`,
			want: `{"mcpServers":{"gh":{"type":"http","url":"http://[::1]:9000/mcp/<redacted>/gh"}}}`,
		},
		{
			name: "toml_embedded_multiple",
			in:   `a="http://localhost:8080/mcp/tokA/srv1", b="https://127.0.0.1:8080/mcp/tokB/srv2"`,
			want: `a="http://localhost:8080/mcp/<redacted>/srv1", b="https://127.0.0.1:8080/mcp/<redacted>/srv2"`,
		},
		{
			name: "bare_path_32_hex",
			in:   "/mcp/0123456789abcdef0123456789abcdef/github",
			want: "/mcp/<redacted>/github",
		},
		{
			name: "bearer_single_segment_preserved",
			in:   "http://127.0.0.1:8080/mcp/github",
			want: "http://127.0.0.1:8080/mcp/github",
		},
		{
			name: "filesystem_path_preserved",
			in:   "--mcp-config=/workspace/mcp/configs/launch-L1.mcp.json",
			want: "--mcp-config=/workspace/mcp/configs/launch-L1.mcp.json",
		},
		{
			name: "invalid_utf8_preserved",
			in:   "prefix-\xff-http://127.0.0.1:1/mcp/0123456789abcdef0123456789abcdef/gw-\xfe",
			want: "prefix-\xff-http://127.0.0.1:1/mcp/<redacted>/gw-\xfe",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := sink.RedactMCPGatewayURL(tc.in)
			if got != tc.want {
				t.Fatalf("RedactMCPGatewayURL(%q) =\n  %q\nwant\n  %q", tc.in, got, tc.want)
			}
			// Must be idempotent.
			if twice := sink.RedactMCPGatewayURL(got); twice != got {
				t.Fatalf("not idempotent: second pass =\n  %q\nwant\n  %q", twice, got)
			}
		})
	}
}
