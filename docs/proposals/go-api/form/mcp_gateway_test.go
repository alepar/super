package form_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
)

func TestMCPGatewayTokenAndMode(t *testing.T) {
	goodTok := "0123456789abcdefdeadbeefcafebabe"
	if err := form.CheckMCPGatewayToken(goodTok); err != nil {
		t.Fatalf("CheckMCPGatewayToken(%q) = %v", goodTok, err)
	}
	if parsed, err := form.Parse[form.MCPGatewayToken](goodTok); err != nil || parsed.String() != goodTok {
		t.Fatalf("Parse[MCPGatewayToken] = (%q, %v)", parsed, err)
	}
	for _, bad := range []string{
		"",
		"0123456789abcdef",
		"0123456789abcdef0123456789abcdef0",
		"0123456789ABCDEF0123456789abcdef",
		"0123456789abcdef0123456789abcdeg",
		" 123456789abcdef0123456789abcdef",
	} {
		if err := form.CheckMCPGatewayToken(bad); !errors.Is(err, form.ErrNotMCPGatewayToken) {
			t.Errorf("CheckMCPGatewayToken(%q) = %v, want ErrNotMCPGatewayToken", bad, err)
		}
	}

	for _, mode := range []string{"off", "auto", "required"} {
		got, err := form.ParseMCPGatewayMode(mode)
		if err != nil || got != mode {
			t.Errorf("ParseMCPGatewayMode(%q) = (%q, %v)", mode, got, err)
		}
	}
	for _, bad := range []string{"", "ON", "Off", "true", "disabled", "auto "} {
		if _, err := form.ParseMCPGatewayMode(bad); !errors.Is(err, form.ErrNotMCPGatewayMode) {
			t.Errorf("ParseMCPGatewayMode(%q) = %v, want ErrNotMCPGatewayMode", bad, err)
		}
	}
}

func TestMCPGatewayServerNameAndPaths(t *testing.T) {
	for _, good := range []string{"github", "herdr-threads", "my.server", "my__srv.v2", "a_b", "0srv", "_srv"} {
		if err := form.CheckMCPGatewayServerName(good); err != nil {
			t.Errorf("CheckMCPGatewayServerName(%q) = %v", good, err)
		}
	}
	for _, bad := range []string{
		"",
		".",
		"..",
		"-flag",
		"a/b",
		`a\b`,
		"a?b",
		"a#b",
		"a%2Fb",
		"a=b",
		"a b",
		"srv\x00",
		"srv\n",
		"café",
	} {
		if err := form.CheckMCPGatewayServerName(bad); !errors.Is(err, form.ErrNotMCPGatewayServerName) {
			t.Errorf("CheckMCPGatewayServerName(%q) = %v, want ErrNotMCPGatewayServerName", bad, err)
		}
	}

	tok := "0123456789abcdef0123456789abcdef"
	p, err := form.FormatMCPGatewayPath(tok, "my__srv.v2")
	if err != nil || p != "/mcp/"+tok+"/my__srv.v2" {
		t.Fatalf("FormatMCPGatewayPath = (%q, %v)", p, err)
	}
	gotTok, gotSrv, ok := form.ParseMCPGatewayPath(p)
	if !ok || gotTok != tok || gotSrv != "my__srv.v2" {
		t.Fatalf("ParseMCPGatewayPath(%q) = (%q, %q, %v)", p, gotTok, gotSrv, ok)
	}

	for _, badSrv := range []string{".", "..", "a/b", "a%2Fb", "a?x=1", "a#frag", "-opt"} {
		if _, err := form.FormatMCPGatewayPath(tok, badSrv); err == nil {
			t.Errorf("FormatMCPGatewayPath accepted server %q", badSrv)
		}
	}
	for _, badPath := range []string{
		"",
		"/mcp/" + tok,
		"/mcp/" + tok + "/",
		"/mcp/" + tok + "/.",
		"/mcp/" + tok + "/..",
		"/mcp/" + tok + "/a/b",
		"/mcp/" + tok + "/a%2Fb",
		"/mcp/not-a-32-char-hex-token/github",
		"/other/" + tok + "/github",
	} {
		if _, _, ok := form.ParseMCPGatewayPath(badPath); ok {
			t.Errorf("ParseMCPGatewayPath(%q) unexpectedly succeeded", badPath)
		}
	}

	bp, err := form.FormatMCPGatewayBearerPath("github")
	if err != nil || bp != "/mcp/github" {
		t.Fatalf("FormatMCPGatewayBearerPath = (%q, %v)", bp, err)
	}
	if srv, ok := form.ParseMCPGatewayBearerPath(bp); !ok || srv != "github" {
		t.Fatalf("ParseMCPGatewayBearerPath(%q) = (%q, %v)", bp, srv, ok)
	}
	if _, ok := form.ParseMCPGatewayBearerPath("/mcp/" + tok + "/github"); ok {
		t.Error("ParseMCPGatewayBearerPath accepted multi-segment URL-token path")
	}
}

func TestMCPStoreNamespace(t *testing.T) {
	for _, good := range []string{"tools", "snapshots-v1", "cache_1", "v1.fixtures", "0", "a"} {
		if err := form.CheckMCPStoreNamespace(good); err != nil {
			t.Errorf("CheckMCPStoreNamespace(%q) = %v", good, err)
		}
	}
	for _, bad := range []string{"", ".", "..", ".hidden", "-dash", "UpperCase", "a/b", `a\b`, "a%20b", "ns space"} {
		if err := form.CheckMCPStoreNamespace(bad); !errors.Is(err, form.ErrNotMCPStoreNamespace) {
			t.Errorf("CheckMCPStoreNamespace(%q) = %v, want ErrNotMCPStoreNamespace", bad, err)
		}
	}
}

func TestParseBearerTokenAndHeaders(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
		ok   bool
	}{
		{"Bearer 0123456789abcdef0123456789abcdef", "0123456789abcdef0123456789abcdef", true},
		{"bearer secret_tok-1.2", "secret_tok-1.2", true},
		{"BEARER tok", "tok", true},
		{"", "", false},
		{"Bearer", "", false},
		{"Bearer ", "", false},
		{"Bearer  tok", "", false},
		{"Bearer tok ", "", false},
		{"Bearer tok\n", "", false},
		{"Basic dXNlcjpwYXNz", "", false},
	} {
		got, ok := form.ParseBearerToken(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Errorf("ParseBearerToken(%q) = (%q, %v), want (%q, %v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}

	for _, good := range []struct {
		host string
		port int
	}{
		{"127.0.0.1", 0},
		{"127.0.0.1", 8080},
		{"127.0.0.1:8080", 8080},
		{"localhost:8080", 8080},
		{"LOCALHOST", 8080},
		{"[::1]:8080", 8080},
		{"[::1]", 8080},
		{"::1", 0},
	} {
		if err := form.CheckLoopbackHost(good.host, good.port); err != nil {
			t.Errorf("CheckLoopbackHost(%q, %d) = %v", good.host, good.port, err)
		}
	}
	for _, bad := range []struct {
		host string
		port int
	}{
		{"", 0},
		{"0.0.0.0:8080", 8080},
		{"127.0.0.2:8080", 8080},
		{"127.0.0.1:9999", 8080},
		{"127.0.0.1:", 0},
		{"127.0.0.1:0", 0},
		{"127.0.0.1:70000", 0},
		{"localhost.evil.com:8080", 8080},
		{"evil.com", 0},
		{"[127.0.0.1]:8080", 8080},
	} {
		if err := form.CheckLoopbackHost(bad.host, bad.port); !errors.Is(err, form.ErrNonLoopbackHost) {
			t.Errorf("CheckLoopbackHost(%q, %d) = %v, want ErrNonLoopbackHost", bad.host, bad.port, err)
		}
	}

	for _, goodOrigin := range []string{
		"",
		"http://127.0.0.1",
		"http://127.0.0.1:8080",
		"https://localhost:3000",
		"http://LOCALHOST",
		"http://[::1]:8080",
	} {
		if err := form.CheckLoopbackOrigin(goodOrigin); err != nil {
			t.Errorf("CheckLoopbackOrigin(%q) = %v", goodOrigin, err)
		}
	}
	for _, badOrigin := range []string{
		"null",
		"http://evil.com",
		"https://localhost.evil.com",
		"http://127.0.0.1@evil.com",
		"http://user@127.0.0.1:8080",
		"ws://127.0.0.1:8080",
		"file:///etc/passwd",
		"http://127.0.0.2:8080",
		"http://127.0.0.1:99999",
		"http://127.0.0.1:8080?x=1",
	} {
		if err := form.CheckLoopbackOrigin(badOrigin); !errors.Is(err, form.ErrNonLoopbackOrigin) {
			t.Errorf("CheckLoopbackOrigin(%q) = %v, want ErrNonLoopbackOrigin", badOrigin, err)
		}
	}

	for _, tc := range []struct {
		accept string
		want   bool
	}{
		{"", false},
		{"application/json", false},
		{"application/json, text/event-stream", false},
		{"text/event-stream, */*", false},
		{"text/event-stream;q=0", false},
		{"text/event-stream", true},
		{"text/event-stream; charset=utf-8", true},
		{"text/event-stream, application/json;q=0", true},
	} {
		if got := form.AcceptPrefersSSEOnly(tc.accept); got != tc.want {
			t.Errorf("AcceptPrefersSSEOnly(%q) = %v, want %v", tc.accept, got, tc.want)
		}
	}
}

func TestNormalizeClaudeMCPServerSegment(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"herdr-threads", "herdr-threads"},
		{"my.server", "my_server"},
		{"srv__v2", "srv__v2"},
		{"my__srv.v2", "my__srv_v2"},
		{"a.b", "a_b"},
		{"a_b", "a_b"},
		{"my server", "my_server"},
	}
	for _, tc := range cases {
		if got := form.NormalizeClaudeMCPServerSegment(tc.in); got != tc.want {
			t.Errorf("NormalizeClaudeMCPServerSegment(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestCanonicalJSONAndMCPArgsDigest(t *testing.T) {
	a := json.RawMessage(`{ "z": [1, 2.0, -0], "a": {"y": true, "x": "<ok>&"} , "id": 9007199254740993 }`)
	b := json.RawMessage(`{"a":{"x":"<ok>&","y":true},"id":9007199254740993,"z":[1,2,0]}`)

	ca, err := form.CanonicalJSON(a)
	if err != nil {
		t.Fatalf("CanonicalJSON(a) = %v", err)
	}
	if string(ca) != string(b) {
		t.Fatalf("CanonicalJSON(a) = %s, want %s", ca, b)
	}
	da, err := form.CanonicalJSONDigest(a)
	if err != nil {
		t.Fatal(err)
	}
	db, err := form.CanonicalJSONDigest(b)
	if err != nil {
		t.Fatal(err)
	}
	if da != db || len(da) != 64 {
		t.Fatalf("digests mismatch: %q vs %q", da, db)
	}

	for _, bad := range []json.RawMessage{
		nil,
		json.RawMessage(``),
		json.RawMessage(`   `),
		json.RawMessage(`{bad`),
		json.RawMessage(`{"a":1}{"b":2}`),
		json.RawMessage([]byte{'"', 0xff, '"'}),
	} {
		if _, err := form.CanonicalJSON(bad); err == nil {
			t.Errorf("CanonicalJSON(%q) unexpectedly succeeded", bad)
		}
	}

	wantEmptyDigest, err := form.CanonicalJSONDigest(json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, zeroArg := range []json.RawMessage{
		nil,
		json.RawMessage(``),
		json.RawMessage(`   `),
		json.RawMessage("\n\t "),
		json.RawMessage(`null`),
		json.RawMessage(` null `),
		json.RawMessage(`{}`),
		json.RawMessage(` { } `),
	} {
		got, err := form.CanonicalMCPArgsDigest(zeroArg)
		if err != nil {
			t.Fatalf("CanonicalMCPArgsDigest(%q) = %v", zeroArg, err)
		}
		if got != wantEmptyDigest {
			t.Errorf("CanonicalMCPArgsDigest(%q) = %q, want %q", zeroArg, got, wantEmptyDigest)
		}
	}

	if _, err := form.CanonicalMCPArgsDigest(json.RawMessage(`{bad`)); err == nil {
		t.Error("CanonicalMCPArgsDigest accepted malformed JSON")
	}
}
