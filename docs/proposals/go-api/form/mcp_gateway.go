package form

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// MCPGatewayModeOff disables MCP gateway interception.
	MCPGatewayModeOff = "off"
	// MCPGatewayModeAuto enables MCP gateway interception when configured.
	MCPGatewayModeAuto = "auto"
	// MCPGatewayModeRequired fails closed when MCP gateway interception is unavailable.
	MCPGatewayModeRequired = "required"

	// MCPGatewayLivePath is the loopback-only zero-secret gateway liveness route.
	MCPGatewayLivePath = "/_live"

	// MCPReceiptRedactionNone disables receipt redaction.
	MCPReceiptRedactionNone = "none"
	// MCPReceiptRedactionPrivate omits private resolver metadata, unavailable cause, and cache fields.
	MCPReceiptRedactionPrivate = "private"
	// MCPReceiptRedactionAll omits both private resolver metadata and argument/reply digests.
	MCPReceiptRedactionAll = "all"

	defaultLaunchConfigPrefix = "launch-"
	maxLaunchPrefixBytes      = 64
	mcpGatewayPathPrefix      = "/mcp/"
	maxStoreNSBytes           = 128
)

var (
	// ErrNotMCPGatewayToken refuses a string that is not 32 lowercase hex characters.
	ErrNotMCPGatewayToken = errors.New("want 32 lowercase hex characters")
	// ErrNotMCPGatewayMode refuses a string outside off|auto|required.
	ErrNotMCPGatewayMode = errors.New("want off, auto, or required")
	// ErrNotMCPReceiptRedaction refuses a string outside none|private|all.
	ErrNotMCPReceiptRedaction = errors.New("want none, private, or all")
	// ErrNotMCPGatewayServerName refuses a server name unsafe for gateway URL path routing.
	ErrNotMCPGatewayServerName = errors.New("invalid MCP gateway server name")
	// ErrNotMCPGatewayLaunchConfigPrefix refuses a launch config filename prefix unsafe for single-directory placement.
	ErrNotMCPGatewayLaunchConfigPrefix = errors.New("invalid MCP gateway launch config prefix")
	// ErrNotMCPStoreNamespace refuses a store namespace unsafe for filesystem directory layout.
	ErrNotMCPStoreNamespace = errors.New("invalid MCP store namespace")
	// ErrNonLoopbackHost refuses an HTTP Host header that is not loopback or mismatches listenPort.
	ErrNonLoopbackHost = errors.New("non-loopback Host header")
	// ErrNonLoopbackOrigin refuses an HTTP Origin header that is neither empty nor loopback http/https.
	ErrNonLoopbackOrigin = errors.New("non-loopback Origin header")
)

var mcpGatewayModeWords = []string{
	MCPGatewayModeOff,
	MCPGatewayModeAuto,
	MCPGatewayModeRequired,
}

var mcpReceiptRedactionWords = []string{
	MCPReceiptRedactionNone,
	MCPReceiptRedactionPrivate,
	MCPReceiptRedactionAll,
}

// MCPGatewayToken is the grammar of a 128-bit launch or admin hex token: ^[0-9a-f]{32}$.
type MCPGatewayToken struct{}

var _ Patterned = MCPGatewayToken{}

func (MCPGatewayToken) Name() string    { return "mcp-gateway-token" }
func (MCPGatewayToken) Pattern() string { return "^[0-9a-f]{32}$" }
func (MCPGatewayToken) Samples() []string {
	return []string{
		"0123456789abcdef0123456789abcdef",
		"deadbeefcafebabe0011223344556677",
	}
}

func (MCPGatewayToken) Check(s string) error {
	return CheckMCPGatewayToken(s)
}

// CheckMCPGatewayToken validates that s is exactly 32 lowercase ASCII hex characters.
func CheckMCPGatewayToken(s string) error {
	if len(s) != 32 {
		return fmt.Errorf("%w: got length %d", ErrNotMCPGatewayToken, len(s))
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if !((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')) {
			return fmt.Errorf("%w: invalid byte at index %d", ErrNotMCPGatewayToken, i)
		}
	}
	return nil
}

// MCPGatewayMode is the closed vocabulary "off", "auto", "required".
type MCPGatewayMode struct{}

var _ Enumerated = MCPGatewayMode{}

func (MCPGatewayMode) Name() string      { return "mcp-gateway-mode" }
func (MCPGatewayMode) Samples() []string { return append([]string(nil), mcpGatewayModeWords...) }
func (MCPGatewayMode) Values() []string  { return append([]string(nil), mcpGatewayModeWords...) }

func (MCPGatewayMode) Check(s string) error {
	_, err := ParseMCPGatewayMode(s)
	return err
}

// CheckMCPGatewayMode validates that s is one of "off", "auto", or "required".
func CheckMCPGatewayMode(s string) error {
	_, err := ParseMCPGatewayMode(s)
	return err
}

// ParseMCPGatewayMode parses s as one of "off", "auto", or "required".
func ParseMCPGatewayMode(s string) (string, error) {
	switch s {
	case MCPGatewayModeOff, MCPGatewayModeAuto, MCPGatewayModeRequired:
		return s, nil
	default:
		return "", fmt.Errorf("%w: got %q", ErrNotMCPGatewayMode, s)
	}
}

// MCPReceiptRedaction is the closed vocabulary "none", "private", "all".
type MCPReceiptRedaction struct{}

var _ Enumerated = MCPReceiptRedaction{}

func (MCPReceiptRedaction) Name() string { return "mcp-receipt-redaction" }
func (MCPReceiptRedaction) Samples() []string {
	return append([]string(nil), mcpReceiptRedactionWords...)
}
func (MCPReceiptRedaction) Values() []string {
	return append([]string(nil), mcpReceiptRedactionWords...)
}

func (MCPReceiptRedaction) Check(s string) error {
	_, _, err := ParseMCPReceiptRedaction(s)
	return err
}

// CheckMCPReceiptRedaction validates that s is one of "none", "private", or "all".
func CheckMCPReceiptRedaction(s string) error {
	_, _, err := ParseMCPReceiptRedaction(s)
	return err
}

// ParseMCPReceiptRedaction parses s ("none", "private", or "all") into boolean
// redaction flags (omitPrivateMeta, omitDigests).
func ParseMCPReceiptRedaction(s string) (omitPrivateMeta, omitDigests bool, err error) {
	switch s {
	case MCPReceiptRedactionNone:
		return false, false, nil
	case MCPReceiptRedactionPrivate:
		return true, false, nil
	case MCPReceiptRedactionAll:
		return true, true, nil
	default:
		return false, false, fmt.Errorf("%w: got %q", ErrNotMCPReceiptRedaction, s)
	}
}

// MCPGatewayServerName is the grammar of a URL-segment-safe MCP server name:
// [A-Za-z0-9._-]+, not starting with '-', and neither "." nor "..".
type MCPGatewayServerName struct{}

var _ Patterned = MCPGatewayServerName{}

func (MCPGatewayServerName) Name() string    { return "mcp-gateway-server-name" }
func (MCPGatewayServerName) Pattern() string { return "^[A-Za-z0-9_][A-Za-z0-9._-]*$" }
func (MCPGatewayServerName) Samples() []string {
	return []string{"herdr-threads", "github_mcp", "db.prod", "srv__v2"}
}

func (MCPGatewayServerName) Check(s string) error {
	return CheckMCPGatewayServerName(s)
}

func isGatewayServerNameByte(b byte) bool {
	return (b >= 'A' && b <= 'Z') ||
		(b >= 'a' && b <= 'z') ||
		(b >= '0' && b <= '9') ||
		b == '.' || b == '_' || b == '-'
}

// CheckMCPGatewayServerName validates an MCP server name for safe single-segment
// HTTP path routing: non-empty [A-Za-z0-9._-]+, not starting with '-', and not
// "." or ".." (rejecting '/', '\', '?', '#', '%', '.', '..', whitespace, and '=').
func CheckMCPGatewayServerName(s string) error {
	if s == "" {
		return fmt.Errorf("%w: empty server name", ErrNotMCPGatewayServerName)
	}
	if s == "." || s == ".." {
		return fmt.Errorf("%w: %q is a dot path segment", ErrNotMCPGatewayServerName, s)
	}
	if s[0] == '-' {
		return fmt.Errorf("%w: %q must not start with '-'", ErrNotMCPGatewayServerName, s)
	}
	for i := 0; i < len(s); i++ {
		if !isGatewayServerNameByte(s[i]) {
			return fmt.Errorf("%w: %q must contain only [A-Za-z0-9._-]", ErrNotMCPGatewayServerName, s)
		}
	}
	return nil
}

// MCPStoreNamespace is the grammar of a case-insensitive-filesystem-safe store
// namespace directory name: 1..128 bytes matching ^[a-z0-9][a-z0-9._-]*$.
type MCPStoreNamespace struct{}

var _ Patterned = MCPStoreNamespace{}

func (MCPStoreNamespace) Name() string    { return "mcp-store-namespace" }
func (MCPStoreNamespace) Pattern() string { return "^[a-z0-9][a-z0-9._-]*$" }
func (MCPStoreNamespace) Samples() []string {
	return []string{"tools", "snapshots-v1", "cache_1", "v1.fixtures"}
}

func (MCPStoreNamespace) Check(s string) error {
	return CheckMCPStoreNamespace(s)
}

// CheckMCPStoreNamespace validates a store namespace: 1..128 bytes starting with
// [a-z0-9] followed by [a-z0-9._-]* (rejecting empty, '.', '..', path separators,
// leading '-' or '.', and uppercase letters that collide on case-insensitive filesystems).
func CheckMCPStoreNamespace(s string) error {
	if s == "" {
		return fmt.Errorf("%w: empty namespace", ErrNotMCPStoreNamespace)
	}
	if len(s) > maxStoreNSBytes {
		return fmt.Errorf("%w: %q exceeds %d bytes", ErrNotMCPStoreNamespace, s, maxStoreNSBytes)
	}
	if !isLowerAlphaNum(s[0]) {
		return fmt.Errorf("%w: %q must start with [a-z0-9]", ErrNotMCPStoreNamespace, s)
	}
	for i := 1; i < len(s); i++ {
		b := s[i]
		if !isLowerAlphaNum(b) && b != '.' && b != '_' && b != '-' {
			return fmt.Errorf("%w: %q must contain only [a-z0-9._-]", ErrNotMCPStoreNamespace, s)
		}
	}
	return nil
}

// FormatMCPGatewayPath formats a per-launch token and server name as "/mcp/<token>/<server>".
func FormatMCPGatewayPath(token, server string) (string, error) {
	if err := CheckMCPGatewayToken(token); err != nil {
		return "", err
	}
	if err := CheckMCPGatewayServerName(server); err != nil {
		return "", err
	}
	return mcpGatewayPathPrefix + token + "/" + server, nil
}

// ParseMCPGatewayPath strictly parses "/mcp/<token>/<server>".
func ParseMCPGatewayPath(path string) (token, server string, ok bool) {
	rest, hasPrefix := strings.CutPrefix(path, mcpGatewayPathPrefix)
	if !hasPrefix {
		return "", "", false
	}
	tok, srv, found := strings.Cut(rest, "/")
	if !found {
		return "", "", false
	}
	if CheckMCPGatewayToken(tok) != nil || CheckMCPGatewayServerName(srv) != nil {
		return "", "", false
	}
	return tok, srv, true
}

// FormatMCPGatewayBearerPath formats a bearer-authenticated server route as "/mcp/<server>".
func FormatMCPGatewayBearerPath(server string) (string, error) {
	if err := CheckMCPGatewayServerName(server); err != nil {
		return "", err
	}
	return mcpGatewayPathPrefix + server, nil
}

// ParseMCPGatewayBearerPath strictly parses "/mcp/<server>".
func ParseMCPGatewayBearerPath(path string) (server string, ok bool) {
	srv, hasPrefix := strings.CutPrefix(path, mcpGatewayPathPrefix)
	if !hasPrefix || CheckMCPGatewayServerName(srv) != nil {
		return "", false
	}
	return srv, true
}

// ParseBearerToken parses an HTTP Authorization header carrying a case-insensitive
// "Bearer <token>" credential where <token> is non-empty visible ASCII without
// whitespace or control characters.
func ParseBearerToken(header string) (token string, ok bool) {
	const prefix = "Bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return "", false
	}
	tok := header[len(prefix):]
	for i := 0; i < len(tok); i++ {
		b := tok[i]
		if b <= ' ' || b >= 0x7f {
			return "", false
		}
	}
	return tok, true
}

func isLoopbackHostname(host string) bool {
	return host == "127.0.0.1" || host == "::1" || strings.EqualFold(host, "localhost")
}

func splitHTTPAuthority(authority string, allowBareIPv6 bool) (host, portStr string, ok bool) {
	if authority == "" || !utf8.ValidString(authority) {
		return "", "", false
	}
	for i := 0; i < len(authority); i++ {
		b := authority[i]
		if b <= ' ' || b >= 0x7f || b == '/' || b == '\\' || b == '@' || b == '?' || b == '#' {
			return "", "", false
		}
	}
	if authority[0] == '[' {
		if authority[len(authority)-1] == ']' {
			inner := authority[1 : len(authority)-1]
			if !strings.Contains(inner, ":") {
				return "", "", false
			}
			return inner, "", true
		}
		h, p, err := net.SplitHostPort(authority)
		if err != nil || p == "" || !strings.Contains(h, ":") {
			return "", "", false
		}
		return h, p, true
	}
	colons := strings.Count(authority, ":")
	switch colons {
	case 0:
		return authority, "", true
	case 1:
		h, p, _ := strings.Cut(authority, ":")
		if h == "" || p == "" {
			return "", "", false
		}
		return h, p, true
	default:
		if allowBareIPv6 {
			return authority, "", true
		}
		return "", "", false
	}
}

// CheckLoopbackHost validates an HTTP Host header against DNS-rebinding attacks:
// accepts only 127.0.0.1, ::1 (bracketed or bare), or localhost (case-insensitive),
// and when listenPort > 0 requires any port present in hostHeader to match listenPort.
func CheckLoopbackHost(hostHeader string, listenPort int) error {
	if listenPort < 0 || listenPort > 65535 {
		return fmt.Errorf("%w: invalid listen port %d", ErrNonLoopbackHost, listenPort)
	}
	host, portStr, ok := splitHTTPAuthority(hostHeader, true)
	if !ok || !isLoopbackHostname(host) {
		return fmt.Errorf("%w: %q", ErrNonLoopbackHost, hostHeader)
	}
	if portStr != "" {
		port, valid := parseCanonicalPositiveInt(portStr)
		if !valid || port > 65535 {
			return fmt.Errorf("%w: invalid port in %q", ErrNonLoopbackHost, hostHeader)
		}
		if listenPort > 0 && port != listenPort {
			return fmt.Errorf("%w: port %d in %q does not match listen port %d", ErrNonLoopbackHost, port, hostHeader, listenPort)
		}
	}
	return nil
}

// CheckLoopbackOrigin validates an HTTP Origin header: allows empty Origin, or
// http/https URLs with no userinfo whose hostname is 127.0.0.1, ::1, or localhost
// (case-insensitive) and whose optional port is in 1..65535.
func CheckLoopbackOrigin(originHeader string) error {
	if originHeader == "" {
		return nil
	}
	if !utf8.ValidString(originHeader) {
		return fmt.Errorf("%w: invalid UTF-8", ErrNonLoopbackOrigin)
	}
	for i := 0; i < len(originHeader); i++ {
		b := originHeader[i]
		if b <= ' ' || b == 0x7f {
			return fmt.Errorf("%w: %q", ErrNonLoopbackOrigin, originHeader)
		}
	}
	u, err := url.Parse(originHeader)
	if err != nil {
		return fmt.Errorf("%w: %q", ErrNonLoopbackOrigin, originHeader)
	}
	if !strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https") {
		return fmt.Errorf("%w: non-http(s) scheme in %q", ErrNonLoopbackOrigin, originHeader)
	}
	if u.User != nil || u.Opaque != "" || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("%w: %q", ErrNonLoopbackOrigin, originHeader)
	}
	host, portStr, ok := splitHTTPAuthority(u.Host, false)
	if !ok || !isLoopbackHostname(host) {
		return fmt.Errorf("%w: %q", ErrNonLoopbackOrigin, originHeader)
	}
	if portStr != "" {
		if port, valid := parseCanonicalPositiveInt(portStr); !valid || port > 65535 {
			return fmt.Errorf("%w: invalid port in %q", ErrNonLoopbackOrigin, originHeader)
		}
	}
	return nil
}

func acceptQIsZero(params []string) bool {
	for _, rawParam := range params {
		k, v, ok := strings.Cut(rawParam, "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(k), "q") {
			continue
		}
		qStr := strings.TrimSpace(v)
		q, err := strconv.ParseFloat(qStr, 64)
		if err == nil && q == 0 {
			return true
		}
	}
	return false
}

// AcceptPrefersSSEOnly reports whether an HTTP Accept header requests
// text/event-stream (with q > 0) without also accepting application/json,
// application/*, or */*.
func AcceptPrefersSSEOnly(acceptHeader string) bool {
	if acceptHeader == "" {
		return false
	}
	hasSSE := false
	hasJSON := false
	for _, item := range strings.Split(acceptHeader, ",") {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		parts := strings.Split(trimmed, ";")
		mediaType := strings.ToLower(strings.TrimSpace(parts[0]))
		if acceptQIsZero(parts[1:]) {
			continue
		}
		switch mediaType {
		case "text/event-stream":
			hasSSE = true
		case "application/json", "application/*", "*/*":
			hasJSON = true
		}
	}
	return hasSSE && !hasJSON
}

// NormalizeClaudeMCPServerSegment maps characters outside [A-Za-z0-9_-] (such as
// '.' or spaces) to '_' to match Claude Code's MCP tool and permission-rule
// server-segment normalization.
func NormalizeClaudeMCPServerSegment(server string) string {
	var b strings.Builder
	b.Grow(len(server))
	for _, r := range server {
		if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// CanonicalJSON parses raw as a single valid UTF-8 JSON value and returns its
// canonical compact UTF-8 representation with recursively sorted object keys
// and normalized numeric literals.
func CanonicalJSON(raw json.RawMessage) ([]byte, error) {
	if !utf8.Valid(raw) {
		return nil, ErrInvalidUTF8
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, ErrEmpty
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("trailing data after JSON value")
		}
		return nil, err
	}
	var buf bytes.Buffer
	if err := writeCanonicalJSON(&buf, val); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeCanonicalJSONString(buf *bytes.Buffer, s string) error {
	var tmp bytes.Buffer
	enc := json.NewEncoder(&tmp)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return err
	}
	out := tmp.Bytes()
	if len(out) > 0 && out[len(out)-1] == '\n' {
		out = out[:len(out)-1]
	}
	buf.Write(out)
	return nil
}

func writeCanonicalJSONNumber(buf *bytes.Buffer, n json.Number) error {
	s := n.String()
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		buf.WriteString(strconv.FormatInt(i, 10))
		return nil
	}
	if len(s) > 0 && s[0] != '-' {
		if u, err := strconv.ParseUint(s, 10, 64); err == nil {
			buf.WriteString(strconv.FormatUint(u, 10))
			return nil
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return fmt.Errorf("invalid JSON number %q", s)
	}
	if f == 0 {
		buf.WriteByte('0')
		return nil
	}
	encoded, err := json.Marshal(f)
	if err != nil {
		return err
	}
	buf.Write(encoded)
	return nil
}

func writeCanonicalJSON(buf *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case nil:
		buf.WriteString("null")
		return nil
	case bool:
		if x {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
		return nil
	case json.Number:
		return writeCanonicalJSONNumber(buf, x)
	case string:
		return writeCanonicalJSONString(buf, x)
	case []any:
		buf.WriteByte('[')
		for i, elem := range x {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonicalJSON(buf, elem); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
		return nil
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonicalJSONString(buf, k); err != nil {
				return err
			}
			buf.WriteByte(':')
			if err := writeCanonicalJSON(buf, x[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
		return nil
	default:
		return fmt.Errorf("unexpected JSON value type %T", v)
	}
}

// CanonicalJSONDigest returns the lowercase hex SHA-256 digest of CanonicalJSON(raw).
func CanonicalJSONDigest(raw json.RawMessage) (string, error) {
	canon, err := CanonicalJSON(raw)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canon)
	return hex.EncodeToString(sum[:]), nil
}

// IsSafeSinglePathSegment reports whether s is a non-empty valid UTF-8 single
// directory segment containing no '/', '\', NUL, or "." / "..".
func IsSafeSinglePathSegment(s string) bool {
	if s == "" || s == "." || s == ".." || !utf8.ValidString(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] == '/' || s[i] == '\\' || s[i] == 0 {
			return false
		}
	}
	return true
}

// MCPGatewayLaunchConfigPrefix is the grammar of a safe single-directory launch
// config filename prefix: 1..64 bytes matching ^[A-Za-z0-9_][A-Za-z0-9._-]*$.
type MCPGatewayLaunchConfigPrefix struct{}

var _ Patterned = MCPGatewayLaunchConfigPrefix{}

func (MCPGatewayLaunchConfigPrefix) Name() string { return "mcp-gateway-launch-config-prefix" }
func (MCPGatewayLaunchConfigPrefix) Pattern() string {
	return "^[A-Za-z0-9_][A-Za-z0-9._-]*$"
}
func (MCPGatewayLaunchConfigPrefix) Samples() []string {
	return []string{"launch-", "mcp-", "cfg_", "client.v1-"}
}

func (MCPGatewayLaunchConfigPrefix) Check(s string) error {
	return CheckMCPGatewayLaunchConfigPrefix(s)
}

// CheckMCPGatewayLaunchConfigPrefix validates a launch config filename prefix:
// 1..64 bytes starting with [A-Za-z0-9_] followed by [A-Za-z0-9._-]*.
func CheckMCPGatewayLaunchConfigPrefix(s string) error {
	if s == "" {
		return fmt.Errorf("%w: empty prefix", ErrNotMCPGatewayLaunchConfigPrefix)
	}
	if len(s) > maxLaunchPrefixBytes {
		return fmt.Errorf("%w: %q exceeds %d bytes", ErrNotMCPGatewayLaunchConfigPrefix, s, maxLaunchPrefixBytes)
	}
	first := s[0]
	if !((first >= 'A' && first <= 'Z') || (first >= 'a' && first <= 'z') || (first >= '0' && first <= '9') || first == '_') {
		return fmt.Errorf("%w: %q must start with [A-Za-z0-9_]", ErrNotMCPGatewayLaunchConfigPrefix, s)
	}
	for i := 1; i < len(s); i++ {
		if !isGatewayServerNameByte(s[i]) {
			return fmt.Errorf("%w: %q must contain only [A-Za-z0-9._-]", ErrNotMCPGatewayLaunchConfigPrefix, s)
		}
	}
	return nil
}

// FormatMCPGatewayLaunchConfigFilename formats the default per-launch MCP config
// filename "launch-<launchID>.mcp.json".
func FormatMCPGatewayLaunchConfigFilename(launchID string) string {
	return FormatMCPGatewayLaunchConfigFilenameWithPrefix(defaultLaunchConfigPrefix, launchID)
}

// FormatMCPGatewayLaunchConfigFilenameWithPrefix formats "<prefix><launchID>.mcp.json",
// defaulting empty prefix to "launch-".
func FormatMCPGatewayLaunchConfigFilenameWithPrefix(prefix, launchID string) string {
	if prefix == "" {
		prefix = defaultLaunchConfigPrefix
	}
	return prefix + launchID + ".mcp.json"
}

// ParseMCPGatewayLaunchConfigFilename parses "launch-<launchID>.mcp.json" where
// launchID is a safe single path segment.
func ParseMCPGatewayLaunchConfigFilename(name string) (launchID string, ok bool) {
	return ParseMCPGatewayLaunchConfigFilenameWithPrefix(defaultLaunchConfigPrefix, name)
}

// ParseMCPGatewayLaunchConfigFilenameWithPrefix parses "<prefix><launchID>.mcp.json"
// where launchID is a safe single path segment, defaulting empty prefix to "launch-".
func ParseMCPGatewayLaunchConfigFilenameWithPrefix(prefix, name string) (launchID string, ok bool) {
	if prefix == "" {
		prefix = defaultLaunchConfigPrefix
	}
	rest, hasPrefix := strings.CutPrefix(name, prefix)
	if !hasPrefix {
		return "", false
	}
	id, hasSuffix := strings.CutSuffix(rest, ".mcp.json")
	if !hasSuffix || !IsSafeSinglePathSegment(id) {
		return "", false
	}
	return id, true
}

// BindMCPGatewayTokenEnv expands "${<varName>}" placeholders in planEnv values
// to token (dropping any pre-existing varName assignment) and appends
// "<varName>=<token>" when token is non-empty.
func BindMCPGatewayTokenEnv(planEnv []string, varName, token string) []string {
	if varName == "" || token == "" {
		return slices.Clone(planEnv)
	}
	placeholder := "${" + varName + "}"
	out := make([]string, 0, len(planEnv)+1)
	for _, entry := range planEnv {
		k, v, hasEq := strings.Cut(entry, "=")
		if !hasEq {
			out = append(out, entry)
			continue
		}
		if k == varName {
			continue
		}
		if strings.Contains(v, placeholder) {
			v = strings.ReplaceAll(v, placeholder, token)
			out = append(out, k+"="+v)
			continue
		}
		out = append(out, entry)
	}
	out = append(out, varName+"="+token)
	return out
}

// CanonicalJSONRPCID validates raw as a JSON-RPC 2.0 request id (null, string,
// or arbitrary-precision RFC 8259 number) and returns a lossless canonical key
// preserving full integer/decimal precision and exponent range.
func CanonicalJSONRPCID(raw json.RawMessage) (string, bool) {
	if !utf8.Valid(raw) {
		return "", false
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", false
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return "null", true
	}
	switch trimmed[0] {
	case '"':
		var s string
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		if err := dec.Decode(&s); err != nil {
			return "", false
		}
		var extra any
		if dec.Decode(&extra) != io.EOF {
			return "", false
		}
		return "s:" + s, true
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return canonicalJSONRPCNumberKey(trimmed)
	default:
		return "", false
	}
}

func canonicalJSONRPCNumberKey(b []byte) (string, bool) {
	i := 0
	neg := false
	if b[i] == '-' {
		neg = true
		i++
		if i >= len(b) {
			return "", false
		}
	}

	intStart := i
	if b[i] == '0' {
		i++
		if i < len(b) && b[i] >= '0' && b[i] <= '9' {
			return "", false
		}
	} else if b[i] >= '1' && b[i] <= '9' {
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return "", false
	}
	intDigits := b[intStart:i]

	var fracDigits []byte
	if i < len(b) && b[i] == '.' {
		i++
		fracStart := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == fracStart {
			return "", false
		}
		fracDigits = b[fracStart:i]
	}

	expNeg := false
	var expDigits []byte
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			expNeg = b[i] == '-'
			i++
		}
		expStart := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == expStart {
			return "", false
		}
		expDigits = b[expStart:i]
	}

	if i != len(b) {
		return "", false
	}

	all := make([]byte, 0, len(intDigits)+len(fracDigits))
	all = append(all, intDigits...)
	all = append(all, fracDigits...)

	firstNZ := -1
	lastNZ := -1
	for idx, ch := range all {
		if ch != '0' {
			if firstNZ < 0 {
				firstNZ = idx
			}
			lastNZ = idx
		}
	}
	if firstNZ < 0 {
		return "n:0", true
	}

	sig := all[firstNZ : lastNZ+1]
	expInt := new(big.Int)
	if len(expDigits) > 0 {
		if _, ok := expInt.SetString(string(expDigits), 10); !ok {
			return "", false
		}
		if expNeg {
			expInt.Neg(expInt)
		}
	}
	expInt.Add(expInt, big.NewInt(int64(len(intDigits)-firstNZ)))

	sign := "+"
	if neg {
		sign = "-"
	}
	return "n:" + sign + string(sig) + "e" + expInt.String(), true
}

// CanonicalMCPArgsDigest computes the canonical SHA-256 hex digest of MCP tool
// arguments, normalizing omitted, empty, whitespace-only, or null payloads to "{}".
func CanonicalMCPArgsDigest(raw json.RawMessage) (string, error) {
	if !utf8.Valid(raw) {
		return "", ErrInvalidUTF8
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return CanonicalJSONDigest(json.RawMessage("{}"))
	}
	return CanonicalJSONDigest(trimmed)
}

// ParseCodexFeaturesList inspects `codex features list` tabular output and
// reports whether "apps" and "plugins" are recognized non-removed feature keys
// safe to disable via `-c features.<key>=false`.
func ParseCodexFeaturesList(out []byte) (hasApps, hasPlugins bool) {
	for _, rawLine := range strings.Split(string(out), "\n") {
		fields := strings.Fields(rawLine)
		if len(fields) < 3 {
			continue
		}
		last := fields[len(fields)-1]
		if last != "true" && last != "false" {
			continue
		}
		stage := strings.Join(fields[1:len(fields)-1], " ")
		if stage == "removed" {
			continue
		}
		switch fields[0] {
		case "apps":
			hasApps = true
		case "plugins":
			hasPlugins = true
		}
	}
	return hasApps, hasPlugins
}

func init() {
	Register[MCPGatewayToken]()
	Register[MCPGatewayMode]()
	Register[MCPReceiptRedaction]()
	Register[MCPGatewayServerName]()
	Register[MCPGatewayLaunchConfigPrefix]()
	Register[MCPStoreNamespace]()
}
