package sink

import "strings"

const (
	mcpSegmentMarker = "/mcp/"
	redactedToken    = "<redacted>"
)

func isHexToken32(s string) bool {
	if len(s) != 32 {
		return false
	}
	for i := 0; i < 32; i++ {
		b := s[i]
		if !((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')) {
			return false
		}
	}
	return true
}

func isURLSegmentByte(b byte) bool {
	if b <= ' ' || b >= 0x7f {
		return false
	}
	switch b {
	case '/', '\\', '?', '#', '"', '\'', ',', ';', '}', ')':
		return false
	default:
		return true
	}
}

func precededByHTTPURLAuthority(s string, markerIdx int) bool {
	// Walk backwards from markerIdx ('/mcp/') over URL authority characters to check
	// whether this '/mcp/' belongs to an http:// or https:// URL.
	i := markerIdx - 1
	for i >= 0 {
		b := s[i]
		if b <= ' ' || b == '"' || b == '\'' || b == ',' || b == ';' || b == '{' || b == '(' || b == '=' {
			break
		}
		i--
	}
	span := s[i+1 : markerIdx]
	return strings.HasPrefix(span, "http://") ||
		strings.HasPrefix(span, "https://") ||
		strings.HasPrefix(span, "HTTP://") ||
		strings.HasPrefix(span, "HTTPS://")
}

// RedactMCPGatewayURL replaces per-launch token segments in "/mcp/<token>/<server>"
// URLs (including inside JSON, TOML, or shell arguments) and bare "/mcp/<32-hex>/"
// paths with "/mcp/<redacted>/". Idempotent and safe on arbitrary byte strings.
func RedactMCPGatewayURL(s string) string {
	if !strings.Contains(s, mcpSegmentMarker) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	pos := 0
	for pos < len(s) {
		rel := strings.Index(s[pos:], mcpSegmentMarker)
		if rel < 0 {
			b.WriteString(s[pos:])
			break
		}
		markerIdx := pos + rel
		tokStart := markerIdx + len(mcpSegmentMarker)
		b.WriteString(s[pos:tokStart])

		// Scan candidate token segment up to next '/'.
		slashRel := strings.IndexByte(s[tokStart:], '/')
		if slashRel <= 0 {
			pos = tokStart
			continue
		}
		cand := s[tokStart : tokStart+slashRel]
		afterSlash := tokStart + slashRel + 1

		if cand == redactedToken {
			b.WriteString(redactedToken)
			b.WriteByte('/')
			pos = afterSlash
			continue
		}

		validSeg := true
		for i := 0; i < len(cand); i++ {
			if !isURLSegmentByte(cand[i]) {
				validSeg = false
				break
			}
		}
		hasNextSeg := afterSlash < len(s) && isURLSegmentByte(s[afterSlash])
		if validSeg && (isHexToken32(cand) || (hasNextSeg && precededByHTTPURLAuthority(s, markerIdx))) {
			b.WriteString(redactedToken)
			b.WriteByte('/')
			pos = afterSlash
			continue
		}
		pos = tokStart
	}
	return b.String()
}
