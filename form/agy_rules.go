package form

import (
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

// AgyRuleKind classifies a parsed Antigravity (agy) tool permission rule.
type AgyRuleKind string

const (
	AgyRuleTool      AgyRuleKind = "tool"
	AgyRuleCommand   AgyRuleKind = "command"
	AgyRuleReadFile  AgyRuleKind = "read_file"
	AgyRuleWriteFile AgyRuleKind = "write_file"
	AgyRuleEditFile  AgyRuleKind = "edit_file"
	AgyRuleMCP       AgyRuleKind = "mcp"
)

// ErrNotAgyPermissionRule refuses a string that is not a valid agy permission rule.
var ErrNotAgyPermissionRule = errors.New("want command(<prefix>), read_file(<glob>), write_file(<glob>), edit_file(<glob>), mcp(<server>/<tool>), or bare tool name")

// AgyPermissionRule is a structured agy permission rule and its registered
// form.Grammar. All fields are strings so the zero value is comparable and
// usable directly with form.Register and form.Parse.
type AgyPermissionRule struct {
	Raw    string
	Kind   AgyRuleKind
	Arg    string
	Server string
	Tool   string
}

func (AgyPermissionRule) Name() string { return "agy-permission-rule" }

func (AgyPermissionRule) Samples() []string {
	return []string{
		"command(/bin/wf)",
		"command(git status)",
		"read_file(/repo/**)",
		"write_file(/state/**)",
		"edit_file(/repo/src/**/*.go)",
		"mcp(herdr-threads/thread_list)",
		"mcp(ext/*)",
		"mcp__alpha__ping",
		"WebSearch",
		"run_command",
	}
}

func (AgyPermissionRule) Check(s string) error {
	_, err := ParseAgyPermissionRule(s)
	return err
}

func (r AgyPermissionRule) String() string { return r.Raw }

// ParseAgyPermissionRule parses one agy permission rule:
//   - command(<prefix>)
//   - read_file(<glob>)
//   - write_file(<glob>)
//   - edit_file(<glob>)
//   - mcp(<server>/<tool>) or cross-harness mcp__<server>__<tool>
//   - bare tool name (e.g. "run_command", "WebSearch", "*")
func ParseAgyPermissionRule(s string) (AgyPermissionRule, error) {
	if s == "" {
		return AgyPermissionRule{}, fmt.Errorf("%w: empty rule", ErrNotAgyPermissionRule)
	}
	if !utf8.ValidString(s) {
		return AgyPermissionRule{}, fmt.Errorf("%w: invalid UTF-8", ErrNotAgyPermissionRule)
	}
	if strings.TrimSpace(s) != s {
		return AgyPermissionRule{}, fmt.Errorf("%w: leading or trailing whitespace in %q", ErrNotAgyPermissionRule, s)
	}
	if s[0] == '-' {
		return AgyPermissionRule{}, fmt.Errorf("%w: %q must not start with '-'", ErrNotAgyPermissionRule, s)
	}
	if hasControl(s) {
		return AgyPermissionRule{}, fmt.Errorf("%w: %q contains control characters", ErrNotAgyPermissionRule, s)
	}

	if strings.ContainsAny(s, "()") {
		open := strings.IndexByte(s, '(')
		if open <= 0 || s[len(s)-1] != ')' {
			return AgyPermissionRule{}, fmt.Errorf("%w: malformed functor in %q", ErrNotAgyPermissionRule, s)
		}
		head := s[:open]
		inner := s[open+1 : len(s)-1]
		if strings.TrimSpace(inner) == "" {
			return AgyPermissionRule{}, fmt.Errorf("%w: empty argument in %q", ErrNotAgyPermissionRule, s)
		}
		switch head {
		case "command":
			trimmed := strings.TrimSpace(inner)
			return AgyPermissionRule{
				Raw:  s,
				Kind: AgyRuleCommand,
				Arg:  trimmed,
			}, nil
		case "read_file":
			if strings.TrimSpace(inner) != inner {
				return AgyPermissionRule{}, fmt.Errorf("%w: leading or trailing whitespace in glob %q", ErrNotAgyPermissionRule, s)
			}
			return AgyPermissionRule{
				Raw:  s,
				Kind: AgyRuleReadFile,
				Arg:  inner,
			}, nil
		case "write_file":
			if strings.TrimSpace(inner) != inner {
				return AgyPermissionRule{}, fmt.Errorf("%w: leading or trailing whitespace in glob %q", ErrNotAgyPermissionRule, s)
			}
			return AgyPermissionRule{
				Raw:  s,
				Kind: AgyRuleWriteFile,
				Arg:  inner,
			}, nil
		case "edit_file":
			if strings.TrimSpace(inner) != inner {
				return AgyPermissionRule{}, fmt.Errorf("%w: leading or trailing whitespace in glob %q", ErrNotAgyPermissionRule, s)
			}
			return AgyPermissionRule{
				Raw:  s,
				Kind: AgyRuleEditFile,
				Arg:  inner,
			}, nil
		case "mcp":
			srv, tl, ok := strings.Cut(inner, "/")
			if !ok || srv == "" || tl == "" || srv[0] == '-' || strings.ContainsRune(tl, '/') {
				return AgyPermissionRule{}, fmt.Errorf("%w: want mcp(<server>/<tool>), got %q", ErrNotAgyPermissionRule, s)
			}
			for _, r := range inner {
				if unicode.IsSpace(r) {
					return AgyPermissionRule{}, fmt.Errorf("%w: whitespace in mcp rule %q", ErrNotAgyPermissionRule, s)
				}
			}
			return AgyPermissionRule{
				Raw:    s,
				Kind:   AgyRuleMCP,
				Arg:    inner,
				Server: srv,
				Tool:   tl,
			}, nil
		default:
			return AgyPermissionRule{}, fmt.Errorf("%w: unknown rule functor %q in %q", ErrNotAgyPermissionRule, head, s)
		}
	}

	for _, r := range s {
		if unicode.IsSpace(r) || r == ',' {
			return AgyPermissionRule{}, fmt.Errorf("%w: bare tool name %q must not contain whitespace or commas", ErrNotAgyPermissionRule, s)
		}
	}
	if srv, tl, ok := ParseMCPToolServer(s, nil); ok {
		return AgyPermissionRule{
			Raw:    s,
			Kind:   AgyRuleMCP,
			Arg:    srv + "/" + tl,
			Server: srv,
			Tool:   tl,
		}, nil
	}
	return AgyPermissionRule{
		Raw:  s,
		Kind: AgyRuleTool,
		Arg:  s,
	}, nil
}

// AgyToolTarget describes an incoming agy tool call evaluated against
// structured permission rules.
type AgyToolTarget struct {
	ToolName  string
	Command   string
	Path      string
	MCPServer string
	MCPTool   string
}

// FormatAgyCommandRule formats a command prefix rule "command(<prefix>)".
func FormatAgyCommandRule(prefix string) string {
	return "command(" + strings.TrimSpace(prefix) + ")"
}

// FormatAgyFileRule formats a file glob rule "<tool>(<glob>)".
func FormatAgyFileRule(tool, pattern string) string {
	return tool + "(" + pattern + ")"
}

// FormatAgyDeniedDisplay formats a human-readable display name for a denied
// tool call suitable for result.denied_actions[].display_name.
func FormatAgyDeniedDisplay(target AgyToolTarget) string {
	name := strings.TrimSpace(target.ToolName)
	if name == "" {
		name = "tool"
	}
	switch {
	case name == "run_command" && strings.TrimSpace(target.Command) != "":
		return "run_command(" + strings.TrimSpace(target.Command) + ")"
	case target.Path != "":
		return name + "(" + target.Path + ")"
	default:
		return name
	}
}

// ResolveAgyToolPath cleans rawPath as a lexical filesystem path, resolving
// relative paths against baseDir when baseDir is non-empty.
func ResolveAgyToolPath(rawPath, baseDir string) string {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" || hasControl(trimmed) {
		return ""
	}
	if filepath.IsAbs(trimmed) {
		return filepath.Clean(trimmed)
	}
	if b := strings.TrimSpace(baseDir); b != "" {
		return filepath.Clean(filepath.Join(b, trimmed))
	}
	return filepath.Clean(trimmed)
}

// MatchAgyPermissionRule reports whether target satisfies rule.
// On command(<prefix>) rules, shell chaining and expansion constructs
// (;, &&, ||, |, &, redirection, subshells, backticks, $(...), $VAR, and
// newlines) are always rejected, mirroring agy Default-mode prefix matching.
func MatchAgyPermissionRule(rule AgyPermissionRule, target AgyToolTarget) bool {
	if rule.Kind == "" {
		if rule.Raw == "" {
			return false
		}
		parsed, err := ParseAgyPermissionRule(rule.Raw)
		if err != nil {
			return false
		}
		rule = parsed
	}
	toolName := strings.TrimSpace(target.ToolName)
	if toolName == "" {
		return false
	}

	switch rule.Kind {
	case AgyRuleTool:
		return matchSimpleGlob(rule.Arg, toolName)

	case AgyRuleCommand:
		if toolName != "run_command" {
			return false
		}
		return matchUnchainedCommandPrefix(rule.Arg, target.Command)

	case AgyRuleReadFile:
		if toolName != "read_file" {
			return false
		}
		return matchAgyPathGlob(rule.Arg, target.Path)

	case AgyRuleWriteFile:
		if toolName != "write_file" && toolName != "write_to_file" {
			return false
		}
		return matchAgyPathGlob(rule.Arg, target.Path)

	case AgyRuleEditFile:
		if toolName != "edit_file" && toolName != "replace_file_content" && toolName != "multi_replace_file_content" {
			return false
		}
		return matchAgyPathGlob(rule.Arg, target.Path)

	case AgyRuleMCP:
		return matchAgyMCPTarget(rule.Server, rule.Tool, target)

	default:
		return false
	}
}

// MatchAgyCommandDenyRule checks whether a run_command string matches a
// command(<prefix>) deny rule, either directly or across any subcommand segment
// of a chained shell line (so chaining cannot bypass an explicit deny rule).
func MatchAgyCommandDenyRule(rule AgyPermissionRule, cmd string) bool {
	if rule.Kind == "" && rule.Raw != "" {
		parsed, err := ParseAgyPermissionRule(rule.Raw)
		if err != nil {
			return false
		}
		rule = parsed
	}
	if rule.Kind != AgyRuleCommand {
		return false
	}
	if matchUnchainedCommandPrefix(rule.Arg, cmd) {
		return true
	}
	for _, seg := range splitChainedShellSegments(cmd) {
		if matchCommandWordsLoose(rule.Arg, seg) {
			return true
		}
	}
	return false
}

// HasShellChaining reports whether cmd contains shell chaining, backgrounding,
// redirection, subshell, command/variable expansion, unclosed quotes, or
// newline constructs that disqualify prefix-based command approval.
func HasShellChaining(cmd string) bool {
	_, ok := splitUnchainedShellWords(cmd)
	return !ok
}

func matchUnchainedCommandPrefix(prefix, cmd string) bool {
	cmdWords, ok := splitUnchainedShellWords(cmd)
	if !ok || len(cmdWords) == 0 {
		return false
	}
	return matchCommandWordsAgainstPrefix(prefix, cmdWords)
}

func matchCommandWordsAgainstPrefix(prefix string, cmdWords []string) bool {
	p := strings.TrimSpace(prefix)
	if p == "" || len(cmdWords) == 0 {
		return false
	}
	// Exact executable match handles unquoted paths containing spaces
	// (e.g. command(/Users/alice/My Code/wf) matching '/Users/alice/My Code/wf' done ...).
	if cmdWords[0] == p {
		return true
	}
	ruleWords, ok := splitUnchainedShellWords(p)
	if !ok || len(ruleWords) == 0 {
		return false
	}
	if len(cmdWords) < len(ruleWords) {
		return false
	}
	for i, rw := range ruleWords {
		if !matchSimpleGlob(rw, cmdWords[i]) {
			return false
		}
	}
	return true
}

func matchCommandWordsLoose(prefix, seg string) bool {
	words := tokenizeLooseShellWords(seg)
	if len(words) == 0 {
		return false
	}
	return matchCommandWordsAgainstPrefix(prefix, words)
}

// splitUnchainedShellWords parses cmd into literal POSIX shell words while
// rejecting any newline, chaining (; && || | &), redirection (< >), subshell
// (( )), command substitution (`...`, $(...)), variable expansion ($...),
// trailing backslash, or unclosed quote.
func splitUnchainedShellWords(cmd string) ([]string, bool) {
	if cmd == "" || !utf8.ValidString(cmd) {
		return nil, false
	}
	if strings.ContainsAny(cmd, "\n\r\x00") {
		return nil, false
	}
	var words []string
	var word strings.Builder
	started := false
	endWord := func() {
		if started {
			words = append(words, word.String())
			word.Reset()
			started = false
		}
	}
	for i := 0; i < len(cmd); i++ {
		c := cmd[i]
		switch c {
		case '\\':
			if i+1 >= len(cmd) {
				return nil, false
			}
			i++
			word.WriteByte(cmd[i])
			started = true
		case '\'':
			closeIdx := strings.IndexByte(cmd[i+1:], '\'')
			if closeIdx < 0 {
				return nil, false
			}
			word.WriteString(cmd[i+1 : i+1+closeIdx])
			i += closeIdx + 1
			started = true
		case '"':
			closed := false
			for i++; i < len(cmd); i++ {
				d := cmd[i]
				if d == '"' {
					closed = true
					break
				}
				if d == '$' || d == '`' {
					return nil, false
				}
				if d == '\\' {
					if i+1 >= len(cmd) {
						return nil, false
					}
					if strings.IndexByte("$`\"\\", cmd[i+1]) >= 0 {
						i++
						d = cmd[i]
					}
				}
				word.WriteByte(d)
			}
			if !closed {
				return nil, false
			}
			started = true
		case ' ', '\t':
			endWord()
		case ';', '|', '&', '<', '>', '(', ')', '$', '`':
			return nil, false
		default:
			word.WriteByte(c)
			started = true
		}
	}
	endWord()
	if len(words) == 0 {
		return nil, false
	}
	return words, true
}

func splitChainedShellSegments(cmd string) []string {
	var segs []string
	var cur strings.Builder
	inSingle, inDouble := false, false
	flush := func() {
		if s := strings.TrimSpace(cur.String()); s != "" {
			segs = append(segs, s)
		}
		cur.Reset()
	}
	for i := 0; i < len(cmd); i++ {
		c := cmd[i]
		if inSingle {
			if c == '\'' {
				inSingle = false
			}
			cur.WriteByte(c)
			continue
		}
		if inDouble {
			if c == '\\' && i+1 < len(cmd) {
				cur.WriteByte(c)
				i++
				cur.WriteByte(cmd[i])
				continue
			}
			if c == '"' {
				inDouble = false
			}
			if c == '`' {
				flush()
				continue
			}
			if c == '$' && i+1 < len(cmd) && cmd[i+1] == '(' {
				flush()
				i++
				continue
			}
			cur.WriteByte(c)
			continue
		}
		switch c {
		case '\\':
			cur.WriteByte(c)
			if i+1 < len(cmd) {
				i++
				cur.WriteByte(cmd[i])
			}
		case '\'':
			inSingle = true
			cur.WriteByte(c)
		case '"':
			inDouble = true
			cur.WriteByte(c)
		case ';', '|', '&', '\n', '\r', '`', '(', ')':
			flush()
		case '$':
			if i+1 < len(cmd) && cmd[i+1] == '(' {
				flush()
				i++
			} else {
				cur.WriteByte(c)
			}
		default:
			cur.WriteByte(c)
		}
	}
	flush()
	return segs
}

func tokenizeLooseShellWords(seg string) []string {
	var words []string
	var word strings.Builder
	started := false
	endWord := func() {
		if started {
			words = append(words, word.String())
			word.Reset()
			started = false
		}
	}
	for i := 0; i < len(seg); i++ {
		c := seg[i]
		switch c {
		case ' ', '\t':
			endWord()
		case '\'':
			j := strings.IndexByte(seg[i+1:], '\'')
			if j < 0 {
				word.WriteString(seg[i+1:])
				started = true
				i = len(seg)
				continue
			}
			word.WriteString(seg[i+1 : i+1+j])
			i += j + 1
			started = true
		case '"':
			for i++; i < len(seg) && seg[i] != '"'; i++ {
				if seg[i] == '\\' && i+1 < len(seg) {
					i++
				}
				word.WriteByte(seg[i])
			}
			started = true
		case '\\':
			if i+1 < len(seg) {
				i++
				word.WriteByte(seg[i])
				started = true
			}
		default:
			word.WriteByte(c)
			started = true
		}
	}
	endWord()
	return words
}

func matchAgyPathGlob(pattern, targetPath string) bool {
	pat := strings.TrimSpace(pattern)
	tp := strings.TrimSpace(targetPath)
	if pat == "" || tp == "" || hasControl(pat) || hasControl(tp) {
		return false
	}
	cleanPat := path.Clean(filepath.ToSlash(pat))
	cleanPath := path.Clean(filepath.ToSlash(tp))
	if cleanPat == "**" || cleanPat == "/**" {
		if cleanPat == "/**" {
			return strings.HasPrefix(cleanPath, "/")
		}
		return true
	}

	patSegs := strings.Split(cleanPat, "/")
	pathSegs := strings.Split(cleanPath, "/")

	// Collapse consecutive "**" segments so DP stays minimal.
	collapsed := make([]string, 0, len(patSegs))
	for _, seg := range patSegs {
		if seg == "**" && len(collapsed) > 0 && collapsed[len(collapsed)-1] == "**" {
			continue
		}
		collapsed = append(collapsed, seg)
	}
	patSegs = collapsed

	// Mirror minimatch/agy: "/dir/**" matches entries strictly inside "/dir/"
	// (at least 1 segment for trailing "**"), whereas "/dir" matches "/dir"
	// itself and "/dir/**/*.go" matches 0+ intermediate subdirectories.
	trailingSubtree := len(patSegs) >= 2 && patSegs[len(patSegs)-1] == "**"
	if trailingSubtree && len(pathSegs) < len(patSegs) {
		return false
	}

	m, n := len(patSegs), len(pathSegs)
	dp := make([]bool, n+1)
	dp[0] = true
	for i := 1; i <= m; i++ {
		pSeg := patSegs[i-1]
		next := make([]bool, n+1)
		if pSeg == "**" {
			if i == m && trailingSubtree {
				// Trailing "**" requires consuming >= 1 path segment.
				acc := false
				for j := 1; j <= n; j++ {
					if dp[j-1] {
						acc = true
					}
					next[j] = acc
				}
			} else {
				acc := dp[0]
				next[0] = acc
				for j := 1; j <= n; j++ {
					if dp[j] {
						acc = true
					}
					next[j] = acc
				}
			}
		} else {
			for j := 1; j <= n; j++ {
				if dp[j-1] && matchSegmentGlob(pSeg, pathSegs[j-1]) {
					next[j] = true
				}
			}
		}
		dp = next
	}
	return dp[n]
}

func matchSegmentGlob(pat, seg string) bool {
	if pat == seg {
		return true
	}
	// Support "**" embedded inside a filename segment (e.g. "foo**bar.go") as "*".
	normalized := strings.ReplaceAll(pat, "**", "*")
	ok, err := path.Match(normalized, seg)
	return err == nil && ok
}

func matchSimpleGlob(pat, val string) bool {
	if pat == "*" || pat == val {
		return true
	}
	if !strings.ContainsAny(pat, "*?[") {
		return false
	}
	// Simple glob matching across '/' as well for bare tool patterns like "mcp__*".
	pIdx, vIdx := 0, 0
	starIdx, matchIdx := -1, 0
	for vIdx < len(val) {
		if pIdx < len(pat) && (pat[pIdx] == '?' || pat[pIdx] == val[vIdx]) {
			pIdx++
			vIdx++
		} else if pIdx < len(pat) && pat[pIdx] == '*' {
			starIdx = pIdx
			matchIdx = vIdx
			pIdx++
		} else if starIdx != -1 {
			pIdx = starIdx + 1
			matchIdx++
			vIdx = matchIdx
		} else {
			return false
		}
	}
	for pIdx < len(pat) && pat[pIdx] == '*' {
		pIdx++
	}
	return pIdx == len(pat)
}

func matchAgyMCPTarget(ruleServer, ruleTool string, target AgyToolTarget) bool {
	if target.MCPServer != "" && target.MCPTool != "" {
		return matchSimpleGlob(ruleServer, target.MCPServer) && matchSimpleGlob(ruleTool, target.MCPTool)
	}
	name := strings.TrimSpace(target.ToolName)
	if srv, tl, ok := ParseMCPToolServer(name, nil); ok {
		return matchSimpleGlob(ruleServer, srv) && matchSimpleGlob(ruleTool, tl)
	}
	if inner, ok := strings.CutPrefix(name, "mcp("); ok && strings.HasSuffix(inner, ")") {
		if srv, tl, hasSlash := strings.Cut(inner[:len(inner)-1], "/"); hasSlash && srv != "" && tl != "" {
			return matchSimpleGlob(ruleServer, srv) && matchSimpleGlob(ruleTool, tl)
		}
	}
	if rest, ok := strings.CutPrefix(name, "mcp:"); ok {
		if srv, tl, hasSlash := strings.Cut(rest, "/"); hasSlash && srv != "" && tl != "" {
			return matchSimpleGlob(ruleServer, srv) && matchSimpleGlob(ruleTool, tl)
		}
	}
	if srv, tl, ok := strings.Cut(name, "/"); ok && srv != "" && tl != "" {
		return matchSimpleGlob(ruleServer, srv) && matchSimpleGlob(ruleTool, tl)
	}
	if rest, ok := strings.CutPrefix(name, "mcp_"); ok && rest != "" && !strings.HasPrefix(rest, "_") {
		if !strings.ContainsAny(ruleServer, "*?[") {
			if after, hasSrv := strings.CutPrefix(rest, ruleServer+"_"); hasSrv && after != "" {
				return matchSimpleGlob(ruleTool, after)
			}
			return false
		}
		for i := 1; i < len(rest)-1; i++ {
			if rest[i] == '_' {
				if matchSimpleGlob(ruleServer, rest[:i]) && matchSimpleGlob(ruleTool, rest[i+1:]) {
					return true
				}
			}
		}
	}
	return false
}

func init() {
	Register[AgyPermissionRule]()
}
