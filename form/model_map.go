package form

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// LabelAttr names the routing dimension of an ordered @<label> rule in --model-map.
type LabelAttr string

const (
	LabelAttrModel   LabelAttr = "model"
	LabelAttrEffort  LabelAttr = "effort"
	LabelAttrHarness LabelAttr = "harness"
)

// ParsedLabelRule is one @<label>[+<label>...][.effort|.harness]=<value> rule.
type ParsedLabelRule struct {
	Labels []string
	Attr   LabelAttr
	Value  string
}

// ParsedModelMap holds the unordered key=value map entries and the ordered
// @<label>[+<label>...] routing rules parsed from one or more --model-map flag values.
type ParsedModelMap struct {
	Map        map[string]string // non-@ keys only (nil when empty)
	LabelRules []ParsedLabelRule // @ keys in exact input order (nil when empty)
}

// ErrNotLabelRuleKey refuses a key that is not @<label>[+<label>...][.effort|.harness].
var ErrNotLabelRuleKey = errors.New("want @<label>[+<label>...], @<label>[+<label>...].effort, or @<label>[+<label>...].harness")

// LabelSelector is the grammar of one or more '+'-joined usage labels
// (e.g. "design", "design+roast", "design+roast+scout") with no empty or
// duplicate segments.
type LabelSelector struct{}

func (LabelSelector) Name() string { return "label-selector" }

func (LabelSelector) Samples() []string {
	return []string{"design", "design+roast", "design+roast+scout"}
}

func (LabelSelector) Check(s string) error {
	_, err := ParseLabelSelector(s)
	return err
}

// LabelRuleKey is the grammar of an ordered label key in --model-map:
// @<label>[+<label>...], @<label>[+<label>...].effort, or @<label>[+<label>...].harness.
type LabelRuleKey struct{}

func (LabelRuleKey) Name() string { return "label-rule-key" }

func (LabelRuleKey) Samples() []string {
	return []string{"@design", "@code.effort", "@design+roast.harness", "@design+roast+scout"}
}

func (LabelRuleKey) Check(s string) error {
	_, _, isLabel, err := ParseLabelRuleKey(s)
	if err != nil {
		return err
	}
	if !isLabel {
		return ErrNotLabelRuleKey
	}
	return nil
}

// ModelMapEntry is the grammar of a single comma-delimited <key>=<value> entry
// in --model-map.
type ModelMapEntry struct{}

func (ModelMapEntry) Name() string { return "model-map-entry" }

func (ModelMapEntry) Samples() []string {
	return []string{
		"strong=opus",
		"all.effort=high",
		"@design=Gemini Neon (High)",
		"@code.harness=codex",
		"@design+roast.harness=claude",
		"@design+roast+scout=fable",
	}
}

func (ModelMapEntry) Check(s string) error {
	if strings.ContainsRune(s, ',') {
		return errors.New("entry must not contain ','")
	}
	_, _, _, err := parseModelMapPair(s)
	return err
}

func init() {
	Register[LabelSelector]()
	Register[LabelRuleKey]()
	Register[ModelMapEntry]()
}

// ParseLabelSelector parses one or more '+'-joined UsageLabels, rejecting empty
// strings, empty segments, invalid labels, and duplicate labels within one
// selector, and returning the canonical sorted unique label slice.
func ParseLabelSelector(s string) ([]string, error) {
	if s == "" {
		return nil, fmt.Errorf("empty label selector: %w", ErrNotUsageLabel)
	}
	if !utf8.ValidString(s) {
		return nil, fmt.Errorf("invalid label selector %q: %w", s, ErrInvalidUTF8)
	}
	parts := strings.Split(s, "+")
	for _, part := range parts {
		if part == "" {
			return nil, fmt.Errorf("empty label segment in %q: %w", s, ErrNotUsageLabel)
		}
		if err := (UsageLabel{}).Check(part); err != nil {
			return nil, fmt.Errorf("invalid label %q in %q: %w", part, s, err)
		}
	}
	sort.Strings(parts)
	for i := 1; i < len(parts); i++ {
		if parts[i] == parts[i-1] {
			return nil, fmt.Errorf("duplicate label %q in %q", parts[i], s)
		}
	}
	return parts, nil
}

// FormatLabelSelector formats labels in canonical sorted deduplicated '+'-joined form.
func FormatLabelSelector(labels []string) string {
	if len(labels) == 0 {
		return ""
	}
	if len(labels) == 1 {
		return labels[0]
	}
	cp := make([]string, 0, len(labels))
	for _, l := range labels {
		if l != "" {
			cp = append(cp, l)
		}
	}
	if len(cp) == 0 {
		return ""
	}
	sort.Strings(cp)
	out := cp[:1]
	for _, l := range cp[1:] {
		if l != out[len(out)-1] {
			out = append(out, l)
		}
	}
	return strings.Join(out, "+")
}

// ParseRoleLabelSelector checks whether a headless role selector uses '+' tag
// combination syntax. When role contains no '+', it returns (nil, false, nil)
// so single labels and qualified state paths behave unchanged. When role
// contains '+', it parses role via ParseLabelSelector and returns (labels, true, err).
func ParseRoleLabelSelector(role string) ([]string, bool, error) {
	if !strings.ContainsRune(role, '+') {
		return nil, false, nil
	}
	labels, err := ParseLabelSelector(role)
	if err != nil {
		return nil, true, err
	}
	return labels, true, nil
}

// CanonicalRoleSelector returns FormatLabelSelector(labels) when role is a
// valid '+'-combined multi-label selector, role unchanged when role contains no
// '+', or an error when role is a malformed '+' selector.
func CanonicalRoleSelector(role string) (string, error) {
	labels, isMulti, err := ParseRoleLabelSelector(role)
	if err != nil {
		return "", err
	}
	if isMulti {
		return FormatLabelSelector(labels), nil
	}
	return role, nil
}

// ParseLabelRuleKey parses "@<label>[+<label>...]", "@<label>[+<label>...].effort",
// or "@<label>[+<label>...].harness".
// For keys that do not begin with "@", isLabel is false and err is nil.
func ParseLabelRuleKey(key string) (labels []string, attr LabelAttr, isLabel bool, err error) {
	if !strings.HasPrefix(key, "@") {
		return nil, "", false, nil
	}
	rest := key[1:]
	if rest == "" {
		return nil, "", true, fmt.Errorf("empty label in %q: %w", key, ErrNotLabelRuleKey)
	}
	base, suffix, hasDot := strings.Cut(rest, ".")
	if base == "" || !utf8.ValidString(base) {
		return nil, "", true, fmt.Errorf("invalid label %q in %q: %w", "@"+base, key, ErrNotUsageLabel)
	}
	labels, err = ParseLabelSelector(base)
	if err != nil {
		return nil, "", true, fmt.Errorf("invalid label %q in %q: %w", "@"+base, key, err)
	}
	if !hasDot {
		return labels, LabelAttrModel, true, nil
	}
	switch suffix {
	case "effort":
		return labels, LabelAttrEffort, true, nil
	case "harness":
		return labels, LabelAttrHarness, true, nil
	default:
		return nil, "", true, fmt.Errorf("unknown label attribute %q in %q (%w)", "."+suffix, key, ErrNotLabelRuleKey)
	}
}

// ParseModelMapSpec parses comma-separated key=value entries across one or more
// --model-map occurrences, preserving exact left-to-right order for @<label>
// rules and rejecting duplicate canonical keys across all occurrences.
func ParseModelMapSpec(specs ...string) (ParsedModelMap, error) {
	var out ParsedModelMap
	var seen map[string]bool
	for _, spec := range specs {
		if spec == "" {
			continue
		}
		for _, pair := range strings.Split(spec, ",") {
			key, val, rule, err := parseModelMapPair(pair)
			if err != nil {
				return ParsedModelMap{}, err
			}
			if seen == nil {
				seen = map[string]bool{}
			}
			if seen[key] {
				return ParsedModelMap{}, fmt.Errorf("--model-map maps %q twice", key)
			}
			seen[key] = true
			if rule != nil {
				out.LabelRules = append(out.LabelRules, *rule)
				continue
			}
			if out.Map == nil {
				out.Map = map[string]string{}
			}
			out.Map[key] = val
		}
	}
	return out, nil
}

func parseModelMapPair(pair string) (key, val string, rule *ParsedLabelRule, err error) {
	from, to, ok := strings.Cut(pair, "=")
	if !ok || from == "" || to == "" {
		return "", "", nil, fmt.Errorf("--model-map entry %q is not key=model", pair)
	}
	if !utf8.ValidString(from) || !utf8.ValidString(to) {
		return "", "", nil, fmt.Errorf("--model-map entry %q: %w", pair, ErrInvalidUTF8)
	}
	for _, r := range from {
		if r <= 0x20 || r == 0x7f || r == ',' || unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", "", nil, fmt.Errorf("--model-map entry %q has invalid key %q", pair, from)
		}
	}
	if to[0] == ' ' || to[len(to)-1] == ' ' {
		return "", "", nil, fmt.Errorf("--model-map entry %q has leading or trailing space in value %q", pair, to)
	}
	for _, r := range to {
		if r < 0x20 || r == 0x7f || r == ',' || unicode.IsControl(r) || (unicode.IsSpace(r) && r != ' ') {
			return "", "", nil, fmt.Errorf("--model-map entry %q has invalid character in value %q", pair, to)
		}
	}
	labels, attr, isLabel, err := ParseLabelRuleKey(from)
	if err != nil {
		return "", "", nil, fmt.Errorf("--model-map entry %q: %w", pair, err)
	}
	if isLabel {
		canonKey := FormatLabelRuleKey(labels, attr)
		return canonKey, to, &ParsedLabelRule{Labels: labels, Attr: attr, Value: to}, nil
	}
	return from, to, nil, nil
}

// FormatLabelRuleKey formats a canonical @<label>[+<label>...][.effort|.harness] key.
func FormatLabelRuleKey(labels []string, attr LabelAttr) string {
	sel := FormatLabelSelector(labels)
	switch attr {
	case LabelAttrEffort:
		return "@" + sel + ".effort"
	case LabelAttrHarness:
		return "@" + sel + ".harness"
	default:
		return "@" + sel
	}
}

// FormatLabelRule formats a ParsedLabelRule back to its canonical CLI spelling.
func FormatLabelRule(r ParsedLabelRule) string {
	return FormatLabelRuleKey(r.Labels, r.Attr) + "=" + r.Value
}

// FormatModelMapSpec formats Map (sorted keys) followed by LabelRules (in exact
// priority order) as a single comma-separated --model-map string.
func FormatModelMapSpec(m map[string]string, rules []ParsedLabelRule) string {
	if len(m) == 0 && len(rules) == 0 {
		return ""
	}
	parts := make([]string, 0, len(m)+len(rules))
	if len(m) > 0 {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			parts = append(parts, k+"="+m[k])
		}
	}
	for _, r := range rules {
		parts = append(parts, FormatLabelRule(r))
	}
	return strings.Join(parts, ",")
}

// FormatLabelRoutes formats ordered label rules separated by ", " for human
// status and usage views, quoting values that contain spaces.
func FormatLabelRoutes(rules []ParsedLabelRule) string {
	if len(rules) == 0 {
		return ""
	}
	parts := make([]string, len(rules))
	for i, r := range rules {
		qr := r
		if strings.Contains(qr.Value, " ") {
			qr.Value = strconv.Quote(qr.Value)
		}
		parts[i] = FormatLabelRule(qr)
	}
	return strings.Join(parts, ", ")
}

// ParseQualifiedHarnessKey splits "<harness>.<rest>" when the prefix before the
// first '.' is recognized by isHarness; otherwise it returns ("", key).
func ParseQualifiedHarnessKey(key string, isHarness func(string) bool) (harness, rest string) {
	h, r, ok := strings.Cut(key, ".")
	if !ok || isHarness == nil || !isHarness(h) {
		return "", key
	}
	return h, r
}

// CutEffortSuffix strips a trailing ".effort" from a --model-map key.
func CutEffortSuffix(key string) (base string, isEffort bool) {
	return strings.CutSuffix(key, ".effort")
}

// HasAtPrefix reports whether s begins with '@'.
func HasAtPrefix(s string) bool {
	return strings.HasPrefix(s, "@")
}

// AgyModelEntry is one row from `agy models` (<slug>\t<Display Name>).
type AgyModelEntry struct {
	Slug        string
	DisplayName string
}

var agyEffortSuffixes = [...]string{"none", "low", "medium", "high", "xhigh", "max"}

// SplitAgyModelEffort splits an agy model slug into its unsuffixed base slug
// and embedded effort tier when it ends with one of agy's recognized effort
// suffixes ("-none", "-low", "-medium", "-high", "-xhigh", "-max") preceded by
// a non-empty base slug. Otherwise ok is false and base is slug.
func SplitAgyModelEffort(slug string) (base, effort string, ok bool) {
	for _, eff := range agyEffortSuffixes {
		if b, found := strings.CutSuffix(slug, "-"+eff); found && b != "" {
			return b, eff, true
		}
	}
	return slug, "", false
}

// ParseAgyModelsOutput parses `agy models` stdout into slug/display-name rows,
// skipping header or status lines without a tab separator.
func ParseAgyModelsOutput(raw string) []AgyModelEntry {
	var out []AgyModelEntry
	for line := range strings.SplitSeq(raw, "\n") {
		line = strings.TrimSuffix(line, "\r")
		slug, rest, ok := strings.Cut(line, "\t")
		if !ok {
			continue
		}
		display, _, _ := strings.Cut(rest, "\t")
		slug = strings.TrimSpace(slug)
		display = strings.TrimSpace(display)
		if slug == "" || display == "" {
			continue
		}
		out = append(out, AgyModelEntry{Slug: slug, DisplayName: display})
	}
	return out
}

// ParsePiModelsOutput parses `pi --list-models` stdout into accepted model IDs.
// When unauthenticated ("No models available"), it returns nil.
func ParsePiModelsOutput(raw string) []string {
	if strings.Contains(raw, "No models available") {
		return nil
	}
	var out []string
	seen := map[string]bool{}
	add := func(m string) {
		if m != "" && !seen[m] {
			seen[m] = true
			out = append(out, m)
		}
	}
	for line := range strings.SplitSeq(raw, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if line == "" || line[0] == ' ' || line[0] == '\t' {
			continue
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "Warning:") || strings.HasPrefix(trimmed, "Error:") {
			continue
		}
		fields := strings.Fields(trimmed)
		if len(fields) == 0 {
			continue
		}
		if fields[0] == "provider" && (len(fields) == 1 || fields[1] == "model") {
			continue
		}
		if len(fields) == 1 {
			if !strings.HasSuffix(fields[0], ":") {
				add(fields[0])
			}
			continue
		}
		prov, mod := fields[0], fields[1]
		add(prov + "/" + mod)
		add(mod)
		if bare, ok := strings.CutPrefix(mod, "~"); ok && bare != "" {
			add(prov + "/" + bare)
		}
	}
	return out
}

// FormatModelPreview formats up to maxItems supported model names for an error
// message, quoting names that contain spaces and summarizing any remainder.
func FormatModelPreview(models []string, maxItems int) string {
	if len(models) == 0 {
		return ""
	}
	if maxItems <= 0 || maxItems > len(models) {
		maxItems = len(models)
	}
	parts := make([]string, maxItems)
	for i := 0; i < maxItems; i++ {
		m := models[i]
		if strings.Contains(m, " ") {
			m = strconv.Quote(m)
		}
		parts[i] = m
	}
	s := strings.Join(parts, ", ")
	if rem := len(models) - maxItems; rem > 0 {
		s += fmt.Sprintf(" (+%d more)", rem)
	}
	return s
}
