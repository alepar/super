package wf

import (
	"cmp"
	"fmt"
	"slices"
	"sort"

	"github.com/alepar/super/form"
	"github.com/alepar/super/harness"
)

// LabelRuleAttr names the routing dimension of an ordered @<label> rule in --model-map.
type LabelRuleAttr = form.LabelAttr

const (
	LabelRuleModel   = form.LabelAttrModel   // "model"
	LabelRuleEffort  = form.LabelAttrEffort  // "effort"
	LabelRuleHarness = form.LabelAttrHarness // "harness"
)

// LabelRule is one label-based routing rule from --model-map.
// Single-label rules set Label; multi-label combination rules set Labels.
// Among matching rules per dimension, highest tag count wins, breaking ties by slice order.
type LabelRule struct {
	Label  string        `json:"label,omitempty"`
	Labels []string      `json:"labels,omitempty"`
	Attr   LabelRuleAttr `json:"attr"`
	Value  string        `json:"value"`
}

// Selector returns the rule's canonical sorted unique label slice from Labels
// (when non-empty) or Label (when non-empty).
func (r LabelRule) Selector() []string {
	if len(r.Labels) > 0 {
		return canonicalLabels(r.Labels)
	}
	if r.Label != "" {
		return []string{r.Label}
	}
	return nil
}

// Clone returns a deep copy of r.
func (r LabelRule) Clone() LabelRule {
	if len(r.Labels) > 0 {
		r.Labels = slices.Clone(r.Labels)
	}
	return r
}

// Equal reports whether r and other represent the same canonical selector,
// attribute, and value.
func (r LabelRule) Equal(other LabelRule) bool {
	return r.Attr == other.Attr && r.Value == other.Value && slices.Equal(r.Selector(), other.Selector())
}

func (r LabelRule) selectorKey() string {
	return form.FormatLabelSelector(r.Selector())
}

func (r LabelRule) matches(has map[string]bool) bool {
	return matchesSelector(r.Selector(), has)
}

func matchesSelector(sel []string, has map[string]bool) bool {
	if len(sel) == 0 {
		return false
	}
	for _, lbl := range sel {
		if !has[lbl] {
			return false
		}
	}
	return true
}

func cloneLabelRules(rules []LabelRule) []LabelRule {
	if rules == nil {
		return nil
	}
	out := make([]LabelRule, len(rules))
	for i, r := range rules {
		out[i] = r.Clone()
	}
	return out
}

// ParseModelMapSpec parses comma-separated key=value entries across one or more
// --model-map flag values, returning unordered map entries and ordered
// @<label>[+<label>...] routing rules.
func ParseModelMapSpec(specs ...string) (map[string]string, []LabelRule, error) {
	parsed, err := form.ParseModelMapSpec(specs...)
	if err != nil {
		return nil, nil, err
	}
	var rules []LabelRule
	if len(parsed.LabelRules) > 0 {
		rules = make([]LabelRule, len(parsed.LabelRules))
		for i, r := range parsed.LabelRules {
			if len(r.Labels) == 1 {
				rules[i] = LabelRule{Label: r.Labels[0], Attr: r.Attr, Value: r.Value}
			} else {
				rules[i] = LabelRule{Labels: slices.Clone(r.Labels), Attr: r.Attr, Value: r.Value}
			}
		}
	}
	return parsed.Map, rules, nil
}

func toFormLabelRules(rules []LabelRule) []form.ParsedLabelRule {
	if len(rules) == 0 {
		return nil
	}
	out := make([]form.ParsedLabelRule, len(rules))
	for i, r := range rules {
		out[i] = form.ParsedLabelRule{Labels: r.Selector(), Attr: r.Attr, Value: r.Value}
	}
	return out
}

func modelMapSpecText(m map[string]string, rules []LabelRule) string {
	return form.FormatModelMapSpec(m, toFormLabelRules(rules))
}

func labelRoutesText(rules []LabelRule) string {
	return form.FormatLabelRoutes(toFormLabelRules(rules))
}

func flattenLabelRules(sets ...[]LabelRule) []LabelRule {
	var total int
	for _, s := range sets {
		total += len(s)
	}
	if total == 0 {
		return nil
	}
	out := make([]LabelRule, 0, total)
	for _, s := range sets {
		for _, r := range s {
			out = append(out, r.Clone())
		}
	}
	return out
}

// walkDefAgentStates visits every reachable agent state in def (descending into
// Sub, Map, and SpawnGraph child definitions via stepKind.childDefs), computing
// each state's relative path, static effective label set matching
// runState.effectiveLabels, and whether an ancestor can override dispatch.
func walkDefAgentStates(def *Def, visit func(statePath string, n *node, k *agentKind, effectiveLabels []string, dynamic bool)) {
	if def == nil {
		return
	}
	onPath := map[*Def]bool{}
	var walk func(d *Def, prefix string, inherited []string, dynamic bool)
	walk = func(d *Def, prefix string, inherited []string, dynamic bool) {
		if d == nil || onPath[d] {
			return
		}
		onPath[d] = true
		defer delete(onPath, d)

		dLabels := append(append([]string(nil), inherited...), d.labels...)
		for _, n := range d.nodes {
			if n == nil || n.kind == nil {
				continue
			}
			path := n.name
			if prefix != "" {
				path = prefix + "/" + n.name
			}
			if k, ok := n.kind.(*agentKind); ok {
				eff := canonicalLabels(append(append([]string(nil), dLabels...), n.labels...))
				visit(path, n, k, eff, dynamic)
			}
			children := n.kind.childDefs()
			if len(children) > 0 {
				chInherited := append(append([]string(nil), dLabels...), n.labels...)
				for _, ch := range children {
					if ch == nil {
						continue
					}
					chPrefix := path
					if len(children) > 1 && ch.name != "" {
						chPrefix = path + "/" + ch.name
					}
					walk(ch, chPrefix, chInherited, dynamic || n.kind.dynamicChildDispatch())
				}
			}
		}
	}
	walk(def, "", nil, false)
}

// collectAgentLabels returns the sorted unique labels across all reachable
// agent states in def.
func collectAgentLabels(def *Def) []string {
	var all []string
	walkDefAgentStates(def, func(_ string, _ *node, _ *agentKind, effectiveLabels []string, _ bool) {
		all = append(all, effectiveLabels...)
	})
	return canonicalLabels(all)
}

type labelMatch struct {
	harness         string
	harnessSelector string
	harnessSpec     int
	harnessIdx      int
	harnessSet      bool
	model           string
	modelSelector   string
	modelSet        bool
	effort          string
	effortSet       bool
}

// matchLabelRules evaluates label rules against unitLabels in three passes
// (harness -> model -> effort). Within each dimension, highest tag count
// (specificity) wins, breaking ties by slice order (first match wins), with the
// cross-harness model barrier applied in pass 2.
func matchLabelRules(unitLabels []string, rules []LabelRule) labelMatch {
	if len(unitLabels) == 0 || len(rules) == 0 {
		return labelMatch{}
	}
	has := make(map[string]bool, len(unitLabels))
	for _, l := range unitLabels {
		has[l] = true
	}
	var selectorHarness map[string]string
	for _, r := range rules {
		if r.Attr == LabelRuleHarness {
			selKey := r.selectorKey()
			if selKey == "" {
				continue
			}
			if selectorHarness == nil {
				selectorHarness = map[string]string{}
			}
			if _, exists := selectorHarness[selKey]; !exists {
				selectorHarness[selKey] = normalizeHarness(r.Value)
			}
		}
	}

	var m labelMatch
	m.harnessIdx = -1
	for i, r := range rules {
		if r.Attr != LabelRuleHarness {
			continue
		}
		sel := r.Selector()
		if !matchesSelector(sel, has) {
			continue
		}
		spec := len(sel)
		if !m.harnessSet || spec > m.harnessSpec {
			m.harness = normalizeHarness(r.Value)
			m.harnessSelector = form.FormatLabelSelector(sel)
			m.harnessSpec = spec
			m.harnessIdx = i
			m.harnessSet = true
		}
	}

	bestModelSpec := 0
	for i, r := range rules {
		if r.Attr != LabelRuleModel {
			continue
		}
		sel := r.Selector()
		if !matchesSelector(sel, has) {
			continue
		}
		spec := len(sel)
		rSel := form.FormatLabelSelector(sel)
		if m.harnessSet {
			rankedBelowHarness := spec < m.harnessSpec || (spec == m.harnessSpec && i > m.harnessIdx)
			if rankedBelowHarness && rSel != m.harnessSelector && selectorHarness[rSel] != m.harness {
				continue
			}
		}
		if !m.modelSet || spec > bestModelSpec {
			m.model = r.Value
			m.modelSelector = rSel
			m.modelSet = true
			bestModelSpec = spec
		}
	}

	bestEffortSpec := 0
	for _, r := range rules {
		if r.Attr != LabelRuleEffort {
			continue
		}
		sel := r.Selector()
		if !matchesSelector(sel, has) {
			continue
		}
		spec := len(sel)
		if !m.effortSet || spec > bestEffortSpec {
			m.effortSet = true
			bestEffortSpec = spec
			if r.Value == EffortHarnessDefault {
				m.effort = ""
			} else {
				m.effort = r.Value
			}
		}
	}
	return m
}

func matchingMultiTagRoleKeys[V any](m map[string]V, effLabels []string, qual string) []string {
	if len(m) == 0 || len(effLabels) == 0 {
		return nil
	}
	has := make(map[string]bool, len(effLabels))
	for _, l := range effLabels {
		has[l] = true
	}
	type multiRoleMatch struct {
		rawKey   string
		canonKey string
		count    int
	}
	var matched []multiRoleMatch
	for rawKey := range m {
		if rawKey == qual {
			continue
		}
		tags, isMulti, err := form.ParseRoleLabelSelector(rawKey)
		if !isMulti || err != nil || !matchesSelector(tags, has) {
			continue
		}
		matched = append(matched, multiRoleMatch{
			rawKey:   rawKey,
			canonKey: form.FormatLabelSelector(tags),
			count:    len(tags),
		})
	}
	if len(matched) == 0 {
		return nil
	}
	slices.SortFunc(matched, func(a, b multiRoleMatch) int {
		if c := cmp.Compare(a.count, b.count); c != 0 {
			return c
		}
		if c := cmp.Compare(a.canonKey, b.canonKey); c != 0 {
			return c
		}
		return cmp.Compare(a.rawKey, b.rawKey)
	})
	out := make([]string, len(matched))
	for i, item := range matched {
		out[i] = item.rawKey
	}
	return out
}

func checkNoAtKeysInModelMap(modelMap map[string]string) error {
	if len(modelMap) == 0 {
		return nil
	}
	keys := make([]string, 0, len(modelMap))
	for k := range modelMap {
		if form.HasAtPrefix(k) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Strings(keys)
	return fmt.Errorf("%w: key %q: use LabelRules / ParseModelMapSpec for ordered @label rules", errBadModelMap, keys[0])
}

func labelRuleKeyString(r LabelRule) string {
	return form.FormatLabelRuleKey(r.Selector(), r.Attr)
}

// checkLabelRules validates label rule syntax, duplicate keys, membership in
// def's reachable agent labels, multi-label state reachability, effort values,
// and registered harness names.
func checkLabelRules(def *Def, rules []LabelRule) error {
	if len(rules) == 0 {
		return nil
	}
	var valid []string
	var stateLabelSets []map[string]bool
	if def != nil {
		valid = collectAgentLabels(def)
		walkDefAgentStates(def, func(_ string, _ *node, _ *agentKind, effLabels []string, _ bool) {
			has := make(map[string]bool, len(effLabels))
			for _, l := range effLabels {
				has[l] = true
			}
			stateLabelSets = append(stateLabelSets, has)
		})
	}
	seen := make(map[string]bool, len(rules))
	for _, r := range rules {
		if r.Label != "" && len(r.Labels) > 0 {
			return fmt.Errorf("%w: label rule cannot set both Label (%q) and Labels (%v)", errBadModelMap, r.Label, r.Labels)
		}
		if len(r.Labels) > 0 {
			seenInRule := make(map[string]bool, len(r.Labels))
			for _, lbl := range r.Labels {
				if err := (form.UsageLabel{}).Check(lbl); err != nil {
					return fmt.Errorf("%w: invalid label %q: %v", errBadModelMap, "@"+lbl, err)
				}
				if seenInRule[lbl] {
					return fmt.Errorf("%w: duplicate label %q in selector %q", errBadModelMap, "@"+lbl, "@"+r.selectorKey())
				}
				seenInRule[lbl] = true
			}
		} else {
			if err := (form.UsageLabel{}).Check(r.Label); err != nil {
				return fmt.Errorf("%w: invalid label %q: %v", errBadModelMap, "@"+r.Label, err)
			}
		}
		sel := r.Selector()
		selKey := form.FormatLabelSelector(sel)
		switch r.Attr {
		case LabelRuleModel, LabelRuleEffort, LabelRuleHarness:
		default:
			return fmt.Errorf("%w: unknown label attribute %q on @%s", errBadModelMap, r.Attr, selKey)
		}
		rawKey := labelRuleKeyString(r)
		if r.Value == "" {
			return fmt.Errorf("%w: %s has empty value", errBadModelMap, rawKey)
		}
		if seen[rawKey] {
			return fmt.Errorf("%w: --model-map maps %q twice", errBadModelMap, rawKey)
		}
		seen[rawKey] = true
		if def != nil {
			for _, lbl := range sel {
				if !slices.Contains(valid, lbl) {
					if len(valid) == 0 {
						return fmt.Errorf("%w: unknown label %q; definition %s declares no agent labels", errBadModelMap, "@"+lbl, def.name)
					}
					atValid := make([]string, len(valid))
					for i, v := range valid {
						atValid[i] = "@" + v
					}
					return fmt.Errorf("%w: unknown label %q; valid labels for %s: %s", errBadModelMap, "@"+lbl, def.name, joinComma(atValid))
				}
			}
			if len(sel) > 1 {
				matchedAny := false
				for _, stateHas := range stateLabelSets {
					if matchesSelector(sel, stateHas) {
						matchedAny = true
						break
					}
				}
				if !matchedAny {
					return fmt.Errorf("%w: label combination %q matches no agent state in %s", errBadModelMap, "@"+selKey, def.name)
				}
			}
		}
		switch r.Attr {
		case LabelRuleEffort:
			if r.Value != EffortHarnessDefault && !slices.Contains(dispatchEfforts, r.Value) {
				return fmt.Errorf("%w: %s=%s: effort %q is not one of %s, %s",
					errBadModelMap, rawKey, r.Value, r.Value, joinComma(dispatchEfforts), EffortHarnessDefault)
			}
		case LabelRuleHarness:
			canon := normalizeHarness(r.Value)
			if canon == "" || canon == "generic" || canon == ScriptedHarness || !harness.Known(canon) {
				names := slices.Clone(harness.Names())
				sort.Strings(names)
				return fmt.Errorf("%w: %s=%s: unknown harness %q; valid harnesses: %s",
					errBadModelMap, rawKey, r.Value, r.Value, joinComma(names))
			}
		}
	}
	return nil
}

// checkLabelTargetValues validates @<label>[+<label>...].harness headless launch
// support and @<label>[+<label>...]=<model> values against the resolved target
// harness(es) once the segment's coordinator harness or HeadlessConfig.All is known.
func checkLabelTargetValues(def *Def, coord string, cfg *HeadlessConfig, rules []LabelRule) error {
	return checkLabelTargetValuesWith(def, coord, cfg, rules, modelCheckOpts{cfg: cfg})
}

func checkLabelTargetValuesWith(def *Def, coord string, cfg *HeadlessConfig, rules []LabelRule, opts modelCheckOpts) error {
	if len(rules) == 0 {
		return nil
	}
	opts = opts.withTierCatalogs()
	opts.cfg = cfg
	normCoord := normalizeHarness(coord)
	all := headlessAll(cfg)
	if normCoord == "" && all == "" {
		return nil
	}
	if all == "" && normCoord != "generic" && !harness.Known(normCoord) {
		return nil
	}
	primary := normCoord
	if all != "" {
		primary = all
	}

	labelHarness := map[string]string{}
	labelEffort := map[string]string{}
	for _, r := range rules {
		selKey := r.selectorKey()
		switch r.Attr {
		case LabelRuleEffort:
			if _, exists := labelEffort[selKey]; !exists {
				if r.Value != EffortHarnessDefault {
					labelEffort[selKey] = r.Value
				} else {
					labelEffort[selKey] = ""
				}
			}
			continue
		case LabelRuleHarness:
		default:
			continue
		}
		h := normalizeHarness(r.Value)
		if _, exists := labelHarness[selKey]; !exists {
			labelHarness[selKey] = h
		}
		if (all != "" || h != normCoord) && harness.HeadlessFor(h) == nil {
			hlNames := headlessNames()
			sort.Strings(hlNames)
			if all == "" && normCoord != "" {
				return fmt.Errorf("%w: @%s.harness=%s: harness %s has no headless launch for %s coordinator (headless harnesses: %s)",
					errBadModelMap, selKey, r.Value, h, normCoord, joinComma(hlNames))
			}
			return fmt.Errorf("%w: @%s.harness=%s: harness %s has no headless launch (headless harnesses: %s)",
				errBadModelMap, selKey, r.Value, h, joinComma(hlNames))
		}
	}

	validateModel := func(selector, model, targetHarness string, isHeadless bool) error {
		return validateTargetModel("@"+selector, model, targetHarness, isHeadless, opts)
	}

	checkedRule := map[string]bool{}
	selectorReachesPrimary := map[string]bool{}
	var firstErr error
	if def != nil {
		walkDefAgentStates(def, func(_ string, _ *node, k *agentKind, effLabels []string, _ bool) {
			if firstErr != nil {
				return
			}
			m := matchLabelRules(effLabels, rules)
			fam := hintsOf(k.dispatch).Family
			if m.harnessSet {
				fam = Family(m.harness)
			}
			t, ok := resolveFamily(fam, normCoord, cfg)
			if !ok {
				return
			}
			effH := normCoord
			isHeadless := false
			if t != "" {
				effH = t
				isHeadless = true
			}
			if effH == primary && len(effLabels) > 0 {
				has := make(map[string]bool, len(effLabels))
				for _, l := range effLabels {
					has[l] = true
				}
				for _, r := range rules {
					if r.Attr == LabelRuleModel && r.matches(has) {
						selectorReachesPrimary[r.selectorKey()] = true
					}
				}
			}
			if !m.modelSet {
				return
			}
			if !m.harnessSet && primary != "" && effH != "" && effH != primary {
				return
			}
			checkedRule[m.modelSelector] = true
			if err := validateModel(m.modelSelector, m.model, effH, isHeadless); err != nil {
				firstErr = err
				return
			}
			if isHeadless && m.effortSet && m.effort != "" {
				if err := validateTargetModelEffort("@"+m.modelSelector, m.model, m.effort, effH, true); err != nil {
					firstErr = err
				}
			}
		})
	}
	if firstErr != nil {
		return firstErr
	}

	for _, r := range rules {
		selKey := r.selectorKey()
		if r.Attr != LabelRuleModel || checkedRule[selKey] {
			continue
		}
		if lh, ok := labelHarness[selKey]; ok {
			isHL := all != "" || lh != normCoord
			if err := validateModel(selKey, r.Value, lh, isHL); err != nil {
				return err
			}
			if err := validateTargetModelEffort("@"+selKey, r.Value, labelEffort[selKey], lh, isHL); err != nil {
				return err
			}
			continue
		}
		if (def == nil || selectorReachesPrimary[selKey]) && primary != "" {
			isHL := all != ""
			if err := validateModel(selKey, r.Value, primary, isHL); err != nil {
				return err
			}
			if err := validateTargetModelEffort("@"+selKey, r.Value, labelEffort[selKey], primary, isHL); err != nil {
				return err
			}
		}
	}
	return nil
}
