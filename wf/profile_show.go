package wf

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/alepar/super/form"
	"github.com/alepar/super/harness"
)

type profileFieldSource struct {
	Field        []string          `json:"field"`
	Source       ProfileLayerRef   `json:"source"`
	Overrides    []ProfileLayerRef `json:"overrides,omitempty"`
	Contributors []ProfileLayerRef `json:"contributors,omitempty"`
	Cleared      bool              `json:"cleared,omitempty"`
}

type effectiveProfileView struct {
	*ResolvedProfile
	Params   map[string]string    `json:"params,omitempty"`
	Options  any                  `json:"options,omitempty"`
	Headless map[string]any       `json:"headless,omitempty"`
	Fields   []profileFieldSource `json:"fields,omitempty"`
}

func (c *cli) showProfile(opts ProfileLookupOptions, name, workflow string, asJSON bool) int {
	if name == form.ProfileNone {
		return c.failf(exitUsage, "profiles: --show requires a named profile")
	}
	var d *Def
	if workflow != "" {
		reg := c.registration(workflow)
		if reg == nil || reg.Def == nil {
			return c.failf(exitUsage, "profiles: unknown workflow %q", workflow)
		}
		d = reg.Def
	}
	rp, err := ResolveProfile(name, workflow, opts)
	if err != nil {
		return c.failf(exitUsage, "profiles: %v", err)
	}
	view, err := effectiveProfile(rp, d)
	if err != nil {
		return c.failf(exitUsage, "profiles: %v", err)
	}
	if asJSON {
		return c.printJSON(view)
	}
	fmt.Fprintf(c.stdout, "profile %q (%s)\n", rp.Name, rp.provenance())
	return c.printJSON(view)
}

func effectiveProfile(rp *ResolvedProfile, d *Def) (effectiveProfileView, error) {
	view := effectiveProfileView{ResolvedProfile: rp, Params: rp.Params}
	if d != nil {
		if err := validateResolvedProfileRouting(d, rp); err != nil {
			return effectiveProfileView{}, err
		}
		if err := validateProfileTargets(d, rp); err != nil {
			return effectiveProfileView{}, err
		}
		view.Params = rp.paramsFor(d)
	}
	if rp.hasOptions() && d != nil {
		options, err := rp.overlayOptions(d, nil)
		if err != nil {
			return effectiveProfileView{}, err
		}
		view.Options = options
	}

	if rp.Headless != nil {
		headless := cloneHeadlessConfig(*rp.Headless)
		for name := range headless.EnvSet {
			headless.EnvSet[name] = "<redacted>"
		}
		raw, err := json.Marshal(headless)
		if err != nil {
			return effectiveProfileView{}, err
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if err := decoder.Decode(&view.Headless); err != nil {
			return effectiveProfileView{}, err
		}
	} else {
		view.Headless = make(map[string]any)
	}

	var fields []profileFieldSource
	var rawOptions map[string]any
	var optionType reflect.Type
	if d != nil && d.options != nil {
		optionType = d.options.typ
	}
	skillModes := make(map[string]harness.SkillMode)
	targets := rp.labelTargets()
	for _, layer := range rp.contributions {
		add := func(appendValue bool, path ...string) {
			i := slices.IndexFunc(fields, func(f profileFieldSource) bool { return slices.Equal(f.Field, path) })
			if i < 0 {
				fields = append(fields, profileFieldSource{Field: path, Source: layer.ref})
				return
			}
			field := &fields[i]
			field.Cleared = false
			if layer.ref == field.Source {
				return
			}
			if appendValue {
				field.Contributors = append(field.Contributors, field.Source)
			} else {
				field.Overrides = append(field.Overrides, field.Contributors...)
				field.Overrides = append(field.Overrides, field.Source)
				field.Contributors = nil
			}
			field.Source = layer.ref
		}
		if layer.description != "" {
			add(false, "description")
		}
		for _, key := range slices.Sorted(maps.Keys(layer.model)) {
			add(false, "model_map", key)
		}
		for _, rule := range targets.compatible(layer.rules) {
			add(false, "label_rules", rule.selectorKey(), string(rule.Attr))
		}
		params := layer.params
		if d != nil {
			params = d.normalizeAliases(params)
		}
		for _, key := range slices.Sorted(maps.Keys(params)) {
			add(false, "params", key)
		}
		if len(layer.options) > 0 {
			rawOptions = mergeProfileOptionFields(rawOptions, layer.options, optionType, []string{"options"}, add)
		}
		if layer.headless != nil {
			clearFields := func(prefix ...string) {
				for i := range fields {
					field := &fields[i]
					if !field.Cleared && len(field.Field) >= len(prefix) && slices.Equal(field.Field[:len(prefix)], prefix) {
						add(false, field.Field...)
						field.Cleared = true
					}
				}
			}
			showHeadlessFields(view.Headless, layer.headless, skillModes, add, clearFields)
		}
	}
	if rawOptions != nil {
		if view.Options != nil {
			raw, err := json.Marshal(view.Options)
			if err != nil {
				return effectiveProfileView{}, err
			}
			var typed map[string]any
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.UseNumber()
			if err := decoder.Decode(&typed); err != nil {
				return effectiveProfileView{}, err
			}
			rawOptions = mergeProfileOptionFields(rawOptions, typed, nil, nil, nil)
		}
		view.Options = rawOptions
	}
	view.Fields = fields
	return view, nil
}

// The authored display keeps explicit zeroes omitted by JSON tags. Struct
// fields overlay recursively, while JSON decoding replaces supplied map entries.
func mergeProfileOptionFields(base, higher map[string]any, typ reflect.Type, path []string, add func(bool, ...string)) map[string]any {
	for typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	var schema []jsonField
	if typ != nil && typ.Kind() == reflect.Struct {
		schema = jsonFields(typ)
	}
	out := make(map[string]any, len(base)+len(higher))
	maps.Copy(out, base)
	for _, key := range slices.Sorted(maps.Keys(higher)) {
		value := higher[key]
		var fieldType reflect.Type
		name := key
		if i := slices.IndexFunc(schema, func(f jsonField) bool { return f.name == key }); i >= 0 {
			fieldType = schema[i].field.Type
		} else if i := slices.IndexFunc(schema, func(f jsonField) bool { return strings.EqualFold(f.name, key) }); i >= 0 {
			name, fieldType = schema[i].name, schema[i].field.Type
		}
		field := append(slices.Clone(path), name)
		if children, ok := value.(map[string]any); ok && (typ == nil || typ.Kind() == reflect.Struct) {
			prior, _ := out[name].(map[string]any)
			value = mergeProfileOptionFields(prior, children, fieldType, field, add)
		} else if add != nil {
			add(false, field...)
		}
		out[name] = value
	}
	return out
}

func showHeadlessFields(view map[string]any, p *ProfileHeadless, skillModes map[string]harness.SkillMode, add func(bool, ...string), clearFields func(...string)) {
	for _, field := range []struct{ key, value string }{
		{"harness", p.Harness}, {"profile", p.Profile}, {"seed_sandbox", p.SeedSandbox},
		{"tmp_dir", p.TmpDir}, {"mcp_tool_timeout", p.MCPToolTimeout},
		{"mcp_startup_timeout", p.MCPStartupTimeout}, {"handle_env", p.HandleEnv},
	} {
		if field.value != "" {
			add(false, "headless", field.key)
		}
	}
	if p.Harness == form.ProfileNone {
		if _, ok := view["All"]; !ok {
			view["All"] = ""
		}
	}
	for _, field := range []struct {
		key, wire string
		value     *bool
	}{
		{"subscription_only", "SubscriptionOnly", p.SubscriptionOnly},
		{"skip_mcp_check", "SkipMCPCheck", p.SkipMCPCheck},
		{"persist_leaf_forks", "PersistLeafForks", p.PersistLeafForks},
	} {
		if field.value != nil {
			add(false, "headless", field.key)
			view[field.wire] = *field.value
		}
	}
	for _, field := range []struct {
		key, wire string
		value     *int
	}{
		{"max_concurrent_forks", "MaxConcurrentForks", p.MaxConcurrentForks},
		{"fork_shard_size", "ForkShardSize", p.ForkShardSize},
	} {
		if field.value != nil {
			add(false, "headless", field.key)
			view[field.wire] = *field.value
		}
	}
	if p.MCPToolTimeout != "" {
		if _, ok := view["MCPToolTimeout"]; !ok {
			view["MCPToolTimeout"] = 0
		}
	}
	if p.MCPStartupTimeout != "" {
		if _, ok := view["MCPStartupTimeout"]; !ok {
			view["MCPStartupTimeout"] = 0
		}
	}
	for _, field := range []struct {
		key       string
		values    map[string]string
		canonical bool
	}{
		{"mcp_tool_timeouts", p.MCPToolTimeouts, true},
		{"mcp_startup_timeouts", p.MCPStartupTimeouts, true},
		{"env_set", p.EnvSet, false},
		{"family", p.Family, true},
		{"family_homes", p.FamilyHomes, true},
		{"family_bins", p.FamilyBins, true},
	} {
		for _, key := range slices.Sorted(maps.Keys(field.values)) {
			if field.canonical {
				key = normalizeHarness(key)
			}
			add(false, "headless", field.key, key)
		}
	}
	if len(p.EnvDrop) > 0 {
		add(true, "headless", "env_drop")
	}
	skillModes[""] = showHeadlessPolicyFields(p.ProfileRoleHeadless, []string{"headless"}, skillModes[""], add, clearFields)
	for _, role := range slices.Sorted(maps.Keys(p.Roles)) {
		canonRole := role
		if c, err := form.CanonicalRoleSelector(role); err == nil {
			canonRole = c
		}
		skillModes[canonRole] = showHeadlessPolicyFields(p.Roles[role], []string{"headless", "roles", canonRole}, skillModes[canonRole], add, clearFields)
	}
}

func showHeadlessPolicyFields(p ProfileRoleHeadless, path []string, skills harness.SkillMode, add func(bool, ...string), clearFields func(...string)) harness.SkillMode {
	addField := func(appendValue bool, field string) { add(appendValue, append(slices.Clone(path), field)...) }
	if p.Sandbox != "" {
		addField(false, "sandbox")
	}
	// Inputs were checked during the fold.
	policy, _, _ := parseProfileRoleHeadless(p)
	if p.MCP != "" {
		addField(false, "mcp")
		if policy.MCP.Mode == harness.MCPNone {
			clearFields(append(slices.Clone(path), "min_mcp_tools")...)
		}
	}
	if len(p.Skills) > 0 {
		addField(skills == harness.SkillsDisable && policy.Skills.Mode == harness.SkillsDisable, "skills")
		skills = policy.Skills.Mode
	}
	if len(p.BuiltinTools) > 0 {
		addField(false, "builtin_tools")
	}
	if len(p.AllowTool) > 0 {
		addField(true, "allow_tool")
	}
	if len(p.DisallowTool) > 0 {
		addField(true, "disallow_tool")
	}
	for _, key := range slices.Sorted(maps.Keys(p.MinMCPTools)) {
		add(false, append(slices.Clone(path), "min_mcp_tools", key)...)
	}
	return skills
}
