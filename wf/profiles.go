package wf

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/BurntSushi/toml"
	"github.com/alepar/super/form"
	"github.com/alepar/super/harness"
)

// DefaultRepoProfilePath is the workspace-relative shared profile file.
const DefaultRepoProfilePath = ".super/profiles.toml"

const sharedUserProfilePath = "super/profiles.toml"

// ProfileFile is the top-level TOML schema for profiles.toml.
type ProfileFile struct {
	Default  string             `toml:"default"`
	Profiles map[string]Profile `toml:"profiles"`
}

// Profile configures model routing, run parameters, typed options, and
// headless child defaults under [profiles.<name>], with optional per-definition
// overrides under [profiles.<name>.workflows.<def>].
type Profile struct {
	Base        string                     `toml:"base"`
	Description string                     `toml:"description"`
	ModelMap    []string                   `toml:"model_map"`
	Params      map[string]string          `toml:"params"`
	Options     map[string]any             `toml:"options"`
	Headless    *ProfileHeadless           `toml:"headless"`
	Workflows   map[string]ProfileWorkflow `toml:"workflows"`
}

// ProfileWorkflow holds definition-scoped overrides under
// [profiles.<name>.workflows.<def>].
type ProfileWorkflow struct {
	ModelMap []string          `toml:"model_map"`
	Params   map[string]string `toml:"params"`
	Options  map[string]any    `toml:"options"`
	Headless *ProfileHeadless  `toml:"headless"`
}

// ProfileSkills decodes a TOML `skills` field accepting either a single
// string ("default", "none", "disable:/abs/path") or an array of
// strings (["disable:/abs/a", "disable:/abs/b"]).
type ProfileSkills []string

// UnmarshalTOML decodes a string or array of strings into ProfileSkills.
func (s *ProfileSkills) UnmarshalTOML(v any) error {
	switch x := v.(type) {
	case string:
		*s = ProfileSkills{x}
		return nil
	case []any:
		out := make([]string, 0, len(x))
		for i, elem := range x {
			str, ok := elem.(string)
			if !ok {
				return fmt.Errorf("skills[%d]: want string, got %T", i, elem)
			}
			out = append(out, str)
		}
		*s = out
		return nil
	default:
		return fmt.Errorf("skills: want string or array of strings, got %T", v)
	}
}

// ProfileRoleHeadless holds headless policy fields shared between
// [profiles.<name>.headless] and [profiles.<name>.headless.roles.<role>].
type ProfileRoleHeadless struct {
	Sandbox      string         `toml:"sandbox"`
	MCP          string         `toml:"mcp"`
	Skills       ProfileSkills  `toml:"skills"`
	BuiltinTools []string       `toml:"builtin_tools"`
	AllowTool    []string       `toml:"allow_tool"`
	DisallowTool []string       `toml:"disallow_tool"`
	MinMCPTools  map[string]int `toml:"min_mcp_tools"`
}

// ProfileHeadless configures headless child launch defaults under
// [profiles.<name>.headless] or [profiles.<name>.workflows.<def>.headless].
type ProfileHeadless struct {
	Harness            string            `toml:"harness"`
	Profile            string            `toml:"profile"`
	SeedSandbox        string            `toml:"seed_sandbox"`
	TmpDir             string            `toml:"tmp_dir"`
	SubscriptionOnly   *bool             `toml:"subscription_only"`
	SkipMCPCheck       *bool             `toml:"skip_mcp_check"`
	PersistLeafForks   *bool             `toml:"persist_leaf_forks"`
	MaxConcurrentForks *int              `toml:"max_concurrent_forks"`
	ForkShardSize      *int              `toml:"fork_shard_size"`
	MCPToolTimeout     string            `toml:"mcp_tool_timeout"`
	MCPStartupTimeout  string            `toml:"mcp_startup_timeout"`
	MCPToolTimeouts    map[string]string `toml:"mcp_tool_timeouts"`
	MCPStartupTimeouts map[string]string `toml:"mcp_startup_timeouts"`
	HandleEnv          string            `toml:"handle_env"`
	EnvDrop            []string          `toml:"env_drop"`
	EnvSet             map[string]string `toml:"env_set"`
	Family             map[string]string `toml:"family"`
	FamilyHomes        map[string]string `toml:"family_homes"`
	FamilyBins         map[string]string `toml:"family_bins"`
	ProfileRoleHeadless
	Roles map[string]ProfileRoleHeadless `toml:"roles"`
}

func noLoginHomeMessage(norm string) string {
	return fmt.Sprintf("harness %s has no login home environment variable (--family-home is not supported); isolate %s accounts with --family-bin %s=<wrapper> (or family_bins.%s in profiles.toml)", norm, norm, norm, norm)
}

func validEnvDropPattern(v string) bool {
	if v == "" || !utf8.ValidString(v) {
		return false
	}
	for i := 0; i < len(v); i++ {
		b := v[i]
		if b <= ' ' || b == 0x7f || b == '=' {
			return false
		}
	}
	return true
}

func cloneHeadlessConfig(in HeadlessConfig) HeadlessConfig {
	out := HeadlessConfig{
		Other:                     maps.Clone(in.Other),
		Homes:                     maps.Clone(in.Homes),
		Bins:                      maps.Clone(in.Bins),
		EnvDrop:                   slices.Clone(in.EnvDrop),
		EnvSet:                    maps.Clone(in.EnvSet),
		Tools:                     in.Tools.Clone(),
		Sandbox:                   in.Sandbox,
		RoleSandbox:               maps.Clone(in.RoleSandbox),
		SeedSandbox:               in.SeedSandbox,
		TmpDir:                    in.TmpDir,
		Profile:                   in.Profile,
		SubscriptionOnly:          in.SubscriptionOnly,
		All:                       in.All,
		HandleEnv:                 in.HandleEnv,
		SkipMCPCheck:              in.SkipMCPCheck,
		PersistLeafForks:          in.PersistLeafForks,
		MaxConcurrentForks:        in.MaxConcurrentForks,
		ForkShardSize:             in.ForkShardSize,
		MCPToolTimeout:            in.MCPToolTimeout,
		MCPStartupTimeout:         in.MCPStartupTimeout,
		HarnessMCPToolTimeouts:    maps.Clone(in.HarnessMCPToolTimeouts),
		HarnessMCPStartupTimeouts: maps.Clone(in.HarnessMCPStartupTimeouts),
	}
	if len(in.Cmd) > 0 {
		out.Cmd = make(map[string][]string, len(in.Cmd))
		for k, v := range in.Cmd {
			out.Cmd[k] = slices.Clone(v)
		}
	}
	if len(in.RoleTools) > 0 {
		out.RoleTools = make(map[string]ToolPolicy, len(in.RoleTools))
		for k, v := range in.RoleTools {
			out.RoleTools[k] = v.Clone()
		}
	}
	return out
}

func parseProfileRoleHeadless(prh ProfileRoleHeadless) (ToolPolicy, harness.HeadlessSandbox, error) {
	var sb harness.HeadlessSandbox
	if prh.Sandbox != "" {
		parsed, err := harness.ParseHeadlessSandbox(prh.Sandbox)
		if err != nil {
			return ToolPolicy{}, "", err
		}
		sb = parsed
	}
	var tp ToolPolicy
	if prh.MCP != "" {
		mp, err := parseMCPPolicyFlagValue(prh.MCP)
		if err != nil {
			return ToolPolicy{}, "", fmt.Errorf("mcp: %w", err)
		}
		tp.MCP = mp
	}
	for _, raw := range prh.Skills {
		next, err := applySkillsFlagValue(tp.Skills, raw)
		if err != nil {
			return ToolPolicy{}, "", fmt.Errorf("skills: %w", err)
		}
		tp.Skills = next
	}
	if len(prh.BuiltinTools) > 0 {
		if err := form.CheckBuiltinTools(prh.BuiltinTools); err != nil {
			return ToolPolicy{}, "", fmt.Errorf("builtin_tools: %w", err)
		}
		tp.BuiltinTools = appendUniqueStrings(nil, prh.BuiltinTools)
	}
	for _, r := range prh.AllowTool {
		if why := harness.ValidateToolRule(r); why != "" {
			return ToolPolicy{}, "", fmt.Errorf("allow_tool: %s", why)
		}
		tp.AllowedTools = appendUniqueStrings(tp.AllowedTools, []string{r})
	}
	for _, r := range prh.DisallowTool {
		if why := harness.ValidateToolRule(r); why != "" {
			return ToolPolicy{}, "", fmt.Errorf("disallow_tool: %s", why)
		}
		tp.DisallowedTools = appendUniqueStrings(tp.DisallowedTools, []string{r})
	}
	for _, srv := range slices.Sorted(maps.Keys(prh.MinMCPTools)) {
		n := prh.MinMCPTools[srv]
		if err := form.CheckMCPServerName(srv); err != nil {
			return ToolPolicy{}, "", fmt.Errorf("min_mcp_tools: %w", err)
		}
		if n <= 0 {
			return ToolPolicy{}, "", fmt.Errorf("min_mcp_tools.%s: minimum tool count must be positive (got %d)", srv, n)
		}
		if tp.MinMCPTools == nil {
			tp.MinMCPTools = map[string]int{}
		}
		tp.MinMCPTools[srv] = n
	}
	if why := tp.Validate(false); why != "" {
		return ToolPolicy{}, "", errors.New(why)
	}
	return tp, sb, nil
}

func validateAndBuildProfileHeadless(base *HeadlessConfig, ph *ProfileHeadless) (*HeadlessConfig, error) {
	var out HeadlessConfig
	if base != nil {
		out = cloneHeadlessConfig(*base)
	}
	if ph == nil {
		return out.orNil(), nil
	}
	if ph.Harness == form.ProfileNone {
		out.All = ""
	} else if ph.Harness != "" {
		h := normalizeHarness(ph.Harness)
		if harness.HeadlessFor(h) == nil {
			return nil, fmt.Errorf("harness %q has no headless launch (have: %s)", ph.Harness, joinComma(headlessNames()))
		}
		out.All = h
	}
	if ph.Profile != "" {
		out.Profile = ph.Profile
	}
	if ph.SeedSandbox != "" {
		sb, err := harness.ParseHeadlessSeedSandbox(ph.SeedSandbox)
		if err != nil {
			return nil, fmt.Errorf("seed_sandbox: %w", err)
		}
		out.SeedSandbox = sb
	}
	if ph.TmpDir != "" {
		if err := validateHeadlessTmpDir(ph.TmpDir); err != nil {
			return nil, fmt.Errorf("tmp_dir: %w", err)
		}
		out.TmpDir = ph.TmpDir
	}
	if ph.SubscriptionOnly != nil {
		out.SubscriptionOnly = *ph.SubscriptionOnly
	}
	if ph.SkipMCPCheck != nil {
		out.SkipMCPCheck = *ph.SkipMCPCheck
	}
	if ph.PersistLeafForks != nil {
		out.PersistLeafForks = *ph.PersistLeafForks
	}
	if ph.MaxConcurrentForks != nil {
		if *ph.MaxConcurrentForks < 0 {
			return nil, fmt.Errorf("max_concurrent_forks: must be 0 or more (got %d)", *ph.MaxConcurrentForks)
		}
		out.MaxConcurrentForks = *ph.MaxConcurrentForks
	}
	if ph.ForkShardSize != nil {
		if *ph.ForkShardSize < 0 {
			return nil, fmt.Errorf("fork_shard_size: must be 0 or more (got %d)", *ph.ForkShardSize)
		}
		out.ForkShardSize = *ph.ForkShardSize
	}
	if ph.MCPToolTimeout != "" {
		d, err := time.ParseDuration(ph.MCPToolTimeout)
		if err != nil || d < 0 {
			return nil, fmt.Errorf("mcp_tool_timeout: invalid non-negative duration %q", ph.MCPToolTimeout)
		}
		out.MCPToolTimeout = d
	}
	if ph.MCPStartupTimeout != "" {
		d, err := time.ParseDuration(ph.MCPStartupTimeout)
		if err != nil || d < 0 {
			return nil, fmt.Errorf("mcp_startup_timeout: invalid non-negative duration %q", ph.MCPStartupTimeout)
		}
		out.MCPStartupTimeout = d
	}
	for _, rawH := range slices.Sorted(maps.Keys(ph.MCPToolTimeouts)) {
		h := normalizeHarness(rawH)
		if harness.HeadlessFor(h) == nil {
			return nil, fmt.Errorf("mcp_tool_timeouts.%s: harness %q has no headless launch (have: %s)", rawH, rawH, joinComma(headlessNames()))
		}
		d, err := time.ParseDuration(ph.MCPToolTimeouts[rawH])
		if err != nil || d < 0 {
			return nil, fmt.Errorf("mcp_tool_timeouts.%s: invalid non-negative duration %q", rawH, ph.MCPToolTimeouts[rawH])
		}
		if out.HarnessMCPToolTimeouts == nil {
			out.HarnessMCPToolTimeouts = map[string]time.Duration{}
		}
		out.HarnessMCPToolTimeouts[h] = d
	}
	for _, rawH := range slices.Sorted(maps.Keys(ph.MCPStartupTimeouts)) {
		h := normalizeHarness(rawH)
		if harness.HeadlessFor(h) == nil {
			return nil, fmt.Errorf("mcp_startup_timeouts.%s: harness %q has no headless launch (have: %s)", rawH, rawH, joinComma(headlessNames()))
		}
		d, err := time.ParseDuration(ph.MCPStartupTimeouts[rawH])
		if err != nil || d < 0 {
			return nil, fmt.Errorf("mcp_startup_timeouts.%s: invalid non-negative duration %q", rawH, ph.MCPStartupTimeouts[rawH])
		}
		if out.HarnessMCPStartupTimeouts == nil {
			out.HarnessMCPStartupTimeouts = map[string]time.Duration{}
		}
		out.HarnessMCPStartupTimeouts[h] = d
	}
	if ph.HandleEnv != "" {
		if err := (&HeadlessConfig{HandleEnv: ph.HandleEnv}).problem(); err != nil {
			return nil, err
		}
		out.HandleEnv = ph.HandleEnv
	}
	for _, v := range ph.EnvDrop {
		if !validEnvDropPattern(v) {
			return nil, fmt.Errorf("env_drop: want a variable name or a prefix ending in *, got %q", v)
		}
		if !slices.Contains(out.EnvDrop, v) {
			out.EnvDrop = append(out.EnvDrop, v)
		}
	}
	for k, v := range ph.EnvSet {
		if out.EnvSet == nil {
			out.EnvSet = map[string]string{}
		}
		out.EnvSet[k] = v
	}
	for _, rawK := range slices.Sorted(maps.Keys(ph.Family)) {
		rawH := ph.Family[rawK]
		k, h := normalizeHarness(rawK), normalizeHarness(rawH)
		if k == "" || h == "" {
			return nil, fmt.Errorf("family: want coord=harness, got %q=%q", rawK, rawH)
		}
		if harness.HeadlessFor(h) == nil {
			return nil, fmt.Errorf("family.%s: harness %s has no headless launch (have: %s)", rawK, h, joinComma(headlessNames()))
		}
		if out.Other == nil {
			out.Other = map[string]string{}
		}
		out.Other[k] = h
	}
	for _, rawH := range slices.Sorted(maps.Keys(ph.FamilyHomes)) {
		dir := ph.FamilyHomes[rawH]
		h := normalizeHarness(rawH)
		hl := harness.HeadlessFor(h)
		if hl == nil || !filepath.IsAbs(dir) {
			return nil, fmt.Errorf("family_homes.%s: want absolute directory for a harness with a headless launch, got %q", rawH, dir)
		}
		if hl.Spec().Env.LoginHomeVar == "" {
			return nil, errors.New(noLoginHomeMessage(h))
		}
		if out.Homes == nil {
			out.Homes = map[string]string{}
		}
		out.Homes[h] = dir
	}
	for _, rawH := range slices.Sorted(maps.Keys(ph.FamilyBins)) {
		bin := ph.FamilyBins[rawH]
		h := normalizeHarness(rawH)
		if harness.HeadlessFor(h) == nil || bin == "" || (!filepath.IsAbs(bin) && filepath.Base(bin) != bin) {
			return nil, fmt.Errorf("family_bins.%s: want executable name or absolute path for a harness with a headless launch, got %q", rawH, bin)
		}
		if out.Bins == nil {
			out.Bins = map[string]string{}
		}
		out.Bins[h] = bin
	}
	layerTP, layerSB, err := parseProfileRoleHeadless(ph.ProfileRoleHeadless)
	if err != nil {
		return nil, err
	}
	if layerSB != "" {
		out.Sandbox = layerSB
	}
	if !layerTP.IsZero() {
		out.Tools = out.Tools.Merge(layerTP)
	}
	seenRoles := make(map[string]string, len(ph.Roles))
	for _, rawRole := range slices.Sorted(maps.Keys(ph.Roles)) {
		if !validRoleSelector(rawRole) {
			return nil, fmt.Errorf("roles: invalid role selector %q", rawRole)
		}
		role, err := form.CanonicalRoleSelector(rawRole)
		if err != nil {
			return nil, fmt.Errorf("roles: invalid role selector %q: %w", rawRole, err)
		}
		if prev, dup := seenRoles[role]; dup {
			return nil, fmt.Errorf("roles: duplicate role selector %q (already set as %q)", rawRole, prev)
		}
		seenRoles[role] = rawRole
		roleTP, roleSB, err := parseProfileRoleHeadless(ph.Roles[rawRole])
		if err != nil {
			return nil, fmt.Errorf("roles.%s: %w", rawRole, err)
		}
		if roleSB != "" {
			if out.RoleSandbox == nil {
				out.RoleSandbox = map[string]harness.HeadlessSandbox{}
			}
			out.RoleSandbox[role] = roleSB
		}
		if !roleTP.IsZero() {
			if out.RoleTools == nil {
				out.RoleTools = map[string]ToolPolicy{}
			}
			merged := out.RoleTools[role].Merge(roleTP)
			if why := merged.Validate(false); why != "" {
				return nil, fmt.Errorf("roles.%s: %s", rawRole, why)
			}
			out.RoleTools[role] = merged
		}
	}
	if err := out.problem(); err != nil {
		return nil, err
	}
	return out.orNil(), nil
}

var headlessFlagNames = []string{
	"family",
	"family-home",
	"family-bin",
	"child-env-drop",
	"child-env-set",
	"child-handle-env",
	"headless",
	"subscription-only",
	"headless-mcp",
	"headless-skills",
	"headless-allow-tool",
	"headless-disallow-tool",
	"headless-min-mcp-tools",
	"headless-builtin-tools",
	"headless-role-mcp",
	"headless-role-skills",
	"headless-role-allow-tool",
	"headless-role-disallow-tool",
	"headless-role-min-mcp-tools",
	"headless-role-builtin-tools",
	"headless-skip-mcp-check",
	"headless-sandbox",
	"headless-role-sandbox",
	"headless-seed-sandbox",
	"headless-tmp-dir",
	"headless-profile",
	"headless-persist-leaf-forks",
	"headless-max-concurrent-forks",
	"headless-fork-shard-size",
	"headless-cmd",
}

func anyHeadlessFlagSet(set map[string]bool) bool {
	if len(set) == 0 {
		return false
	}
	for _, name := range headlessFlagNames {
		if set[name] {
			return true
		}
	}
	return false
}

// overlayCLIHeadless overlays explicit CLI headless flags onto a profile's
// resolved HeadlessConfig.
func overlayCLIHeadless(profileCfg *HeadlessConfig, cliCfg HeadlessConfig, set map[string]bool) (*HeadlessConfig, error) {
	if profileCfg == nil {
		return cliCfg.orNil(), nil
	}
	out := cloneHeadlessConfig(*profileCfg)
	if cliCfg.All != "" || set["headless"] {
		out.All = cliCfg.All
	}
	if cliCfg.Sandbox != "" || set["headless-sandbox"] {
		out.Sandbox = cliCfg.Sandbox
	}
	if cliCfg.SeedSandbox != "" || set["headless-seed-sandbox"] {
		out.SeedSandbox = cliCfg.SeedSandbox
	}
	if cliCfg.TmpDir != "" || set["headless-tmp-dir"] {
		out.TmpDir = cliCfg.TmpDir
	}
	if cliCfg.Profile != "" || set["headless-profile"] {
		out.Profile = cliCfg.Profile
	}
	if set["subscription-only"] {
		out.SubscriptionOnly = cliCfg.SubscriptionOnly
	}
	if set["headless-skip-mcp-check"] {
		out.SkipMCPCheck = cliCfg.SkipMCPCheck
	}
	if set["headless-persist-leaf-forks"] {
		out.PersistLeafForks = cliCfg.PersistLeafForks
	}
	if set["headless-max-concurrent-forks"] || cliCfg.MaxConcurrentForks != 0 {
		out.MaxConcurrentForks = cliCfg.MaxConcurrentForks
	}
	if set["headless-fork-shard-size"] || cliCfg.ForkShardSize != 0 {
		out.ForkShardSize = cliCfg.ForkShardSize
	}
	if cliCfg.HandleEnv != "" || set["child-handle-env"] {
		out.HandleEnv = cliCfg.HandleEnv
	}
	for _, v := range cliCfg.EnvDrop {
		if !slices.Contains(out.EnvDrop, v) {
			out.EnvDrop = append(out.EnvDrop, v)
		}
	}
	for k, v := range cliCfg.EnvSet {
		if out.EnvSet == nil {
			out.EnvSet = map[string]string{}
		}
		out.EnvSet[k] = v
	}
	if !cliCfg.Tools.IsZero() {
		out.Tools = out.Tools.Merge(cliCfg.Tools)
	}
	for k, v := range cliCfg.Other {
		if out.Other == nil {
			out.Other = map[string]string{}
		}
		out.Other[k] = v
	}
	for k, v := range cliCfg.Homes {
		if out.Homes == nil {
			out.Homes = map[string]string{}
		}
		out.Homes[k] = v
	}
	for k, v := range cliCfg.Bins {
		if out.Bins == nil {
			out.Bins = map[string]string{}
		}
		out.Bins[k] = v
	}
	for k, v := range cliCfg.RoleSandbox {
		if out.RoleSandbox == nil {
			out.RoleSandbox = map[string]harness.HeadlessSandbox{}
		}
		out.RoleSandbox[k] = v
	}
	for k, v := range cliCfg.Cmd {
		if out.Cmd == nil {
			out.Cmd = map[string][]string{}
		}
		out.Cmd[k] = slices.Clone(v)
	}
	for _, role := range slices.Sorted(maps.Keys(cliCfg.RoleTools)) {
		if out.RoleTools == nil {
			out.RoleTools = map[string]ToolPolicy{}
		}
		merged := out.RoleTools[role].Merge(cliCfg.RoleTools[role])
		if why := merged.Validate(false); why != "" {
			return nil, fmt.Errorf("headless role %q: %s", role, why)
		}
		out.RoleTools[role] = merged
	}
	if err := out.problem(); err != nil {
		return nil, err
	}
	return out.orNil(), nil
}

// mergeModelMapLayers merges two parsed model-map layers without re-parsing
// concatenated strings: higher overwrites matching unordered map keys in lower,
// and higher's ordered @label rules precede lower's with duplicate
// (selector, Attr) pairs deduplicated in favor of higher.
func mergeModelMapLayers(higherMap map[string]string, higherRules []LabelRule, lowerMap map[string]string, lowerRules []LabelRule) (map[string]string, []LabelRule) {
	var outMap map[string]string
	if len(lowerMap) > 0 || len(higherMap) > 0 {
		outMap = make(map[string]string, len(lowerMap)+len(higherMap))
		for k, v := range lowerMap {
			outMap[k] = v
		}
		for k, v := range higherMap {
			outMap[k] = v
		}
	}

	type selectorAttrKey struct {
		selector string
		attr     LabelRuleAttr
	}
	var outRules []LabelRule
	if len(higherRules) > 0 || len(lowerRules) > 0 {
		seen := make(map[selectorAttrKey]bool, len(higherRules)+len(lowerRules))
		outRules = make([]LabelRule, 0, len(higherRules)+len(lowerRules))
		for _, r := range higherRules {
			k := selectorAttrKey{selector: r.selectorKey(), attr: r.Attr}
			if !seen[k] {
				seen[k] = true
				outRules = append(outRules, r.Clone())
			}
		}
		for _, r := range lowerRules {
			k := selectorAttrKey{selector: r.selectorKey(), attr: r.Attr}
			if !seen[k] {
				seen[k] = true
				outRules = append(outRules, r.Clone())
			}
		}
	}
	return outMap, outRules
}

func isDecodedProfileOptionKey(pf ProfileFile, k toml.Key) bool {
	switch {
	case len(k) >= 5 && k[0] == "profiles" && k[2] == "options":
		p, ok := pf.Profiles[k[1]]
		if !ok {
			return false
		}
		_, ok = p.Options[k[3]]
		return ok
	case len(k) >= 7 && k[0] == "profiles" && k[2] == "workflows" && k[4] == "options":
		p, ok := pf.Profiles[k[1]]
		if !ok {
			return false
		}
		pw, ok := p.Workflows[k[3]]
		if !ok {
			return false
		}
		_, ok = pw.Options[k[5]]
		return ok
	default:
		return false
	}
}

func decodeAndValidateProfileFile(path string, raw []byte) (ProfileFile, error) {
	var pf ProfileFile
	md, err := toml.Decode(string(raw), &pf)
	if err != nil {
		return ProfileFile{}, fmt.Errorf("profile file %s: %w", path, err)
	}
	var keys []string
	for _, k := range md.Undecoded() {
		if !isDecodedProfileOptionKey(pf, k) {
			keys = append(keys, k.String())
		}
	}
	if len(keys) > 0 {
		sort.Strings(keys)
		return ProfileFile{}, fmt.Errorf("profile file %s: unrecognized key(s): %s", path, joinComma(keys))
	}
	if err := validateProfileFile(path, pf); err != nil {
		return ProfileFile{}, err
	}
	return pf, nil
}

// ParseProfileFile decodes and validates embedded profile TOML. origin labels diagnostics.
func ParseProfileFile(origin string, raw []byte) (*ProfileFile, error) {
	file, err := decodeAndValidateProfileFile(origin, raw)
	if err != nil {
		return nil, err
	}
	return &file, nil
}

// MustParseProfileFile is ParseProfileFile for static, embedded configuration.
func MustParseProfileFile(origin string, raw []byte) *ProfileFile {
	file, err := ParseProfileFile(origin, raw)
	if err != nil {
		panic(err)
	}
	return file
}

func validateProfileFile(path string, pf ProfileFile) error {
	if pf.Default != "" && pf.Default != form.ProfileNone {
		if err := form.CheckProfileName(pf.Default); err != nil {
			return fmt.Errorf("profile file %s: invalid default %q: %w", path, pf.Default, err)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(pf.Profiles)) {
		if err := form.CheckProfileName(name); err != nil {
			return fmt.Errorf("profile file %s: [profiles.%s]: %w", path, name, err)
		}
		p := pf.Profiles[name]
		if p.Base != "" && p.Base != form.ProfileNone {
			if err := form.CheckProfileName(p.Base); err != nil {
				return fmt.Errorf("profile file %s: [profiles.%s].base: %w", path, name, err)
			}
		}
		if _, _, err := ParseModelMapSpec(p.ModelMap...); err != nil {
			return fmt.Errorf("profile file %s: [profiles.%s].model_map: %w", path, name, err)
		}
		for k := range p.Params {
			if k == "" {
				return fmt.Errorf("profile file %s: [profiles.%s.params]: empty parameter name", path, name)
			}
		}
		if len(p.Options) > 0 {
			if _, err := json.Marshal(p.Options); err != nil {
				return fmt.Errorf("profile file %s: [profiles.%s.options]: %w", path, name, err)
			}
		}
		baseHC, err := validateAndBuildProfileHeadless(nil, p.Headless)
		if err != nil {
			return fmt.Errorf("profile file %s: [profiles.%s.headless]: %w", path, name, err)
		}
		for _, wfName := range slices.Sorted(maps.Keys(p.Workflows)) {
			if wfName == "" {
				return fmt.Errorf("profile file %s: [profiles.%s.workflows]: empty workflow name", path, name)
			}
			pw := p.Workflows[wfName]
			if _, _, err := ParseModelMapSpec(pw.ModelMap...); err != nil {
				return fmt.Errorf("profile file %s: [profiles.%s.workflows.%s].model_map: %w", path, name, wfName, err)
			}
			for k := range pw.Params {
				if k == "" {
					return fmt.Errorf("profile file %s: [profiles.%s.workflows.%s.params]: empty parameter name", path, name, wfName)
				}
			}
			if len(pw.Options) > 0 {
				if _, err := json.Marshal(pw.Options); err != nil {
					return fmt.Errorf("profile file %s: [profiles.%s.workflows.%s.options]: %w", path, name, wfName, err)
				}
			}
			if pw.Headless != nil {
				if _, err := validateAndBuildProfileHeadless(baseHC, pw.Headless); err != nil {
					return fmt.Errorf("profile file %s: [profiles.%s.workflows.%s.headless]: %w", path, name, wfName, err)
				}
			}
		}
	}
	return nil
}

func (c *cli) profileLookupOptions(profileFile, workspace string) ProfileLookupOptions {
	return ProfileLookupOptions{
		ProfileFile:           profileFile,
		UserProfilePath:       c.cfg.UserProfilePath,
		Workspace:             workspace,
		RepoProfilePath:       c.cfg.RepoProfilePath,
		Env:                   c.env,
		BuiltinProfiles:       c.cfg.BuiltinProfiles,
		BuiltinProfilesOrigin: cmp.Or(c.cfg.BuiltinProfilesOrigin, c.cfg.Binary, "workflow"),
	}
}

func validateRunProfileFlags(f *flags) error {
	if f.noProfile && f.profile != "" && f.profile != form.ProfileNone {
		return fmt.Errorf("--no-profile and --profile %s are exclusive", f.profile)
	}
	if (f.noProfile || f.profile == form.ProfileNone) && f.profileFile != "" {
		return errors.New("--profile-file cannot be combined with --no-profile or --profile none")
	}
	if f.profile != "" && f.profile != form.ProfileNone {
		if err := form.CheckProfileName(f.profile); err != nil {
			return fmt.Errorf("--profile: %w", err)
		}
	}
	return nil
}
