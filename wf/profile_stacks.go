package wf

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/alepar/super/form"
	"github.com/alepar/super/harness"
)

// ProfileLookupOptions configures profile discovery for an application.
type ProfileLookupOptions struct {
	ProfileFile           string      // exclusive filesystem input, from --profile-file
	UserProfilePath       string      // workflow path relative to the user config root
	Workspace             string      // absolute workspace root
	RepoProfilePath       string      // workflow path relative to Workspace, when distinct from DefaultRepoProfilePath
	Env                   harness.Env // nil uses os.Getenv
	BuiltinProfiles       *ProfileFile
	BuiltinProfilesOrigin string // defaults to "workflow"
}

// ProfileSource describes one candidate profile layer.
type ProfileSource struct {
	Kind   string `json:"kind"`
	Path   string `json:"path,omitempty"`
	Origin string `json:"origin,omitempty"`
	Exists bool   `json:"exists"`
}

// ProfileLayerRef identifies one contributing profile in merge order.
type ProfileLayerRef struct {
	Name   string `json:"name"`
	Source string `json:"source"`
	File   string `json:"file,omitempty"`
	Origin string `json:"origin,omitempty"`
	Role   string `json:"role,omitempty"`
}

func (r ProfileLayerRef) location() string {
	if loc := cmp.Or(r.File, r.Origin); loc != "" {
		return fmt.Sprintf("%s: %s", r.Source, loc)
	}
	return r.Source
}

func (r ProfileLayerRef) String() string {
	return fmt.Sprintf("%s [%s]", r.Name, r.location())
}

type profileLayer int

const (
	engineBuiltin profileLayer = iota
	sharedUser
	sharedProject
	workflowBuiltin
	workflowUser
	workflowProject
	profileFlag
	profileLayerCount
)

var profileLayerNames = [profileLayerCount]string{
	"engine-builtin", "shared-user", "shared-project",
	"workflow-builtin", "workflow-user", "workflow-project", "flag",
}

var (
	sharedProfileLookup   = []profileLayer{sharedProject, sharedUser, engineBuiltin}
	workflowProfileLookup = []profileLayer{workflowProject, workflowUser, workflowBuiltin}
	flagProfileLookup     = []profileLayer{profileFlag}
)

func (l profileLayer) baseLayers() []profileLayer {
	switch l {
	case profileFlag:
		return []profileLayer{profileFlag, workflowBuiltin, engineBuiltin}
	case workflowBuiltin:
		return []profileLayer{workflowBuiltin, engineBuiltin}
	default:
		layers := make([]profileLayer, 0, l+1)
		for i := l; i >= engineBuiltin; i-- {
			layers = append(layers, i)
		}
		return layers
	}
}

type profileNode struct {
	layer profileLayer
	name  string
}

type profileStack struct {
	sources [profileLayerCount]ProfileSource
	files   [profileLayerCount]*ProfileFile
	loaded  [profileLayerCount]bool
	flag    bool
}

func newProfileStack(opts ProfileLookupOptions) *profileStack {
	s := &profileStack{flag: opts.ProfileFile != ""}
	for layer, name := range profileLayerNames {
		s.sources[layer].Kind = name
	}
	engine := &ProfileFile{Profiles: map[string]Profile{}}
	for _, name := range harness.HeadlessNames() {
		engine.Profiles[name] = Profile{Headless: &ProfileHeadless{Harness: name}}
	}
	s.files[engineBuiltin] = engine
	s.sources[engineBuiltin].Origin = "super"
	s.files[workflowBuiltin] = opts.BuiltinProfiles
	s.sources[workflowBuiltin].Origin = cmp.Or(opts.BuiltinProfilesOrigin, "workflow")
	if s.flag {
		s.sources[profileFlag].Path = opts.ProfileFile
		return s
	}

	env := opts.Env
	if env == nil {
		env = os.Getenv
	}
	root := env("XDG_CONFIG_HOME")
	if home := env("HOME"); root == "" && home != "" {
		root = filepath.Join(home, ".config")
	}
	if root != "" {
		s.sources[sharedUser].Path = filepath.Join(root, filepath.FromSlash(sharedUserProfilePath))
		if opts.UserProfilePath != "" && filepath.Clean(opts.UserProfilePath) != sharedUserProfilePath {
			s.sources[workflowUser].Path = filepath.Join(root, filepath.FromSlash(opts.UserProfilePath))
		}
	}
	if opts.Workspace != "" {
		s.sources[sharedProject].Path = filepath.Join(opts.Workspace, filepath.FromSlash(DefaultRepoProfilePath))
		if opts.RepoProfilePath != "" && filepath.Clean(opts.RepoProfilePath) != DefaultRepoProfilePath {
			s.sources[workflowProject].Path = filepath.Join(opts.Workspace, filepath.FromSlash(opts.RepoProfilePath))
		}
	}
	return s
}

func (s *profileStack) load(layer profileLayer) error {
	if s.loaded[layer] {
		return nil
	}
	source := &s.sources[layer]
	switch layer {
	case engineBuiltin:
	case workflowBuiltin:
		if s.files[layer] != nil {
			if err := validateProfileFile(source.Origin, *s.files[layer]); err != nil {
				return err
			}
		}
	default:
		if source.Path != "" {
			if layer == profileFlag {
				abs, err := filepath.Abs(source.Path)
				if err != nil {
					return fmt.Errorf("--profile-file %s: %w", source.Path, err)
				}
				source.Path = abs
			}
			raw, err := os.ReadFile(source.Path)
			if err == nil {
				s.files[layer], err = ParseProfileFile(source.Path, raw)
				if err != nil {
					return err
				}
			} else if layer == profileFlag {
				return fmt.Errorf("--profile-file %s: %w", source.Path, err)
			} else if !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("%s profile file %s: %w", source.Kind, source.Path, err)
			}
		}
	}
	s.loaded[layer] = true
	source.Exists = s.files[layer] != nil
	return nil
}

func (s *profileStack) loadLayers(layers []profileLayer) error {
	for _, layer := range layers {
		if err := s.load(layer); err != nil {
			return err
		}
	}
	return nil
}

func (s *profileStack) ref(n profileNode, role string) ProfileLayerRef {
	src := s.sources[n.layer]
	return ProfileLayerRef{Name: n.name, Source: src.Kind, File: src.Path, Origin: src.Origin, Role: role}
}

func (s *profileStack) profile(n profileNode) Profile {
	return s.files[n.layer].Profiles[n.name]
}

func (s *profileStack) find(name string, layers []profileLayer) (*profileNode, error) {
	for _, layer := range layers {
		// A workflow base entering shared activates both shared files.
		if (layer == sharedProject || layer == sharedUser) && !s.loaded[sharedUser] {
			if err := s.loadLayers(sharedProfileLookup); err != nil {
				return nil, err
			}
		}
		if err := s.load(layer); err != nil {
			return nil, err
		}
		if file := s.files[layer]; file != nil {
			if _, exists := file.Profiles[name]; exists {
				return &profileNode{layer, name}, nil
			}
		}
	}
	return nil, nil
}

func (s *profileStack) defaultName(layers []profileLayer) (string, profileLayer) {
	for _, layer := range layers {
		if file := s.files[layer]; file != nil && file.Default != "" {
			return file.Default, layer
		}
	}
	return "", engineBuiltin
}

func (s *profileStack) defaultNode(layers []profileLayer) (*profileNode, error) {
	name, layer := s.defaultName(layers)
	if name == "" || name == form.ProfileNone {
		return nil, nil
	}
	node, err := s.find(name, layers)
	if err != nil {
		return nil, err
	}
	if node == nil {
		return nil, fmt.Errorf("%s sets default %q: %w", s.ref(profileNode{layer, name}, "").location(), name, s.unknown(name, layers))
	}
	return node, nil
}

func (s *profileStack) unknown(name string, layers []profileLayer) error {
	available := make(map[string]bool)
	var locations []string
	for _, layer := range layers {
		loc := s.ref(profileNode{layer: layer}, "").location()
		locations = append(locations, loc)
		if file := s.files[layer]; file != nil {
			for key := range file.Profiles {
				available[key] = true
			}
		}
	}
	return fmt.Errorf("unknown profile %q (searched: %s; available: %s)", name, cmp.Or(joinComma(locations), "(none)"), cmp.Or(joinComma(slices.Sorted(maps.Keys(available))), "(none)"))
}

type profileChain struct {
	nodes     []profileNode // base to leaf
	hermetic  bool
	hasShared bool // an actual shared file, excluding engine ancestors
}

func (s *profileStack) walk(target *profileNode) (profileChain, error) {
	chain := profileChain{}
	visited := map[profileNode]int{}
	for node := target; node != nil; {
		if idx, seen := visited[*node]; seen {
			var names []string
			for _, n := range append(chain.nodes[idx:], *node) {
				names = append(names, s.ref(n, "").String())
			}
			return profileChain{}, fmt.Errorf("profile base cycle: %s", joinComma(names))
		}
		visited[*node] = len(chain.nodes)
		chain.nodes = append(chain.nodes, *node)
		chain.hasShared = chain.hasShared || node.layer == sharedUser || node.layer == sharedProject
		base := s.profile(*node).Base
		if base == "" || base == form.ProfileNone {
			chain.hermetic = base == form.ProfileNone
			break
		}
		search := node.layer.baseLayers()
		if base == node.name {
			search = search[1:]
		}
		next, err := s.find(base, search)
		if err != nil {
			return profileChain{}, err
		}
		if next == nil {
			return profileChain{}, fmt.Errorf("profile %s has missing base %q: %w", s.ref(*node, ""), base, s.unknown(base, search))
		}
		node = next
	}
	slices.Reverse(chain.nodes)
	return chain, nil
}

// ResolveProfile resolves an explicit selection or the two stack defaults.
// A disabled or hermetic workflow profile can skip loading shared files.
func ResolveProfile(name, defName string, opts ProfileLookupOptions) (*ResolvedProfile, error) {
	if name == form.ProfileNone {
		return nil, nil
	}
	if name != "" {
		if err := form.CheckProfileName(name); err != nil {
			return nil, err
		}
	}
	return newProfileStack(opts).resolve(name, defName)
}

func (s *profileStack) resolve(name, defName string) (*ResolvedProfile, error) {
	if s.flag {
		if err := s.load(profileFlag); err != nil {
			return nil, err
		}
		if name == "" {
			name = s.files[profileFlag].Default
			if name == "" {
				return nil, fmt.Errorf("--profile-file %s sets no default profile; pass --profile <name>", s.sources[profileFlag].Path)
			}
			if name == form.ProfileNone {
				return nil, nil
			}
		}
		node, err := s.find(name, flagProfileLookup)
		if err != nil {
			return nil, err
		}
		if node == nil {
			return nil, s.unknown(name, flagProfileLookup)
		}
		chain, err := s.walk(node)
		if err != nil {
			return nil, err
		}
		return s.fold(defName, node, nil, nil, chain, profileChain{})
	}
	if err := s.loadLayers(workflowProfileLookup); err != nil {
		return nil, err
	}

	var explicit, workflow, shared *profileNode
	var err error
	if name == "" {
		if defaultName, _ := s.defaultName(workflowProfileLookup); defaultName == form.ProfileNone {
			return nil, nil
		}
	} else {
		explicit, err = s.find(name, workflowProfileLookup)
		if err != nil {
			return nil, err
		}
		if explicit == nil {
			explicit, err = s.find(name, sharedProfileLookup)
			if err != nil {
				return nil, err
			}
			if explicit == nil {
				return nil, s.unknown(name, slices.Concat(workflowProfileLookup, sharedProfileLookup))
			}
			shared = explicit
		} else {
			workflow = explicit
		}
	}

	var sharedChain profileChain
	var sharedErr error
	if shared != nil {
		sharedChain, sharedErr = s.walk(shared)
		if sharedErr == nil && sharedChain.hermetic {
			return s.fold(defName, explicit, nil, nil, sharedChain, profileChain{})
		}
	}
	if workflow == nil {
		workflow, err = s.defaultNode(workflowProfileLookup)
		if err != nil {
			return nil, err
		}
	}
	workflowChain, err := s.walk(workflow)
	if err != nil {
		return nil, err
	}
	switch {
	case workflowChain.hermetic || workflowChain.hasShared:
		shared, sharedChain = nil, profileChain{}
	case sharedErr != nil:
		return nil, sharedErr
	case shared == nil:
		if err := s.loadLayers(sharedProfileLookup); err != nil {
			return nil, err
		}
		shared, err = s.defaultNode(sharedProfileLookup)
		if err != nil {
			return nil, err
		}
		sharedChain, err = s.walk(shared)
		if err != nil {
			return nil, err
		}
	}
	primary := explicit
	if primary == nil || (explicit.layer < workflowBuiltin && shared == nil) {
		primary = workflow
	}
	if primary == nil {
		primary = shared
	}
	if explicit == shared {
		shared = nil
	}
	if explicit == workflow {
		workflow = nil
	}
	return s.fold(defName, primary, shared, workflow, sharedChain, workflowChain)
}

type profileOptionLayer struct {
	ref ProfileLayerRef
	raw json.RawMessage
}

type profileContribution struct {
	description string
	ref         ProfileLayerRef
	params      map[string]string
	options     map[string]any
	headless    *ProfileHeadless
	model       map[string]string
	rules       []LabelRule
}

// ResolvedProfile is the effective configuration for a definition.
type ResolvedProfile struct {
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Source      string            `json:"source"`
	File        string            `json:"file,omitempty"`
	Origin      string            `json:"origin,omitempty"`
	Chain       []ProfileLayerRef `json:"chain"`
	ModelMap    map[string]string `json:"modelMap,omitempty"`
	LabelRules  []LabelRule       `json:"labelRules,omitempty"`
	Params      map[string]string `json:"params,omitempty"`
	Headless    *HeadlessConfig   `json:"headless,omitempty"`

	paramLayers   []map[string]string
	optionLayers  []profileOptionLayer
	contributions []profileContribution
	workflows     map[string]bool
}

func (s *profileStack) fold(defName string, primary, shared, workflow *profileNode, sharedChain, workflowChain profileChain) (*ResolvedProfile, error) {
	if primary == nil {
		return nil, nil
	}
	ref := s.ref(*primary, "")
	out := &ResolvedProfile{Name: ref.Name, Source: ref.Source, File: ref.File, Origin: ref.Origin}
	nodes := slices.Concat(sharedChain.nodes, workflowChain.nodes)
	slices.SortStableFunc(nodes, func(a, b profileNode) int { return cmp.Compare(a.layer, b.layer) })
	seen := map[profileNode]bool{}
	for _, node := range nodes {
		if seen[node] {
			continue
		}
		seen[node] = true
		role := "base"
		switch {
		case node == *primary && (shared == nil || node != *shared) && (workflow == nil || node != *workflow):
			role = "profile"
		case shared != nil && node == *shared:
			role = "shared-default"
		case workflow != nil && node == *workflow:
			role = "workflow-default"
		case node.layer == engineBuiltin:
			role = "engine-base"
		}
		ref := s.ref(node, role)
		out.Chain = append(out.Chain, ref)
		p := s.profile(node)
		if p.Description != "" {
			out.Description = p.Description
		}
		if err := out.apply(ref, ProfileWorkflow{ModelMap: p.ModelMap, Params: p.Params, Options: p.Options, Headless: p.Headless}, p.Description); err != nil {
			return nil, err
		}
		for name := range p.Workflows {
			if out.workflows == nil {
				out.workflows = make(map[string]bool)
			}
			out.workflows[name] = true
		}
		if scoped, ok := p.Workflows[defName]; ok {
			if err := out.apply(ref, scoped, ""); err != nil {
				return nil, fmt.Errorf("workflow %s: %w", defName, err)
			}
		}
	}
	out.foldRouting()
	return out, nil
}

func (rp *ResolvedProfile) apply(ref ProfileLayerRef, p ProfileWorkflow, description string) error {
	model, rules, err := ParseModelMapSpec(p.ModelMap...)
	if err != nil {
		return fmt.Errorf("profile %s model_map: %w", ref, err)
	}
	if len(p.Params) > 0 {
		rp.paramLayers = append(rp.paramLayers, p.Params)
		if rp.Params == nil {
			rp.Params = make(map[string]string)
		}
		maps.Copy(rp.Params, p.Params)
	}
	if len(p.Options) > 0 {
		raw, err := json.Marshal(p.Options)
		if err != nil {
			return fmt.Errorf("profile %s options: %w", ref, err)
		}
		rp.optionLayers = append(rp.optionLayers, profileOptionLayer{ref, raw})
	}
	if p.Headless != nil {
		rp.Headless, err = validateAndBuildProfileHeadless(rp.Headless, p.Headless)
		if err != nil {
			return fmt.Errorf("profile %s headless: %w", ref, err)
		}
	}
	rp.contributions = append(rp.contributions, profileContribution{description, ref, p.Params, p.Options, p.Headless, model, rules})
	return nil
}

// profileLabelTargets records the winning explicit harness for each canonical label selector.
type profileLabelTargets map[string]string

func (targets profileLabelTargets) overlay(rules []LabelRule) {
	for _, rule := range rules {
		if rule.Attr == LabelRuleHarness {
			targets[rule.selectorKey()] = normalizeHarness(rule.Value)
		}
	}
}

func (rp *ResolvedProfile) labelTargets() profileLabelTargets {
	targets := make(profileLabelTargets)
	for _, layer := range rp.contributions {
		targets.overlay(layer.rules)
	}
	return targets
}

// compatible keeps a model paired with a harness in its own model_map only
// when that harness wins. A model authored without a local harness continues
// to use the usual label matching rules.
func (targets profileLabelTargets) compatible(rules []LabelRule) []LabelRule {
	declared := make(profileLabelTargets)
	declared.overlay(rules)
	return slices.DeleteFunc(cloneLabelRules(rules), func(rule LabelRule) bool {
		sel := rule.selectorKey()
		bound := declared[sel]
		return rule.Attr == LabelRuleModel && bound != "" && bound != targets[sel]
	})
}

// Determine the winning harnesses before folding pins, so an intermediate
// harness change cannot discard a pin if a later layer restores its harness.
func (rp *ResolvedProfile) foldRouting() {
	targets := rp.labelTargets()
	for _, layer := range rp.contributions {
		rp.ModelMap, rp.LabelRules = mergeModelMapLayers(layer.model, targets.compatible(layer.rules), rp.ModelMap, rp.LabelRules)
	}
}

func (rp *ResolvedProfile) paramsFor(d *Def) map[string]string {
	if rp == nil || len(rp.paramLayers) == 0 {
		return nil
	}
	out := make(map[string]string)
	for _, params := range rp.paramLayers {
		maps.Copy(out, d.normalizeAliases(params))
	}
	return out
}

func (rp *ResolvedProfile) hasOptions() bool { return rp != nil && len(rp.optionLayers) > 0 }

func (rp *ResolvedProfile) overlayOptions(d *Def, base any) (any, error) {
	for _, layer := range rp.optionLayers {
		var err error
		base, err = decodeOptions(d, base, layer.raw)
		if err != nil {
			return nil, profileDefinitionError(layer.ref, "options", d, err)
		}
	}
	return base, nil
}

func validateResolvedProfileOptions(d *Def, rp *ResolvedProfile) error {
	if !rp.hasOptions() {
		return nil
	}
	_, err := rp.overlayOptions(d, nil)
	return err
}

func validateResolvedProfileRouting(d *Def, rp *ResolvedProfile) error {
	if rp == nil {
		return nil
	}
	for _, layer := range rp.contributions {
		if err := checkModelMap(d, layer.model, layer.rules); err != nil {
			return profileDefinitionError(layer.ref, "model_map", d, err)
		}
	}
	return nil
}

func profileDefinitionError(ref ProfileLayerRef, field string, d *Def, err error) error {
	if ref.Source == "shared-user" || ref.Source == "shared-project" {
		return fmt.Errorf("profile %s %s: %w; put definition-specific settings in the workflow profile file or [profiles.%s.workflows.%s]", ref, field, err, ref.Name, d.name)
	}
	return fmt.Errorf("profile %s %s: %w", ref, field, err)
}

func (rp *ResolvedProfile) provenance() string {
	primary := ProfileLayerRef{Source: rp.Source, File: rp.File, Origin: rp.Origin}
	var note strings.Builder
	fmt.Fprintf(&note, "%s; chain: ", primary.location())
	for i, ref := range rp.Chain {
		if i > 0 {
			note.WriteString(" -> ")
		}
		note.WriteString(ref.String())
	}
	return note.String()
}

// ValidateBuiltinProfiles checks all compiled-in profiles against the registered definitions.
func ValidateBuiltinProfiles(cfg MainConfig) error {
	if cfg.BuiltinProfiles == nil {
		return nil
	}
	stack := newProfileStack(ProfileLookupOptions{
		BuiltinProfiles: cfg.BuiltinProfiles, BuiltinProfilesOrigin: cmp.Or(cfg.BuiltinProfilesOrigin, cfg.Binary, "workflow"),
	})
	if err := stack.load(workflowBuiltin); err != nil {
		return err
	}
	layers := []profileLayer{workflowBuiltin}
	if _, err := stack.defaultNode(layers); err != nil {
		return err
	}
	defs := make(map[string]*Def)
	for _, reg := range cfg.Defs {
		if reg.Def != nil {
			defs[reg.Def.name] = reg.Def
		}
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.BuiltinProfiles.Profiles)) {
		node := profileNode{workflowBuiltin, name}
		chain, err := stack.walk(&node)
		if err != nil {
			return err
		}
		for _, scope := range slices.Sorted(maps.Keys(stack.profile(node).Workflows)) {
			if _, ok := defs[scope]; !ok {
				return fmt.Errorf("profile %s has unknown workflow %q", stack.ref(node, ""), scope)
			}
		}
		for _, defName := range slices.Sorted(maps.Keys(defs)) {
			d := defs[defName]
			rp, err := stack.fold(d.name, &node, nil, nil, profileChain{}, chain)
			if err != nil {
				return err
			}
			if err := validateResolvedProfileOptions(d, rp); err != nil {
				return err
			}
			if err := validateResolvedProfileRouting(d, rp); err != nil {
				return err
			}
			if err := validateProfileTargets(d, rp); err != nil {
				return err
			}
		}
	}
	return nil
}

// For inspection and build-time validation, check target contracts without
// querying the user's installed harnesses or model catalogs.
func validateProfileTargets(d *Def, rp *ResolvedProfile) error {
	opts := modelCheckOpts{cfg: rp.Headless, skipDiscovery: true}
	err := checkExplicitHarnessModelValues(rp.ModelMap, rp.LabelRules, rp.Headless, opts)
	if err == nil {
		err = checkLabelTargetValuesWith(d, "", rp.Headless, rp.LabelRules, opts)
	}
	if err != nil {
		return fmt.Errorf("profile %q (%s): %w", rp.Name, rp.provenance(), err)
	}
	return nil
}
