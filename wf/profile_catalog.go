package wf

import (
	"cmp"
	"errors"
	"flag"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/alepar/super/form"
)

// ProfileSummary describes one named profile in a ProfileCatalog.
type ProfileSummary struct {
	Name            string            `json:"name"`
	Description     string            `json:"description,omitempty"`
	Source          string            `json:"source"`
	File            string            `json:"file,omitempty"`
	Origin          string            `json:"origin,omitempty"`
	Base            string            `json:"base,omitempty"`
	Chain           []ProfileLayerRef `json:"chain,omitempty"`
	ActiveDefault   bool              `json:"activeDefault,omitempty"`
	Shadows         string            `json:"shadows,omitempty"`
	ShadowsSource   string            `json:"shadowsSource,omitempty"`
	ShadowsOrigin   string            `json:"shadowsOrigin,omitempty"`
	ResolveError    string            `json:"resolveError,omitempty"`
	HeadlessHarness string            `json:"headlessHarness,omitempty"`
	HeadlessSandbox string            `json:"headlessSandbox,omitempty"`
	Workflows       []string          `json:"workflows,omitempty"`
	ModelMapCount   int               `json:"modelMapCount,omitempty"`
	ParamCount      int               `json:"paramCount,omitempty"`
}

// ProfileCatalog summarizes the searched layers, defaults, and profile inventory.
type ProfileCatalog struct {
	Default               string           `json:"default,omitempty"`
	DefaultSource         string           `json:"defaultSource,omitempty"`
	DefaultDisabled       bool             `json:"defaultDisabled,omitempty"`
	DefaultResolveError   string           `json:"defaultResolveError,omitempty"`
	SharedDefault         string           `json:"sharedDefault,omitempty"`
	SharedDefaultSource   string           `json:"sharedDefaultSource,omitempty"`
	WorkflowDefault       string           `json:"workflowDefault,omitempty"`
	WorkflowDefaultSource string           `json:"workflowDefaultSource,omitempty"`
	Searched              []ProfileSource  `json:"searched"`
	Profiles              []ProfileSummary `json:"profiles"`
}

func (s *profileStack) catalogLayers() []profileLayer {
	if s.flag {
		return profileFlag.baseLayers()
	}
	return slices.Concat(workflowProfileLookup, sharedProfileLookup)
}

// LoadProfileCatalog loads every candidate layer and shows effective named selections.
func LoadProfileCatalog(opts ProfileLookupOptions) (ProfileCatalog, error) {
	return newProfileStack(opts).catalog()
}

func (s *profileStack) catalog() (ProfileCatalog, error) {
	layers := s.catalogLayers()
	if err := s.loadLayers(layers); err != nil {
		return ProfileCatalog{}, err
	}
	cat := ProfileCatalog{Profiles: []ProfileSummary{}}
	defaultSources := workflowProfileLookup
	if s.flag {
		defaultSources = flagProfileLookup
	}
	name, layer := s.defaultName(defaultSources)
	if !s.flag {
		cat.WorkflowDefault = name
		if name != "" {
			cat.WorkflowDefaultSource = s.sources[layer].Kind
		}
		sharedName, sharedLayer := s.defaultName(sharedProfileLookup)
		cat.SharedDefault = sharedName
		if sharedName != "" {
			cat.SharedDefaultSource = s.sources[sharedLayer].Kind
		}
		if name == "" {
			name, layer = sharedName, sharedLayer
		}
	}
	if name != "" {
		cat.DefaultSource = s.sources[layer].Kind
		cat.DefaultDisabled = name == form.ProfileNone
		if !cat.DefaultDisabled {
			cat.Default = name
		}
	}

	active := map[profileNode]bool{}
	if (s.flag && name != "") || !s.flag {
		if resolved, err := s.resolve("", ""); err != nil {
			cat.DefaultResolveError = err.Error()
		} else if resolved != nil {
			for _, ref := range resolved.Chain {
				if ref.Role == "shared-default" || ref.Role == "workflow-default" || ref.Source == "flag" {
					for _, l := range layers {
						if s.sources[l].Kind == ref.Source {
							active[profileNode{l, ref.Name}] = true
						}
					}
				}
			}
		}
	}
	allNames := make(map[string][]profileLayer)
	for _, layer := range layers {
		source := s.sources[layer]
		if source.Path != "" || source.Exists {
			cat.Searched = append(cat.Searched, source)
		}
		if file := s.files[layer]; file != nil {
			for name := range file.Profiles {
				allNames[name] = append(allNames[name], layer)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(allNames)) {
		definitions := allNames[name]
		node := profileNode{definitions[0], name}
		ref := s.ref(node, "")
		profile := s.profile(node)
		summary := ProfileSummary{
			Name: name, Source: ref.Source, File: ref.File, Origin: ref.Origin, Base: profile.Base,
			ActiveDefault: active[node], Description: profile.Description,
		}
		if len(definitions) > 1 {
			lower := s.sources[definitions[1]]
			summary.Shadows, summary.ShadowsSource, summary.ShadowsOrigin = lower.Path, lower.Kind, lower.Origin
		}
		if s.flag && node.layer != profileFlag {
			continue // compiled-in profiles are available as bases
		}
		resolved, err := s.resolve(name, "")
		if err != nil {
			summary.ResolveError = err.Error()
		} else if resolved != nil {
			summary.Description = resolved.Description
			summary.Chain = resolved.Chain
			summary.Workflows = slices.Sorted(maps.Keys(resolved.workflows))
			summary.ModelMapCount = len(resolved.ModelMap) + len(resolved.LabelRules)
			summary.ParamCount = len(resolved.Params)
			if resolved.Headless != nil {
				summary.HeadlessHarness = resolved.Headless.All
				summary.HeadlessSandbox = string(resolved.Headless.Sandbox)
			}
		}
		cat.Profiles = append(cat.Profiles, summary)
	}
	return cat, nil
}

// RenderProfilesCatalog formats a ProfileCatalog for human CLI output.
func RenderProfilesCatalog(cat ProfileCatalog) string {
	var b strings.Builder
	b.WriteString("profile sources (highest precedence first):\n")
	for _, src := range cat.Searched {
		state := "not found"
		if src.Exists {
			state = "loaded"
		}
		fmt.Fprintf(&b, "  %-18s %s (%s)\n", src.Kind, cmp.Or(src.Path, src.Origin), state)
	}
	switch {
	case cat.DefaultDisabled:
		fmt.Fprintf(&b, "\ndefault profile: none (disabled by %s)\n", cat.DefaultSource)
	case cat.Default != "":
		fmt.Fprintf(&b, "\ndefault profile: %s (%s)\n", cat.Default, cat.DefaultSource)
	default:
		b.WriteString("\ndefault profile: (none)\n")
	}
	if cat.DefaultResolveError != "" {
		fmt.Fprintf(&b, "cannot resolve default: %s\n", cat.DefaultResolveError)
	}
	if cat.SharedDefault != "" {
		fmt.Fprintf(&b, "shared default: %s (%s)\n", cat.SharedDefault, cat.SharedDefaultSource)
	}
	if cat.WorkflowDefault != "" {
		fmt.Fprintf(&b, "workflow default: %s (%s)\n", cat.WorkflowDefault, cat.WorkflowDefaultSource)
	}

	b.WriteString("\nprofiles:\n")
	for _, p := range cat.Profiles {
		mark := " "
		if p.ActiveDefault {
			mark = "*"
		}
		fmt.Fprintf(&b, " %s %-8s [%s]", mark, p.Name, p.Source)
		if p.HeadlessHarness != "" || p.HeadlessSandbox != "" {
			fmt.Fprintf(&b, " headless=%s", cmp.Or(p.HeadlessHarness, "-"))
			if p.HeadlessSandbox != "" {
				fmt.Fprintf(&b, "(sandbox=%s)", p.HeadlessSandbox)
			}
		}
		if p.ModelMapCount > 0 {
			fmt.Fprintf(&b, " models=%d", p.ModelMapCount)
		}
		if p.ParamCount > 0 {
			fmt.Fprintf(&b, " params=%d", p.ParamCount)
		}
		if len(p.Workflows) > 0 {
			fmt.Fprintf(&b, " workflows=[%s]", joinComma(p.Workflows))
		}
		if p.ShadowsSource != "" {
			fmt.Fprintf(&b, " (shadows %s)", cmp.Or(p.Shadows, p.ShadowsOrigin))
		}
		if p.Description != "" {
			fmt.Fprintf(&b, " — %s", p.Description)
		}
		if p.ResolveError != "" {
			fmt.Fprintf(&b, " (cannot resolve: %s)", p.ResolveError)
		}
		b.WriteByte('\n')
	}
	if len(cat.Profiles) == 0 {
		b.WriteString("  (none)\n")
	}
	return b.String()
}

func init() {
	Subcommands = append(Subcommands, Subcommand{
		Name:    "profiles",
		Flags:   []string{"--profile-file file", "--workspace dir", "--show name", "--workflow def", "--json"},
		Summary: "list or show effective run profiles (--json: ProfileCatalog or effective profile)",
		handle:  profilesCommand,
	})
}

func profilesCommand(c *cli, row Subcommand, args []string) int {
	fs := flag.NewFlagSet(row.Name, flag.ContinueOnError)
	fs.SetOutput(c.stderr)
	profileFile := fs.String("profile-file", "", "load only this profiles.toml file and compiled-in bases")
	workspace := fs.String("workspace", c.workspace, "workspace directory for project profile files")
	show := fs.String("show", "", "show the effective settings and provenance of a named profile")
	workflow := fs.String("workflow", "", "apply overrides for this workflow definition when showing a profile")
	asJSON := fs.Bool("json", false, "print JSON")
	fs.Usage = func() {
		fmt.Fprintln(c.stderr, "Usage of profiles:")
		fs.PrintDefaults()
		fmt.Fprintln(c.stderr, "User profile layers under XDG_CONFIG_HOME or $HOME/.config:")
		fmt.Fprintf(c.stderr, "  %s\n", sharedUserProfilePath)
		if c.cfg.UserProfilePath != "" {
			fmt.Fprintf(c.stderr, "  %s\n", c.cfg.UserProfilePath)
		}
		fmt.Fprintln(c.stderr, "Project profile layers under the workspace:")
		fmt.Fprintf(c.stderr, "  %s\n", DefaultRepoProfilePath)
		if c.cfg.RepoProfilePath != "" && c.cfg.RepoProfilePath != DefaultRepoProfilePath {
			fmt.Fprintf(c.stderr, "  %s\n", c.cfg.RepoProfilePath)
		}
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if fs.NArg() != 0 || (*workflow != "" && *show == "") {
		return c.failf(exitUsage, "profiles: usage: profiles [--profile-file file] [--workspace dir] [--show name [--workflow def]] [--json]")
	}
	ws := cmp.Or(*workspace, ".")
	absWS, err := realPath(ws)
	if err != nil {
		return c.failf(exitUsage, "profiles: --workspace %s: %v", ws, err)
	}
	opts := c.profileLookupOptions(*profileFile, absWS)
	if *show != "" {
		return c.showProfile(opts, *show, *workflow, *asJSON)
	}
	cat, err := LoadProfileCatalog(opts)
	if err != nil {
		return c.failf(exitUsage, "profiles: %v", err)
	}
	if *asJSON {
		return c.printJSON(cat)
	}
	fmt.Fprint(c.stdout, RenderProfilesCatalog(cat))
	return exitOK
}
