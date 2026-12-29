package harness

import (
	"cmp"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/BurntSushi/toml"
	"github.com/alepar/super/form"
)

// Codex debug models does not accept --profile. Read the named profile's two
// model settings from the public config files and pass its catalog override
// to the public CLI. Leave the base and project config to the CLI itself.
type codexProfileModel struct {
	Model   string `toml:"model"`
	Catalog string `toml:"model_catalog_json"`
}

func codexProfileModels(env Env, profile string) codexProfileModel {
	file := profile + ".config.toml"
	if profile == "" || profile == "." || profile == ".." || filepath.Base(file) != file {
		return codexProfileModel{}
	}
	dir := home(env, "CODEX_HOME", ".codex")
	if dir == "" {
		return codexProfileModel{}
	}
	var base struct {
		Profiles map[string]codexProfileModel `toml:"profiles"`
	}
	var settings codexProfileModel
	if _, err := toml.DecodeFile(filepath.Join(dir, "config.toml"), &base); err == nil {
		settings = base.Profiles[profile]
	}
	selected := settings
	if _, err := toml.DecodeFile(filepath.Join(dir, file), &selected); err == nil {
		settings = selected
	}
	if settings.Catalog != "" && !filepath.IsAbs(settings.Catalog) {
		settings.Catalog = filepath.Join(dir, settings.Catalog)
	}
	return settings
}

func codexTierCatalog(ctx context.Context, env Env, bin, profile string) TierCatalog {
	if env == nil {
		env = os.Getenv
	}
	settings := codexProfileModels(env, profile)
	catalog := TierCatalog{Pin: settings.Model}
	args := []string{"debug", "models"}
	if settings.Catalog != "" {
		args = append(args, "-c", "model_catalog_json="+strconv.Quote(settings.Catalog))
	}
	raw, err := runDiscoveryCommand(ctx, env, cmp.Or(bin, "codex"), args...)
	if err != nil {
		return catalog
	}
	var doc struct {
		Models []struct {
			Slug       string `json:"slug"`
			Visibility string `json:"visibility"`
		} `json:"models"`
	}
	if json.Unmarshal(raw, &doc) != nil || doc.Models == nil {
		return catalog
	}
	catalog.SelectableModels = make([]string, 0, len(doc.Models))
	for _, m := range doc.Models {
		if m.Slug == "" {
			// An incomplete catalog cannot disprove an explicit pin.
			return TierCatalog{Pin: catalog.Pin}
		}
		// Visibility controls the model picker. An exact pin can also name
		// a legacy slug the runtime continues to expose outside the picker.
		catalog.SelectableModels = append(catalog.SelectableModels, m.Slug)
		if m.Visibility == "list" {
			catalog.Models = append(catalog.Models, m.Slug)
		}
	}
	return catalog
}

func codexResolveTier(_ string, tm Tier, modelPinned, _, _ bool, catalog TierCatalog) Tier {
	if modelPinned {
		return tm
	}
	if catalog.Pin != "" {
		tm.Model = catalog.Pin
		return tm
	}
	fallback, ok := form.ParseCodexModel(tm.Model)
	if !ok {
		return tm
	}
	var best []uint64
	for _, id := range catalog.Models {
		m, ok := form.ParseCodexModel(id)
		if !ok || m.Family != fallback.Family {
			continue
		}
		if cmp := slices.Compare(m.Version, best); cmp > 0 || (cmp == 0 && id < tm.Model) {
			best, tm.Model = m.Version, id
		}
	}
	return tm
}

func codexModelTarget(id string) ModelTarget {
	m, ok := form.ParseCodexModel(id)
	if !ok {
		return ModelTarget{}
	}
	class := map[string]string{"luna": "light", "terra": "standard", "sol": "strong", "astra": "top"}[m.Family]
	return ModelTarget{Family: "gpt", Class: class}
}
