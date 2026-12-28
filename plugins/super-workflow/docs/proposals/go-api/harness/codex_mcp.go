package harness

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
	"github.com/alepar/super-workflow/docs/proposals/go-api/internal/safefs"
	"github.com/alepar/super-workflow/docs/proposals/go-api/sink"
)

const (
	codexMCPListCacheTTL = 10 * time.Second
	codexMCPListCacheMax = 64
)

type codexListedMCPServer struct {
	Name    string `json:"name"`
	Enabled bool   `json:"enabled"`
}

type codexMCPCacheKey struct {
	bin                string
	codexHome          string
	dir                string
	workspace          string
	profile            string
	configMtime        int64
	profileConfMtime   int64
	dirConfMtime       int64
	workspaceConfMtime int64
}

type codexMCPCacheEntry struct {
	servers []codexListedMCPServer
	at      time.Time
}

type codexFeaturesCacheEntry struct {
	hasApps    bool
	hasPlugins bool
	at         time.Time
}

var (
	codexMCPCacheMu    sync.Mutex
	codexMCPCache      = map[codexMCPCacheKey]codexMCPCacheEntry{}
	codexFeaturesCache = map[string]codexFeaturesCacheEntry{}
)

// ResetCodexMCPListCache clears the in-process `codex mcp list --json` and
// `codex features list` caches (used in tests).
func ResetCodexMCPListCache() {
	codexMCPCacheMu.Lock()
	clear(codexMCPCache)
	clear(codexFeaturesCache)
	codexMCPCacheMu.Unlock()
}

func discoverCodexToolSurfaceFeatures(ctx LaunchContext, workspace, fallbackBin string) (hasApps, hasPlugins bool) {
	if ctx.RunCheck == nil {
		return false, false
	}
	bin := cmp.Or(ctx.Bin, fallbackBin, "codex")
	now := time.Now()
	codexMCPCacheMu.Lock()
	if ent, ok := codexFeaturesCache[bin]; ok && now.Sub(ent.at) < codexMCPListCacheTTL {
		codexMCPCacheMu.Unlock()
		return ent.hasApps, ent.hasPlugins
	}
	codexMCPCacheMu.Unlock()

	out, exit := ctx.RunCheck([]string{bin, "features", "list"}, ctx.Env, cmp.Or(ctx.Dir, workspace))
	if exit != 0 {
		codexMCPCacheMu.Lock()
		if len(codexFeaturesCache) >= codexMCPListCacheMax {
			clear(codexFeaturesCache)
		}
		codexFeaturesCache[bin] = codexFeaturesCacheEntry{at: now}
		codexMCPCacheMu.Unlock()
		return false, false
	}
	hasApps, hasPlugins = form.ParseCodexFeaturesList(out)
	codexMCPCacheMu.Lock()
	if len(codexFeaturesCache) >= codexMCPListCacheMax {
		clear(codexFeaturesCache)
	}
	codexFeaturesCache[bin] = codexFeaturesCacheEntry{
		hasApps:    hasApps,
		hasPlugins: hasPlugins,
		at:         now,
	}
	codexMCPCacheMu.Unlock()
	return hasApps, hasPlugins
}

func envSliceValue(environ []string, name string) string {
	if name == "" {
		return ""
	}
	for _, kv := range environ {
		if k, v, ok := form.ParseParamKV(kv); ok && k == name {
			return v
		}
	}
	return ""
}

func codexHomeFromEnvSlice(environ []string) string {
	if h := envSliceValue(environ, "CODEX_HOME"); h != "" {
		return h
	}
	if h := envSliceValue(environ, "HOME"); h != "" {
		return filepath.Join(h, ".codex")
	}
	return ""
}

func fileMtimeNano(path string) int64 {
	if path == "" {
		return 0
	}
	st, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return st.ModTime().UnixNano()
}

func parseCodexMCPListJSON(out []byte) ([]codexListedMCPServer, bool) {
	trimmed := bytes.TrimSpace(out)
	if len(trimmed) == 0 {
		return nil, false
	}
	var direct []codexListedMCPServer
	if json.Unmarshal(trimmed, &direct) == nil {
		return normalizeCodexListedServers(direct), true
	}
	for i := range trimmed {
		if trimmed[i] != '[' {
			continue
		}
		var cand []codexListedMCPServer
		if json.NewDecoder(bytes.NewReader(trimmed[i:])).Decode(&cand) == nil {
			return normalizeCodexListedServers(cand), true
		}
	}
	return nil, false
}

func normalizeCodexListedServers(in []codexListedMCPServer) []codexListedMCPServer {
	if len(in) == 0 {
		return nil
	}
	out := make([]codexListedMCPServer, 0, len(in))
	for _, s := range in {
		name := strings.TrimSpace(s.Name)
		if name == "" {
			continue
		}
		out = append(out, codexListedMCPServer{Name: name, Enabled: s.Enabled})
	}
	return out
}

func discoverCodexMCPServers(ctx LaunchContext, workspace string, profile string, fallbackBin string) ([]codexListedMCPServer, bool) {
	if ctx.RunCheck == nil {
		return nil, false
	}
	bin := cmp.Or(ctx.Bin, fallbackBin, "codex")
	cHome := codexHomeFromEnvSlice(ctx.Env)
	var cfgMtime, profMtime, dirCfgMtime, wsCfgMtime int64
	if cHome != "" {
		cfgMtime = fileMtimeNano(filepath.Join(cHome, "config.toml"))
		if profile != "" {
			profMtime = fileMtimeNano(filepath.Join(cHome, profile+".config.toml"))
		}
	}
	if ctx.Dir != "" {
		dirCfgMtime = fileMtimeNano(filepath.Join(ctx.Dir, ".codex", "config.toml"))
	}
	if workspace != "" {
		wsCfgMtime = fileMtimeNano(filepath.Join(workspace, ".codex", "config.toml"))
	}
	key := codexMCPCacheKey{
		bin:                bin,
		codexHome:          cHome,
		dir:                ctx.Dir,
		workspace:          workspace,
		profile:            profile,
		configMtime:        cfgMtime,
		profileConfMtime:   profMtime,
		dirConfMtime:       dirCfgMtime,
		workspaceConfMtime: wsCfgMtime,
	}
	now := time.Now()
	codexMCPCacheMu.Lock()
	if ent, ok := codexMCPCache[key]; ok && now.Sub(ent.at) < codexMCPListCacheTTL {
		servers := slices.Clone(ent.servers)
		codexMCPCacheMu.Unlock()
		return servers, true
	}
	codexMCPCacheMu.Unlock()

	var argv []string
	if profile != "" {
		argv = []string{bin, "-p", profile, "mcp", "list", "--json"}
	} else {
		argv = []string{bin, "mcp", "list", "--json"}
	}
	out, exit := ctx.RunCheck(argv, ctx.Env, cmp.Or(ctx.Dir, workspace))
	if exit != 0 {
		return nil, false
	}
	servers, ok := parseCodexMCPListJSON(out)
	if !ok {
		return nil, false
	}
	codexMCPCacheMu.Lock()
	if len(codexMCPCache) >= codexMCPListCacheMax {
		clear(codexMCPCache)
	}
	codexMCPCache[key] = codexMCPCacheEntry{servers: slices.Clone(servers), at: now}
	codexMCPCacheMu.Unlock()
	return servers, true
}

type codexMCPConfigDoc struct {
	MCPServers map[string]codexMCPConfigEntry `json:"mcpServers"`
}

type codexMCPConfigEntry struct {
	Type        string            `json:"type"`
	Command     string            `json:"command"`
	Args        []string          `json:"args"`
	Env         map[string]string `json:"env"`
	Cwd         string            `json:"cwd"`
	URL         string            `json:"url"`
	Headers     map[string]string `json:"headers"`
	HTTPHeaders map[string]string `json:"httpHeaders"`
	Disabled    bool              `json:"disabled"`
}

type parsedCodexMCPConfig struct {
	servers  map[string]codexMCPConfigEntry
	disabled map[string]bool
	unsup    []UnsupportedOption
}

func parseCodexMCPConfig(path string) parsedCodexMCPConfig {
	res := parsedCodexMCPConfig{
		servers:  map[string]codexMCPConfigEntry{},
		disabled: map[string]bool{},
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		res.unsup = append(res.unsup, UnsupportedOption{
			Feature: "mcp-config",
			Reason:  fmt.Sprintf("cannot read MCP config %q for codex translation: %v", path, err),
		})
		return res
	}
	var doc codexMCPConfigDoc
	if err := json.Unmarshal(raw, &doc); err != nil || doc.MCPServers == nil {
		var rawObj map[string]json.RawMessage
		if err == nil && json.Unmarshal(raw, &rawObj) == nil {
			if _, hasKey := rawObj["mcpServers"]; hasKey && string(bytes.TrimSpace(rawObj["mcpServers"])) == "{}" {
				return res
			}
		}
		res.unsup = append(res.unsup, UnsupportedOption{
			Feature: "mcp-config",
			Reason:  fmt.Sprintf("MCP config %q is not a valid JSON object with mcpServers", path),
		})
		return res
	}
	for _, name := range slices.Sorted(maps.Keys(doc.MCPServers)) {
		if err := form.CheckMCPServerName(name); err != nil {
			res.unsup = append(res.unsup, UnsupportedOption{
				Feature: "mcp-config",
				Reason:  fmt.Sprintf("MCP config %s contains an invalid server identifier", path),
			})
			continue
		}
		entry := doc.MCPServers[name]
		if entry.Disabled {
			res.disabled[name] = true
			continue
		}
		t := strings.ToLower(strings.TrimSpace(entry.Type))
		switch {
		case entry.Command != "" && entry.URL == "" && (t == "" || t == "stdio"):
			if _, err := sink.TOMLString(entry.Command); err != nil {
				res.unsup = append(res.unsup, UnsupportedOption{
					Feature: "mcp-config",
					Reason:  fmt.Sprintf("MCP server %q in %s has an invalid UTF-8 or NUL command", name, path),
				})
				continue
			}
			if len(entry.Args) > 0 {
				if _, err := sink.TOMLStringArray(entry.Args); err != nil {
					res.unsup = append(res.unsup, UnsupportedOption{
						Feature: "mcp-config",
						Reason:  fmt.Sprintf("MCP server %q in %s has invalid UTF-8 or NUL args", name, path),
					})
					continue
				}
			}
			if entry.Cwd != "" {
				if _, err := sink.TOMLString(entry.Cwd); err != nil {
					res.unsup = append(res.unsup, UnsupportedOption{
						Feature: "mcp-config",
						Reason:  fmt.Sprintf("MCP server %q in %s has an invalid UTF-8 or NUL cwd", name, path),
					})
					continue
				}
			}
			res.servers[name] = entry
		case entry.URL != "" && entry.Command == "" && (t == "" || t == "http" || t == "streamable-http" || t == "streamable_http"):
			if _, err := sink.TOMLString(entry.URL); err != nil {
				res.unsup = append(res.unsup, UnsupportedOption{
					Feature: "mcp-config",
					Reason:  fmt.Sprintf("MCP server %q in %s has an invalid UTF-8 or NUL url", name, path),
				})
				continue
			}
			res.servers[name] = entry
		default:
			res.unsup = append(res.unsup, UnsupportedOption{
				Feature: "mcp-config",
				Reason:  fmt.Sprintf("MCP server %q in %s uses unsupported transport %q (codex supports stdio command or streamable-HTTP url)", name, path, entry.Type),
			})
		}
	}
	return res
}

func formatCodexStdioMCPTable(entry codexMCPConfigEntry, envVarNames []string) (string, error) {
	cmdVal, err := sink.TOMLString(entry.Command)
	if err != nil {
		return "", err
	}
	fields := []sink.TOMLField{
		{Key: "enabled", Value: sink.TOMLBool(true)},
		{Key: "command", Value: cmdVal},
	}
	if len(entry.Args) > 0 {
		argsVal, err := sink.TOMLStringArray(entry.Args)
		if err != nil {
			return "", err
		}
		fields = append(fields, sink.TOMLField{Key: "args", Value: argsVal})
	}
	if len(envVarNames) > 0 {
		envVarsVal, err := sink.TOMLStringArray(envVarNames)
		if err != nil {
			return "", err
		}
		fields = append(fields, sink.TOMLField{Key: "env_vars", Value: envVarsVal})
	}
	if entry.Cwd != "" {
		cwdVal, err := sink.TOMLString(entry.Cwd)
		if err != nil {
			return "", err
		}
		fields = append(fields, sink.TOMLField{Key: "cwd", Value: cwdVal})
	}
	tbl, err := sink.TOMLInlineTable(fields)
	if err != nil {
		return "", err
	}
	return tbl.String(), nil
}

func formatCodexHTTPMCPTable(entry codexMCPConfigEntry, envHTTPHeaders map[string]string) (string, error) {
	urlVal, err := sink.TOMLString(entry.URL)
	if err != nil {
		return "", err
	}
	fields := []sink.TOMLField{
		{Key: "enabled", Value: sink.TOMLBool(true)},
		{Key: "url", Value: urlVal},
	}
	if len(envHTTPHeaders) > 0 {
		hdrVal, err := sink.TOMLStringMap(envHTTPHeaders)
		if err != nil {
			return "", err
		}
		fields = append(fields, sink.TOMLField{Key: "env_http_headers", Value: hdrVal})
	}
	tbl, err := sink.TOMLInlineTable(fields)
	if err != nil {
		return "", err
	}
	return tbl.String(), nil
}

func codexProtectedLaunchEnvPatterns() []string {
	return append(
		HeadlessReserved(),
		"PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR", "PWD",
		"SSL_CERT_FILE", "SSL_CERT_DIR",
		"LD_*", "DYLD_*", "WF_*", "SUPER_WORKFLOW_*", "CODEX_*", "OPENAI_*",
	)
}

func isProtectedCodexLaunchEnv(key string, patterns []string) bool {
	return len(ScrubbedEnv([]string{form.FormatParamKV(key, "1")}, patterns)) == 0
}

func mintCodexMCPHeaderEnvVar(server string, idx int, taken map[string]bool) string {
	san := form.SanitizeEnvVarToken(server)
	base := fmt.Sprintf("WF_MCP_HDR_%s_%d", san, idx)
	if !taken[base] {
		return base
	}
	for n := 2; ; n++ {
		cand := fmt.Sprintf("%s_%d", base, n)
		if !taken[cand] {
			return cand
		}
	}
}

func formatCodexDisabledSkillsOverride(paths []string) (string, error) {
	sorted := canonicalSortedNonEmpty(paths)
	tables := make([]sink.TOMLValue, 0, len(sorted))
	for _, p := range sorted {
		pv, err := sink.TOMLString(p)
		if err != nil {
			return "", err
		}
		tbl, err := sink.TOMLInlineTable([]sink.TOMLField{
			{Key: "path", Value: pv},
			{Key: "enabled", Value: sink.TOMLBool(false)},
		})
		if err != nil {
			return "", err
		}
		tables = append(tables, tbl)
	}
	return "skills.config=" + sink.TOMLTableArray(tables).String(), nil
}

func hasAnyMCPRule(rules []string) bool {
	for _, r := range rules {
		if _, _, ok := form.ParseMCPToolServer(r, nil); ok {
			return true
		}
	}
	return false
}

func canonicalSortedNonEmpty(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	var out []string
	for _, s := range in {
		if s != "" {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Clip(slices.Compact(out))
}

func ceilSeconds(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	sec := int64(d / time.Second)
	if d%time.Second != 0 {
		sec++
	}
	if sec < 1 {
		sec = 1
	}
	return sec
}

func disableCodexAmbientFeaturesInTOMLMap(m map[string]any) {
	feats, ok := m["features"].(map[string]any)
	if !ok || feats == nil {
		feats = map[string]any{}
	}
	feats["apps"] = false
	feats["plugins"] = false
	m["features"] = feats
}

func sanitizeCodexConfigTOML(raw []byte) ([]byte, error) {
	doc := map[string]any{}
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := toml.Unmarshal(raw, &doc); err != nil {
			return nil, err
		}
	}
	delete(doc, "mcp_servers")
	delete(doc, "projects")
	delete(doc, "apps")
	delete(doc, "plugins")
	disableCodexAmbientFeaturesInTOMLMap(doc)
	if profiles, ok := doc["profiles"].(map[string]any); ok {
		for _, profVal := range profiles {
			if profMap, ok := profVal.(map[string]any); ok {
				delete(profMap, "mcp_servers")
				delete(profMap, "projects")
				delete(profMap, "apps")
				delete(profMap, "plugins")
				if profFeats, hasFeats := profMap["features"].(map[string]any); hasFeats && profFeats != nil {
					profFeats["apps"] = false
					profFeats["plugins"] = false
				}
			}
		}
	}
	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(doc); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func extractShellEnvExcludesFromTOMLMap(m map[string]any) []string {
	if len(m) == 0 {
		return nil
	}
	pol, ok := m["shell_environment_policy"].(map[string]any)
	if !ok {
		return nil
	}
	rawList, ok := pol["exclude"].([]any)
	if !ok {
		return nil
	}
	var out []string
	for _, elem := range rawList {
		if s, ok := elem.(string); ok && s != "" {
			out = append(out, s)
		}
	}
	return out
}

func readCodexShellEnvExcludes(codexHome, profile string) []string {
	if strings.TrimSpace(codexHome) == "" {
		return nil
	}
	var out []string
	readFromPath := func(path string, checkProfile string) {
		raw, err := os.ReadFile(path)
		if err != nil {
			return
		}
		doc := map[string]any{}
		if err := toml.Unmarshal(raw, &doc); err != nil {
			return
		}
		out = append(out, extractShellEnvExcludesFromTOMLMap(doc)...)
		if checkProfile != "" {
			if profiles, ok := doc["profiles"].(map[string]any); ok {
				if profMap, ok := profiles[checkProfile].(map[string]any); ok {
					out = append(out, extractShellEnvExcludesFromTOMLMap(profMap)...)
				}
			}
		}
	}
	readFromPath(filepath.Join(codexHome, "config.toml"), profile)
	if profile != "" {
		profFile := profile + ".config.toml"
		if filepath.Base(profFile) == profFile && profile != "." && profile != ".." {
			readFromPath(filepath.Join(codexHome, profFile), "")
		}
	}
	return out
}

func materializeCodexHomeOverlay(origHome, launchDir, profile string) (string, error) {
	if strings.TrimSpace(launchDir) == "" {
		return "", errors.New("empty launchDir")
	}
	var profileCfgName string
	if profile != "" {
		profileCfgName = profile + ".config.toml"
		if filepath.Base(profileCfgName) != profileCfgName || profile == "." || profile == ".." {
			return "", fmt.Errorf("invalid codex profile %q for CODEX_HOME overlay", profile)
		}
	}

	overlayDir := filepath.Join(launchDir, "codex-home")
	absOverlay, err := filepath.Abs(overlayDir)
	if err != nil {
		return "", err
	}

	var absOrig string
	if strings.TrimSpace(origHome) != "" {
		absOrig, err = filepath.Abs(origHome)
		if err != nil {
			return "", err
		}
		if filepath.Clean(absOrig) == filepath.Clean(absOverlay) {
			return "", errors.New("CODEX_HOME equals launch overlay directory")
		}
	}

	// Validate and read original config files before creating overlayDir so an
	// unreadable or malformed config fails cleanly without leaving half-written state.
	var entries []os.DirEntry
	var sanitizedMainCfg []byte
	var sanitizedProfCfg []byte
	hasProfCfg := false
	if absOrig != "" {
		entries, err = os.ReadDir(absOrig)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if err == nil {
			origCfgPath := filepath.Join(absOrig, "config.toml")
			if rawCfg, rErr := os.ReadFile(origCfgPath); rErr == nil {
				sanitizedMainCfg, err = sanitizeCodexConfigTOML(rawCfg)
				if err != nil {
					return "", fmt.Errorf("decode %s: %w", origCfgPath, err)
				}
			} else if !errors.Is(rErr, os.ErrNotExist) {
				return "", rErr
			}
			if profileCfgName != "" {
				origProfPath := filepath.Join(absOrig, profileCfgName)
				if rawProf, rErr := os.ReadFile(origProfPath); rErr == nil {
					sanitizedProfCfg, err = sanitizeCodexConfigTOML(rawProf)
					if err != nil {
						return "", fmt.Errorf("decode %s: %w", origProfPath, err)
					}
					hasProfCfg = true
				} else if !errors.Is(rErr, os.ErrNotExist) {
					return "", rErr
				}
			}
		}
	}

	if len(sanitizedMainCfg) == 0 {
		sanitizedMainCfg, err = sanitizeCodexConfigTOML(nil)
		if err != nil {
			return "", err
		}
	}

	cleanLaunch := filepath.Clean(launchDir)
	launchRoot := cleanLaunch
	if filepath.Base(filepath.Dir(cleanLaunch)) == "launches" && filepath.Base(filepath.Dir(filepath.Dir(cleanLaunch))) == "mcpgw" {
		if r := filepath.Dir(filepath.Dir(filepath.Dir(cleanLaunch))); r != "." && r != cleanLaunch {
			launchRoot = r
		}
	}
	if err := safefs.RemoveTree(launchRoot, overlayDir); err != nil {
		return "", err
	}
	ovDir, err := safefs.OpenDir(launchRoot, overlayDir, true, 0o700)
	if err != nil {
		return "", err
	}
	defer ovDir.Close()
	if err := ovDir.WriteFileAtomic("config.toml", sanitizedMainCfg, 0o600, false); err != nil {
		return "", err
	}
	if hasProfCfg {
		if err := ovDir.WriteFileAtomic(profileCfgName, sanitizedProfCfg, 0o600, false); err != nil {
			return "", err
		}
	}
	for _, ent := range entries {
		name := ent.Name()
		if name == "config.toml" || name == "plugins" || (profileCfgName != "" && name == profileCfgName) {
			continue
		}
		if err := ovDir.Symlink(filepath.Join(absOrig, name), name); err != nil {
			return "", err
		}
	}
	return overlayDir, nil
}

// buildCodexMCPAndSkillArgs translates HeadlessSpawn's MCP, tool, min-tool, and
// skill controls into Codex `-c` TOML overrides plus secret-carrying child
// environment bindings (`env_vars` / `env_http_headers` indirection), reporting
// any unsupported or partially-enforced options in unsupported.
func buildCodexMCPAndSkillArgs(ctx LaunchContext, req HeadlessSpawn, bin string, useAppServer bool) (args []string, extraEnv []string, unsupported []UnsupportedOption) {
	noMCP := req.Tools.MCP.DisablesLoginHome()
	mcpCfg := req.Tools.MCP.ConfigPath()
	isSeed := req.Mode == LaunchBridgeSeed

	var parsed parsedCodexMCPConfig
	if mcpCfg != "" {
		parsed = parseCodexMCPConfig(mcpCfg)
		unsupported = append(unsupported, parsed.unsup...)
	}

	overlayActive := false
	overlayFailed := false
	var overlayDir string
	if noMCP && strings.TrimSpace(req.LaunchDir) != "" {
		var overlayErr error
		overlayDir, overlayErr = materializeCodexHomeOverlay(codexHomeFromEnvSlice(ctx.Env), req.LaunchDir, req.Profile)
		if overlayErr != nil {
			overlayFailed = true
			unsupported = append(unsupported, UnsupportedOption{
				Feature: "no-mcp",
				Reason:  fmt.Sprintf("cannot materialize launch-private CODEX_HOME overlay: %v", overlayErr),
			})
		} else {
			overlayActive = true
			extraEnv = append(extraEnv, form.FormatParamKV("CODEX_HOME", overlayDir))
		}
	}

	needDiscovery := noMCP ||
		mcpCfg != "" ||
		len(req.Tools.MinMCPTools) > 0 ||
		hasAnyMCPRule(req.Tools.DisallowedTools) ||
		hasAnyMCPRule(req.Tools.AllowedTools)

	var listed []codexListedMCPServer
	discoveryOK := false
	if overlayActive {
		discoveryOK = true
	} else if needDiscovery {
		listed, discoveryOK = discoverCodexMCPServers(ctx, req.Workspace, req.Profile, bin)
	}

	configuredAny := map[string]bool{}
	configuredEnabled := map[string]bool{}
	knownServerSet := map[string]bool{}
	for _, s := range listed {
		configuredAny[s.Name] = true
		knownServerSet[s.Name] = true
		if s.Enabled {
			configuredEnabled[s.Name] = true
		}
	}
	for name := range parsed.servers {
		knownServerSet[name] = true
	}
	for name := range parsed.disabled {
		knownServerSet[name] = true
	}

	activeServers := map[string]bool{}
	toDisable := map[string]bool{}

	if noMCP {
		if discoveryOK {
			for name := range configuredEnabled {
				if _, keep := parsed.servers[name]; !keep {
					toDisable[name] = true
				}
			}
		} else if !overlayFailed {
			unsupported = append(unsupported, UnsupportedOption{
				Feature: "no-mcp",
				Reason:  "codex mcp list --json unavailable; -c mcp_servers={} fallback may not disable config.toml servers",
			})
		}
		for name := range parsed.servers {
			activeServers[name] = true
		}
	} else {
		for name := range configuredEnabled {
			if parsed.disabled[name] {
				toDisable[name] = true
			} else {
				activeServers[name] = true
			}
		}
		for name := range parsed.servers {
			activeServers[name] = true
		}
	}
	if !discoveryOK && len(parsed.disabled) > 0 {
		for _, srv := range slices.Sorted(maps.Keys(parsed.disabled)) {
			unsupported = append(unsupported, UnsupportedOption{
				Feature: "mcp-config",
				Reason:  fmt.Sprintf("codex mcp list --json unavailable; cannot disable configured MCP server %q without discovery", srv),
			})
		}
	}

	knownServers := slices.Sorted(maps.Keys(knownServerSet))

	disabledToolsByServer := map[string][]string{}
	for _, rule := range req.Tools.DisallowedTools {
		srv, tool, ok := form.ParseMCPToolServer(rule, knownServers)
		if !ok {
			unsupported = append(unsupported, UnsupportedOption{
				Feature: "disallowed-tools",
				Reason:  fmt.Sprintf("codex exec supports MCP tool rules (mcp__<server>__<tool>) only; built-in tool rule %q cannot be enforced", rule),
			})
			continue
		}
		if tool == "*" {
			if activeServers[srv] || configuredEnabled[srv] {
				delete(activeServers, srv)
				delete(parsed.servers, srv)
				if configuredEnabled[srv] {
					toDisable[srv] = true
				}
			} else if !discoveryOK {
				unsupported = append(unsupported, UnsupportedOption{
					Feature: "disallowed-tools",
					Reason:  fmt.Sprintf("codex mcp list --json unavailable; cannot verify server %q for deny rule %q", srv, rule),
				})
			}
			continue
		}
		if activeServers[srv] {
			disabledToolsByServer[srv] = append(disabledToolsByServer[srv], tool)
		} else if !toDisable[srv] && !discoveryOK {
			unsupported = append(unsupported, UnsupportedOption{
				Feature: "disallowed-tools",
				Reason:  fmt.Sprintf("codex mcp list --json unavailable; skipped disabled_tools on unverified server %q for rule %q", srv, rule),
			})
		}
	}

	// Encode active MCPConfig servers with env_vars / env_http_headers indirection so
	// credentials pass via LaunchPlan.Env rather than command-line argv.
	overrides := map[string]string{}
	assignedEnv := map[string]string{}
	var mintedHTTPHeaderVars []string
	takenNames := map[string]bool{}
	for _, kv := range ctx.Env {
		if k, _, ok := form.ParseParamKV(kv); ok {
			takenNames[k] = true
		}
	}
	if overlayActive {
		takenNames["CODEX_HOME"] = true
	}
	protectedPatterns := codexProtectedLaunchEnvPatterns()
	for _, srv := range slices.Sorted(maps.Keys(parsed.servers)) {
		if !activeServers[srv] {
			continue
		}
		entry := parsed.servers[srv]
		rejectServer := func(reason string) {
			unsupported = append(unsupported, UnsupportedOption{
				Feature: "mcp-config",
				Reason:  reason,
			})
			delete(activeServers, srv)
			delete(disabledToolsByServer, srv)
			if configuredEnabled[srv] {
				toDisable[srv] = true
			}
		}
		if entry.Command != "" {
			envKeys := slices.Sorted(maps.Keys(entry.Env))
			validEnv := true
			for _, k := range envKeys {
				v := entry.Env[k]
				if err := form.CheckEnvVarName(k); err != nil {
					rejectServer(fmt.Sprintf("MCP server %q in %s has invalid env variable name %q", srv, mcpCfg, k))
					validEnv = false
					break
				}
				if err := form.CheckEnvVarValue(v); err != nil {
					rejectServer(fmt.Sprintf("MCP server %q in %s has invalid UTF-8 or NUL value for env variable %q", srv, mcpCfg, k))
					validEnv = false
					break
				}
				if isProtectedCodexLaunchEnv(k, protectedPatterns) {
					rejectServer(fmt.Sprintf("MCP server %q in %s cannot override protected launch env variable %q", srv, mcpCfg, k))
					validEnv = false
					break
				}
				if prev, exists := assignedEnv[k]; exists && prev != v {
					rejectServer(fmt.Sprintf("MCP server %q in %s defines conflicting value for env variable %q across active MCP servers", srv, mcpCfg, k))
					validEnv = false
					break
				}
			}
			if !validEnv {
				continue
			}
			tbl, err := formatCodexStdioMCPTable(entry, envKeys)
			if err != nil {
				rejectServer(fmt.Sprintf("MCP server %q in %s cannot be encoded as TOML", srv, mcpCfg))
				continue
			}
			for _, k := range envKeys {
				assignedEnv[k] = entry.Env[k]
				takenNames[k] = true
			}
			overrides[srv] = tbl
			continue
		}

		// Streamable-HTTP entry: on non-overlay paths, fail closed if any
		// ambient Codex server (enabled or disabled) shares the same name,
		// because Codex deep-merges -c mcp_servers.<name> onto config.toml /
		// trusted .codex/config.toml tables.
		if !overlayActive && configuredAny[srv] {
			rejectServer(fmt.Sprintf("HTTP MCP server %q in %s collides with ambient Codex MCP server %q without an isolated CODEX_HOME overlay", srv, mcpCfg, srv))
			continue
		}
		var mergedHeaders map[string]string
		if len(entry.Headers) > 0 || len(entry.HTTPHeaders) > 0 {
			mergedHeaders = map[string]string{}
			maps.Copy(mergedHeaders, entry.Headers)
			maps.Copy(mergedHeaders, entry.HTTPHeaders)
		}
		hdrKeys := slices.Sorted(maps.Keys(mergedHeaders))
		validHdr := true
		for _, hk := range hdrKeys {
			if _, err := sink.TOMLKey(hk); err != nil {
				rejectServer(fmt.Sprintf("MCP server %q in %s has an invalid HTTP header name", srv, mcpCfg))
				validHdr = false
				break
			}
			if err := form.CheckEnvVarValue(mergedHeaders[hk]); err != nil {
				rejectServer(fmt.Sprintf("MCP server %q in %s has invalid UTF-8 or NUL value for HTTP header %q", srv, mcpCfg, hk))
				validHdr = false
				break
			}
		}
		if !validHdr {
			continue
		}
		var envHTTPHeaders map[string]string
		pendingHdrEnv := map[string]string{}
		if len(hdrKeys) > 0 {
			envHTTPHeaders = make(map[string]string, len(hdrKeys))
			for idx, hk := range hdrKeys {
				envVar := mintCodexMCPHeaderEnvVar(srv, idx, takenNames)
				takenNames[envVar] = true
				envHTTPHeaders[hk] = envVar
				pendingHdrEnv[envVar] = mergedHeaders[hk]
			}
		}
		tbl, err := formatCodexHTTPMCPTable(entry, envHTTPHeaders)
		if err != nil {
			rejectServer(fmt.Sprintf("MCP server %q in %s cannot be encoded as TOML", srv, mcpCfg))
			continue
		}
		maps.Copy(assignedEnv, pendingHdrEnv)
		for k := range pendingHdrEnv {
			mintedHTTPHeaderVars = append(mintedHTTPHeaderVars, k)
		}
		overrides[srv] = tbl
	}
	for _, k := range slices.Sorted(maps.Keys(assignedEnv)) {
		extraEnv = append(extraEnv, form.FormatParamKV(k, assignedEnv[k]))
	}

	enabledToolsByServer := map[string][]string{}
	wildcardAllowedServers := map[string]bool{}
	for _, rule := range req.Tools.AllowedTools {
		srv, tool, ok := form.ParseMCPToolServer(rule, knownServers)
		if !ok {
			if !isSeed {
				unsupported = append(unsupported, UnsupportedOption{
					Feature: "allowed-tools",
					Reason:  fmt.Sprintf("codex exec supports MCP tool rules (mcp__<server>__<tool>) only; built-in tool rule %q cannot be enforced", rule),
				})
			}
			continue
		}
		if !activeServers[srv] {
			if !isSeed {
				unsupported = append(unsupported, UnsupportedOption{
					Feature: "allowed-tools",
					Reason:  fmt.Sprintf("MCP server %q for allowed tool rule %q is not active in codex", srv, rule),
				})
			}
			continue
		}
		if tool == "*" {
			wildcardAllowedServers[srv] = true
		} else {
			enabledToolsByServer[srv] = append(enabledToolsByServer[srv], tool)
		}
	}

	// 1. Disable servers (or emit -c mcp_servers={} when NoMCP has no individual servers to disable),
	// and disable Codex apps/plugins tool surfaces on isolated overlay launches when supported by the binary.
	if overlayActive {
		hasApps, hasPlugins := discoverCodexToolSurfaceFeatures(ctx, req.Workspace, bin)
		if hasApps {
			args = append(args, "-c", "features.apps=false")
		}
		if hasPlugins {
			args = append(args, "-c", "features.plugins=false")
		}
	}
	if len(toDisable) > 0 {
		for _, srv := range slices.Sorted(maps.Keys(toDisable)) {
			key, err := sink.TOMLKey(srv)
			if err != nil {
				continue
			}
			args = append(args, "-c", "mcp_servers."+key+".enabled=false")
		}
	} else if noMCP && len(overrides) == 0 {
		args = append(args, "-c", "mcp_servers={}")
	}

	// 2. Inject MCPConfig server definitions (plus approval mode on non-seed
	// active HTTP servers pre-approved via mcp__<server>__*).
	approveVal, _ := sink.TOMLString("approve")
	for _, srv := range slices.Sorted(maps.Keys(overrides)) {
		if !activeServers[srv] {
			continue
		}
		key, err := sink.TOMLKey(srv)
		if err != nil {
			continue
		}
		args = append(args, "-c", "mcp_servers."+key+"="+overrides[srv])
		if !isSeed && wildcardAllowedServers[srv] {
			if entry, ok := parsed.servers[srv]; ok && entry.URL != "" && entry.Command == "" {
				args = append(args, "-c", "mcp_servers."+key+".default_tools_approval_mode="+approveVal.String())
			}
		}
	}

	// 2b. Per-server MCP startup and tool timeouts across active servers.
	startupSec := ceilSeconds(req.MCPStartupTimeout)
	toolSec := ceilSeconds(req.MCPToolTimeout)
	if startupSec > 0 || toolSec > 0 {
		for _, srv := range slices.Sorted(maps.Keys(activeServers)) {
			if !activeServers[srv] {
				continue
			}
			key, err := sink.TOMLKey(srv)
			if err != nil {
				continue
			}
			if startupSec > 0 {
				args = append(args, "-c", "mcp_servers."+key+".startup_timeout_sec="+sink.TOMLInt(startupSec).String())
			}
			if toolSec > 0 {
				args = append(args, "-c", "mcp_servers."+key+".tool_timeout_sec="+sink.TOMLInt(toolSec).String())
			}
		}
	}

	// 3. Per-server enabled_tools.
	for _, srv := range slices.Sorted(maps.Keys(enabledToolsByServer)) {
		if !activeServers[srv] {
			continue
		}
		key, err := sink.TOMLKey(srv)
		if err != nil {
			continue
		}
		arr, err := sink.TOMLStringArray(canonicalSortedNonEmpty(enabledToolsByServer[srv]))
		if err != nil {
			continue
		}
		args = append(args, "-c", "mcp_servers."+key+".enabled_tools="+arr.String())
	}

	// 4. Per-server disabled_tools.
	for _, srv := range slices.Sorted(maps.Keys(disabledToolsByServer)) {
		if !activeServers[srv] {
			continue
		}
		key, err := sink.TOMLKey(srv)
		if err != nil {
			continue
		}
		arr, err := sink.TOMLStringArray(canonicalSortedNonEmpty(disabledToolsByServer[srv]))
		if err != nil {
			continue
		}
		args = append(args, "-c", "mcp_servers."+key+".disabled_tools="+arr.String())
	}

	// 5. Required MCP servers from MinMCPTools (safely gated on activeServers).
	for _, srv := range slices.Sorted(maps.Keys(req.Tools.MinMCPTools)) {
		minCount := req.Tools.MinMCPTools[srv]
		if minCount <= 0 {
			continue
		}
		if activeServers[srv] {
			if key, err := sink.TOMLKey(srv); err == nil {
				args = append(args, "-c", "mcp_servers."+key+".required=true")
			}
			if !useAppServer {
				unsupported = append(unsupported, UnsupportedOption{
					Feature: "min-mcp-tools",
					Reason:  fmt.Sprintf("codex enforces startup of %q via mcp_servers.%s.required=true, but codex exec --json does not expose per-server tool counts to verify >= %d tools", srv, srv, minCount),
				})
			}
		} else if !useAppServer {
			unsupported = append(unsupported, UnsupportedOption{
				Feature: "min-mcp-tools",
				Reason:  fmt.Sprintf("MCP server %q is not active in codex (required >= %d tools); skipped mcp_servers.%s.required=true", srv, minCount, srv),
			})
		}
	}

	// 6. Per-path skill exclusion (unsupported BuiltinTools / NoSkills are emitted by UnsupportedFor).
	if disabledSkills := req.Tools.Skills.DisabledPaths(); len(disabledSkills) > 0 {
		if ov, err := formatCodexDisabledSkillsOverride(disabledSkills); err == nil {
			args = append(args, "-c", ov)
		} else {
			unsupported = append(unsupported, UnsupportedOption{
				Feature: "skill-isolation",
				Reason:  fmt.Sprintf("invalid skill path for codex skills.config override: %v", err),
			})
		}
	}

	// 7. Exclude gateway launch bearer token and minted HTTP header env vars from
	// child shell tool environments when MCPTokenEnvVar is configured.
	if req.MCPTokenEnvVar != "" {
		if err := form.CheckEnvVarName(req.MCPTokenEnvVar); err != nil {
			unsupported = append(unsupported, UnsupportedOption{
				Feature: "mcp-token-env",
				Reason:  fmt.Sprintf("invalid MCP token env var %q for codex shell_environment_policy.exclude: %v", req.MCPTokenEnvVar, err),
			})
		} else {
			excludes := readCodexShellEnvExcludes(codexHomeFromEnvSlice(ctx.Env), req.Profile)
			excludes = append(excludes, req.MCPTokenEnvVar)
			excludes = append(excludes, mintedHTTPHeaderVars...)
			if arr, err := sink.TOMLStringArray(canonicalSortedNonEmpty(excludes)); err == nil {
				args = append(args, "-c", "shell_environment_policy.exclude="+arr.String())
			}
		}
	}

	return args, extraEnv, unsupported
}

func codexToolPrefixKey(p ToolPolicy) string {
	var mcpAllowed []string
	for _, r := range p.AllowedTools {
		if srv, tool, ok := form.ParseMCPToolServer(r, nil); ok && tool != "*" {
			mcpAllowed = append(mcpAllowed, form.FormatMCPToolName(srv, tool))
		}
	}
	var mcpDisallowed []string
	for _, r := range p.DisallowedTools {
		if srv, tool, ok := form.ParseMCPToolServer(r, nil); ok {
			mcpDisallowed = append(mcpDisallowed, form.FormatMCPToolName(srv, tool))
		}
	}
	mcpAllowed = canonicalSortedNonEmpty(mcpAllowed)
	mcpDisallowed = canonicalSortedNonEmpty(mcpDisallowed)
	disabledSkills := canonicalSortedNonEmpty(p.Skills.DisabledPaths())
	noMCP := p.MCP.DisablesLoginHome()
	mcpCfg := p.MCP.ConfigPath()
	if !noMCP && mcpCfg == "" && len(mcpAllowed) == 0 && len(mcpDisallowed) == 0 && len(disabledSkills) == 0 {
		return ""
	}
	var b strings.Builder
	if noMCP {
		b.WriteString("no-mcp")
	}
	if mcpCfg != "" {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString("mcp-config=")
		b.WriteString(strconv.Quote(mcpCfg))
	}
	writeList := func(label string, items []string) {
		if len(items) == 0 {
			return
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(label)
		b.WriteString("=[")
		for i, item := range items {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.Quote(item))
		}
		b.WriteByte(']')
	}
	writeList("allowed-tools", mcpAllowed)
	writeList("disallowed-tools", mcpDisallowed)
	writeList("disable-skills", disabledSkills)
	return b.String()
}
