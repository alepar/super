package mcpgw

import (
	"cmp"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/alepar/super-workflow/docs/proposals/go-api/form"
)

const (
	committedLaunchIDPrefix = "Lc"
	serverProofDomain       = "mcpgw-server-proof-v1"
	serverCommitDomain      = "mcpgw-server-commit-v1"
	launchIDCommitDomain    = "mcpgw-launch-id-v1"
)

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if !((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')) {
			return false
		}
	}
	return true
}

// IsCommittedLaunchID reports whether launchID has the 128-bit inventory-proof
// commitment form "Lc<32-hex>".
func IsCommittedLaunchID(launchID string) bool {
	return len(launchID) == 34 &&
		launchID[:len(committedLaunchIDPrefix)] == committedLaunchIDPrefix &&
		form.CheckMCPGatewayToken(launchID[len(committedLaunchIDPrefix):]) == nil
}

// DeriveServerInventoryProof derives the private 256-bit hex inventory proof
// emitted by the gateway only when server completes full tools/list verification.
func DeriveServerInventoryProof(proofSeed, server string) (string, error) {
	if err := form.CheckMCPGatewayToken(proofSeed); err != nil {
		return "", err
	}
	if err := form.CheckMCPGatewayServerName(server); err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(serverProofDomain + "\x00" + proofSeed + "\x00" + server))
	return hex.EncodeToString(sum[:]), nil
}

// CommitServerInventoryProof computes the public SHA-256 commitment of a server's
// private inventory proof for binding into a committed LaunchID.
func CommitServerInventoryProof(serverProof string) string {
	sum := sha256.Sum256([]byte(serverCommitDomain + "\x00" + serverProof))
	return hex.EncodeToString(sum[:])
}

// DeriveCommittedLaunchID derives the deterministic "Lc<32-hex>" launch identifier
// committing to catalogDigest and the sorted per-server proof commitments.
func DeriveCommittedLaunchID(catalogDigest string, servers []string, serverCommits map[string]string) (string, error) {
	sorted := slices.Clone(servers)
	slices.Sort(sorted)

	type serverBinding struct {
		Server string `json:"server"`
		Commit string `json:"commit"`
	}
	bindings := make([]serverBinding, 0, len(sorted))
	for _, srv := range sorted {
		if err := form.CheckMCPGatewayServerName(srv); err != nil {
			return "", err
		}
		commit := serverCommits[srv]
		if !isLowerHex64(commit) {
			return "", fmt.Errorf("mcpgw: missing or invalid server commitment for %q", srv)
		}
		bindings = append(bindings, serverBinding{
			Server: srv,
			Commit: commit,
		})
	}
	raw, err := json.Marshal(struct {
		Domain        string          `json:"domain"`
		CatalogDigest string          `json:"catalogDigest"`
		Servers       []serverBinding `json:"servers"`
	}{
		Domain:        launchIDCommitDomain,
		CatalogDigest: catalogDigest,
		Servers:       bindings,
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return committedLaunchIDPrefix + hex.EncodeToString(sum[:16]), nil
}

// MintCommittedLaunch mints a fresh 128-bit proofSeed and derives the committed
// "Lc<32-hex>" LaunchID binding catalogDigest and servers.
func MintCommittedLaunch(catalogDigest string, servers []string) (launchID, proofSeed string, err error) {
	seed, err := MintToken()
	if err != nil {
		return "", "", err
	}
	commits := make(map[string]string, len(servers))
	for _, srv := range servers {
		proof, err := DeriveServerInventoryProof(seed, srv)
		if err != nil {
			return "", "", err
		}
		commits[srv] = CommitServerInventoryProof(proof)
	}
	id, err := DeriveCommittedLaunchID(catalogDigest, servers, commits)
	if err != nil {
		return "", "", err
	}
	return id, seed, nil
}

// MatchesCommittedLaunch reports whether launchID matches the commitment derived
// from proofSeed, catalogDigest, and servers.
func MatchesCommittedLaunch(launchID, proofSeed, catalogDigest string, servers []string) bool {
	if !IsCommittedLaunchID(launchID) {
		return false
	}
	commits := make(map[string]string, len(servers))
	for _, srv := range servers {
		proof, err := DeriveServerInventoryProof(proofSeed, srv)
		if err != nil {
			return false
		}
		commits[srv] = CommitServerInventoryProof(proof)
	}
	want, err := DeriveCommittedLaunchID(catalogDigest, servers, commits)
	if err != nil {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(want), []byte(launchID)) == 1
}

// VerifyCommittedInventoryProofs verifies that launchID is a committed "Lc<32-hex>"
// launch identifier and that serverProofs supplies the valid SHA-256 preimage for
// every server in servers under catalogDigest.
func VerifyCommittedInventoryProofs(launchID, catalogDigest string, servers []string, serverProofs map[string]string) bool {
	if !IsCommittedLaunchID(launchID) {
		return false
	}
	commits := make(map[string]string, len(servers))
	for _, srv := range servers {
		proof := serverProofs[srv]
		if !isLowerHex64(proof) {
			return false
		}
		commits[srv] = CommitServerInventoryProof(proof)
	}
	want, err := DeriveCommittedLaunchID(catalogDigest, servers, commits)
	if err != nil {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(want), []byte(launchID)) == 1
}

// CanonicalJSON delegates canonical compact sorted-key JSON formatting to form.CanonicalJSON.
func CanonicalJSON(raw json.RawMessage) ([]byte, error) {
	return form.CanonicalJSON(raw)
}

// CanonicalJSONDigest delegates canonical SHA-256 JSON hashing to form.CanonicalJSONDigest.
func CanonicalJSONDigest(raw json.RawMessage) (string, error) {
	return form.CanonicalJSONDigest(raw)
}

// CanonicalMCPArgsDigest delegates MCP argument canonicalization (normalizing
// empty/whitespace/omitted/null to "{}") and SHA-256 hashing to form.CanonicalMCPArgsDigest.
func CanonicalMCPArgsDigest(raw json.RawMessage) (string, error) {
	return form.CanonicalMCPArgsDigest(raw)
}

func isValidCatalogToolName(name string) bool {
	if name == "" || name == "*" || !utf8.ValidString(name) {
		return false
	}
	for i := 0; i < len(name); i++ {
		b := name[i]
		if b <= ' ' || b == 0x7f {
			return false
		}
	}
	return true
}

func isEmptyOrNullJSON(raw json.RawMessage) bool {
	start := 0
	for start < len(raw) && (raw[start] == ' ' || raw[start] == '\t' || raw[start] == '\n' || raw[start] == '\r') {
		start++
	}
	end := len(raw)
	for end > start && (raw[end-1] == ' ' || raw[end-1] == '\t' || raw[end-1] == '\n' || raw[end-1] == '\r') {
		end--
	}
	if start == end {
		return true
	}
	return end-start == 4 &&
		raw[start] == 'n' &&
		raw[start+1] == 'u' &&
		raw[start+2] == 'l' &&
		raw[start+3] == 'l'
}

func canonicalRequiredJSONObject(raw json.RawMessage, label string) (json.RawMessage, error) {
	if isEmptyOrNullJSON(raw) {
		return nil, fmt.Errorf("%w: %s must be a JSON object", ErrCatalogInvalid, label)
	}
	canon, err := form.CanonicalJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrCatalogInvalid, label, err)
	}
	if len(canon) < 2 || canon[0] != '{' || canon[len(canon)-1] != '}' {
		return nil, fmt.Errorf("%w: %s must be a JSON object", ErrCatalogInvalid, label)
	}
	return json.RawMessage(canon), nil
}

func canonicalOptionalJSONObject(raw json.RawMessage, label string) (json.RawMessage, error) {
	if isEmptyOrNullJSON(raw) {
		return nil, nil
	}
	canon, err := form.CanonicalJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrCatalogInvalid, label, err)
	}
	if len(canon) < 2 || canon[0] != '{' || canon[len(canon)-1] != '}' {
		return nil, fmt.Errorf("%w: %s must be a JSON object", ErrCatalogInvalid, label)
	}
	return json.RawMessage(canon), nil
}

type validatedTool struct {
	tool         Tool
	inputSchema  json.RawMessage
	outputSchema json.RawMessage
	annotations  json.RawMessage
	meta         json.RawMessage
}

type validatedServer struct {
	server Server
	norm   string
	tools  []validatedTool
}

func validateCatalog(servers []Server) ([]validatedServer, error) {
	seenNames := make(map[string]bool, len(servers))
	seenNormalized := make(map[string]string, len(servers))
	seenWildcards := make(map[string]string, len(servers)*2)
	seenRenderedTools := make(map[string]string)
	out := make([]validatedServer, 0, len(servers))

	for _, srv := range servers {
		if err := form.CheckMCPGatewayServerName(srv.Name); err != nil {
			return nil, fmt.Errorf("%w: server %q: %w", ErrCatalogInvalid, srv.Name, err)
		}
		if seenNames[srv.Name] {
			return nil, fmt.Errorf("%w: duplicate server %q", ErrCatalogInvalid, srv.Name)
		}
		seenNames[srv.Name] = true

		norm := form.NormalizeClaudeMCPServerSegment(srv.Name)
		if prev, exists := seenNormalized[norm]; exists && prev != srv.Name {
			return nil, fmt.Errorf("%w: servers %q and %q collide under Claude normalization (%q)", ErrCatalogInvalid, prev, srv.Name, norm)
		}
		seenNormalized[norm] = srv.Name
		seenWildcards[form.FormatMCPToolName(srv.Name, "*")] = srv.Name
		seenWildcards[form.FormatMCPToolName(norm, "*")] = srv.Name

		seenTools := make(map[string]bool, len(srv.Tools))
		vTools := make([]validatedTool, 0, len(srv.Tools))
		for _, tl := range srv.Tools {
			if !isValidCatalogToolName(tl.Name) {
				return nil, fmt.Errorf("%w: server %q: invalid tool name %q", ErrCatalogInvalid, srv.Name, tl.Name)
			}
			if seenTools[tl.Name] {
				return nil, fmt.Errorf("%w: server %q: duplicate tool %q", ErrCatalogInvalid, srv.Name, tl.Name)
			}
			seenTools[tl.Name] = true

			inCanon, err := canonicalRequiredJSONObject(tl.InputSchema, "inputSchema")
			if err != nil {
				return nil, fmt.Errorf("server %q tool %q: %w", srv.Name, tl.Name, err)
			}
			outCanon, err := canonicalOptionalJSONObject(tl.OutputSchema, "outputSchema")
			if err != nil {
				return nil, fmt.Errorf("server %q tool %q: %w", srv.Name, tl.Name, err)
			}
			annCanon, err := canonicalOptionalJSONObject(tl.Annotations, "annotations")
			if err != nil {
				return nil, fmt.Errorf("server %q tool %q: %w", srv.Name, tl.Name, err)
			}
			metaCanon, err := canonicalOptionalJSONObject(tl.Meta, "_meta")
			if err != nil {
				return nil, fmt.Errorf("server %q tool %q: %w", srv.Name, tl.Name, err)
			}
			vTools = append(vTools, validatedTool{
				tool:         tl,
				inputSchema:  inCanon,
				outputSchema: outCanon,
				annotations:  annCanon,
				meta:         metaCanon,
			})
		}
		out = append(out, validatedServer{
			server: srv,
			norm:   norm,
			tools:  vTools,
		})
	}

	for _, vs := range out {
		srvName := vs.server.Name
		for _, vt := range vs.tools {
			tlName := vt.tool.Name
			owner := srvName + "/" + tlName
			rawFull := form.FormatMCPToolName(srvName, tlName)
			if otherSrv, wild := seenWildcards[rawFull]; wild && otherSrv != srvName {
				return nil, fmt.Errorf("%w: server %q tool %q collides with wildcard rule %q for server %q", ErrCatalogInvalid, srvName, tlName, rawFull, otherSrv)
			}
			if prev, dup := seenRenderedTools[rawFull]; dup && prev != owner {
				return nil, fmt.Errorf("%w: server %q tool %q collides with %s as %q", ErrCatalogInvalid, srvName, tlName, prev, rawFull)
			}
			seenRenderedTools[rawFull] = owner

			if vs.norm != srvName {
				normFull := form.FormatMCPToolName(vs.norm, tlName)
				if otherSrv, wild := seenWildcards[normFull]; wild && otherSrv != srvName {
					return nil, fmt.Errorf("%w: server %q tool %q collides with normalized wildcard rule %q for server %q", ErrCatalogInvalid, srvName, tlName, normFull, otherSrv)
				}
				if prev, dup := seenRenderedTools[normFull]; dup && prev != owner {
					return nil, fmt.Errorf("%w: server %q tool %q collides under Claude normalization with %s as %q", ErrCatalogInvalid, srvName, tlName, prev, normFull)
				}
				seenRenderedTools[normFull] = owner
			}
		}
	}
	return out, nil
}

func cloneTool(vt validatedTool) Tool {
	cp := vt.tool
	cp.InputSchema = slices.Clone(vt.tool.InputSchema)
	cp.OutputSchema = slices.Clone(vt.tool.OutputSchema)
	cp.Annotations = slices.Clone(vt.tool.Annotations)
	cp.Meta = slices.Clone(vt.tool.Meta)
	return cp
}

// CatalogDigest validates servers and computes a deterministic lowercase hex
// SHA-256 digest over the sorted server and tool catalog with canonicalized
// InputSchema, OutputSchema, Annotations, and Meta (_meta) JSON. Server.PageSize
// is excluded so transport pagination slice sizing does not perturb prompt-cache keys.
func CatalogDigest(servers []Server) (string, error) {
	validated, err := validateCatalog(servers)
	if err != nil {
		return "", err
	}

	type canonTool struct {
		Name         string          `json:"name"`
		Title        string          `json:"title,omitempty"`
		Description  string          `json:"description,omitempty"`
		InputSchema  json.RawMessage `json:"inputSchema"`
		OutputSchema json.RawMessage `json:"outputSchema,omitempty"`
		Annotations  json.RawMessage `json:"annotations,omitempty"`
		Meta         json.RawMessage `json:"_meta,omitempty"`
	}
	type canonServer struct {
		Name         string      `json:"name"`
		Version      string      `json:"version,omitempty"`
		Instructions string      `json:"instructions,omitempty"`
		Tools        []canonTool `json:"tools"`
	}

	slices.SortFunc(validated, func(a, b validatedServer) int {
		return cmp.Compare(a.server.Name, b.server.Name)
	})

	cServers := make([]canonServer, 0, len(validated))
	for _, vs := range validated {
		toolsCopy := slices.Clone(vs.tools)
		slices.SortFunc(toolsCopy, func(a, b validatedTool) int {
			return cmp.Compare(a.tool.Name, b.tool.Name)
		})
		cTools := make([]canonTool, 0, len(toolsCopy))
		for _, vt := range toolsCopy {
			cTools = append(cTools, canonTool{
				Name:         vt.tool.Name,
				Title:        vt.tool.Title,
				Description:  vt.tool.Description,
				InputSchema:  vt.inputSchema,
				OutputSchema: vt.outputSchema,
				Annotations:  vt.annotations,
				Meta:         vt.meta,
			})
		}
		cServers = append(cServers, canonServer{
			Name:         vs.server.Name,
			Version:      vs.server.Version,
			Instructions: vs.server.Instructions,
			Tools:        cTools,
		})
	}

	encoded, err := json.Marshal(struct {
		Servers []canonServer `json:"servers"`
	}{
		Servers: cServers,
	})
	if err != nil {
		return "", err
	}
	return form.CanonicalJSONDigest(encoded)
}

// FilterCatalog validates servers (enforcing CheckMCPGatewayServerName, unique
// server names, unique Claude-normalized server segments, unique tool names, and
// JSON object InputSchema) and applies filter's MCP allow and disallow rules.
func FilterCatalog(servers []Server, filter ToolFilter) ([]Server, error) {
	validated, err := validateCatalog(servers)
	if err != nil {
		return nil, err
	}

	serverToolSets := make(map[string]map[string]bool, len(validated))
	for _, vs := range validated {
		tset := make(map[string]bool, len(vs.tools))
		for _, vt := range vs.tools {
			tset[vt.tool.Name] = true
		}
		serverToolSets[vs.server.Name] = tset
	}

	matchRule := func(rule string, fn func(srvName, tl string, hasTool bool)) bool {
		matchedAny := false
		for _, vs := range validated {
			srvName := vs.server.Name
			if tl, ok := form.MatchMCPServerRule(rule, srvName); ok {
				matchedAny = true
				fn(srvName, tl, tl == "*" || serverToolSets[srvName][tl])
				continue
			}
			if vs.norm != srvName {
				if tl, ok := form.MatchMCPServerRule(rule, vs.norm); ok {
					matchedAny = true
					fn(srvName, tl, tl == "*" || serverToolSets[srvName][tl])
				}
			}
		}
		if matchedAny {
			return true
		}
		_, _, isMCP := form.ParseMCPToolServer(rule, nil)
		return isMCP
	}

	hasMCPAllowRule := false
	allowWildcard := make(map[string]bool)
	allowServerTargeted := make(map[string]bool)
	allowTools := make(map[string]map[string]bool)
	for _, rule := range filter.AllowedTools {
		var emptyPrefixMatches []string
		matchedConcrete := false
		isMCP := matchRule(rule, func(canonSrv, tl string, hasTool bool) {
			if tl == "*" {
				matchedConcrete = true
				allowServerTargeted[canonSrv] = true
				allowWildcard[canonSrv] = true
				return
			}
			if hasTool {
				matchedConcrete = true
				allowServerTargeted[canonSrv] = true
				if allowTools[canonSrv] == nil {
					allowTools[canonSrv] = make(map[string]bool)
				}
				allowTools[canonSrv][tl] = true
				return
			}
			if len(serverToolSets[canonSrv]) == 0 {
				emptyPrefixMatches = append(emptyPrefixMatches, canonSrv)
			}
		})
		if !isMCP {
			continue
		}
		hasMCPAllowRule = true
		if !matchedConcrete {
			for _, canonSrv := range emptyPrefixMatches {
				allowServerTargeted[canonSrv] = true
			}
		}
	}

	disallowWildcard := make(map[string]bool)
	disallowTools := make(map[string]map[string]bool)
	for _, rule := range filter.DisallowedTools {
		matchRule(rule, func(canonSrv, tl string, hasTool bool) {
			if tl == "*" {
				disallowWildcard[canonSrv] = true
				return
			}
			if hasTool {
				if disallowTools[canonSrv] == nil {
					disallowTools[canonSrv] = make(map[string]bool)
				}
				disallowTools[canonSrv][tl] = true
			}
		})
	}

	filtered := make([]Server, 0, len(validated))
	for _, vs := range validated {
		name := vs.server.Name
		if len(vs.tools) == 0 {
			if disallowWildcard[name] {
				continue
			}
			if hasMCPAllowRule && !allowServerTargeted[name] {
				continue
			}
			cp := vs.server
			cp.Tools = nil
			filtered = append(filtered, cp)
			continue
		}

		var kept []Tool
		for _, vt := range vs.tools {
			tName := vt.tool.Name
			allowed := !hasMCPAllowRule || allowWildcard[name] || allowTools[name][tName]
			disallowed := disallowWildcard[name] || disallowTools[name][tName]
			if allowed && !disallowed {
				kept = append(kept, cloneTool(vt))
			}
		}
		if len(kept) == 0 {
			continue
		}
		cp := vs.server
		cp.Tools = kept
		filtered = append(filtered, cp)
	}
	return filtered, nil
}
