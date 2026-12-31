package wf

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

var assetReference = regexp.MustCompile(`\{assets\}/([^\s"'` + "`" + `#{}<>|,;\)\]]+)`)

// assetFS reads assets by their root-relative name.
type assetFS interface {
	Stat(name string) (os.FileInfo, error)
	ReadFile(name string) ([]byte, error)
}

// hostAssets reads assets under root as the host's paths, links followed.
type hostAssets string

func (r hostAssets) Stat(name string) (os.FileInfo, error) {
	p := filepath.Join(string(r), name)
	if h := hostAssetReadHook; h != nil {
		h(p)
	}
	return os.Stat(p)
}
func (r hostAssets) ReadFile(name string) ([]byte, error) {
	p := filepath.Join(string(r), name)
	if h := hostAssetReadHook; h != nil {
		h(p)
	}
	return os.ReadFile(p)
}

// hostAssetReadHook, when set (tests), sees each host asset read's path.
var hostAssetReadHook func(path string)

// assetContents walks declarations, never directory entries or user closures.
// Referenced directories are recursively hashed over their regular files.
func assetContents(b *assetBundle, overrideDir string, states []StateView) (map[string]string, []Problem) {
	loader, root := effectiveAssetLoader(b, overrideDir)
	reads := readAssetRefs(root, assetRefs(states), loader, true)
	return reads.contents, reads.problems
}

// assetContentsIn is assetContents reading through fsys.
func assetContentsIn(root string, states []StateView, fsys assetFS) (map[string]string, []Problem) {
	reads := readAssetRefs(root, assetRefs(states), fsys, true)
	return reads.contents, reads.problems
}

// stateAssetRefs is one state's asset references, deduplicated per state in
// declaration order, with the problems found collecting them.
type stateAssetRefs struct {
	node     *node
	path     string
	template bool
	rels     []string
	problems []Problem
}

// assetRefs collects each state's asset references. It reads no file, so
// its result depends on the definition alone. References are deduplicated per
// state (not across the whole definition) so per-state identity hashes
// (stateIDs / dev rewind --to unchanged) cover every state that reads a shared
// asset; readAssetRefs still reads and hashes each unique asset path once per
// definition.
func assetRefs(states []StateView) []stateAssetRefs {
	var out []stateAssetRefs
	for _, s := range states {
		seen := map[string]bool{}
		sr := stateAssetRefs{node: s.node, path: s.Path}
		var refs, texts []string
		add := func(value string, prompt bool) {
			if _, tail, ok := strings.Cut(value, "="); ok && strings.HasPrefix(tail, "{assets}/") {
				value = tail
			}
			if strings.HasPrefix(value, "{assets}/") {
				p := strings.TrimPrefix(value, "{assets}/")
				if prompt {
					p, _, _ = strings.Cut(p, "#")
				}
				refs = append(refs, p)
			} else {
				texts = append(texts, value)
			}
		}
		if kind, ok := s.node.kind.(*agentKind); ok {
			sr.template = kind.prompt.template != nil
			if !sr.template {
				if kind.prompt.path != "" {
					add(kind.prompt.path, true)
				}
				for _, ref := range kind.prompt.candidates {
					add(ref, true)
				}
			}
			texts = append(texts, kind.prompt.text)
			for _, input := range kind.prompt.inputs {
				desc := input.inputRef()
				if desc.kind == "bound" {
					add(desc.tmpl, false)
				}
			}
		}
		if ck, ok := s.node.kind.(*commandKind); ok {
			if ck.dir != "" {
				add(ck.dir, false)
			}
			if ck.stdin != "" {
				add(ck.stdin, false)
			}
		}
		for _, arg := range s.Argv {
			add(arg, false)
		}
		addArgs := func(args map[string]any) {
			values, err := genericArgs(args)
			if err != nil {
				sr.problems = append(sr.problems, s.node.problem(RuleBuild, "asset arguments: %v", err))
				return
			}
			var walk func(any)
			walk = func(value any) {
				switch v := value.(type) {
				case string:
					add(v, false)
				case []any:
					for _, item := range v {
						walk(item)
					}
				case map[string]any:
					for _, item := range v {
						walk(item)
					}
				}
			}
			walk(values)
		}
		for _, read := range nodeReads(s.node) {
			addArgs(read.Args)
		}
		addEffects := func(effects []Effect) {
			for _, effect := range effects {
				if external, ok := effect.(ExternalEffect); ok {
					addArgs(external.Args)
				}
			}
		}
		for _, use := range s.uses {
			addEffects(use.effects)
		}
		for _, edge := range s.node.edges {
			if edge.when != nil && !s.node.routable(edge) {
				addEffects(edge.effects)
			}
		}
		for _, text := range texts {
			for _, match := range assetReference.FindAllStringSubmatch(text, -1) {
				refs = append(refs, match[1])
			}
		}
		for _, rel := range refs {
			if !seen[rel] {
				seen[rel] = true
				sr.rels = append(sr.rels, rel)
			}
		}
		out = append(out, sr)
	}
	return out
}

// AssetReadFailure records one declared workflow asset or asset root that
// could not be opened or read.
type AssetReadFailure struct {
	Root string
	Rel  string // empty if the root directory itself failed to open
	Err  error
}

// AssetReadError reports that one or more declared workflow assets could not
// be opened or read (for example EPERM in a sandbox or ENOENT after moving
// an external --assets directory). It intentionally does NOT wrap ErrDefChanged.
type AssetReadError struct {
	Failures []AssetReadFailure
}

func (e *AssetReadError) Unwrap() []error {
	if e == nil {
		return nil
	}
	errs := make([]error, 0, len(e.Failures))
	for _, f := range e.Failures {
		if f.Err != nil {
			errs = append(errs, f.Err)
		}
	}
	return errs
}

func (e *AssetReadError) Error() string {
	if e == nil || len(e.Failures) == 0 {
		return "asset read failed"
	}
	f := e.Failures[0]
	target := f.Root
	if f.Rel != "" {
		if target != "" {
			target = filepath.Join(target, f.Rel)
		} else {
			target = f.Rel
		}
	}
	more := ""
	if len(e.Failures) > 1 {
		more = fmt.Sprintf(" (+%d more asset read errors)", len(e.Failures)-1)
	}
	fix := "fix: verify the asset path is readable, or pass --assets <dir>"
	switch {
	case errors.Is(f.Err, fs.ErrPermission):
		fix = "fix: grant read access to this asset directory, or omit --assets to use embedded assets"
	case errors.Is(f.Err, fs.ErrNotExist):
		fix = "fix: restore the missing asset path, or omit --assets to use embedded assets"
	}
	return fmt.Sprintf("asset read failed: %s: %v%s\n%s", target, f.Err, more, fix)
}

type assetReads struct {
	contents      map[string]string
	templateFiles map[*node][]string
	problems      []Problem
	readErrs      []AssetReadFailure
}

// readAssetRefs reads each reference through fsys: a file's content digest,
// recursive directory content digest ("dir-sha256:..."), or "unavailable" with
// a problem. The typed template dependency graph is also available per state
// for state IDs.
func readAssetRefs(root string, refs []stateAssetRefs, fsys assetFS, check bool) assetReads {
	var reads assetReads
	var templates assetFS
	var rawTemplates assetFS
	var recordedTemplateErr map[string]bool
	diskBacked := isDiskBackedAssetFS(fsys)
	loader, _ := fsys.(assetLoader)
	for _, sr := range refs {
		reads.problems = append(reads.problems, sr.problems...)
		if sr.template {
			if templates == nil {
				if fsys == nil {
					templates = failedAssets{err: errors.New("declare Assets(embed.FS)")}
				} else if diskBacked {
					if _, isConfined := fsys.(confinedAssets); isConfined {
						rawTemplates = fsys
					} else {
						var closeRoot func()
						rawTemplates, closeRoot = openTemplateAssets(root)
						defer closeRoot()
					}
					templates = &cachedTemplateAssets{assetFS: rawTemplates, reads: map[string]templateAssetRead{}}
				} else {
					var closeRoot func()
					templates, closeRoot = templateAssetFiles(root, fsys)
					defer closeRoot()
				}
			}
			if diskBacked && !check && root != "" {
				if files, digests, ok := lookupCaptureTemplateCache(sr.node, root, rawTemplates); ok {
					if reads.contents == nil {
						reads.contents = map[string]string{}
					}
					if reads.templateFiles == nil {
						reads.templateFiles = map[*node][]string{}
					}
					reads.templateFiles[sr.node] = slices.Clone(files)
					for _, file := range files {
						reads.contents[file] = digests[file]
					}
					goto readRels
				}
			}
			var t *checkedTemplate
			var err error
			if check {
				if diskBacked && root != "" {
					if cached, ok := lookupCheckedTemplateCache(sr.node, root, rawTemplates); ok {
						t = cached
					}
				}
				if t == nil {
					t, err = loadTemplate(sr.node, templates)
					if err == nil && diskBacked && root != "" {
						storeCheckedTemplateCache(sr.node, root, rawTemplates, t)
					}
				}
			} else {
				t, _, _, err = captureTemplate(sr.node, templates)
			}
			reads.problems = append(reads.problems, templateProblems(sr.path, err)...)
			if reads.contents == nil {
				reads.contents = map[string]string{}
			}
			files := slices.Sorted(maps.Keys(t.sources))
			if reads.templateFiles == nil {
				reads.templateFiles = map[*node][]string{}
			}
			reads.templateFiles[sr.node] = files
			stateDigests := make(map[string]string, len(files))
			for _, file := range files {
				digest := "sha256:" + hashBytes([]byte(t.sources[file]))
				reads.contents[file] = digest
				stateDigests[file] = digest
			}
			if !check && err == nil && diskBacked && root != "" {
				storeCaptureTemplateCache(sr.node, root, rawTemplates, t, stateDigests)
			}
			if cta, ok := templates.(*cachedTemplateAssets); ok {
				for _, name := range slices.Sorted(maps.Keys(cta.reads)) {
					r := cta.reads[name]
					if r.err == nil || recordedTemplateErr[name] {
						continue
					}
					if recordedTemplateErr == nil {
						recordedTemplateErr = map[string]bool{}
					}
					recordedTemplateErr[name] = true
					reads.readErrs = append(reads.readErrs, AssetReadFailure{Root: root, Rel: name, Err: r.err})
				}
				if len(cta.reads) == 0 {
					if fa, ok := cta.assetFS.(failedAssets); ok && !recordedTemplateErr[""] {
						if recordedTemplateErr == nil {
							recordedTemplateErr = map[string]bool{}
						}
						recordedTemplateErr[""] = true
						reads.readErrs = append(reads.readErrs, AssetReadFailure{Root: root, Err: fa.err})
					}
				}
			}
		}
	readRels:
		for _, rel := range sr.rels {
			if _, seen := reads.contents[rel]; seen {
				continue // a typed template's bytes were already read through confinement
			}
			if reads.contents == nil {
				reads.contents = map[string]string{}
			}
			reads.contents[rel] = "unavailable"
			var err error
			var fsReadAttempted bool
			switch {
			case fsys == nil:
				err = fmt.Errorf("declare Assets(embed.FS)")
			case !filepath.IsLocal(rel):
				err = fmt.Errorf("path must stay within the asset root")
			default:
				fsReadAttempted = true
				var info os.FileInfo
				info, err = fsys.Stat(rel)
				if err == nil {
					if info.IsDir() {
						if loader != nil {
							var digest string
							digest, err = hashAssetDir(loader, rel)
							if err == nil {
								reads.contents[rel] = digest
							}
						} else {
							reads.contents[rel] = "directory"
						}
					} else if diskBacked && root != "" {
						sk := statKeyOf(info)
						if digest, ok := lookupAssetDigestCache(root, rel, sk); ok {
							reads.contents[rel] = digest
						} else {
							if h := onAssetReadHook; h != nil {
								h(root, rel)
							}
							var data []byte
							data, err = fsys.ReadFile(rel)
							if err == nil {
								digest = "sha256:" + hashBytes(data)
								reads.contents[rel] = digest
								storeAssetDigestCache(root, rel, sk, digest)
							}
						}
					} else {
						var data []byte
						data, err = fsys.ReadFile(rel)
						if err == nil {
							reads.contents[rel] = "sha256:" + hashBytes(data)
						}
					}
				}
			}
			if err != nil {
				reads.problems = append(reads.problems, sr.node.problem(RuleBuild, "asset %q: %v", rel, err))
				if fsReadAttempted {
					reads.readErrs = append(reads.readErrs, AssetReadFailure{Root: root, Rel: rel, Err: err})
				}
			}
		}
	}
	return reads
}

func ruleAssets(c *lintCtx) []Problem {
	return ruleAssetsAt(c, "")
}

func ruleAssetsAt(c *lintCtx, overrideDir string) []Problem {
	bundle := effectiveAssetBundle(c.d, c.ancestors)
	rootDef := c.d
	if len(c.ancestors) > 0 {
		rootDef = c.ancestors[0]
	}
	scopedOverride := overrideDirForBundle(rootDef, bundle, overrideDir)
	var problems []Problem
	loader, _ := effectiveAssetLoader(bundle, scopedOverride)
	for _, s := range c.states {
		if k, ok := s.node.kind.(*agentKind); ok {
			problems = append(problems, lintSealedPromptHandles(s.node, k.prompt, bundle, loader)...)
			for _, in := range k.prompt.inputs {
				desc := in.inputRef()
				if !desc.assetBound {
					continue
				}
				problems = append(problems, lintSealedBoundAsset(s.node, desc, bundle, loader)...)
			}
		}
	}
	_, readProblems := assetContents(bundle, scopedOverride, c.states)
	problems = append(problems, readProblems...)
	for _, p := range c.d.params {
		if strings.EqualFold(p.name, "assets") {
			problems = append(problems, Problem{Rule: RuleBuild, Msg: "assets is an engine binding, not a run parameter"})
		}
		if strings.EqualFold(p.name, scratchName) {
			problems = append(problems, Problem{Rule: RuleBuild, Msg: "scratch is an engine binding, not a run parameter"})
		}
	}
	return problems
}

func lintSealedPromptHandles(n *node, p Prompt, bundle *assetBundle, loader assetLoader) []Problem {
	var out []Problem
	checkHandle := func(kind string, f AssetFile) {
		if f.b == nil || f.rel == "" {
			out = append(out, n.problem(RuleBuild, "%s requires a non-zero AssetFile from Def.Assets", kind))
			return
		}
		if bundle != nil && f.b != bundle {
			out = append(out, n.problem(RuleBuild, "%s asset %q belongs to a different AssetSet than definition %s", kind, f.rel, n.def.name))
			return
		}
		if loader != nil && p.template == nil {
			info, err := loader.Stat(f.rel)
			if err == nil && info.IsDir() {
				out = append(out, n.problem(RuleBuild, "%s asset %q is a directory, not a regular file", kind, f.rel))
			}
		}
	}
	if p.asset != nil {
		kind := "PromptFile"
		if p.template != nil {
			kind = "PromptTemplate"
			if p.item != nil {
				kind = "PromptTemplateFor"
			}
		}
		checkHandle(kind, *p.asset)
	}
	for _, cand := range p.assetCands {
		checkHandle("PromptFor", cand)
	}
	return out
}

func lintSealedBoundAsset(n *node, desc inputDesc, bundle *assetBundle, loader assetLoader) []Problem {
	kind := "BoundAssetFile"
	if desc.assetWantDir {
		kind = "BoundAssetDir"
	}
	if desc.assetBundle == nil || desc.assetRel == "" {
		return []Problem{n.problem(RuleBuild, "%s %q requires a non-zero handle from Def.Assets", kind, desc.name)}
	}
	if bundle != nil && desc.assetBundle != bundle {
		return []Problem{n.problem(RuleBuild, "%s %q asset %q belongs to a different AssetSet than definition %s", kind, desc.name, desc.assetRel, n.def.name)}
	}
	if loader == nil {
		return nil
	}
	info, err := loader.Stat(desc.assetRel)
	if err != nil {
		return nil // reported by readAssetRefs
	}
	if desc.assetWantDir && !info.IsDir() {
		return []Problem{n.problem(RuleBuild, "%s %q asset %q is not a directory", kind, desc.name, desc.assetRel)}
	}
	if !desc.assetWantDir && info.IsDir() {
		return []Problem{n.problem(RuleBuild, "%s %q asset %q is a directory, not a regular file", kind, desc.name, desc.assetRel)}
	}
	return nil
}

// lintServedAssets checks the definition with an optional explicit --assets
// override directory without mutating the shared definition.
func (d *Def) lintServedAssets(overrideDir string) []Problem {
	selected := append([]rule(nil), rules...)
	selected[0] = func(c *lintCtx) []Problem {
		return ruleAssetsAt(c, overrideDir)
	}
	return append(lintDef(d, "", map[*Def]bool{}, selected, true), lintDef(d, "", map[*Def]bool{}, servedRules, false)...)
}

// assetProblems checks every asset d's states read using d's embedded AssetSet
// or the explicit overrideDir.
func assetProblems(d *Def, overrideDir string) []Problem {
	var out []Problem
	rootView := inspectStructure(d)
	layout := viewBundleLayout(rootView)
	var walk func(DefView)
	walk = func(v DefView) {
		_, problems := assetContents(v.assetBundle, layout.overrideFor(v.assetBundle, overrideDir), v.States)
		out = append(out, problems...)
		for _, child := range v.Children {
			walk(child)
		}
	}
	walk(rootView)
	return out
}
