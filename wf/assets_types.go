package wf

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"

	"github.com/alepar/super/internal/raw"
	"github.com/alepar/super/prompttmpl"
)

// AssetSourceKind records whether a run's workflow assets came from the
// binary's compile-time embedded AssetSet or an explicit CLI --assets override.
type AssetSourceKind string

const (
	// AssetSourceEmbedded marks a run reading assets compiled into the binary.
	AssetSourceEmbedded AssetSourceKind = "embedded"
	// AssetSourceExternal marks a run overriding embedded assets with an
	// explicit CLI --assets directory (warning mode).
	AssetSourceExternal AssetSourceKind = "external"
)

// stringConstant is an unexported named string used strictly in function and
// method parameters (following google/safehtml and google/go-safeweb/safesql).
//
// Why it exists: Go allows untyped string constants (string literals and
// untyped const expressions) to be passed where stringConstant is expected,
// while rejecting ordinary runtime string variables at compile time.
//
// What it protects against: accidentally reading a prompt from an external
// checkout (os.ReadFile), an environment variable (os.Getenv), or dynamic
// string formatting (fmt.Sprintf) and passing it to wf.PromptText.
//
// Escape hatches: tests constructing dynamic inline prompts use
// wftest.PromptText; operators iterating on prompt wording without rebuilding
// use `<bin> assets extract --out <dir>` and CLI `--assets <dir>` (warning mode).
type stringConstant string

// assetLoader is the unexported filesystem abstraction behind AssetSet and
// CLI --assets overrides. Only package wf implements it:
//   - embeddedAssetLoader: compile-time embed.FS (+ optional fs.Sub)
//   - diskOverrideLoader:  confined os.OpenRoot, created only for CLI --assets
//   - memAssetLoader:      in-memory fs.FS, created only for wftest via internal/raw
type assetLoader interface {
	assetFS
	ReadDir(name string) ([]fs.DirEntry, error)
	WalkFiles(fn func(rel string, data []byte) error) error
	Source() AssetSourceKind
	RootDir() string
}

type embeddedAssetLoader struct {
	fsys fs.FS
}

func (e embeddedAssetLoader) Stat(name string) (os.FileInfo, error) {
	if !fs.ValidPath(name) {
		return nil, fmt.Errorf("path must stay within the asset root")
	}
	return fs.Stat(e.fsys, name)
}

func (e embeddedAssetLoader) ReadFile(name string) ([]byte, error) {
	if !fs.ValidPath(name) {
		return nil, fmt.Errorf("path must stay within the asset root")
	}
	info, err := fs.Stat(e.fsys, name)
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, errors.New("not a regular file")
	}
	return fs.ReadFile(e.fsys, name)
}

func (e embeddedAssetLoader) ReadDir(name string) ([]fs.DirEntry, error) {
	if !fs.ValidPath(name) {
		return nil, fmt.Errorf("path must stay within the asset root")
	}
	return fs.ReadDir(e.fsys, name)
}

func (e embeddedAssetLoader) WalkFiles(fn func(rel string, data []byte) error) error {
	return fs.WalkDir(e.fsys, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		data, err := fs.ReadFile(e.fsys, p)
		if err != nil {
			return err
		}
		return fn(p, data)
	})
}

func (embeddedAssetLoader) Source() AssetSourceKind { return AssetSourceEmbedded }
func (embeddedAssetLoader) RootDir() string         { return "" }

type diskOverrideLoader struct {
	dir string
}

func (d diskOverrideLoader) Stat(name string) (os.FileInfo, error) {
	if !fs.ValidPath(name) {
		return nil, fmt.Errorf("path must stay within the asset root")
	}
	r, err := os.OpenRoot(d.dir)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return r.Stat(name)
}

func (d diskOverrideLoader) ReadFile(name string) ([]byte, error) {
	if !fs.ValidPath(name) {
		return nil, fmt.Errorf("path must stay within the asset root")
	}
	r, err := os.OpenRoot(d.dir)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return readConfined(r, name)
}

func (d diskOverrideLoader) ReadDir(name string) ([]fs.DirEntry, error) {
	if !fs.ValidPath(name) {
		return nil, fmt.Errorf("path must stay within the asset root")
	}
	r, err := os.OpenRoot(d.dir)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	f, err := r.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	entries, err := f.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int {
		if a.Name() < b.Name() {
			return -1
		}
		if a.Name() > b.Name() {
			return 1
		}
		return 0
	})
	return entries, nil
}

func (d diskOverrideLoader) WalkFiles(fn func(rel string, data []byte) error) error {
	r, err := os.OpenRoot(d.dir)
	if err != nil {
		return err
	}
	defer r.Close()
	return walkConfinedRoot(r, ".", fn)
}

func (diskOverrideLoader) Source() AssetSourceKind { return AssetSourceExternal }
func (d diskOverrideLoader) RootDir() string       { return d.dir }

func walkConfinedRoot(r *os.Root, dir string, fn func(rel string, data []byte) error) error {
	f, err := r.Open(dir)
	if err != nil {
		return err
	}
	entries, err := f.ReadDir(-1)
	f.Close()
	if err != nil {
		return err
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int {
		if a.Name() < b.Name() {
			return -1
		}
		if a.Name() > b.Name() {
			return 1
		}
		return 0
	})
	for _, entry := range entries {
		rel := entry.Name()
		if dir != "." {
			rel = path.Join(dir, rel)
		}
		info, err := r.Stat(rel)
		if err != nil {
			return err
		}
		if info.IsDir() {
			if err := walkConfinedRoot(r, rel, fn); err != nil {
				return err
			}
			continue
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("asset %q: not a regular file", rel)
		}
		data, err := readConfined(r, rel)
		if err != nil {
			return err
		}
		if err := fn(rel, data); err != nil {
			return err
		}
	}
	return nil
}

// assetBundle holds the definition-scoped asset loader and any deferred
// construction error surfaced by Def.Lint(). Pointer identity distinguishes
// distinct AssetSets even when AssetSet values are copied.
type assetBundle struct {
	def    *Def
	loader assetLoader
	err    error
}

// AssetSet is an opaque handle to a definition's compile-time embedded assets,
// returned by (*Def).Assets(embed.FS, ...).
//
// Why it exists: taking concrete embed.FS and returning a concrete struct with
// unexported fields (rather than an exported interface or raw fs.FS) prevents
// callers from supplying os.DirFS, arbitrary fs.FS implementations, or forged
// struct-embedded interfaces. Workflow code hands its embed.FS to the engine
// once; at runtime the engine transparently swaps in a confined disk loader
// when the operator passes CLI --assets <dir> in warning mode.
//
// What it protects against: workflow binaries depending on an external source
// checkout or mutable skills directory at runtime.
//
// Escape hatches: tests without //go:embed use wftest.MemAssets; operators
// iterating on assets without rebuilding use `<bin> assets extract --out <dir>`
// and CLI `--assets <dir>` (warning mode).
type AssetSet struct {
	b *assetBundle
}

// AssetFile is an opaque handle to a regular file inside a definition's
// AssetSet, obtained via AssetSet.File.
//
// Why it exists: PromptTemplate, PromptTemplateFor, PromptFile, PromptFor, and
// BoundAssetFile accept AssetFile instead of plain path strings so every
// file-backed prompt or asset reference is statically tied to an embedded
// AssetSet.
//
// What it protects against: accidentally loading prompt templates or prompt
// files from an external checkout, environment variable, or unpinned workspace
// path.
type AssetFile struct {
	b       *assetBundle
	rel     string
	pointer string
}

// AssetDir is an opaque handle to a directory inside a definition's AssetSet,
// obtained via AssetSet.Dir.
//
// Why it exists: BoundAssetDir accepts AssetDir instead of a plain path string
// so embedded asset directories (such as prompt profile/card directories) are
// statically tied to the binary's AssetSet, recursively content-hashed for
// per-state rewind identity, and lazily materialized inside the run directory
// when needed by a child agent or subprocess.
//
// What it protects against: binding external checkout or home-directory paths
// into agent prompts and missing content changes inside referenced directories.
type AssetDir struct {
	b   *assetBundle
	rel string
}

// Assets binds compile-time embedded assets to d and returns an opaque
// AssetSet handle. Pass an optional single sub-directory (e.g. "skills") to
// root the AssetSet at that subtree via fs.Sub. Children inherit their
// parent's AssetSet unless they declare their own.
//
// Workflow code never chooses between embedded and disk assets: the engine
// serves embedded assets by default and transparently switches to a confined
// disk loader in warning mode when CLI --assets <dir> is provided.
func (d *Def) Assets(fsys embed.FS, sub ...string) AssetSet {
	return d.bindAssets(fsys, sub...)
}

func (d *Def) bindAssets(fsys fs.FS, sub ...string) AssetSet {
	b := &assetBundle{def: d}
	if d.assetBundle != nil {
		b.err = errors.New("Assets declared more than once on the same definition")
		d.misuse("Assets: declared more than once on " + d.name)
		return AssetSet{b: b}
	}
	target := fsys
	switch len(sub) {
	case 0:
	case 1:
		if sub[0] != "" {
			if !fs.ValidPath(sub[0]) {
				b.err = fmt.Errorf("Assets sub-path %q must be a clean relative path", sub[0])
				d.misuse(b.err.Error())
			} else {
				subfs, err := fs.Sub(fsys, sub[0])
				if err != nil {
					b.err = fmt.Errorf("Assets sub-path %q: %w", sub[0], err)
					d.misuse(b.err.Error())
				} else {
					target = subfs
				}
			}
		}
	default:
		b.err = fmt.Errorf("Assets accepts at most one sub-path, got %d", len(sub))
		d.misuse(b.err.Error())
	}
	if b.err == nil {
		b.loader = embeddedAssetLoader{fsys: target}
	}
	d.assetBundle = b
	return AssetSet{b: b}
}

// File returns a sealed AssetFile reference to rel inside a.
func (a AssetSet) File(rel string) AssetFile {
	return AssetFile{b: a.b, rel: rel}
}

// Dir returns a sealed AssetDir reference to rel inside a.
func (a AssetSet) Dir(rel string) AssetDir {
	return AssetDir{b: a.b, rel: rel}
}

// JSONPointer returns a copy of f addressing a string value inside a JSON
// asset using an RFC 6901 pointer (for example "/prompt").
func (f AssetFile) JSONPointer(ptr string) AssetFile {
	f.pointer = ptr
	return f
}

// Ref returns the canonical "{assets}/<rel>" token for passing an embedded
// asset path to shell.Run or wf.NewCommand.
func (f AssetFile) Ref() string {
	if f.rel == "" {
		return ""
	}
	return "{assets}/" + f.rel
}

// Ref returns the canonical "{assets}/<rel>" token for passing an embedded
// directory path to shell.Run or wf.NewCommand.
func (d AssetDir) Ref() string {
	if d.rel == "" {
		return ""
	}
	return "{assets}/" + d.rel
}

func (f AssetFile) promptRef() string {
	if f.rel == "" {
		return ""
	}
	if f.pointer != "" {
		return "{assets}/" + f.rel + "#" + f.pointer
	}
	return "{assets}/" + f.rel
}

// BoundAssetFile binds a sealed AssetFile as a typed Path input for a
// PromptTemplate (resolving to the engine-materialized path under the run
// directory, or to the explicit --assets directory in warning mode).
func BoundAssetFile(name string, file AssetFile) Input {
	return qualifiedTemplateInput{
		base: Bound(name, file.Ref()),
		edit: func(d *inputDesc) {
			d.typed.boundKind = prompttmpl.Path
			d.assetBound = true
			d.assetBundle = file.b
			d.assetRel = file.rel
			d.assetWantDir = false
		},
	}
}

// BoundAssetDir binds a sealed AssetDir as a typed Path input for a
// PromptTemplate (resolving to the engine-materialized directory under the run
// directory, or to the explicit --assets directory in warning mode).
func BoundAssetDir(name string, dir AssetDir) Input {
	return qualifiedTemplateInput{
		base: Bound(name, dir.Ref()),
		edit: func(d *inputDesc) {
			d.typed.boundKind = prompttmpl.Path
			d.assetBound = true
			d.assetBundle = dir.b
			d.assetRel = dir.rel
			d.assetWantDir = true
		},
	}
}

func init() {
	raw.WithAssets = func(d *Def, fsys fs.FS) AssetSet {
		return d.bindAssets(fsys)
	}
	raw.PromptText = func(template string, inputs ...Input) Prompt {
		return Prompt{text: template, inputs: inputs}
	}
}

// effectiveAssetBundle returns d's own assetBundle, or the nearest ancestor's.
func effectiveAssetBundle(d *Def, ancestors []*Def) *assetBundle {
	if d != nil && d.assetBundle != nil {
		return d.assetBundle
	}
	for i := len(ancestors) - 1; i >= 0; i-- {
		if ancestors[i] != nil && ancestors[i].assetBundle != nil {
			return ancestors[i].assetBundle
		}
	}
	return nil
}

// bundleSlot maps one distinct *assetBundle in a definition tree to its
// deterministic subdirectory under an extracted or --assets override directory.
// Single-bundle definitions use subDir == "" (flat layout); multi-bundle
// definitions isolate every bundle under its own sanitized subdirectory so
// identical relative asset names or colliding child definition names never
// overwrite or shadow one another.
type bundleSlot struct {
	bundle *assetBundle
	subDir string
}

type bundleLayout struct {
	slots []bundleSlot
	byPtr map[*assetBundle]string
}

func defBundleLayout(d *Def) bundleLayout {
	if d == nil {
		return bundleLayout{}
	}
	return viewBundleLayout(inspectStructure(d))
}

func viewBundleLayout(v DefView) bundleLayout {
	var raw []*assetBundle
	seen := map[*assetBundle]bool{}
	var walk func(cur DefView)
	walk = func(cur DefView) {
		if cur.assetBundle != nil && !seen[cur.assetBundle] {
			seen[cur.assetBundle] = true
			raw = append(raw, cur.assetBundle)
		}
		for _, ch := range cur.Children {
			walk(ch)
		}
	}
	walk(v)
	if len(raw) == 0 {
		return bundleLayout{}
	}
	layout := bundleLayout{
		slots: make([]bundleSlot, len(raw)),
		byPtr: make(map[*assetBundle]string, len(raw)),
	}
	if len(raw) == 1 {
		layout.slots[0] = bundleSlot{bundle: raw[0], subDir: ""}
		layout.byPtr[raw[0]] = ""
		return layout
	}
	used := map[string]int{}
	taken := map[string]bool{}
	for i, b := range raw {
		name := ""
		if b.def != nil {
			name = b.def.name
		}
		base := sanitizeBundleDirName(name)
		used[base]++
		sub := base
		if used[base] > 1 || taken[sub] {
			for n := max(2, used[base]); ; n++ {
				cand := fmt.Sprintf("%s~%d", base, n)
				if !taken[cand] {
					sub = cand
					used[base] = n
					break
				}
			}
		}
		taken[sub] = true
		layout.slots[i] = bundleSlot{bundle: b, subDir: sub}
		layout.byPtr[b] = sub
	}
	return layout
}

func sanitizeBundleDirName(name string) string {
	clean := make([]byte, 0, len(name))
	modified := false
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			clean = append(clean, c)
		} else {
			clean = append(clean, '_')
			modified = true
		}
	}
	s := string(clean)
	if s == "" || s == "." || s == ".." {
		s = "bundle"
		modified = true
	}
	if modified {
		sum := sha256.Sum256([]byte(name))
		s = s + "-" + hex.EncodeToString(sum[:4])
	}
	return s
}

func (l bundleLayout) overrideFor(b *assetBundle, overrideDir string) string {
	if overrideDir == "" {
		return ""
	}
	abs := effectiveAssetsDir(overrideDir)
	if b == nil || len(l.slots) <= 1 {
		return abs
	}
	if sub, ok := l.byPtr[b]; ok && sub != "" {
		return filepath.Join(abs, sub)
	}
	return abs
}

func overrideDirForBundle(root *Def, b *assetBundle, overrideDir string) string {
	if overrideDir == "" {
		return ""
	}
	if root == nil || b == nil {
		return effectiveAssetsDir(overrideDir)
	}
	return defBundleLayout(root).overrideFor(b, overrideDir)
}

// effectiveAssetLoader selects the loader for a definition: explicit CLI
// --assets override wins (warning mode), otherwise the definition's embedded
// AssetSet loader.
func effectiveAssetLoader(b *assetBundle, overrideDir string) (assetLoader, string) {
	if overrideDir != "" {
		abs := effectiveAssetsDir(overrideDir)
		return diskOverrideLoader{dir: abs}, abs
	}
	if b == nil {
		return nil, ""
	}
	if b.err != nil {
		return failedLoader{err: b.err}, ""
	}
	return b.loader, ""
}

type failedLoader struct{ err error }

func (f failedLoader) Stat(string) (os.FileInfo, error)           { return nil, f.err }
func (f failedLoader) ReadFile(string) ([]byte, error)            { return nil, f.err }
func (f failedLoader) ReadDir(string) ([]fs.DirEntry, error)      { return nil, f.err }
func (f failedLoader) WalkFiles(func(string, []byte) error) error { return f.err }
func (failedLoader) Source() AssetSourceKind                      { return AssetSourceEmbedded }
func (failedLoader) RootDir() string                              { return "" }

func effectiveAssetsDir(dir string) string {
	if dir == "" {
		return ""
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return dir
	}
	return abs
}

// hashAssetDir computes a deterministic recursive content digest over all
// regular files under rel in loader ("dir-sha256:<64hex>").
func hashAssetDir(loader assetLoader, rel string) (string, error) {
	type entry struct {
		path   string
		digest string
	}
	var files []entry
	var walk func(cur string) error
	walk = func(cur string) error {
		entries, err := loader.ReadDir(cur)
		if err != nil {
			return err
		}
		slices.SortFunc(entries, func(a, b fs.DirEntry) int {
			if a.Name() < b.Name() {
				return -1
			}
			if a.Name() > b.Name() {
				return 1
			}
			return 0
		})
		for _, de := range entries {
			child := path.Join(cur, de.Name())
			info, err := loader.Stat(child)
			if err != nil {
				return err
			}
			if info.IsDir() {
				if err := walk(child); err != nil {
					return err
				}
				continue
			}
			data, err := loader.ReadFile(child)
			if err != nil {
				return err
			}
			files = append(files, entry{path: child, digest: hashBytes(data)})
		}
		return nil
	}
	if err := walk(rel); err != nil {
		return "", err
	}
	h := sha256.New()
	for _, f := range files {
		_, _ = io.WriteString(h, f.path)
		_, _ = h.Write([]byte{0})
		_, _ = io.WriteString(h, f.digest)
		_, _ = h.Write([]byte{'\n'})
	}
	return "dir-sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

// materializeEmbeddedAssets lazily materializes the non-template {assets}/...
// files and directories referenced by v into <runDir>/assets/<digest>/ (0500
// files, 0700 dirs) using an atomic temp-dir rename.
func materializeEmbeddedAssets(runDir string, v DefView, loader assetLoader) (string, error) {
	if runDir == "" {
		return "", errors.New("{assets} materialization requires the engine's RunDir option, which is unset")
	}
	if loader == nil {
		return "", errors.New("definition declares no Assets(embed.FS)")
	}
	var refs []stateAssetRefs
	var collectRefs func(cur DefView)
	collectRefs = func(cur DefView) {
		refs = append(refs, assetRefs(cur.States)...)
		for _, ch := range cur.Children {
			if ch.assetBundle == v.assetBundle {
				collectRefs(ch)
			}
		}
	}
	collectRefs(v)
	type fileItem struct {
		rel  string
		data []byte
	}
	var items []fileItem
	seen := map[string]bool{}
	var collectDir func(dir string) error
	collectDir = func(dir string) error {
		entries, err := loader.ReadDir(dir)
		if err != nil {
			return err
		}
		slices.SortFunc(entries, func(a, b fs.DirEntry) int {
			if a.Name() < b.Name() {
				return -1
			}
			if a.Name() > b.Name() {
				return 1
			}
			return 0
		})
		for _, de := range entries {
			child := path.Join(dir, de.Name())
			info, err := loader.Stat(child)
			if err != nil {
				return err
			}
			if info.IsDir() {
				if err := collectDir(child); err != nil {
					return err
				}
				continue
			}
			if seen[child] {
				continue
			}
			seen[child] = true
			data, err := loader.ReadFile(child)
			if err != nil {
				return err
			}
			items = append(items, fileItem{rel: child, data: data})
		}
		return nil
	}
	for _, sr := range refs {
		for _, rel := range sr.rels {
			if seen[rel] || !fs.ValidPath(rel) {
				continue
			}
			info, err := loader.Stat(rel)
			if err != nil {
				return "", &AssetReadError{Failures: []AssetReadFailure{{Rel: rel, Err: err}}}
			}
			if info.IsDir() {
				if err := collectDir(rel); err != nil {
					return "", &AssetReadError{Failures: []AssetReadFailure{{Rel: rel, Err: err}}}
				}
				continue
			}
			seen[rel] = true
			data, err := loader.ReadFile(rel)
			if err != nil {
				return "", &AssetReadError{Failures: []AssetReadFailure{{Rel: rel, Err: err}}}
			}
			items = append(items, fileItem{rel: rel, data: data})
		}
	}
	slices.SortFunc(items, func(a, b fileItem) int {
		if a.rel < b.rel {
			return -1
		}
		if a.rel > b.rel {
			return 1
		}
		return 0
	})
	h := sha256.New()
	for _, item := range items {
		_, _ = io.WriteString(h, item.rel)
		_, _ = h.Write([]byte{0})
		_, _ = io.WriteString(h, hashBytes(item.data))
		_, _ = h.Write([]byte{'\n'})
	}
	digest := hex.EncodeToString(h.Sum(nil))[:16]
	baseDir := filepath.Join(runDir, "assets")
	if err := os.MkdirAll(baseDir, 0o700); err != nil {
		return "", err
	}
	target := filepath.Join(baseDir, digest)
	if info, err := os.Stat(target); err == nil && info.IsDir() {
		abs, err := filepath.Abs(target)
		if err != nil {
			return target, nil
		}
		return abs, nil
	}
	tmpDir, err := os.MkdirTemp(baseDir, ".tmp-*")
	if err != nil {
		return "", err
	}
	ok := false
	defer func() {
		if !ok {
			_ = os.RemoveAll(tmpDir)
		}
	}()
	for _, item := range items {
		dest := filepath.Join(tmpDir, filepath.FromSlash(item.rel))
		if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
			return "", err
		}
		if err := os.WriteFile(dest, item.data, 0o500); err != nil {
			return "", err
		}
	}
	if err := os.Chmod(tmpDir, 0o700); err != nil {
		return "", err
	}
	if err := os.Rename(tmpDir, target); err != nil {
		if info, serr := os.Stat(target); serr == nil && info.IsDir() {
			abs, err := filepath.Abs(target)
			if err != nil {
				return target, nil
			}
			return abs, nil
		}
		return "", err
	}
	ok = true
	abs, err := filepath.Abs(target)
	if err != nil {
		return target, nil
	}
	return abs, nil
}
