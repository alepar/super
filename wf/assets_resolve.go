package wf

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/alepar/super/internal/safefs"
)

// Assets resolves shipped workflow files for an extra verb (MainConfig.Extra):
// explicit --assets <dir> (warning mode), else the run's recorded external
// override (if any), else the definition's compile-time embedded AssetSet.
type Assets struct {
	Root     string            // external --assets dir when overridden; "" when embedded
	Roots    map[string]string // per-definition external roots when overridden; nil when embedded
	Run      RunID             // the run whose journal was read; "" when none was found
	Embedded bool              // true when backed by the binary's compile-time embedded AssetSet

	def    *Def
	loader assetLoader
}

// ResolveAssets takes --assets, --state-dir, --run-id and --workspace out of
// args (the rest is the verb's own) and resolves the workflow's assets:
//   - --assets <dir>, when given: explicit disk override (warning mode);
//   - else the run (--run-id, else <state-dir>/run-id, else the sole run under
//     <state-dir>/runs): its recorded external override if AssetSourceExternal,
//     else the definition's embedded AssetSet;
//   - else the definition's embedded AssetSet.
func ResolveAssets(cfg MainConfig, args []string) (Assets, []string, error) {
	c := &cli{cfg: cfg}
	rest, stateDir, runID, err := c.splitCommon(args)
	if err != nil {
		return Assets{}, nil, err
	}
	var run RunID
	if runID != "" {
		if run, err = ParseRunID(runID); err != nil {
			return Assets{}, nil, err
		}
	}
	a, err := c.resolveAssets(stateDir, run)
	if err != nil {
		return Assets{}, nil, err
	}
	if a.loader == nil {
		return Assets{}, nil, errors.New("no assets: the definition declares no Assets(embed.FS); pass --assets <dir>")
	}
	return a, rest, nil
}

func (c *cli) resolveAssets(stateDir string, run RunID) (Assets, error) {
	if c.assets != "" {
		d, err := c.cfg.assetsDef("")
		if err != nil {
			return Assets{}, err
		}
		return externalResolvedAssets(d, "", c.assets), nil
	}
	if run == "" {
		var err error
		if run, err = selectRun(stateDir); err != nil {
			return Assets{}, err
		}
	}
	if run == "" {
		d, err := c.cfg.assetsDef("")
		if err != nil {
			return Assets{}, err
		}
		loader, _ := effectiveAssetLoader(d.assetBundle, "")
		return Assets{Embedded: loader != nil, def: d, loader: loader}, nil
	}
	recs, err := rootedFileJournal(stateDir, c.workspace).(committedReader).ReadCommitted(run)
	if err == nil && len(recs) == 0 {
		err = errors.New("no journal")
	}
	if err != nil {
		return Assets{}, fmt.Errorf("run %s: %w; pass --run-id or --assets", run, err)
	}
	var started *RunStartedData
	for _, r := range recs {
		switch r.Kind {
		case JournalRunStarted:
			var s RunStartedData
			if err := json.Unmarshal(r.Data, &s); err != nil {
				return Assets{}, fmt.Errorf("run %s: %w", run, err)
			}
			started = &s
		case JournalMigrated:
			var m MigratedData
			if err := json.Unmarshal(r.Data, &m); err != nil || started == nil {
				return Assets{}, fmt.Errorf("run %s: unreadable migration: %v", run, err)
			}
			if m.AssetSource != "" {
				started.AssetSource = m.AssetSource
			}
			if m.AssetSource == AssetSourceEmbedded {
				started.Assets = ""
				started.AssetRoots = nil
			} else if m.Assets != "" {
				started.Assets = m.Assets
			}
		}
	}
	if started == nil {
		return Assets{}, fmt.Errorf("run %s: its journal has no run_started", run)
	}
	d, err := c.cfg.assetsDef(started.Def)
	if err != nil {
		return Assets{}, err
	}
	if started.AssetSource == AssetSourceExternal && started.Assets != "" {
		return externalResolvedAssets(d, run, started.Assets), nil
	}
	loader, _ := effectiveAssetLoader(d.assetBundle, "")
	return Assets{Run: run, Embedded: loader != nil, def: d, loader: loader}, nil
}

func externalResolvedAssets(d *Def, run RunID, overrideDir string) Assets {
	layout := defBundleLayout(d)
	rootDir := layout.overrideFor(d.assetBundle, overrideDir)
	roots := map[string]string{d.name: rootDir}
	for _, slot := range layout.slots {
		if slot.bundle != nil && slot.bundle.def != nil {
			roots[slot.bundle.def.name] = layout.overrideFor(slot.bundle, overrideDir)
		}
	}
	return Assets{
		Root:     rootDir,
		Roots:    roots,
		Run:      run,
		Embedded: false,
		def:      d,
		loader:   diskOverrideLoader{dir: rootDir},
	}
}

// assetsDef is the registered definition named name, else, for "", the first
// registration (the one a named binary's `run` starts by default).
func (cfg MainConfig) assetsDef(name string) (*Def, error) {
	for _, r := range cfg.Defs {
		if name == "" || r.Def.name == name {
			return r.Def, nil
		}
	}
	if name == "" {
		return nil, errors.New("no definition is registered")
	}
	return nil, fmt.Errorf("the run's definition %s is not registered in this binary", name)
}

// selectRun is the run a driving verb resolves without --run-id: the one
// <state-dir>/run-id names (it must have a journal), else the only run under
// <state-dir>/runs, else "" when there is none. Several runs and no pointer
// is an error, as it is for the driving verbs; so is any discovery error but
// a missing pointer or runs directory.
func selectRun(stateDir string) (RunID, error) {
	raw, err := safefs.ReadFileNoFollow(stateDir, filepath.Join(stateDir, runIDFile))
	switch {
	case err == nil:
		if id := strings.TrimSpace(string(raw)); id != "" {
			if _, err := os.Stat(filepath.Join(stateDir, "runs", id)); err != nil {
				return "", fmt.Errorf("%s names run %s, which has no journal in %s; pass --run-id or --assets", runIDFile, id, stateDir)
			}
			return ParseRunID(id)
		}
	case !errors.Is(err, fs.ErrNotExist):
		return "", fmt.Errorf("reading %s: %w; pass --run-id or --assets", runIDFile, err)
	}
	entries, err := os.ReadDir(filepath.Join(stateDir, "runs"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("listing the runs in %s: %w; pass --run-id or --assets", stateDir, err)
	}
	var runs []string
	for _, e := range entries {
		if e.IsDir() {
			runs = append(runs, e.Name())
		}
	}
	switch len(runs) {
	case 0:
		return "", nil
	case 1:
		return ParseRunID(runs[0])
	}
	return "", fmt.Errorf("several runs in %s (%s); pass --run-id or --assets", stateDir, strings.Join(runs, ", "))
}

// Read returns the bytes of asset rel from the embedded AssetSet or confined
// --assets override directory.
func (a Assets) Read(rel string) ([]byte, error) {
	if !filepath.IsLocal(rel) {
		return nil, fmt.Errorf("asset %q: the path must stay within the asset root", rel)
	}
	if a.loader == nil {
		return nil, errors.New("no assets: the definition declares no Assets(embed.FS)")
	}
	data, err := a.loader.ReadFile(rel)
	if err != nil {
		if errors.Is(err, fs.ErrPermission) || errors.Is(err, fs.ErrNotExist) {
			return nil, &AssetReadError{Failures: []AssetReadFailure{{Root: a.Root, Rel: rel, Err: err}}}
		}
		return nil, fmt.Errorf("asset %q: %w", rel, err)
	}
	return data, nil
}

// Materialize writes Read's bytes to a new private file (mode 0500, in the
// system temporary directory) and returns its path, for a verb that must hand
// a path to a program. The caller removes the file.
func (a Assets) Materialize(rel string) (string, error) {
	data, err := a.Read(rel)
	if err != nil {
		return "", err
	}
	f, err := os.CreateTemp("", "wf-asset-*-"+filepath.Base(rel))
	if err != nil {
		return "", err
	}
	_, werr := f.Write(data)
	cerr := f.Close()
	if err := errors.Join(werr, cerr); err != nil {
		os.Remove(f.Name())
		return "", err
	}
	if err := os.Chmod(f.Name(), 0o500); err != nil {
		os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

// readConfined reads the regular file name under root; root refuses a path
// or link that leaves it.
func readConfined(root *os.Root, name string) ([]byte, error) {
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	return io.ReadAll(f)
}

// confinedAssets reads assets through an os.Root.
type confinedAssets struct{ r *os.Root }

func (c confinedAssets) Stat(name string) (os.FileInfo, error) { return c.r.Stat(name) }
func (c confinedAssets) ReadFile(name string) ([]byte, error)  { return readConfined(c.r, name) }

// failedAssets is a root that could not be opened: every read fails.
type failedAssets struct{ err error }

func (f failedAssets) Stat(string) (os.FileInfo, error) { return nil, f.err }
func (f failedAssets) ReadFile(string) ([]byte, error)  { return nil, f.err }
