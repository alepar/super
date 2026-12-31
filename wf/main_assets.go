package wf

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"

	"github.com/alepar/super/internal/safefs"
	"github.com/alepar/super/sink"
)

func init() {
	Subcommands = append(Subcommands, Subcommand{
		Name:    "assets",
		Flags:   []string{"extract", "--def name", "--out dir", "--force"},
		Summary: "extract embedded workflow assets to disk for local iteration with --assets <dir>",
		handle:  assetsCommand,
	})
}

func (c *cli) warnExternalAssets(dir string) {
	if dir == "" || c.stderr == nil {
		return
	}
	fmt.Fprintf(c.stderr, "warning: using external disk assets from %s (overriding embedded assets; edits are not hash-pinned)\n", dir)
}

func assetsCommand(c *cli, row Subcommand, args []string) int {
	if len(args) == 0 || wantsHelp(args[:1]) {
		c.assetsUsage()
		return exitOK
	}
	if args[0] != "extract" {
		return c.failf(exitUsage, "assets: unknown subcommand %q (expected extract)", args[0])
	}
	fs := flag.NewFlagSet("assets extract", flag.ContinueOnError)
	fs.SetOutput(c.stderr)
	defName := fs.String("def", "", "registered definition name (default: primary definition)")
	outDir := fs.String("out", "", "destination directory to write extracted assets into")
	force := fs.Bool("force", false, "overwrite targeted output files inside an existing directory (preserving other files)")
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if fs.NArg() > 0 {
		return c.failf(exitUsage, "assets extract: unexpected argument %q", fs.Arg(0))
	}
	if *outDir == "" {
		return c.failf(exitUsage, "assets extract: --out <dir> is required")
	}
	d, err := c.cfg.assetsDef(*defName)
	if err != nil {
		return c.failf(exitUsage, "assets extract: %v", err)
	}
	absOut, err := filepath.Abs(*outDir)
	if err != nil {
		return c.failf(exitInfra, "assets extract: %v", err)
	}
	count, slots, err := extractDefAssets(d, absOut, *force)
	if err != nil {
		if errors.Is(err, safefs.ErrUnsafePath) || errors.Is(err, errExtractDestRefused) {
			return c.failf(exitUsage, "assets extract: %v", err)
		}
		return c.failf(exitInfra, "assets extract: %v", err)
	}
	bin := c.cfg.Binary
	if bin == "" {
		bin = "workflow"
	}
	fmt.Fprintf(c.stdout, "extracted %d asset file(s) for %s to %s\n", count, d.name, absOut)
	if len(slots) > 1 {
		for _, slot := range slots {
			label := slot.subDir
			if slot.bundle != nil && slot.bundle.def != nil && slot.bundle.def.name != "" {
				label = slot.bundle.def.name
			}
			fmt.Fprintf(c.stdout, "  bundle %s -> %s\n", label, filepath.Join(absOut, slot.subDir))
		}
	}
	fmt.Fprintf(c.stdout, "use with: %s run %s --assets %s ...\n", bin, sink.Quote(d.name), sink.Quote(absOut))
	return exitOK
}

var errExtractDestRefused = errors.New("extraction destination refused")

func (c *cli) assetsUsage() {
	bin := c.cfg.Binary
	if bin == "" {
		bin = "workflow"
	}
	fmt.Fprintf(c.stderr, "usage: %s assets extract [--def <name>] --out <dir> [--force]\n", bin)
	fmt.Fprintln(c.stderr, "  extract compile-time embedded workflow assets to <dir> for local iteration with --assets <dir>")
}

type plannedExtractFile struct {
	rel  string
	data []byte
	mode os.FileMode
}

// extractDefAssets writes every embedded asset in d's deterministic bundle
// layout into outDir using anchored, no-follow safefs primitives. Symlinks at
// outDir itself, at any intermediate directory, or at any target file are
// rejected (even under --force), and unrelated user files in outDir are
// preserved untouched.
func extractDefAssets(d *Def, outDir string, force bool) (int, []bundleSlot, error) {
	layout := defBundleLayout(d)
	if len(layout.slots) == 0 {
		return 0, nil, fmt.Errorf("definition %s declares no Assets(embed.FS)", d.name)
	}

	// Collect all planned writes before creating or mutating anything on disk.
	var planned []plannedExtractFile
	seenTarget := map[string]bool{}
	for _, slot := range layout.slots {
		loader, _ := effectiveAssetLoader(slot.bundle, "")
		if loader == nil {
			continue
		}
		err := loader.WalkFiles(func(rel string, data []byte) error {
			if !fs.ValidPath(rel) || !filepath.IsLocal(filepath.FromSlash(rel)) {
				return fmt.Errorf("asset path %q escapes destination: %w", rel, safefs.ErrUnsafePath)
			}
			destRel := rel
			if slot.subDir != "" {
				destRel = path.Join(slot.subDir, rel)
			}
			if seenTarget[destRel] {
				return fmt.Errorf("extraction path collision at %q: %w", destRel, errExtractDestRefused)
			}
			seenTarget[destRel] = true
			mode := os.FileMode(0o644)
			if len(data) >= 2 && data[0] == '#' && data[1] == '!' {
				mode = 0o755
			}
			planned = append(planned, plannedExtractFile{
				rel:  destRel,
				data: data,
				mode: mode,
			})
			return nil
		})
		if err != nil {
			return 0, nil, err
		}
	}

	cleanOut := filepath.Clean(outDir)
	anchor := filepath.Dir(cleanOut)
	if anchor == cleanOut {
		return 0, nil, fmt.Errorf("%s: refusing to extract into filesystem root: %w", cleanOut, errExtractDestRefused)
	}

	// Verify destination state without following symlinks at cleanOut itself.
	existed := false
	fi, lerr := os.Lstat(cleanOut)
	switch {
	case lerr == nil:
		existed = true
		if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			return 0, nil, fmt.Errorf("%s: destination must be a real directory: %w", cleanOut, safefs.ErrNotRealDir)
		}
		rootDir, err := safefs.OpenDir(anchor, cleanOut, false, 0)
		if err != nil {
			return 0, nil, err
		}
		names, rerr := rootDir.Readdirnames()
		_ = rootDir.Close()
		if rerr != nil {
			return 0, nil, rerr
		}
		if len(names) > 0 && !force {
			return 0, nil, fmt.Errorf("%s already exists and is not empty; pass --force to overwrite: %w", cleanOut, errExtractDestRefused)
		}
	case !errors.Is(lerr, fs.ErrNotExist):
		return 0, nil, lerr
	}

	// Preflight every planned path against existing entries under cleanOut so a
	// symlinked directory, symlinked target file, or obstructing directory fails
	// before any file is written.
	if existed {
		for _, item := range planned {
			dest := filepath.Join(cleanOut, filepath.FromSlash(item.rel))
			if err := preflightExtractTarget(anchor, cleanOut, dest); err != nil {
				return 0, nil, err
			}
		}
	} else {
		rootDir, err := safefs.OpenDir(anchor, cleanOut, true, 0o755)
		if err != nil {
			return 0, nil, err
		}
		_ = rootDir.Close()
	}

	count := 0
	for _, item := range planned {
		dest := filepath.Join(cleanOut, filepath.FromSlash(item.rel))
		parentDir, base, err := safefs.OpenParent(anchor, dest, true, 0o755)
		if err != nil {
			return count, nil, err
		}
		exists, err := parentDir.ExistsNoFollow(base)
		if err != nil {
			_ = parentDir.Close()
			return count, nil, err
		}
		if exists {
			_, _, isReg, lerr := parentDir.LstatRegular(base)
			if lerr != nil {
				_ = parentDir.Close()
				return count, nil, lerr
			}
			if !isReg {
				_ = parentDir.Close()
				return count, nil, fmt.Errorf("%s: refusing to overwrite non-regular entry (symlink or directory): %w", dest, safefs.ErrUnsafePath)
			}
		}
		werr := parentDir.WriteFileAtomic(base, item.data, item.mode, false)
		_ = parentDir.Close()
		if werr != nil {
			return count, nil, werr
		}
		count++
	}
	return count, layout.slots, nil
}

// preflightExtractTarget walks every existing ancestor component from cleanOut
// down to dest without following symlinks and rejects any symlink or non-dir
// intermediate component as well as any existing symlink or non-regular target.
func preflightExtractTarget(anchor, cleanOut, dest string) error {
	rel, err := filepath.Rel(cleanOut, dest)
	if err != nil || !filepath.IsLocal(rel) {
		return fmt.Errorf("%s escapes %s: %w", dest, cleanOut, safefs.ErrUnsafePath)
	}
	cur := cleanOut
	for {
		dir := filepath.Dir(rel)
		if dir == "." {
			break
		}
		// Walk from shallowest ancestor down to parent of dest.
		var parts []string
		for p := dir; p != "." && p != ""; p = filepath.Dir(p) {
			parts = append(parts, filepath.Base(p))
		}
		for i := len(parts) - 1; i >= 0; i-- {
			cur = filepath.Join(cur, parts[i])
			d, err := safefs.OpenDir(anchor, cur, false, 0)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) && !errors.Is(err, safefs.ErrUnsafePath) {
					return nil // missing directory subtree will be created cleanly
				}
				return err
			}
			_ = d.Close()
		}
		break
	}
	parentDir, base, err := safefs.OpenParent(anchor, dest, false, 0)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) && !errors.Is(err, safefs.ErrUnsafePath) {
			return nil
		}
		return err
	}
	defer parentDir.Close()
	exists, err := parentDir.ExistsNoFollow(base)
	if err != nil || !exists {
		return err
	}
	_, _, isReg, err := parentDir.LstatRegular(base)
	if err != nil {
		return err
	}
	if !isReg {
		return fmt.Errorf("%s: refusing to overwrite non-regular entry (symlink or directory): %w", dest, safefs.ErrUnsafePath)
	}
	return nil
}
