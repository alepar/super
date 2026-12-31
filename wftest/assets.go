package wftest

import (
	"bytes"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"testing/fstest"

	"github.com/alepar/super/childenv"
	"github.com/alepar/super/internal/raw"
	"github.com/alepar/super/wf"
)

// MemAssets binds an in-memory map of relative asset paths to file contents
// onto d for tests, returning a sealed wf.AssetSet without needing //go:embed.
//
// This helper exists strictly for tests (mirroring safehtml/testconversions):
// shipped workflow binaries must use (*wf.Def).Assets(embed.FS) and must not
// import wftest.
func MemAssets(d *wf.Def, files map[string]string) wf.AssetSet {
	m := fstest.MapFS{}
	for name, body := range files {
		m[name] = &fstest.MapFile{Data: []byte(body), Mode: 0o644}
	}
	return raw.WithAssets.(func(*wf.Def, fs.FS) wf.AssetSet)(d, m)
}

// PromptText constructs an inline wf.Prompt from a dynamically constructed
// string in tests. Shipped workflow definitions must use wf.PromptText with a
// compile-time string constant or wf.PromptFile / wf.PromptTemplate with an
// embedded AssetFile.
func PromptText(template string, inputs ...wf.Input) wf.Prompt {
	return raw.PromptText.(func(string, ...wf.Input) wf.Prompt)(template, inputs...)
}

// CheckNoCheckoutDeps verifies that the non-test Go packages matching
// pkgPatterns neither call runtime.Caller/runtime.Callers (which typically
// indicates a source-checkout path lookup) nor transitively import
// github.com/alepar/super/wftest or testing.
func CheckNoCheckoutDeps(t testing.TB, pkgPatterns ...string) {
	t.Helper()
	if len(pkgPatterns) == 0 {
		pkgPatterns = []string{"./..."}
	}
	args := append([]string{"list", "-json"}, pkgPatterns...)
	cmd := exec.Command("go", args...)
	cmd.Env = childenv.For(childenv.Command, os.Environ())
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("CheckNoCheckoutDeps: go list failed: %v\n%s", err, stderr.Bytes())
	}
	type listedPkg struct {
		ImportPath string   `json:"ImportPath"`
		Dir        string   `json:"Dir"`
		GoFiles    []string `json:"GoFiles"`
		Deps       []string `json:"Deps"`
	}
	dec := json.NewDecoder(bytes.NewReader(out))
	fset := token.NewFileSet()
	for {
		var pkg listedPkg
		if err := dec.Decode(&pkg); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("CheckNoCheckoutDeps: decode go list output: %v", err)
		}
		for _, dep := range pkg.Deps {
			if dep == "github.com/alepar/super/wftest" || dep == "testing" {
				t.Errorf("package %s transitively imports forbidden test package %s", pkg.ImportPath, dep)
			}
		}
		for _, name := range pkg.GoFiles {
			full := filepath.Join(pkg.Dir, name)
			file, err := parser.ParseFile(fset, full, nil, 0)
			if err != nil {
				t.Errorf("CheckNoCheckoutDeps: parse %s: %v", full, err)
				continue
			}
			runtimeAliases := map[string]bool{}
			for _, imp := range file.Imports {
				unquoted, uerr := strconv.Unquote(imp.Path.Value)
				if uerr != nil || unquoted != "runtime" {
					continue
				}
				if imp.Name != nil {
					if imp.Name.Name != "_" {
						runtimeAliases[imp.Name.Name] = true
					}
				} else {
					runtimeAliases["runtime"] = true
				}
			}
			if len(runtimeAliases) == 0 {
				continue
			}
			ast.Inspect(file, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				ident, ok := sel.X.(*ast.Ident)
				if !ok || !runtimeAliases[ident.Name] {
					return true
				}
				if sel.Sel.Name == "Caller" || sel.Sel.Name == "Callers" {
					pos := fset.Position(call.Pos())
					t.Errorf("%s: non-test code calls runtime.%s (avoid deriving paths from source checkout locations)", pos, sel.Sel.Name)
				}
				return true
			})
		}
	}
}
