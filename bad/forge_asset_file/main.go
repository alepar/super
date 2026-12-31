//go:build badexample

// Negative example: attempting to forge a wf.AssetFile struct literal outside wf.
//
// want: cannot refer to unexported field rel in struct literal of type wf.AssetFile
package main

import "github.com/alepar/super/wf"

func main() {
	// BAD: wf.AssetFile has only unexported fields and cannot be forged.
	_ = wf.AssetFile{rel: "external.md"}
}
