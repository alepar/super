//go:build badexample

// Negative example: passing os.DirFS to (*wf.Def).Assets instead of embed.FS.
//
// want: as embed.FS value in argument to d.Assets
package main

import (
	"os"

	"github.com/alepar/super/wf"
)

func main() {
	d := wf.New("bad-assets-dirfs")
	// BAD: Def.Assets accepts only compile-time embed.FS.
	_ = d.Assets(os.DirFS("skills"))
	wf.Main(d)
}
