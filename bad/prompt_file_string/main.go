//go:build badexample

// Negative example: passing a raw path string to wf.PromptFile.
//
// want: as wf.AssetFile value in argument to wf.PromptFile
package main

import "github.com/alepar/super/wf"

type (
	A    struct{}
	Done struct{}
	Out  struct{ OK bool }
)

func main() {
	d := wf.New("bad-prompt-file-string")
	a := wf.NewAgent[A, Out](d)
	done := wf.NewTerminal[Done](d, wf.Success)
	// BAD: PromptFile requires a sealed wf.AssetFile from Def.Assets.
	a.Spec(wf.PromptFile("prompts/a.md"), wf.Retry(wf.Const(1), a.To(done, "done")))
	wf.Main(d)
}
