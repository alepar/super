//go:build badexample

// Negative example: passing a raw path string to wf.PromptTemplate.
//
// want: as wf.AssetFile value in argument to wf.PromptTemplate
package main

import "github.com/alepar/super/wf"

type (
	A    struct{}
	Done struct{}
	Out  struct{ OK bool }
)

func main() {
	d := wf.New("bad-prompt-template-string")
	a := wf.NewAgent[A, Out](d)
	done := wf.NewTerminal[Done](d, wf.Success)
	// BAD: PromptTemplate requires a sealed wf.AssetFile from Def.Assets.
	a.Spec(wf.PromptTemplate("{assets}/a.tmpl.md"), wf.Retry(wf.Const(1), a.To(done, "done")))
	wf.Main(d)
}
