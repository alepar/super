//go:build badexample

// Negative example: passing a runtime string variable (e.g. from os.ReadFile)
// to wf.PromptText instead of a compile-time string constant.
//
// want: as wf.stringConstant value in argument to wf.PromptText
package main

import (
	"os"

	"github.com/alepar/super/wf"
)

type (
	A    struct{}
	Done struct{}
	Out  struct{ OK bool }
)

func main() {
	d := wf.New("bad-prompt-text-runtime-string")
	a := wf.NewAgent[A, Out](d)
	done := wf.NewTerminal[Done](d, wf.Success)
	raw, _ := os.ReadFile("external.md")
	prompt := string(raw)
	// BAD: PromptText rejects runtime string variables via unexported stringConstant.
	a.Spec(wf.PromptText(prompt), wf.Retry(wf.Const(1), a.To(done, "done")))
	wf.Main(d)
}
