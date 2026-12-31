package main

import (
	"embed"

	"github.com/alepar/super/wf"
)

//go:embed smoke-assets
var rawAssets embed.FS

type write struct{}
type answer struct{ OK bool }
type finished struct{}
type stopped struct{}

func main() {
	d := wf.New("plugin-smoke")
	assets := d.Assets(rawAssets, "smoke-assets")
	d.Describe("A native worker writes a single text receipt to its allocated artifact.")
	worker := wf.NewAgent[write, answer](d)
	done := wf.NewTerminal[finished](d, wf.Success)
	stop := wf.NewTerminal[stopped](d, wf.Stopped)
	wf.NewArtifact[string](worker, "receipt.txt")
	worker.Spec(
		wf.PromptFile(assets.File("worker.md")),
		wf.Attempts(1, worker.To(stop, "worker could not deliver the receipt")),
	)
	worker.ThenTo(done, "receipt accepted")
	d.OnFailures(stop, wf.Blocked, wf.Unavailable, wf.Uncertain)
	wf.Main(d)
}
