// wfcheck is a development-only checker binary. It is not the shipped workflow runner.
package main

import (
	"github.com/alepar/super/examples/feature/checker"
	tourchecker "github.com/alepar/super/examples/tour/checker"
	"github.com/alepar/super/wf"
)

func main() {
	wf.MainWith(wf.MainConfig{Defs: []wf.Registration{tourchecker.Registration(), checker.Registration()}})
}
