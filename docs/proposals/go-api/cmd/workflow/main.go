// The engine binary: framework + the engine example definitions.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/alepar/super-workflow/docs/proposals/go-api/bd"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/agentless"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/approval"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/broaden"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/checkrepair"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/critique"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/dispatch"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/escalation"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/fanout"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/feature"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/gatedchain"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/noprogress"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/orchestrator"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/park"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/resumable"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/router"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/sendback"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/spawngraph"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/stale"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/tour"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/tournament"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/typedexit"
	"github.com/alepar/super-workflow/docs/proposals/go-api/examples/unavailable"
	"github.com/alepar/super-workflow/docs/proposals/go-api/fsx"
	"github.com/alepar/super-workflow/docs/proposals/go-api/gh"
	"github.com/alepar/super-workflow/docs/proposals/go-api/git"
	"github.com/alepar/super-workflow/docs/proposals/go-api/mcpgw"
	"github.com/alepar/super-workflow/docs/proposals/go-api/shell"
	"github.com/alepar/super-workflow/docs/proposals/go-api/wf"
)

func main() {
	defs := []*wf.Def{
		agentless.Definition(),
		approval.Definition(),
		broaden.Definition(),
		checkrepair.Definition(),
		critique.Definition(),
		dispatch.Definition(),
		escalation.Definition(),
		fanout.Definition(),
		feature.Definition(),
		gatedchain.Definition(),
		noprogress.Definition(),
		orchestrator.Definition(),
		park.Definition(),
		resumable.Definition(),
		router.Definition(),
		sendback.Definition(),
		spawngraph.Definition(),
		stale.Definition(),
		tour.Definition(),
		tournament.Definition(),
		typedexit.Definition(),
		unavailable.Definition(),
	}
	regs := make([]wf.Registration, 0, len(defs)+1)
	for _, d := range defs {
		reg := wf.Registration{Def: d}
		if d.Name() == "feature" {
			reg = feature.Registration()
		}
		regs = append(regs, reg)
	}
	regs = append(regs, mcpgwDemoRegistration())
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintf(os.Stderr, "locating the running binary: %v\n", err)
		os.Exit(1)
	}
	wf.MainWith(wf.MainConfig{
		Defs:         regs,
		Adapters:     registry(),
		EffectRunner: shell.DetachedRunner(exe),
		Extra: map[string]func(args []string, stdout, stderr io.Writer) int{
			shell.DetachedVerb: shell.RunDetached,
		},
	})
}

// registry is the adapter registry of the engine binary: one runtime per tool,
// registered once here and nowhere else.
func registry() *wf.Adapters {
	a := wf.NewAdapters()
	for _, rt := range []wf.AdapterRuntime{
		fsx.Runtime(fsx.Config{}),
		shell.Runtime(shell.Config{}),
		git.Runtime(git.Config{}),
		gh.Runtime(gh.Config{}),
		bd.Runtime(bd.Config{}),
	} {
		if err := a.Register(rt); err != nil {
			panic(err)
		}
	}
	return a
}

type (
	Probe   struct{}
	Done    struct{}
	Stopped struct{}
)

type mcpgwDemoOutput struct {
	Reply string `json:"reply" description:"Echoed payload returned by the demo MCP gateway tool"`
}

type mcpgwDemoResolver struct{}

func (mcpgwDemoResolver) Catalog(context.Context, mcpgw.LaunchMeta) ([]mcpgw.Server, error) {
	return []mcpgw.Server{
		{
			Name:         "demo",
			Version:      "1.0.0",
			ReadOnlySeed: true,
			Tools: []mcpgw.Tool{
				{
					Name:        "echo",
					Description: "Echoes the supplied JSON arguments",
					InputSchema: json.RawMessage(`{"type":"object","properties":{"message":{"type":"string"}},"additionalProperties":true}`),
				},
			},
		},
	}, nil
}

func (mcpgwDemoResolver) Resolve(_ context.Context, call mcpgw.Call) (mcpgw.Reply, error) {
	payload := string(call.Arguments)
	if payload == "" {
		payload = "{}"
	}
	return mcpgw.Reply{
		Content:      []mcpgw.ContentBlock{mcpgw.TextContent("echo:" + payload)},
		Completeness: mcpgw.CompletenessComplete,
	}, nil
}

func (mcpgwDemoResolver) Close(context.Context) error { return nil }

func mcpgwDemoRegistration() wf.Registration {
	d := wf.New("mcpgw-demo").Version(1)
	probe := wf.NewAgent[Probe, mcpgwDemoOutput](d)
	done := wf.NewTerminal[Done](d, wf.Success)
	stopped := wf.NewTerminal[Stopped](d, wf.Stopped)
	d.OnFailure(wf.Blocked, stopped)
	probe.Spec(
		wf.PromptText("Call mcp__demo__echo through the MCP gateway and return its reply."),
		wf.Retry[Probe](wf.Const(1), probe.To(stopped, "probe failed")),
	)
	probe.Dispatch(wf.ModelTier(wf.TierLight), wf.AllowedTools("mcp__demo__echo"))
	probe.ThenTo(done, "probe completed")
	return wf.Registration{
		Def: d,
		ResolverFactory: func(context.Context, mcpgw.RunRef) (mcpgw.Resolver, error) {
			return mcpgwDemoResolver{}, nil
		},
	}
}
