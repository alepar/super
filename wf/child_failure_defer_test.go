package wf_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/alepar/super/wf"
	"github.com/alepar/super/wftest"
)

func TestNamedChildFailureDefersCommandToNext(t *testing.T) {
	for _, tc := range []struct {
		name     string
		decision wf.JournalKind
	}{
		{"failed", wf.JournalRefused},
		{"paged-prompt-refusal", wf.JournalRefused},
		{"render-refusal", wf.JournalPromptOffCandidates},
		{"operator-failed", wf.JournalRefused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, ws, home := t.TempDir(), t.TempDir(), t.TempDir()
			d := wf.New("child-failure")
			wf.Typed[eItem, eRes](d)
			prompt := wf.PromptText("Do the work.")
			var runFlags []string
			var ref, outside wf.AssetFile
			switch tc.name {
			case "paged-prompt-refusal":
				prompt = wftest.PromptText("Do the work on `" + strings.Repeat("unbroken ", 900) + "`.")
				runFlags = []string{"--paged-prompts"}
			case "render-refusal":
				assets := wftest.MemAssets(d, map[string]string{"work.md": "Do the work."})
				ref = assets.File("work.md")
				outside = assets.File("outside-candidates.md")
				prompt = wf.PromptFor(func(eItem) wf.AssetFile { return ref }, []wf.AssetFile{ref})
			}

			worker := wf.NewAgent[ddAsk, ddOut](d)
			cmd := wf.NewCommand[clMake](d, "coordinator-follow-up")
			end := wf.NewTerminal[ddEnd](d, wf.Success)
			wf.Yield(end, func(wf.Ctx) eRes { return eRes{} })
			blocked := worker.To(cmd, "blocked").With(wf.ExternalEffect{Adapter: "test", Op: "record_blocked", Key: wf.KeyOf("blocked")})
			worker.Spec(prompt, wf.Retry[ddAsk](wf.Const(2), worker.To(cmd, "give up")).OnClass(wf.Blocked, blocked).GraphRecovery())
			worker.Then(worker.To(end, "done"))
			cmd.Then(cmd.To(end, "recorded"))

			world := newWorld()
			world.runs = []wf.RunResult{{Exit: 0}}
			reg := wf.NewAdapters()
			if err := reg.Register(world); err != nil {
				t.Fatal(err)
			}
			cfg := wf.MainConfig{Binary: "super", Defs: []wf.Registration{{Def: d}}, Adapters: reg}
			call := func(thread string, want int, args ...string) (string, string) {
				t.Helper()
				env := map[string]string{}
				if thread != "" {
					env = map[string]string{"CODEX_SESSION_ID": "boss", "CODEX_THREAD_ID": thread, "CODEX_HOME": home}
				}
				var out, stderr bytes.Buffer
				code := wf.CLIWithEnv(cfg, append(args, "--state-dir", state), &out, &stderr, func(k string) string { return env[k] })
				if code != want {
					t.Fatalf("%v: exit %d, want %d\n%s%s", args, code, want, &out, &stderr)
				}
				return out.String(), stderr.String()
			}
			const run = "deferred"
			call("boss", 0, append([]string{"run", d.Name(), "--workspace", ws, "--run-id", run}, runFlags...)...)
			nextUnit := func(attempt int) wf.Instruction {
				t.Helper()
				out, _ := call("boss", 0, "wf", "next", "1", "--json")
				var ins []wf.Instruction
				if err := json.Unmarshal([]byte(out), &ins); err != nil || len(ins) != 1 || ins[0].Attempt != attempt {
					t.Fatalf("next: %+v (%v), want one instruction for attempt %d", ins, err, attempt)
				}
				return ins[0]
			}
			h := &harness{t: t, j: wf.FileJournal(state)}
			unit := nextUnit(1)
			token := claimToken(t, unit)
			switch tc.name {
			case "failed":
				call("worker", 0, "wf", "prompt", "--claim", token)
				out, _ := call("worker", 0, "wf", "failed", "--claim", token, "--reason", "transient error")
				var result wf.SubmitResult
				if err := json.Unmarshal([]byte(out), &result); err != nil || result.Class != wf.Aborted || result.Failure == nil || result.Failure.Disposition != wf.DispositionQueued || result.Failure.Message != "attempt 2 queued" {
					t.Fatalf("transient failed: %s (%v), want attempt 2 queued", out, err)
				}
				if recs := h.kind(run, tc.decision); len(recs) != 1 || recs[0].Class != wf.Aborted {
					t.Fatalf("transient worker decision = %+v, want one Aborted record", recs)
				}
				token = claimToken(t, nextUnit(2))
				call("retry-worker", 0, "wf", "prompt", "--claim", token)
				out, _ = call("retry-worker", 0, "wf", "failed", "--claim", token, "--class", "blocked", "--reason", "missing input")
				result = wf.SubmitResult{}
				if err := json.Unmarshal([]byte(out), &result); err != nil || result.Class != wf.Blocked || result.Failure == nil || result.Failure.Disposition != wf.DispositionRouted {
					t.Fatalf("blocked failed: %s (%v), want routed", out, err)
				}
				if result.Next != "clMake" || result.Failure.Message != "attempt 2 blocked: missing input; next: clMake" {
					t.Fatalf("blocked failed reported %+v, want the pending route to clMake", result)
				}
			case "operator-failed":
				call("worker", 0, "wf", "prompt", "--claim", token)
				call("", 0, "wf", "dev", "failed", unit.Name, "--class", "blocked", "--reason", "missing input")
			default:
				ref = outside
				_, stderr := call("worker", 5, "wf", "prompt", "--claim", token)
				if !strings.Contains(stderr, "this attempt is spent") {
					t.Fatalf("prompt refusal did not report settlement: %s", stderr)
				}
			}

			if recs := h.kind(run, tc.decision); len(recs) == 0 || recs[len(recs)-1].Class != wf.Blocked {
				t.Fatalf("worker decision %s = %+v, want a final Blocked record", tc.decision, recs)
			}
			if tc.name != "operator-failed" {
				if len(world.applied) != 0 {
					t.Fatalf("worker executed downstream effects before coordinator next: %+v", world.applied)
				}
				call("boss", exitEndedCode, "wf", "next", "1", "--json")
			}
			if len(world.applied) != 2 || world.applied[0].Adapter != "test" || world.applied[0].Op != "record_blocked" || world.applied[1].Adapter != "shell" || world.applied[1].Op != "run" {
				t.Fatalf("advancing applied %+v, want the edge effect followed by the shell command", world.applied)
			}
		})
	}
}
