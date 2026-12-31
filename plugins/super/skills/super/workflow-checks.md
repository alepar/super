# Workflow recovery, contracts, and verification

Engine paths are relative to the `github.com/alepar/super` module directory resolved via
`go list -m -f '{{.Dir}}' github.com/alepar/super` (or the repository root in a local
`alepar/super` checkout).

## Bind each reachable path

At a join or re-entry, trace the happy path, each early exit, a failed producer, and
each retry or repair route. Use named typed inputs and explicit artifacts. Add a
scripted assertion for each incoming path that can reach the consumer. On an
existing journal, test adoption at the changed boundary, then drive the fixture
through the consumer and verify the bound value or the intended stop before it.
The binding checks in `wf/adopt_bindings.go` distinguish a lost producer, a
missing field, and a failure edge that supplies no output. Drive opaque callbacks
with boundary inputs to establish the actual producer order.

Use an explicitly templated field for a binding and keep agent-produced values
literal. For example, the shell effect API in `shell/shell.go` accepts
`InTemplate(wf.Template("{workdir}"))` when the effect directory has a declared
`workdir` binding. Use `wf.PathTemplate("{records}/review-{round}.json")`
as the whole command or effect path argument to retain its recorded root.
Use `shell.Run(...).WithStdin("{body}")` for a command that reads free text or
JSON from stdin. Exercise the bound path and payload in a script or test.

Embed shipped prompts, templates, scripts, and asset directories at compile time with
`//go:embed` and `assets := d.Assets(rawAssets, "assets")`, which accepts concrete
`embed.FS` and returns a sealed `wf.AssetSet`. Children inherit their parent's `AssetSet`
unless they declare their own. Pass sealed handles (`assets.File("step.tmpl.md")`,
`assets.Dir("profiles")`) to `wf.PromptTemplate`, `wf.PromptTemplateFor`, `wf.PromptFile`,
`wf.PromptFor`, `wf.BoundAssetFile`, and `wf.BoundAssetDir`, and pass `.Ref()`
(`"{assets}/..."`) to `shell.Run` or `wf.NewCommand`. `wf.PromptText` accepts only
compile-time string constants (rejecting runtime `os.ReadFile` strings at compile time).
In tests, use `wftest.MemAssets(d, files)` / `wftest.PromptText(s, ...)` (and
`wftest.CheckNoCheckoutDeps(t, "./...")` to verify no non-test `runtime.Caller` or
`wftest`/`testing` imports); at run time, `<bin> assets extract --out <dir>` + `--assets <dir>`
allows warning-mode disk overrides without triggering `ErrDefChanged` (use
`wftest.WithAssets` to simulate `--assets` overrides). Keep inputs and generated files in
their run or workspace paths.
Prefer `wf.PromptTemplate(assets.File("step.tmpl.md"), inputs...)` for non-trivial prompts so
`wf prompt check` and `wf prompt render` validate placeholders, `wf.BoundPath` /
`wf.BoundAssetFile` / `wf.BoundAssetDir` / `wf.BoundCommit` / `wf.BoundBranch` /
`wf.ShellBound`, and contracts offline.
Template placement rules by kind:
- `UntrustedText` and `{{@json name}}` must occupy a top-level standalone line outside
  code, headings, lists and quotes (rendered as a labeled fenced data block).
- `Label` (`wf.Label`, `prompt:"label"`) belongs in ordinary prose or a list item (not
  fences, headings, inline code or links); it renders as an inline code span.
- `ShellWord` and `ShellWords` (`wf.ShellBound`, `wf.ShellWords`) belong only at bare
  argument positions inside a POSIX shell code fence.
- `AuthorText` works in prose, headings, lists or non-shell fences (never shell fences).
- `Enum` and `Commit` (`wf.BoundCommit`) work in prose, non-shell fences, or inline code
  spans (such as `` `{{mode}}` `` or `` `git show {{commit}}` ``): the renderer wraps them
  in backticks in prose and emits them bare inside inline code or non-shell fences.
- `Path`, `Branch`, `ID` and `Flag` work in prose or non-shell fences, not inside backticks
  or shell fences — write `{{path}}` bare in prose and let the renderer choose safe
  code-span delimiters.
- `Record`, `List` and `JSON` cannot be interpolated directly; select a field, loop with
  `{{#each}}`, or render with `{{@json name}}`.
- Engine slots (`{{@contract}}`, `{{@submission}}`, `{{@artifacts}}`, `{{@inputs}}`) and
  includes (`{{> file}}`) must occupy top-level standalone lines outside code.
Raw asset bytes are excluded from structural `Def.Hash()`, while per-state file,
template-include, and recursive directory (`dir-sha256:...`) digests remain tracked in
`StateIDs` for `dev rewind --to unchanged`.

## Compose Sub, Map, and SpawnGraph

- **Fixed lifecycle (`Sub`):** Declare `wf.Typed[I, R]`, read `I` with `wf.InputOf`, and
  `wf.Yield` an `R` at each child terminal. Supply the input at `wf.NewSub` and map
  child terminals through `sub.Exits(wf.OnExit[...](edge), ...)`. Read the typed result
  with `wf.ChildResult`. Test the exits that continue and the exits that stop.
- **Flat homogeneous fan-out (`Map`):** Choose a stable key for each item within an
  entry. A loop back to the `Map` starts a new entry; the same key in the next round
  starts a fresh child, and `wf.Joined` exposes the results after that entry joins.
  Persist a summary or declared ledger when a later round needs previous results, and
  include the round in caller-managed paths that keep multiple rounds' files.
- **Bounded dynamic sub-DAG (`SpawnGraph`):** Use `wf.NewSpawnGraph[S](d, builder)` when
  items have runtime dependency edges (`EdgeSpec{After, Node}`), heterogeneous child
  templates (`.Template(name, child)` / `.Templates(map[string]*wf.Def{...})` where each
  child calls `wf.Typed[I, R]`), or conditional incremental expansion (`.OnNodeSettled`):
  - Always set `.Bounds(wf.GraphBounds{MaxNodes, MaxDepth, MaxExpandRounds})` with
    positive `MaxNodes` and `MaxDepth` (and non-negative `MaxExpandRounds`).
  - Keep `OnNodeSettled(func(snap wf.GraphSnapshot, settled wf.SettledNode) (wf.GraphDelta, error))`
    pure and graph-only: it receives only the graph snapshot (nodes, edges, `Meta`,
    `RemainingNodeBudget`) and the settled node. It runs before newly unblocked
    pending nodes spawn. Keep it free of I/O so recovery can rerun an uncommitted
    callback and reuse committed deltas.
  - Pending nodes whose upstream failed, dropped, or was cancelled are automatically
    marked `Dropped` (`GraphNodeDropped` with `BlockedBy`), and `OnSiblingFailure`
    (`ContinueSiblings` or `CancelSiblings`) controls active siblings.
  - Each `wf.NodeSpec` names one registered `Template` with a matching `Input`, plus
    optional per-node `Tier`, `Family`, `Model`, `Effort`, and `Writes` overrides (literal
    `Model` clears inherited/template `Tier` and tier-default effort while still honoring
    `--model-map`, and `Effort` overrides template effort and attempt-1 `StartEffort` while
    remaining eligible to escalate upward on verifier-driven retries).
    Runtime `Tier` and `Family` choices use the segment's recorded defaults
    for catalog-backed harnesses, including nodes added during expansion.
  - `SpawnGraph.Join` supports `AllSettled()` and `AllOK()`. Read the joined
    `wf.GraphResult` (`Completed`, `Failed`, `Dropped`, `SourceError`, `ByID`) in a
    downstream `Compute` via `wf.GraphJoined(c, g)` and decode typed node outputs with
    `wf.DecodeNodeResult[R](node)`. See `examples/spawngraph/def.go`.
- **Per-visit concurrency (`SpawnGraph`):** Set `Parallel` on the returned `wf.GraphSpec` when
  the right limit depends on the visit (the size of the plan, a parameter). The engine
  records it for resume and replay, and the definition hash does not change. Zero or less
  keeps the limit the builder declared.
- **Join semantics (`Map` and `SpawnGraph`):** `AllSettled` waits for children to settle,
  then takes the `partial` edge on a source failure or sibling cancellation (under
  `Map`, also if any child failed). `AllOK` requires every item/node to succeed for `met`.
  A source read failure takes `partial` and sets `SourceError`. An empty input meets the
  join. Route `partial` to a collector that distinguishes source errors from child outcomes.
- **Loop and partial bounds:** Use `wf.MaxVisits(wf.Const(3), state.To(exhausted, "round cap"))`
  for a loop's entry cap (counts visits within the definition instance). Put a round cap on
  the parent loop and per-item retries in the child, routing exhaustion to a state that
  uses collected evidence or records why the run stopped. Compose counter-based caps with
  `wf.Const(3).Plus(wf.Count(counter))`. `PartialWhen` runs before `Yield`; for a `Sub`,
  read readiness with `wf.ChildOutcome`, and for `Map`/`SpawnGraph` carry readiness in the
  yielded child result.

## Typed contracts, state, and single assessment

- **Single source of truth for contracts:** Add `description:"..."` tags on every agent
  result struct field and `Enum.Describe(value, text)` on declared enums so rendered JSON
  Schema / compact contracts and prompts stay aligned. Use `form.Of[G]` for identifiers
  and structured tokens (`form.Mint`, `form.RepoPath`, `form.CommitID`, `form.BranchName`)
  and `sink` renderers instead of string concatenation, `Split`/`Cut`, regexes, or ad-hoc
  scratch JSON files.
- **Large contracts and paged prompts:** A typed template's `## Output Contract` fence
  that fits no page of a paged run is written to a run file and replaced by a line naming
  it, so a large output type no longer fails with `PromptOverflowError`. A fenced block you
  wrote yourself that fits no page is still refused; lint (`author-fence`) reports it.
- **Single immutable `RunAssessment` pipeline:** Compute readiness, status summaries,
  final report fields, and terminal outcome in one pure `Compute` step from typed facts
  (`wf.OutputOf`, `wf.Joined`, `wf.GraphJoined`, declared `Observes`). Downstream gates,
  report renderers, and terminals consume that immutable assessment value—never mutate a
  persisted assessment, patch rendered prose on disk, or re-parse reports in shell scripts.
- **Where data lives:** Use typed results for verdicts, counts, small summaries, and
  references used to route or join. Use `wf.NewArtifact` for bulky producer-owned files
  (passing `wf.Ref[T]` across `Sub`/`Map`/`SpawnGraph` boundaries) and `wf.NewRepoArtifact`
  for declared repository deliverables. Keep live mid-run state in the engine's SQLite
  `run.db` (which also materializes queryable `usage_units` and `usage_by_label` token and
  reported cost tables for `wf usage` and SQL inspection), not in external trackers (`bd`,
  GitHub, Jira); reserve external tracker adapters (`bd`) for workflow edges (reading launch
  parameters or optional end-of-run marking such as `herdr-graph`).
- **Write coordination:** Declare `Map` static writes with `Writes`, per-item writes with
  `ItemWrites`, and `SpawnGraph` per-node writes on `NodeSpec.Writes`. When steps or edge
  effects share a resource, create a lock with `d.Lock` and attach `wf.Hold` to the
  participating states (holding an edge effect's lock on its target state). See the merge
  lock in `examples/feature/def.go`.
- **File-delivery & `--stdin` submission self-correction (`RetryPolicy.MaxRefusals`):**
  Both `wf done --stdin` and file-delivered `wf done` validate the written JSON output and,
  on schema, artifact, or `wf.Check`/`wf.Checkf` refusal (`exit 5`), keep the current
  attempt open (`JournalSubmissionRefused`, `SubmissionRefusals` counter on `UnitUsageRow`)
  with actionable refusal reasons so the worker fixes and re-runs `wf done` without a
  separate mandatory `wf validate` loop (`wf validate` remains supported for dry-run checks).
  Configure the per-attempt refusal cap with `RetryPolicy.MaxRefusals(n)`: `0` or omitted
  uses `wf.DefaultMaxSubmissionRefusals` (`5`), `1` spends the attempt on the first refusal,
  and `n < 0` or declaration on a non-agent state (`Compute`, `Command`, `Sub`) is rejected
  by `Def.Lint()` (`wf.RuleAgentRetry`). `MaxRefusals` is included in `Inspect`, `Render`,
  and `Def.Hash()`.
- **MCP gateway registrations, single-flight caching, schema checks & isolated sub-runs (`wf.RunIsolated`):**
  - `Registration.ResolverFactory` (`mcpgw.ResolverFactory`), `Registration.RequireGateway`,
    and optional `Registration.{GatewayToolTimeout, GatewayStartupTimeout, GatewayServerTimeoutMargin}`
    (overridable via `--mcp-gateway-tool-timeout` / `--mcp-gateway-startup-timeout` or
    `profiles.toml` `[profiles.<name>.headless]` `mcp_tool_timeout`, `mcp_startup_timeout`,
    `mcp_tool_timeouts.<harness>`, `mcp_startup_timeouts.<harness>`)
    bind supervised headless agent launches (`hl.Spec().Capabilities.MCPConfig.Supported()`
    and `NoMCP.Supported()`, with no custom `--headless-cmd`) to per-launch loopback
    Streamable HTTP MCP routes (hosted embedded by `wf.RunDriver` / `workflow drive` in
    Mode A with `wf.ServerCallTimeoutWithMargin`, or externally by `<bin> gateway serve <def>`
    in Mode B with `GatewayHealth.CallTimeoutMS` margin checks), while states with
    `wf.MCPNone()` bypass gateway registration completely. Wrap expensive deterministic
    resolvers with `mcpgw.NewSingleFlightResolver(mcpgw.SingleFlightConfig{Store, LeaseStore, ...})`
    (backed by `mcpgw/fsstore` exact-byte storage and `flock` cross-process leases), validate
    tool inputs/outputs with `mcpgw.ValidateJSONSchema` (`WithValidateToolInputs` /
    `WithValidateToolOutputs`), and share the same schema on agent submissions with
    `wf.JSONSchemaCheck[O](name, schema, extract)` or `wf.ToolOutputSchemaCheck[O](tool, extract)`.
    `wf done` verifies `<runDir>/mcpgw/inventory/<launchID>.json` offline (falling back to
    `<runDir>/mcpgw/receipts.jsonl` for legacy runs) before committing acceptance
    to ensure every registered gateway server reached `mcpgw.InventoryVerified`
    at the launch's `CatalogDigest`, and in `required` mode also checks live
    gateway launch liveness (`GET /_live`) so attempts crossing a gateway crash,
    restart, or revocation fail closed (`LostCauseGatewayLost`).
  - `wf.RunIsolated[Out](ctx, wf.IsolatedRunConfig{...})` drives a typed sub-workflow (such
    as a resolver-backed tool implementation inside `mcpgw.Resolver.Resolve`) in an isolated
    file-backed `StateRoot` disjoint from `ParentStateRoot` and ambient `SUPER_WF_STATE_DIR`,
    scrubbing parent workflow/harness identity and `SUPER_WF_MCP_GATEWAY_CONTROL` variables
    (preventing recursive gateway inheritance unless `cfg.ResolverFactory` is set), honoring
    optional `cfg.Budget` (`*wf.RunBudget`) and in-place continuation of existing/stopped runs
    via `cfg.ResumeRunID` + `cfg.ResumeStopped`, handling pauses via `cfg.OnPause`
    (`wf.ErrIsolatedPaused` when nil), decoding terminal `wf.Yield` values with
    `wf.DecodeRunValue`, and populating best-effort `Usage` (`ParentLink`, `Tags`, token/cost,
    and MCP metrics) on all exit paths (completion, stop, pause, cancel, or error).
    **Compiled-binary `Def` contract:** when
    an isolated sub-run dispatches headless agent children (whose subprocesses execute
    `cfg.Binary` / `os.Executable()` to run `prompt`, `done`, or `failed`), `cfg.Def` must
    be compiled and registered in that binary's `wf.MainConfig.Defs` with matching
    `Def.Hash()`; pure in-process `Compute`/`Command` sub-runs require no binary registration.

## Track phase progress

Any phase that processes a batch of similar, bounded work (such as a multi-item
implementation, review, or verification wave) should carry a progress track so
`wf status` surfaces live phase counts and a coarse phase ETA range; without one, the
engine emits no ETA.

- **Fan-outs and sub-DAGs:** Attach `.TrackProgress("<name>")` to the `Map` or
  `SpawnGraph`. The engine times child executions automatically, keeps `Requery` maps
  and expandable graphs open until expansion closes, and clears the track on exit.
- **Other multi-unit phases:** Drive a hand-fed counter with `wf.SetProgress` /
  `wf.AmendProgress` on transitions and `wf.ClearProgress` when the phase ends. Pass
  already-finished work as the initial `done` baseline so pace reflects only newly
  observed progress.
- **Hazards:** Never mark an open scope `bounded=true` while work can still be
  discovered or added—open scopes already show a provisional `(scope open)` ETA from
  the currently known total, whereas a prematurely closed total hides `≥` / `(scope open)`
  and presents a growing queue as fixed. Skip tracks on single-step or heterogeneous phases
  where finished items do not predict remaining ones. Because `TrackProgress` affects
  `Def.Hash()`, compare renders and hashes before adopting a live journal.

## Clean Go builders and seams

- Default to concrete structs and generic value types; accept an interface only at a real
  decoupling seam (adapters, harnesses, storage backends, or a strategy with multiple
  implementations). Keep interfaces small and capability-complete.
- Never switch on adapter or harness names (`"bd"`, `"git"`, `"shell"`, `"claude"`,
  `"codex"`, `"pi"`, `"agy"`) in workflow or engine core logic; express differences via
  adapter capabilities or harness metadata.
- Pass explicit typed config/builder structs to reusable subgraph helpers (for example,
  carrying an optional `*wf.Budget` for `MaxVisits`), never package-global `sync.Map`s or
  large bags of closures.

## Agent recovery contract

Every agent state offers coordinator recovery (`wf.InstructionRecovery`: `restart` up to
`wf.RecoveryRestarts`, or `give-up`) by default before taking an exhausted, stalled,
lost-cap, or class-routed (`OnClass`, `Def.OnFailure`, `Def.OnFailureAs`) failure edge.

Call `.GraphRecovery()` on `wf.RetryPolicy[S]` only when the workflow graph itself owns
recovery and must take failure edges immediately without a coordinator offer. `Def.Lint()`
enforces `wf.RuleAgentRecovery` (`"agent-recovery"`) on `.GraphRecovery()` (and deprecated
`.NoRecovery()`): every reachable failure edge of that agent state (including unoverridden
`Def.OnFailure` / `Def.OnFailureAs` defaults) must target a distinct non-terminal
recovery/fallback state that can still reach a delivered terminal (`wf.Success` or
`wf.Partial`), or a child stop whose hosting parent `Sub`, `Map`, or `SpawnGraph` handles
it without dooming the run (such as a `Sub` `OnExit` into parent recovery, a `Map`
`AllSettled` or `AllOK` `partial` route into a collector, or a `SpawnGraph` `AllSettled` +
`ContinueSiblings` `met` route). Jumping directly to `wf.Success`/`wf.Partial`, targeting
the agent itself, or routing into a stop-only subgraph fails `Def.Lint()`.

## Test failure, repair, and verification

Prefer immediate inline repair over late stop-gates: put `wf.Check`/`wf.Checkf` on an
agent's submission when the evidence exists at submit time, or use `wf.Reject` /
`wf.RejectOf` / `SendBack` (with bounded returns and a fallback) for late judgments. Keep
unfixable environment/tool errors (`wf.Unavailable`) separate from completed negative
results, and give every agent a `Blocked` route for unmet preconditions (`failed --class
blocked`). Inspect `wf lint` for `late-refusal` notes.

Use `examples/resumable/def.go` for observation-backed `DoneWhen` and `Uncertain`,
`examples/unavailable/def.go` and `examples/checkrepair/def.go` for outcomes and bounded
repair, `examples/sendback/def.go` for explicit `SendBack`, and `examples/spawngraph/def.go`
for `SpawnGraph` incremental expansion and partial assessment with
`wftest.SubmitNode` and `wftest.FailNode`. See the engine's
`wftest/spawn_graph_test.go` for drop propagation. When editing an existing
definition, compare renders and `Def.Hash()`
before adopting a live journal.

| Check | What to inspect |
| --- | --- |
| Lint and graph render | Run `d.Lint()` (including `RuleAgentRecovery` / `"agent-recovery"` on `.GraphRecovery()` states and `RuleLabel` / `"label-format"` validating `[a-z0-9][a-z0-9_-]*` on `.Labels(...)` and progress track names across root and child definitions), `d.LintExec()` for executable arguments, and `d.LintSound()` for stops, refusal loops, and cycle bounds. `examples/tour/def_test.go` and `examples/spawngraph/def_test.go` also run `LintChecks` and `LintReachability`. Inspect with `go run ./cmd/workflow graph <def>` (which renders `labels=[...]` on labeled states). |
| Journal relocation | `wftest.Check` runs `wf.CheckJournalRelocation`. Supply realistic roots and bound paths, fix any reported journal field, and re-run the consumer. |
| Structure and hash | Compare baseline and candidate renders and hashes before adopting a live journal. |
| Scripted paths and `SpawnGraph` | Drive representative results, adapter faults, and node outcomes (`wftest.SubmitAt`, `wftest.SubmitNode`, `wftest.FailNode`) into the real graph; assert route, terminal, dropped nodes, required evidence, and side effects. |
| Paged delivery | Give the simulation `wftest.Cap(n)` and `wftest.PagedPrompts()` for the 3 KiB default, or use `wftest.PagedPromptsIn(env)` with a harness's own `harness.PromptEnvelope`. |
| Headless single-shot | Give the simulation `wftest.Cap(n)` and `wftest.WithHeadless(coordinatorHarness, wftest.NewFakeHeadless())` (or `nil`) to test cross-harness single-shot spawns and inspect `tr.HeadlessLaunches()` without starting external CLIs. Use `wf prompt list` and `wf prompt render` to inspect declared templates and previews. |
| Model class and harness simulation | Pass `wftest.WithModelClass(harness.ModelClassCompact)` (or `WithHarness("claude")` + `WithModelMap(...)` / `WithLabelRules(...)` / `WithModelMapSpec(...)`) in wave play or `Cap(n)` to test `wf.ModelClass()` prompt branches, tier resolution, and `@<label>[+<label>...]` combination routing (specificity-first, then list order) deterministically without host environment dependence. |
| Capability hints, labels & per-role policies | Confirm every state that changes the workspace declares `wf.Writable()` (read-only states omit it), attach orthogonal atomic `.Labels(...)` across domain, activity, and role axes (`design`, `code`, `roast`, `scout`, `judge`, `critique`, `verify` rather than compound `roast-design` / `roast-code`) so `profiles.toml` `@<label>[+<label>...]` rules and `[profiles.<name>.headless.roles.<role>]` tables (accepting single labels, `"roast+design"` combinations, or state paths for `sandbox`, `mcp`, `skills`, `builtin_tools`, `allow_tool`, `disallow_tool`, `min_mcp_tools`) can target any intersection independently, expose tunable workflow knobs via `d.Param(...)` and `wf.Options[T]`, declare `wf.Network()`, `wf.Shell()`, or `wf.Browser()` on roles that require them, scope MCP servers, built-in tools, skills, minimum MCP tool counts, and tool permissions per role with `wf.MCPNone()`, `wf.MCPOnly(path)`, `wf.MCPAdd(path)`, `wf.MCPDefault()`, `wf.BuiltinTools(...)` (keeping `"Bash"` on headless Claude steps that submit via `wf done`/`wf failed`), `wf.SkillsNone()`, `wf.SkillsDefault()`, `wf.DisableSkills(...)`, `wf.AllowedTools(...)`, `wf.DisallowedTools(...)`, `wf.RequireMCPTools(server, minCount)`, or `SpawnGraph` `NodeSpec.Tools` (tagging pure reasoning, synthesis, and judge roles `wf.MCPNone()` / `wf.SkillsNone()` so they neither pay unneeded schema token overhead nor trigger gateway registration or external MCP server health checks), add `wf.NotesFile(name)` on long-running steps that should preserve incremental scratch notes across lost-attempt retries, bound per-parent sticky-cache contention on wide multi-turn `ForkFrom` waves with `wf.ForkShardSize(n)` or `wf.MaxConcurrentForks(n)` (`n >= 1`, requiring an effective `ForkFrom` on the state or an enclosing spawner, overridable via `profiles.toml` `fork_shard_size` / `max_concurrent_forks` or `run --headless-fork-shard-size` / `--headless-max-concurrent-forks`, and observable via `UsageReport.ByForkParent` and `CacheResetWarnings`), and keep prompt-prefix tool/skill settings aligned across siblings sharing a `ForkFrom` prefix (forked and resumed headless launches verify observed MCP server and tool parity against their parent/prior session where supported, falling back to a fresh session on fork drift). When using `Registration.ResolverFactory` / `RequireGateway` or `wf.RunIsolated`, verify fail-closed capability preflight, disjoint `StateRoot` isolation, compiled-binary `Def` registration for headless agent sub-runs, and two-state delivery telemetry (`Engine.MCPTelemetry` / `workflow mcp-report <run> [--json]` and `UsageReport` `ParentLink`, `Tags`, and interval-unioned `MCPWaitMS`). In downstream CLI test suites, isolate `XDG_CONFIG_HOME` in `TestMain` (or pass `--no-profile`) so a developer's user profile files never alter deterministic test runs. |
| Live eval | Verify that a real harness and model produce usable results, recover within bounds, and leave expected receipts; attribute failures to task, workflow, engine, or setup from the journal. |

Use `wftest.Check(factory, cfg)` with a fresh simulator and world per call. Start with
`examples/tour/checker/checker.go` for valid/progress outputs, and `examples/feature/checker/checker.go`
for `FuzzEffectSequence` and gate answers. Keep continuing runs on their baseline pin and
inspect the first changed edge, binding, or effect before adopting or rewinding.
