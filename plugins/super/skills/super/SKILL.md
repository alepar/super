---
name: super
description: Use when writing or changing a Go super workflow definition, adding a phase, diagnosing a workflow route or binding, reviewing the tests for a definition, or driving or resuming a super workflow run.
---

# Author a super workflow

Design workflows around **10–15 coarse, goal-driven stages** with real agent autonomy
instead of micro-choreographed handoffs. State the goal and what done looks like in
prompts; reserve hard rules for machine contracts (typed JSON outputs, printed engine
verbs), user-reserved decisions, or external side effects.

1. Fetch and pin `github.com/alepar/super` using **Build a one-off** below, resolve its
   module directory from `$GOMODCACHE` (`engine_dir="$(go list -m -f '{{.Dir}}' github.com/alepar/super)"`),
   and read `$engine_dir/docs/ENGINE.md`, `$engine_dir/COORDINATOR.md`,
   `$engine_dir/examples/tour/def.go`, `$engine_dir/examples/spawngraph/def.go`, and
   `$engine_dir/examples/tour/sim_test.go`. Use the same engine revision for the API
   reference, build, and verification.
2. Put judgment in agents, execution in commands, decisions from typed values and declared
   `Observes` in computes, and reserved human choices in gates. Keep live mid-run state in
   the engine's SQLite `run.db`—never in external trackers (`bd`, GitHub, Jira). External
   trackers belong only at workflow edges (reading launch context into parameters or
   optional end-of-run/artifact marking such as `herdr-graph`).
3. Validate agent submissions inline (`wf.Check`) when the data exists then, and route
   late rejections (`wf.Reject`, `SendBack`, bounded `MaxVisits`) or unmet preconditions
   (`failed --class blocked`) to bounded repair or advisory continuation rather than late
   stop-gates after sunk work.
4. Derive readiness, status lines, final report, and terminal outcome from **one pure
   immutable `Compute` assessment** over typed facts (`OutputOf`, `Joined`, `GraphJoined`,
   `Observes`). Never patch rendered prose on disk or re-parse reports in scripts.
5. Run `Lint`, `LintExec`, `LintSound`, and `wftest` scripts/checks on realistic fixtures,
   corroborating agent test claims with execution receipts:

   ```sh
   GOWORK=off go test ./... -count=1
   ```

## Choose the right composition primitive

| Workload | Primitive | Why |
| --- | --- | --- |
| Fixed compile-time stages or sub-lifecycle | `NewAgent` / `NewCommand` / `NewCompute` / `NewSub` | Explicit typed inputs, `wf.Yield` exits, and parent `Exits(...)` mapping. |
| Flat homogeneous fan-out | `wf.Map` (`wf.NewMap`) | Same typed child template N times with independent items and no inter-item edges. |
| Bounded dynamic sub-DAG | `wf.SpawnGraph` (`wf.NewSpawnGraph`) | Allowlisted `.Template`/`.Templates`, `GraphBounds` (`MaxNodes`, `MaxDepth`, `MaxExpandRounds`), pure `.OnNodeSettled` incremental DAG expansion, upstream-failure drop propagation, and `AllSettled`/`AllOK` joins (`wf.GraphJoined`) without global wave barriers or scratch JSON files. |

## Extend one phase at a time

Use states only for work with its own input or outcome, a recovery boundary, a separately
checked effect, parallel workers, or a reserved human decision. Keep closely related
judgments in one state. Use concrete structs, small capability-complete interfaces only at
real seams, and explicit typed builder structs for reusable subgraphs (never package-global
maps or adapter/harness name switches).

Use Go structs/enums (`description:"..."`, `Enum.Describe`), `wf.PromptTemplate`, and
`form.Of[G]`/`sink` typed values as the single source of truth—zero prose-parsing or ad-hoc
scratch JSON state files. Trace every input to a producer on every reachable path,
including retries, re-entry, and failed producers.

| Need | Current API |
| --- | --- |
| Compile-time embedded assets & sealed prompts | Bind shipped prompts, templates, scripts, and reference directories at compile time via `assets := d.Assets(embedFS, "subdir")` (takes concrete `embed.FS`, returns opaque `wf.AssetSet`; children inherit unless they declare their own). Pass sealed handles (`assets.File("step.tmpl.md")`, `assets.Dir("profiles")`) to `wf.PromptTemplate`, `wf.PromptTemplateFor`, `wf.PromptFile` (with optional `.JSONPointer(...)`), `wf.PromptFor`, `wf.BoundAssetFile`, and `wf.BoundAssetDir`, and use `.Ref()` (`"{assets}/..."`) for `shell.Run` / `wf.NewCommand`. `wf.PromptText` accepts only compile-time string constants (rejecting runtime strings such as `os.ReadFile` at compile time). Prompt files/templates read directly from memory; `{assets}` materializes lazily under `<RunDir>/assets/<digest>/` only when bound by a prompt or command. `Def.Hash()` is purely structural (raw asset bytes excluded; per-state file, template-include, and recursive `dir-sha256` digests live in `StateIDs` for `dev rewind --to unchanged`). For tests, use `wftest.MemAssets(d, map[string]string{...})`, `wftest.PromptText(s, ...)`, `wftest.WithAssets(dir)` (override testing), and `wftest.CheckNoCheckoutDeps(t, "./...")`; for local CLI iteration, run `<bin> assets extract --out <dir>` and pass `--assets <dir>` (warning mode). |
| Plain unconditional edge | `step.ThenTo(next, "receipt verified")` |
| Unconditional edge with a write | `step.Then(step.To(next, "receipt recorded").With(effect))` |
| Exhaustive enum verdict | `wf.RouteValue` for the whole output; `RouteCases(wf.Cases(...))` with a selector for a field. |
| Inline or bounded repair | `wf.Checkf` (or `wf.JSONSchemaCheck[O](name, schema, extract)` / `wf.ToolOutputSchemaCheck[O](tool, extract)` to validate extracted JSON payloads against Draft-07/2020-12 JSON Schemas with zero external deps) on submission when evidence exists then; `wf.Reject` / `wf.RejectOf` or `SendBack(target, label, reasons, max, fallback)` for late judgments. Separate `wf.Unavailable` faults from completed negative results. |
| Bounded recovery & preconditions | `wf.Attempts(n, exhausted)` (includes initial attempt), `wf.Retry`, `wf.RetryRoute(max, fn, candidates...)` for dynamic exhaustion routing, `wf.MaxVisits` for re-entry, and `OnFailures(..., wf.Blocked, wf.Unavailable, wf.Uncertain)` so agents can report `failed --class blocked`. Agent faults (exhaustion, stall, lost cap, and class routes such as `wf.Blocked` or `wf.Unavailable`) offer coordinator recovery by default before taking the failure edge; call `.GraphRecovery()` on the retry policy only when the graph itself handles recovery (`Def.Lint()` rule `agent-recovery` / `wf.RuleAgentRecovery` verifies every reachable failure edge routes to a distinct non-terminal recovery/fallback state that can reach a delivered outcome, or to a parent-handled child stop; `.NoRecovery()` is deprecated and enforces the same rule). Transient aborts (`failed --class transient`) are classed `wf.Aborted`, distinct from check/precondition refusals (`wf.Refused`), so `OnClass(wf.Refused, ...)` and `OnClass(wf.Aborted, ...)` / `OnClassBackoff(wf.Aborted, ...)` route independently. |
| Verifier-driven retry escalation, retry-forking & submission refusal caps | On submitted validation refusals (`wf.Check`/`wf.Checkf`) and `SendBack`/`wf.Reject` returns (never on `Aborted`, lost leases, `Stale`, `Unavailable`, or `Blocked` faults), the engine automatically steps effort up the target harness's effort ladder and forks the prior cleanly-settled single-shot headless session where supported (`wf.Forked()` evaluates `true`). Both `wf done --stdin` and file-delivered `wf done` keep the current attempt open on schema, artifact, or `wf.Check`/`wf.Checkf` refusals (`exit 5`, `JournalSubmissionRefused`) so the agent self-corrects in place without a mandatory separate `wf validate` loop, up to `RetryPolicy.MaxRefusals(n)` (`wf.DefaultMaxSubmissionRefusals` = 5 when omitted or `0`; `MaxRefusals(1)` spends the attempt on the first refusal; `n < 0` or non-agent usage fails `Def.Lint()` `wf.RuleAgentRetry`; included in `Def.Hash()`). On `RetryPolicy[S]`: `.StartEffort("low")` opts a test/oracle-verified worker into low-start escalation; `.Escalate(wf.EscalationStep{Tier, Effort}, ...)` declares an explicit tier/effort ladder (clamping at the last rung); `.NoEscalate()` pins effort; `.NoForkRetry()` forces a fresh session on retry. Size `.NoProgressAfter(n)` at or above the desired ladder length (or omit it on short ladders). Never lower attempt-1 effort on unchecked scouts, reviewers, or judges, or on steps whose `wf.Check` only validates JSON shape. |
| Bounded dynamic sub-DAG | `wf.NewSpawnGraph[S](d, fn)` with `.Templates(...)`, `.Bounds(wf.GraphBounds{...})`, optional `.OnNodeSettled(...)`, `.Join(wf.AllSettled(), met, partial)`, per-node `NodeSpec` overrides (`Tier`, `Family`, `Model`, `Effort`, `Tools`, `Writes`), read via `wf.GraphJoined(c, g)` + `wf.DecodeNodeResult`. |
| Per-role capability hints | Add `wf.Writable()`, `wf.Network()`, `wf.Shell()`, or `wf.Browser()` to the agent state's `Dispatch(...)` (`wf.Writable()` also requests a writable headless launch). Read-only steps omit `wf.Writable()`. |
| Per-role MCP, tool & skill policies | Add `wf.MCPNone()`, `wf.MCPOnly(path)`, `wf.MCPAdd(path)`, `wf.MCPDefault()` (paths are clean forward-slash workspace-relative or absolute; `MCPDefault()` resets a lower-layer `MCPNone`/`MCPOnly`/`MCPAdd` back to login-home MCP), `wf.BuiltinTools(names...)` (bare built-in tool names such as `"Bash"`, `"Read"`, `"Grep"`, or sole `"default"` to restore harness defaults on merge or sole `"none"` for none; passed verbatim on Claude `--tools` — include `"Bash"` so headless children can run `wf done`/`wf failed`), `wf.SkillsNone()` (blanket disable of slash commands/skills via `--disable-slash-commands` on Claude/AGY, clearing inherited disabled paths), `wf.SkillsDefault()` (resets a lower-layer `SkillsNone`/`DisableSkills` back to harness defaults), `wf.DisableSkills(paths...)` (per-path `SKILL.md` exclusion via `-c skills.config=[...]` on Codex; clean workspace-relative or absolute), `wf.AllowedTools(rules...)`, `wf.DisallowedTools(rules...)`, or repeatable `wf.RequireMCPTools(server, minCount)` (`minCount > 0`) to `Agent.Dispatch(...)`, or set `Tools: &wf.ToolPolicy{MCP, Skills, BuiltinTools, AllowedTools, DisallowedTools, MinMCPTools}` on a `SpawnGraph` `NodeSpec`. Tag pure reasoning, synthesis, or judge states with `wf.MCPNone()` (and `wf.SkillsNone()` where appropriate) so they load zero MCP servers (clearing any inherited MCP config and `MinMCPTools`). Harnesses that lack an option or init tool-count visibility continue with the supported subset and record a deduplicated capability warning (on Codex, `MCPOnly`/`MCPAdd`, MCP-scoped `mcp__<server>__<tool>` rules, `MCPNone` per-server `enabled=false`, `DisableSkills` per-path `skills.config`, and `RequireMCPTools` `required=true` translate natively while `BuiltinTools`, `SkillsNone`, built-in tool permission rules, and exec tool-count checks degrade gracefully). `Def.Lint()` (`wf.RuleDispatchHint`) rejects repeated options (including two MCP options or two skill options on the same state) or repeated `RequireMCPTools` server names, dirty or option-shaped (`-`...) paths/server names/tool rules, invalid built-in tool names or mixed `"default"`/`"none"` sentinels, non-positive `minCount`, `MCPNone()` + `RequireMCPTools(...)`, empty lists, and literal allow/deny overlap; `Map.Dispatch` and `SpawnGraph.Dispatch` reject static tool/skill options (declare them on child `Agent` states or `NodeSpec.Tools`). |
| MCP gateway interception (`mcpgw` & `Registration.ResolverFactory`) | Set `Registration.ResolverFactory` (`mcpgw.ResolverFactory`), optional `Registration.RequireGateway` (`bool`), and optional timeout defaults `Registration.{GatewayToolTimeout, GatewayStartupTimeout, GatewayServerTimeoutMargin}` (overridable via `--mcp-gateway-tool-timeout` / `--mcp-gateway-startup-timeout` or `profiles.toml` `[profiles.<name>.headless]` `mcp_tool_timeout`, `mcp_startup_timeout`, `mcp_tool_timeouts.<harness>`, `mcp_startup_timeouts.<harness>`) to serve Go-backed or sub-workflow-backed virtual MCP tools over loopback Streamable HTTP JSON-RPC 2.0 (`mcpgw`, zero `wf`/`harness` imports). Wrap expensive deterministic tools with `mcpgw.NewSingleFlightResolver(mcpgw.SingleFlightConfig{Store, LeaseStore, ...})` (paired with `fsstore.Open` for exact-byte storage and `flock`-backed cross-process leases) and optional `mcpgw.WithValidateToolInputs(true)` / `mcpgw.WithValidateToolOutputs(true)` (`mcpgw.ValidateJSONSchema`). Hosted embedded inside `wf.RunDriver` / `workflow drive` (Mode A, which subtracts a deadline margin via `wf.ServerCallTimeoutWithMargin` so server timeouts fire cleanly before client disconnects) or out-of-process via `<bin> gateway serve <def>` (Mode B, checked via `GatewayHealth.CallTimeoutMS`), the engine mints per-launch `0600` `MCPModeOnly` configs while pinning `ToolSig` to `"mcpgw:" + catalogDigest` for warm-key and `SeedShared` prefix parity, enforces fail-closed capability preflight (`MCPConfig` + `NoMCP`, no custom `--headless-cmd`) and pre-commit `tools/list` `InventoryVerified` gates on `wf done`, and bypasses registration cleanly on states tagged `wf.MCPNone()`. Inspect two-state delivery correlation and post-write `DeliveryReceipt`s via `Engine.MCPTelemetry` / `workflow mcp-report <run> [--json]`. |
| Programmatic isolated sub-runs (`wf.RunIsolated`) | Call `wf.RunIsolated[Out](ctx, wf.IsolatedRunConfig{Def, Registration, Workspace, StateRoot, ParentStateRoot, Budget, ResumeRunID, ResumeStopped, ...})` (for example inside `mcpgw.Resolver.Resolve`) to drive a sub-workflow in a disjoint `StateRoot` (rejecting overlap with `ParentStateRoot` or ambient `SUPER_WF_STATE_DIR`), scrubbing parent workflow/harness identity and `SUPER_WF_MCP_GATEWAY_CONTROL` env vars (no recursive gateway inheritance unless `cfg.ResolverFactory` is explicitly set), applying optional `Budget` (`*wf.RunBudget`), resuming an existing or budget/gate-stopped isolated run in place via `ResumeRunID` + `ResumeStopped`, decoding terminal `wf.Yield` values via `DecodeRunValue` (`HasValue`, `Value`), and returning best-effort `Usage` (`ParentLink`, `Tags`, token/cost and MCP metrics) on every exit path (completion, pause, cancel, or error). **Compiled-binary `Def` contract:** if the isolated `Def` dispatches headless agent children (whose subprocesses re-invoke `cfg.Binary` / `os.Executable()` for `prompt`, `done`, or `failed`), that `Def` must be registered in the compiled binary's `wf.MainConfig.Defs` at the matching definition hash; pure in-process `Compute`/`Command` sub-runs have no child CLI callbacks. |
| Visit-scoped scratch notes across retries | Add `wf.NotesFile(name)` (clean forward-slash relative filename/path) to `Agent.Dispatch(...)` to allocate a deterministic visit-scoped scratch path under `<RunDir>/scratch/notes/...` (inside `StateDir`, writable even in read-only sandboxes). The path persists across retries of the same visit, stays distinct across states/instances/`SendBack` revisits, is never recorded in `SubmittedData.Artifacts` or checked on `done`, and is surfaced in the prompt and retry preamble (alongside any allocated artifact paths on lost-attempt retries). Rejected on `Map.Dispatch` and `SpawnGraph.Dispatch`. |
| Optional path parameter | `d.Param("spec").OptionalPath(wf.WorkspaceRelative)` (or `wf.RunRelative`): absent or empty stays unset, non-empty validates/normalizes like `Path(base)`, and `PromptTemplate` binds it as an optional `Path`. |
| Prior command, retry refusal, or child calibration | `wf.CommandOutputOf(c, cmd)` reads a prior `Command`'s `RunResult`; `wf.LastRefusal()` exposes prior attempt refusal reasons to retry prompts; `wf.ExampleChildResult(sub, val)` supplies a `Sub` child result override in calibration checks. |
| Per-visit `SpawnGraph` concurrency | Set `wf.GraphSpec.Parallel` in the builder's returned spec. It does not change the definition hash; zero or less uses the builder's limit. |
| Zero-copy trajectory forking & per-parent fan-out control | `wf.ForkFrom(upstream)` on `Agent.Dispatch(...)`, `Map.Dispatch(...)`, or `SpawnGraph.Dispatch(...)` so single-shot headless children fork `upstream`'s session trajectory — including on retries after kills, crashes, timeouts, transient aborts, or `Unavailable` backoffs (falling back to a fresh session when unavailable, mismatched, or after `LostCauseForkMCPMismatch`; on verifier-driven retries and `SendBack`/`wf.Reject` returns, retry-forking a persisted prior settled session takes precedence, while ephemeral leaves re-fork `upstream`); pair with `wf.Forked()` (`FORKED` flag in `PromptTemplate` for `{{#if FORKED}}...{{else}}...{{/if}}`) to omit redundant context when forked while keeping a complete fallback prompt. For high-fan-out multi-turn forked waves, add `wf.ForkShardSize(n)` (or `wf.MaxConcurrentForks(n)`, `n >= 1`, also accepted on `Agent.Dispatch`, `Map.Dispatch`, and `SpawnGraph.Dispatch` when an effective `ForkFrom` is present, and tunable per run via `profiles.toml` `[profiles.<name>.headless]` `fork_shard_size` / `max_concurrent_forks` or `run --headless-fork-shard-size N` / `--headless-max-concurrent-forks N`, strictest positive cap wins): on sticky-cache-key harnesses (`ForkMeta.SharedCacheKeyForks`, e.g. Codex), `ForkShardSize(n)` automatically creates parallel 1-turn persisted shard bridges of the completed upstream session so all children run concurrently with at most `n` children per cache key (zero-cost no-op on Claude), while `MaxConcurrentForks(n)` throttles concurrent forks per parent in the hand-out queue at zero extra token cost. |
| Per-model-class prompt guidance | Pass `wf.ModelClass()` to `PromptTemplate` / `PromptTemplateFor` (binds `MODEL_CLASS` as an Enum: `compact`, `standard`, `frontier`, `unknown`) and branch with `{{#if MODEL_CLASS is compact}}...{{/if}}`. Both `wf.ModelClass()` and `wf.Forked()` are control inputs that never leak into `## Inputs` or fail `UnusedInput` in sections of `PromptTemplateFor` that do not reference them; test deterministically in `wftest` with `wftest.WithModelClass(...)`, `wftest.WithHarness(...)`, `wftest.WithModelMap(...)`, `wftest.WithLabelRules(...)`, or `wftest.WithModelMapSpec(...)`. |
| Delivered result with work outstanding | `PartialWhen` on a success terminal; a child ending `Partial` settles `Accepted`. Read readiness at parent via `wf.ChildOutcome` or yielded fields. |
| Phase progress & ETA tracking | Call `.TrackProgress(name)` on `Map` or `SpawnGraph` so the engine times non-cancelled child executions automatically, or attach `wf.SetProgress(track, total, done, bounded)`, `wf.AmendProgress(track, deltaTotal, deltaDone, bounded)`, and `wf.ClearProgress(track)` on edges for workflow-managed phases (`form.UsageLabel`, checked by `wf.RuleLabel`). Set `bounded=true` only when the phase's remaining work is closed; open scopes (`bounded=false`, `Requery` maps, and `SpawnGraph`s with remaining expansion rounds) render `≥` total `(scope open)` so readers see the scope may still grow. Tracks show `(learning)` until two units finish, then a coarse phase ETA range computed from the currently known total using active run time (pausing and suppressing the ETA when the run pauses or blocks on a human gate). |
| Usage attribution & label routing by phase or role | Call `.Labels(labels ...string)` on `Agent`, `Sub`, `Map`, `SpawnGraph`, or `Def` (`[a-z0-9][a-z0-9_-]*`; multiple calls accumulate). Prefer small, orthogonal atomic tags along domain (`design`, `code`, `critique`), activity (`orient`, `roast`, `verify`), and role (`explore`, `scout`, `dedupe`, `judge`) axes rather than minting compound tags (`roast-design`, `roast-code`), and keep distinct responsibilities (such as critic vs fixer) separable by their inherited tag set. Units inherit the sorted deduplicated union of their own, their `Def`'s, and every ancestor spawner/definition's labels; the driving coordinator session is labeled `"coordinator"`. Labels drive grouped usage totals (`wf usage`) and single- or `+`-combined operator overrides in `profiles.toml` / CLI flags (`@<label>[+<label>...]=<model>`, `@<label>[+<label>...].effort=<effort>`, `@<label>[+<label>...].harness=<harness>` where most tags wins and equal tag counts break by order, plus `[profiles.<name>.headless.roles.<role>]` — accepting single labels, `"roast+design"` combinations, or state paths — with `mcp`, `skills`, `sandbox`, `builtin_tools`, `allow_tool`, `disallow_tool`, `min_mcp_tools`; inspected via `workflow models <def> [--json]`). |
| Workflow settings & TOML run profiles (`profiles.toml`) | Expose user-tunable workflow settings (depth modes, round limits, feature toggles, structured knobs) via `d.Param(...)` and `wf.Options[T]` (`Registration.DefaultOptions`). Profiles feed `[profiles.<name>.params]`, `[profiles.<name>.options]`, and `[profiles.<name>.workflows.<def>]` into these settings. CLI `--param` and `--options` override profile defaults. Inspect merged settings with `workflow profiles --show <name> --workflow <def>`. |
| Discovering & validating supported harness models | `--model-map` validates mapped tier, `all`, `<harness>.<tier>`, and `@<label>` models (and headless model+effort compatibility) immediately at `run` and `resume` (failing fast with exit 2 `refused:` and a `fix:` hint when a model is unsupported by the target harness's live catalog or validator, or when a headless `agy` effort-suffixed model slug conflicts with an explicit `.effort` override). Run `workflow models <def> [--json]` to inspect a definition's tiers, `@<label>` targets, and per-harness model discovery commands: **Antigravity (`agy`)** `agy models` (column 2 display names such as `Gemini Neon (High)` plus `inherit, flash_lite, flash, pro` for interactive `invoke_subagent`; column 1 canonical slugs, their unsuffixed base slugs such as `gemini-4-carbon` for dynamic `--effort`, plus `inherit` for `--headless agy`), **Codex (`codex`)** `codex debug models` in the target profile, **Claude (`claude`)** aliases (`opus`, `sonnet`, `haiku`, `opusplan`, `default`) or full `claude-*` model IDs, **pi (`pi`)** `pi --list-models`. |

Read [Workflow recovery, contracts, and verification](workflow-checks.md) for `SpawnGraph`
composition, typed contracts, single immutable assessment design, write coordination,
phase progress tracking, and verification checks.

`wf.ModelTier` delegates model selection to the target harness and operator.
Light defaults to medium effort where available. Standard, Strong, and Top
use high on Claude, Codex, AGY, and Pi. Pi keeps low for Light on DeepSeek V4.1
Flash. Codex picks the newest selectable version in each unpinned tier family
(Luna, Terra, Sol, Astra), while AGY uses Hydrogen, Helium, Carbon, and Neon.
Use `{{#match @class}}` for concrete model classes after routing and `#otherwise`
for inherited or unknown models.

### Tag logical step groups and expose settings for profiles

Design definitions so operators can route model families, harnesses, MCP policies, sandboxes,
and workflow knobs declaratively in `profiles.toml` without editing Go source:

- **Tag every logical group of agent steps with orthogonal `.Labels(...)`:** Attach small,
  composable atomic labels across domains, activities, and roles (`design`, `code`, `critique`,
  `roast`, `verify`, `explore`, `scout`, `judge`) rather than minting compound hyphenated tags
  (`roast-design`, `roast-code`). Keep distinct responsibilities that users may route to
  different model families, efforts, harnesses, MCP servers, or sandboxes—such as a read-only
  critic (`roast` + `code`, `critique`) versus a workspace-mutating fixer (`code`)—distinguishable
  by their inherited tag set rather than collapsing an entire loop under identical tags. That
  lets one `profiles.toml` map `@design.harness=agy`, `@roast+design.harness=claude`,
  `@roast+design+scout=fable`, `@roast+code.harness=codex`, and per-role
  `[profiles.<name>.headless.roles.<role>]` tables (supporting single labels, `"roast+design"`
  tag combinations, and state paths with `mcp`, `skills`, `sandbox`, `builtin_tools`,
  `allow_tool`, `disallow_tool`, `min_mcp_tools`) cleanly per intersection, and makes
  `workflow models <def>` and `workflow usage <run>` self-explanatory.
- **Put workflow settings in `d.Param(...)` and `wf.Options[T]`:** Expose user-tunable
  workflow settings (depth presets, review/repair round caps, feature flags, structured
  thresholds) through `d.Param(...)` and typed `wf.Options[T]` (`Registration.DefaultOptions`)
  instead of custom config files or environment variables. Engine `profiles.toml` resolution
  automatically feeds `[profiles.<name>.params]`, `[profiles.<name>.options]`, and
  per-definition `[profiles.<name>.workflows.<def>]` overrides (including nested TOML
  subtables such as `[profiles.<name>.workflows.<def>.options.<group>]` for nested option
  structs or maps) into `d.Param` and `wf.Options[T]` with strict field validation and CLI
  `--param` / `--options` precedence.
- **Ship optional workflow presets with `wf.MainConfig.BuiltinProfiles`.**
  Use `wf.ParseProfileFile` or `wf.MustParseProfileFile` with `//go:embed` and
  call `wf.ValidateBuiltinProfiles(cfg)` in downstream tests. Put options and
  `@label` rules under `[profiles.<name>.workflows.<def>]` when they apply to
  particular definitions. Declare any field that must override a shared
  default directly on the workflow built-in. A value inherited from an engine
  harness preset has engine precedence. Pair a harness-specific model with
  its same-label harness in one `model_map` array. The merged profiles can
  inherit that pin only when its harness wins for the label. Set both rules
  when a preset requires a different harness and a specific model.
- **Configure workflow user and project layers on the named binary.** Set
  `wf.MainConfig.UserProfilePath` to a path such as
  `super/my-workflow/profiles.toml` relative to `${XDG_CONFIG_HOME:-$HOME/.config}`
  and `wf.MainConfig.RepoProfilePath` to `.super/my-workflow/profiles.toml`
  relative to the workspace. Each stack uses `built-in < user < project`.
  Workflow values override shared values from `super/profiles.toml` in the
  user config directory and `.super/profiles.toml` in the workspace. Use
  `base = "<name>"` to inherit one profile, including a lower definition of
  the same name. Move old `super-workflow/profiles.toml` and
  `.super-workflow/profiles.toml` files to the shared paths. The engine no
  longer searches the old paths.

## Design for token and KV-cache efficiency

Input re-reads and cache rewrites dominate multi-agent workflow cost, and turn count drives
most of the variance. Design around **zero-copy tokens**: never ask an agent to re-emit
content it just read, and offload mechanical work to `Command`/`Compute`.

- **Zero-copy trajectory forking (`wf.ForkFrom` + `wf.Forked()`):** When a `Map` or
  `SpawnGraph` fan-out needs shared context (files, diffs, specs) in KV cache, run
  one terse, read-only explorer agent that opens only the shared inputs and submits a
  minimal done output (never summarizing what it read). Attach `wf.ForkFrom(explorer)` on
  the downstream `Agent`, `Map`, or `SpawnGraph` so headless siblings fork that trajectory
  (with an automatic 1-turn target-model bridge fork when model or effort changes across
  `>= DefaultForkMin` siblings on Claude/Codex, and a clean fresh fallback elsewhere). Pair
  with `wf.Forked()` (`{{#if FORKED}}...{{else}}...{{/if}}`) so forked children skip
  redundant reads while fresh fallbacks remain self-contained. When downstream reviewers or
  auditors must cite line numbers (or specific metadata), have the explorer read in that
  format (e.g. `nl -ba`) so forked siblings do not re-read cached files just to get line
  numbers. On wide multi-turn fan-outs (for example `6+` concurrent forked workers on
  sticky-cache-key harnesses such as Codex), attach `wf.ForkShardSize(3)` (keeps full
  parallelism by sharding the completed upstream session into parallel 1-turn persisted
  bridges; no-op on Claude) or `wf.MaxConcurrentForks(3)` (throttles concurrent forks per
  parent at zero bridge cost), and check `UsageReport.ByForkParent` / `CacheResetWarnings`
  in `wf usage` and `wf status` for mid-session prompt-cache resets.
- **Prefix-rent crossover, bridge tax, and writable-fork limits:** Every forked child pays
  `0.1x` cache-read rent on the inherited prefix on *every* turn: fork broad-context waves
  (e.g. codebase scouts) and compact spec-only waves, while letting localized multi-turn
  workers (e.g. per-finding verifiers touching 1–2 files over 10+ turns) start fresh rather
  than carrying a large unrelated explorer tail. Changing effort (e.g. `high -> medium`) can
  invalidate KV cache past the static system+tools prefix just like a model switch, so the
  automatic 1-turn bridge pays `1x` tail prefill upfront before amortizing over `N`
  children—match explorer and child effort where possible, or keep the explorer tail compact
  before cross-effort/cross-model fan-outs. Because some harnesses disallow forking into
  writable sandboxes (falling back to fresh launches), do not place a pre-explorer before
  writable worker waves unless the target harness supports writable forks, or the explorer
  is pure unamortized overhead.

- **Turn-count reduction (KV-cache rent):** Even warm sessions pay `0.1x` cache-read rent
  on the entire accumulated context on every turn. Minimize round-trips by offloading
  deterministic prep (diff hunks, changed-file/symbol/test inventories, targeted file slices,
  report assembly) to `wf.NewCompute` / `wf.NewCommand` before agents start, and telling
  agents in prompt guidance to batch independent read-only shell checks (e.g. multiple
  `nl -ba` / `rg` calls) into one command rather than one file per turn. The engine's
  `done --stdin` and file-delivered `done` commands both validate the output and keep the
  attempt open on exit 5 (up to `RetryPolicy.MaxRefusals`, default 5) so the worker
  self-corrects in place without an extra `validate` turn.

| Use this | Avoid this |
| --- | --- |
| Batching independent read/search calls into one shell command and offloading deterministic prep (diff hunks, file slices, test inventories, report assembly) to `wf.NewCommand` / `wf.NewCompute` | One-file-per-turn read loops (`nl -ba` / `rg` across 10 separate turns) or making an agent assemble deterministic inputs |
| `wf.ForkFrom` + `wf.Forked()` on broad-context waves (scouts) or compact spec waves, reading in the format downstream consumers cite (e.g. `nl -ba` when reviewers cite line numbers) | Forking a large explorer tail into localized 10+-turn workers (`0.1x`/turn prefix rent), reading raw files that downstream reviewers re-read for line numbers, or requiring a fork hit for correctness |
| Matching explorer and child effort/model where possible (or keeping the explorer tail compact before a cross-effort/cross-model bridge), and checking writable-fork support before writable waves | Changing effort (`high -> medium`) after a large explorer without accounting for `1x` bridge prefill, or adding a pre-explorer before writable `wf.Writable()` waves on harnesses that fall back to fresh launches |
| `Command` and `Compute` for deterministic work (tests, rebases, key dedupe, joins, report tables), routing to an `Agent` only on failure | Using an `Agent` to count rows, transcribe logs, restate inputs, or rebuild tables |
| Typed minimal outputs (IDs, verdicts, artifact/commit refs) and one shared copy of large inputs | Duplicating goals/diffs across nested fields or asking a model to copy or re-emit content it read |
| Bounded command output that spills large logs (>20K tokens) to a file with a short preview and path | Unbounded stdout in tool output, silent middle-truncation, or mid-step history edits |
| Splitting long work at step boundaries with typed artifact handoffs | Single mega-units that trigger mid-session compaction (rewrites prefix and drops detail) |
| Fixed model, effort, tools, and cwd across a session or forked wave; `wf.MCPNone()`, `wf.SkillsNone()`, and `wf.BuiltinTools(...)` (keeping `"Bash"` for `wf done`/`failed`) on pure reasoning/judge states that need minimal prompt surface | Changing tools, model, or effort mid-session, loading unneeded MCP/built-in tool schemas or skills on every role, or mixing prompt-prefix tool/skill policies (`MCP`/`Skills`/`BuiltinTools`/`DisallowedTools`) across siblings in one `ForkFrom` wave |
| Low effort/tier first (`.StartEffort("low")` or `.Escalate(...)`) on steps backed by a real execution/test oracle (`wf.Check` or test `SendBack`); keep scouts, reviewers, and judges at full effort | Lowering effort on unchecked defect search (scouts/reviewers/judges) or schema-only `wf.Check`s, or picking tiers by token price instead of cost per verified success |
| 2–3 diverse review lenses, follow-up rounds scoped to changed files, and deterministic stop after a dry round | 9–10 default reviewers, re-reviewing unchanged artifacts, or adding an LLM judge just to decide when to stop |
| Plain tools, free reasoning, and small typed JSON outputs; monitor cache writes and uncached tokens via `wf usage` | Output-compression wrappers, compact JSON substitutes, or trusting a high cache hit rate without checking uncached rewrites |

To audit an existing run's telemetry and transcripts for structural savings, use
`super-optimize`, then verify candidates with `super-eval`. To report scrubbed engine,
CLI, harness-adapter, or `/super*` skill defects upstream to `alepar/super`, use
`super-feedback`.

## Build a one-off

Choose a writable run directory outside the user's repository unless they ask to use it,
and confirm the authoring session, orchestrator, and workers can access it. Put your
workflow source in a `src` subdirectory and keep the compiled binary, state, and Go cache
alongside it.

Pin `engine_version` from the installed plugin manifest:
- In Claude Code: `plugin_root="${CLAUDE_PLUGIN_ROOT}"` and read `$plugin_root/.claude-plugin/plugin.json`.
- In Codex: `plugin_root` is two directories above the loaded `skills/super/SKILL.md` path reported by the harness, and read `$plugin_root/.codex-plugin/plugin.json`.

Initialize a module with `GOWORK=off`, fetch `github.com/alepar/super@$engine_version`,
resolve `$engine_dir` straight from `$GOMODCACHE` to read the matching docs and examples
(including **Your own runner** in `$engine_dir/docs/ENGINE.md` for `wf.MainWith`
registration), and build:

```sh
export GOWORK=off
export GOCACHE="$(cd .. && pwd)/go-cache"
mkdir -p "$GOCACHE"
engine_version="v$(jq -r .version "$plugin_root/.claude-plugin/plugin.json")" # or .codex-plugin/plugin.json
go version
go mod init example.com/one-off
go get "github.com/alepar/super@$engine_version"
engine_dir="$(go list -m -f '{{.Dir}}' github.com/alepar/super)"
# Reference docs & examples from $GOMODCACHE:
#   "$engine_dir/docs/ENGINE.md"
#   "$engine_dir/COORDINATOR.md"
#   "$engine_dir/examples/tour/def.go"
#   "$engine_dir/examples/spawngraph/def.go"
# After authoring your workflow Go files (importing github.com/alepar/super/wf, etc.),
# tidy transitive module sums before compiling:
go mod tidy
go build -o ../workflow .
```

Use Go 1.26 or newer. When developing against an unreleased local `alepar/super` engine
checkout at `<abs-checkout>`, pin a local replacement instead of `go get`:

```sh
go mod init example.com/one-off
go mod edit -go=1.26 -require=github.com/alepar/super@v0.0.0 \
  -replace="github.com/alepar/super=<abs-checkout>"
go mod tidy
engine_dir="<abs-checkout>"
go build -o ../workflow .
```

## Drive the run

Hand the binary, pinned `engine_version`, and absolute workspace and state paths
to a separate orchestrating session (a graph with an agent step needs native subagents and
delegation authorization), or run unattended headless children via `workflow drive <run>` when
`--headless <harness>` (or `[profiles.<name>.headless] harness = "<harness>"` in
`profiles.toml`) is configured (built-in non-seed headless children run unsandboxed by
default; pass `--headless-sandbox <mode>` or `--headless-role-sandbox <role>=<mode>` to
confine specific roles such as `critique=read-only`). Inspect active user/repo profiles with
`workflow profiles [--json]`, and start with `workflow run <definition> --run-id <id> --workspace
<abs> --state-dir <abs>` (adding `--profile <name>` or `--no-profile` when overriding the
default profile) for an unkeyed definition, adding any declared parameters. Keep
stdout's run ID and stderr's bootstrap, including the exact re-entry command.

- Call the printed `next` command unchanged; wait on the same tool invocation if it blocks.
  On a spawn offer, start one native worker with the provided brief; the worker runs its
  printed `prompt`, `done`, or `failed` commands (`validate` remains available for optional
  dry-run checks). Continue `next` as directed.
- Settle coordinator-owned effects only when the workflow provides authority and evidence.
  Relay reserved gates and person-owned effects to the person and use their decision.
- To replace a coordinator session, hand the successor the same run ID, printed `next`
  command, workspace, and state. An operator stop needs the engine's printed
  `resume --operator --reason` command and an operator decision before work continues.
- When the run ends, verify its status, delivered artifacts, and the grouped-by-label usage
  summary (or inspect live or completed runs anytime with `workflow usage <run> [--json]` /
  `wf usage [--run-id <id>] [--json]`, and inspect MCP gateway inventory/call delivery
  correlation with `workflow mcp-report <run> [--json]` / `wf mcp-report [--run-id <id>] [--json]`). Keep the full run by default; only delete a run
  directory after the user approves cleanup and delivered outputs are copied and verified
  outside it.

For the driving protocol and recovery commands, read `$engine_dir/COORDINATOR.md` alongside
`$engine_dir/docs/ENGINE.md`. For a rebuild, build from the workflow module's `go.mod`
against the same pinned `github.com/alepar/super@$engine_version` (or the same local
`-replace` checkout).
