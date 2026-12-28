# Rollup issue template (`alepar/super`)

Emit **one** rollup Markdown document per filing. Keep every top-level heading (`none` when
empty) so maintainers and triage scripts can scan issues deterministically. Every placeholder,
quote, table row, and command inside this template **must pass Step 5 mandatory scrubbing**
before being shown verbatim or filed to public `alepar/super` (`<generic-slug>` describes the
workflow shape or engine surface—such as `staged-review-wf` or `cli-dev-rewind`—never a
private repository, product, branch, or run UUID).

```markdown
# <generic-slug>: <one-line summary of the top finding>

Engine: <build stamp / github.com/alepar/super go.mod version>. Plugin: <plugin version or `source`>. Def shape: <state count / composition primitives used>. Harnesses: <coordinator + child harnesses, public model slugs>. Scale: <settled units / wall duration>, <YYYY-MM-DD>.

## Defects
<!-- Ordered by impact; write `none` if the report carries only design questions or doc gaps. -->

### 1. [<surface>] <one-sentence claim>
- **Evidence:** <scrubbed, exact quoted JSON fields, journal `Seq`/`KindName` counts, CLI exit codes/stderr, or timings/token figures>
- **Premise to verify:** <what upstream must check in `alepar/super` before changing behavior>
- **Suggested fix shape:** <one advisory line, not a rigid prescription>

## Run metrics
<!-- Fill every subsection; write `none` when a source was absent (for example an interactive
     CLI/lint repro with no run, or a run without MCP gateway) and name the absent source in
     `## Not established`. Custom state/label/artifact names MUST use role-generic aliases. -->

### Execution
- **Outcome:** `phase=<phase>`, `outcome=<outcome>` (`terminal=<generic-terminal>`, `cause=<cause-or-none>`)
- **Units:** `<total>` rows in `usage.units` (`accepted=<n>`, `refused=<n>`, `failed=<n>`, `lost=<n>`, `withdrawn=<n>`, `held=<n>`, `seed=<n>`, `coordinator=<n>`)
- **Wall & budget:** `<duration>` active wall; budget `<configured-limits-or-none>` (`stopped=<limit-or-none>`); pending cleanups `<count>`
- **Profiles & flags:** `<none | user/repo profile active — scrubbed engine flags/model-map shape>`

### Retries & refusals
- **Multi-attempt units (`Attempt > 1`):** `<count>` (`launchCause`: `refusal=<n>`, `send_back=<n>`, `lost=<n>`, `other=<n>`)
- **Inline submission refusals (`JournalSubmissionRefused`):** `<total>` across `<unit-count>` attempts (self-corrected in place vs `<exhausted-count>` spent attempts)
- **Faults, holds & degradations:** `attempt_lost=<n>`, `unit_held=<n>`, `recovery_offered=<n>` (`recovery_answered=<n>`), `degraded=<n>` (`<capability warning classes if any>`)

### Token & KV-cache
<!-- Always derived from deduped `usage.total` and disjoint `usage.units` buckets — never summed `byLabel`. -->
- **Totals (`usage.total`):** uncached `inputTokens=<n>`, `cacheWriteTokens=<n>` (`5m=<n>`, `1h=<n>`), `cacheReadTokens=<n>`, `outputTokens=<n>` (`reasoningTokens=<n>`, `<pct>%` of output), reported `costUSD=<$ or unreported>` (`unreportedCostUnits=<n>/<total>`), `EqTok<w_out>=<n>`
- **Telemetry completeness:** `unknownUsageUnits=<n>`, `partialUnits=<n>`, `coordinatorPartial=<bool>`
- **Cache & fork health:** non-aggregated Turn-1 hit rate `<pct% or n/a (aggregated|unavailable)>`; `forkCacheStatus` `hit=<n>`, `miss=<n>`, `unchecked=<n>` (`forkCacheWarnings=<n>`); mid-session drops `cacheDropCount=<n>` (`cacheDropLostTokens=<n>`)
- **Top disjoint stage buckets (role-generic names):**
  | Generic stage bucket | Units | Uncached in | Cache write | Cache read | Output (reasoning %) | EqTok (`% total`) | Retries / refusals |
  | --- | --- | --- | --- | --- | --- | --- | --- |
  | `<stage-a>` | `<n>` | `<n>` | `<n>` | `<n>` | `<n>` (`<pct>%`) | `<n>` (`<pct>%`) | `<r> / <sr>` |

### Parallelism
- **Fan-out waves (`Map` / `SpawnGraph`):** `<wave-count>` waves; configured fork caps `max_concurrent_forks=<n-or-default>`, `fork_shard_size=<n-or-default>`
- **Realized concurrency & waits:** peak live children `<peak>` vs wave width `<width>`; straggler / join wait `<observation-or-none>`; explorer-to-forked-child gaps >5m TTL `<count-and-durations-or-none>`

### MCP gateway
<!-- Write `none (gateway not active)` when `.total.mcpCallCount == 0` and no `mcpgw` receipts exist. -->
- **Completeness:** `telemetryComplete=<bool>` (`incompleteReasons=<list-or-none>`, `gatewayLost=<bool-or-n/a>`)
- **Delivery (`wf mcp-report`):** `totalCalls=<n>` (`received=<n>`, `errored=<n>`, `timed_out=<n>` [recovered `<n>`], `missing_before_commit=<n>`, `unobservable=<n>`, `ambiguousDuplicateCount=<n>`)
- **Wait & timeouts (`wf usage`):** `mcpTimeoutCount=<n>`, `mcpCancelCount=<n>`, interval-unioned `mcpWaitMs=<ms>`

## Design questions
<!-- Write `none` when empty. Offer for maintainer adjudication, arguing both trade-offs clearly,
     and close each item with: "If upstream decides otherwise, please state the intended contract
     explicitly so workflow authors can align with documented behavior." -->

## Doc gaps
<!-- Write `none` when empty. Quote the exact skill, README, or `docs/ENGINE.md` wording alongside
     the observed engine/CLI behavior. -->

## Not established
<!-- Honest boundaries on what this report does NOT claim: missing or partial telemetry sources,
     slice-only vs full-run scope, analyst model used if top tier was unavailable, single-run
     observations not yet A/B isolated, and any evidence generalized or omitted during mandatory
     public-repo scrubbing. -->
- <caveat 1>

## Verification bar
<!-- Concrete test, `wftest` scenario, `wf check` probe, or CLI invocation in `alepar/super`
     that would catch or verify the reported items before closing the issue. -->
- <verification check 1>

---
If a premise above does not hold on current `main`, stop and note the mismatch on the issue rather than landing a speculative workaround.
```
