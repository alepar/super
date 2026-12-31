# super

Super is a Go framework (`github.com/alepar/super`) for agent tasks that benefit
from explicit steps, independent workers, or recovery after interruption. You
define the workflow as a graph. The compiled workflow exposes a CLI that tells
an orchestrating agent what to do next and records accepted results in a journal
so a later session can resume the run.

## Install the plugin

Install with Claude Code 2.1.331 or later or Codex CLI 0.171.0 or later on
Linux or macOS ARM. The repository is a marketplace for both harnesses, so
you can add it straight from GitHub. It installs the release that the catalogs
on `main` pin.

Claude Code:

```sh
claude plugin marketplace add alepar/super
claude plugin install super@super
```

Codex:

```sh
codex plugin marketplace add alepar/super
codex plugin add super@super
```

Open a fresh session and invoke one of the bundled skills (Claude Code `/super:<name>`, Codex `$<name>`):

- `super` — author, verify, build, and drive Go workflow definitions.
- `super-optimize` — audit a completed run's usage telemetry and transcripts to identify and rank token, KV-cache, turn-count, and reliability optimizations.
- `super-eval` — build checkpoint baselines, run matched-fork sliced A/B tests, and hillclimb workflow quality and spend.
- `super-feedback` — analyze run friction or telemetry anomalies and file scrubbed, user-approved feedback issues to `alepar/super`.

To install from a release instead, unpack the marketplace release and set
`marketplace` to the absolute path of its `marketplace` directory, which
contains both catalogs. Keep it at that path while registered.

```sh
claude plugin marketplace add "$marketplace"
claude plugin install super@super
codex plugin marketplace add "$marketplace"
codex plugin add super@super
```

The rootless Codex ZIP contains the plugin payload. Use the unpacked
marketplace for the CLI installation.

## Run a one-off workflow

1. Use the `super` authoring skill to write a `main.go` with the workflow graph defined in code.
2. Initialize a Go 1.26 or later module, install the engine dependency with `go get github.com/alepar/super@vX.Y.Z` (or `@latest`), and build the binary with `go build`.
3. Hand the binary to an orchestrating agent session to start it with `run` (or drive headless workers directly with `drive`).
4. The orchestrator calls `next` to get assignments. Workers report their results with `done`.
5. The orchestrator follows `next` until the workflow ends and reports the result.

See [docs/ENGINE.md](docs/ENGINE.md) for the five-minute tour, API guide, and
runnable examples, [COORDINATOR.md](COORDINATOR.md) for the coordinator driving
protocol, and [packaging/README.md](packaging/README.md) for release tooling.

## License

Licensed under either of Apache License, Version 2.0 (`LICENSE-APACHE`) or
MIT license (`LICENSE-MIT`), at your option (SPDX: `MIT OR Apache-2.0`).

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
