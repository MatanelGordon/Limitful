# Limitful

Load leveling for every stack: a fast, Bottleneck-style job queue and rate
limiter for C#, TypeScript, Rust, Go, and Python.

> **Project status: early implementation.** C# has local rate control in
> `Limitful.Core`. The other four language workspaces are development scaffolds.
> See [implementation status](./docs/testing.md#implementation-status) for coverage.

## Components

| Utility | What it does |
| --- | --- |
| **RateController** | Holds total in-flight work at or under a hard concurrency ceiling, pulling from a bounded queue as slots free |
| **ThroughputController** | Applies caller-selected fixed-window, sliding-window, or token-bucket throughput limits |
| **GroupedRateController** | Per-group concurrency limits with an optional shared global ceiling |
| **ParallelWorkers** | Runs a recurring loop across a dynamically sampled number of workers |
| **AsyncAccumulator** | Accumulates inputs and invokes one batch function per batch, returning per-input outcomes |
| **WeightedAsyncAccumulator** | The same, budgeted by per-item weight instead of item count |
| **RetryDecorator** | Wraps a function with an attempt budget, backoff, predicates, and hooks |

Optional extras: cross-process coordination through a user-supplied Redis
adapter, and a separate opt-in OpenTelemetry package per language.

## Repository layout

Each language root follows its ecosystem's package conventions. TypeScript,
Rust, and Python keep the primary package in `main`, while C# uses direct sibling
projects and Go places the primary package at its module root. Future packages
remain separate from the primary package using each ecosystem's native layout.

| Language | Primary package | Workspace model | Test runner |
| --- | --- | --- | --- |
| C# | `csharp/Limitful.Core` | Direct projects; `net8.0` + `netstandard2.0` | xUnit v3 |
| TypeScript | `typescript/main` | npm workspaces + Turborepo | Vitest |
| Rust | `rust/main` | Cargo workspace | Rust test harness |
| Go | `go/` | Module-root package with normal subpackages | `go test` |
| Python | `python/main` | uv workspace | pytest |

Publication metadata is prepared. The release workflow rejects the placeholder
`0.0.0` versions. The Python import test validates packaging only.

## Development

Run `make help` for the full command list. The common entry points are:

```sh
make doctor       # verify required toolchains
make setup        # restore/install every workspace
make check        # formatting, linting, builds, and tests
make test         # all five test runners
```

Every aggregate target also has a language-specific form, such as
`make test-csharp`, `make test-typescript`, or `make test-rust`.

Only one of these heavy commands runs on a machine at a time; the others wait
their turn. Run anything else that is heavy as `make locked CMD="..."`. See
[scripts/README.md](./scripts/README.md).

## Documentation

Start at **[docs/README.md](./docs/README.md)** — the documentation index and map.

| Document | Contents |
| --- | --- |
| [docs/architecture.md](./docs/architecture.md) | Component boundaries, invariants, composition, lifecycle, control-flow diagrams |
| [docs/design-principles.md](./docs/design-principles.md) | Simple defaults with advanced opt-in, functional conventions, policy vs mechanism |
| [docs/testing.md](./docs/testing.md) | The source of truth for test behavior, including the cross-language test matrix |
| [docs/releasing.md](./docs/releasing.md) | Independent package versioning, trusted-publisher setup, tags, and release recovery |
| [docs/decisions.md](./docs/decisions.md) | Consolidated decision log, with superseded, rejected, and unresolved items |
| [docs/site/SPEC.md](./docs/site/SPEC.md) | Canonical documentation-site contract |
| [docs/utilities/](./docs/utilities/) | One focused design document per utility |
| [docs/subsystems/](./docs/subsystems/) | Queue and admission, Redis coordination, observability |

Contributors and coding agents should also read [CLAUDE.md](./CLAUDE.md) for the
working conventions.

## Design in one paragraph

`RateController` limits by **concurrency**, not by time windows.
`ThroughputController` separately limits starts over time through a
caller-selected fixed-window, sliding-window, or token-bucket strategy. Every
queue is bounded, and queued work is never dropped unannounced. Defaults are safe
and advanced behavior is explicit. Each language gets a full native
implementation with an idiomatic surface and identical observable behavior.

## License

See [LICENSE](./LICENSE).
