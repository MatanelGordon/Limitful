# Limitful Documentation

Limitful is a load-leveling toolkit: a bounded job queue, a concurrency-based rate
controller, parallel workers, batching accumulators, and a retry decorator —
reimplemented natively in C#, TypeScript, Rust, Go, and Python.

> **Project status: early implementation.** C# has local rate control. TypeScript has
> every utility except `ParallelWorkers`, and synchronization through Redis. Rust, Go,
> and Python are development scaffolds. The documentation defines the portability contract. See
> [implementation status](./testing.md#implementation-status) for coverage.

## Documentation map

| Document | What it owns |
| --- | --- |
| [architecture.md](./architecture.md) | Component boundaries, layering, global invariants, composition guidance, lifecycle and disposal rules, control-flow diagrams |
| [design-principles.md](./design-principles.md) | Simple defaults / advanced opt-in, functional conventions, immutability, policy vs mechanism, composability |
| [testing.md](./testing.md) | **Source of truth for test behavior**: strategy, test doubles, override points, deterministic time and concurrency, the cross-language test matrix |
| [decisions.md](./decisions.md) | Consolidated ADR-style decision log, including superseded, rejected, and unresolved items |
| [site/SPEC.md](./site/SPEC.md) | Canonical documentation-site product, content, routing, offline, search, versioning, and accessibility contract |

### Utilities

| Utility | Document | One-line responsibility |
| --- | --- | --- |
| RateController | [utilities/rate-controller.md](./utilities/rate-controller.md) | Hold total in-flight work at or under a hard concurrency ceiling `N` |
| ThroughputController | [utilities/throughput-controller.md](./utilities/throughput-controller.md) | Limit **when** work may start, and how much time-based quota each start consumes |
| DynamicGroupController | [utilities/dynamic-group-controller-draft.md](./utilities/dynamic-group-controller-draft.md) | **Draft.** One rate or throughput controller per runtime group, with mandatory lifecycle bounds |
| Probe | [utilities/probe.md](./utilities/probe.md) | Periodically read a user measurement function and publish its latest good value |
| AdaptiveCapacityPolicy | [utilities/adaptive-capacity-policy.md](./utilities/adaptive-capacity-policy.md) | Opt-in adaptation of effective controller capacity from observed conditions |
| SynchronizationProvider | [utilities/synchronization-provider.md](./utilities/synchronization-provider.md) | Optionally coordinate compatible utilities across service instances through interchangeable backend providers |
| GroupedRateController | [utilities/grouped-rate-controller.md](./utilities/grouped-rate-controller.md) | Per-group concurrency limits with an optional shared global ceiling |
| ParallelWorkers | [utilities/parallel-workers.md](./utilities/parallel-workers.md) | Run a recurring loop across a dynamically sampled number of workers |
| AsyncAccumulator | [utilities/async-accumulator.md](./utilities/async-accumulator.md) | Accumulate inputs and invoke one batch function per batch, returning per-input outcomes |
| WeightedAsyncAccumulator | [utilities/weighted-async-accumulator.md](./utilities/weighted-async-accumulator.md) | AsyncAccumulator with per-item weights and a never-overshoot weight budget |
| RetryDecorator | [utilities/retry-decorator.md](./utilities/retry-decorator.md) | Wrap a function with attempt budget, backoff, predicates, and hooks |
| `@limitful/cmd` | [../cmd/README.md](../cmd/README.md) | **In development.** CLI, built on the TypeScript library (`limitful`, `@limitful/redis`), that runs commands under a concurrency limit (`each`, optionally shared across PCs through Redis) and collapses bursts of changes into one run (`batch`), and retries a single command (`retry`); `config` and `status` inspect settings and the shared limit. Configured by a TOML `limitful.toml` file |

### Cross-cutting subsystems

| Subsystem | Document | One-line responsibility |
| --- | --- | --- |
| Queue and admission | [subsystems/queue-and-admission.md](./subsystems/queue-and-admission.md) | The bounded-queue primitive shared by every utility: overflow policy, timeout stages, cancellation |
| Shared controller contract | [subsystems/controller-contract.md](./subsystems/controller-contract.md) | **Draft.** The surface shared by every controller: submission, `JobOptions`, advisory admission queries, deadline-aware admission |
| Redis synchronization | [subsystems/redis-synchronization.md](./subsystems/redis-synchronization.md) | `RedisHealthcheck`, accurate `RedisSynchronization` and loose `LooseRedisSynchronization`: sets/claims, scripts, liveness, outage behavior, keys, and cluster slotting |
| Observability | [subsystems/observability.md](./subsystems/observability.md) | Raw event surface, metrics snapshots, and the optional OpenTelemetry package |

### Language surfaces

| Language | Document | Contents |
| --- | --- | --- |
| C# | [csharp/v1/README.md](./csharp/v1/README.md) | Shared C# conventions, and the intended C# surface per utility |
| TypeScript | [typescript/v1/README.md](./typescript/v1/README.md) | The guide to the TypeScript package: controllers, retry, accumulators, probes, adaptive capacity, and synchronization. Its examples are checked against the package |

## Reading paths

**New contributor.** [architecture.md](./architecture.md) →
[design-principles.md](./design-principles.md) → the utility you are touching →
[testing.md](./testing.md).

**Coding agent.** [../CLAUDE.md](../CLAUDE.md) → the utility document for the
component in scope → [testing.md](./testing.md) for the affected test case IDs.

**Reviewing a behavioral change.** [decisions.md](./decisions.md) to find whether
the behavior was already decided → the utility document → the test matrix rows
that cover it.

**Implementing a new language binding.** [architecture.md](./architecture.md)
§ Implementation strategy → [design-principles.md](./design-principles.md)
→ every utility document → [testing.md](./testing.md) § Test matrix, which is the
checklist a binding must satisfy to be considered complete.

## How to change a documented behavior

Behavioral contracts are shared across five future bindings, so changing one is
a specification change, not an edit.

1. **Record the decision** in [decisions.md](./decisions.md). If it replaces an
   earlier decision, mark the old entry `Superseded` and link forward — never
   delete it.
2. **Update the owning document.** Each behavior has exactly one canonical home
   (the table above). Other documents link to it instead of restating it.
3. **Update the test matrix** in [testing.md](./testing.md): add, change, or
   retire case IDs. A behavioral contract without a case ID is not finished.
4. **Update every implementation** affected by the changed case IDs. Check
   [implementation status](./testing.md#implementation-status) for current coverage.
5. **Keep `CLAUDE.md` thin.** It points at these documents and states working
   conventions. New design detail belongs here, not there.

## Conventions used in these documents

- **`INV-n`** — a global invariant, defined in
  [architecture.md § Invariants](./architecture.md#invariants). Utility documents
  cite them rather than redefining them.
- **`D-nnn`** — a decision record in [decisions.md](./decisions.md).
- **`RC-001`, `AA-001`, …** — a business test case ID from
  [testing.md](./testing.md). Each binding's test carries its case ID in a
  comment.
- **Open item** — a deliberately unresolved detail. Open items are listed at the
  end of the document that will own the answer, and aggregated in
  [decisions.md § Unresolved](./decisions.md#unresolved-items).
- **Illustrative** — examples sketch the intended behavior unless the language
  page identifies a working implementation.
- **`-draft` suffix / "Status: draft"** — a document whose direction is accepted
  but whose names, signatures, and some behaviors are not committed. Draft
  documents still carry `D-nnn` records and test case IDs; those are the parts
  that *are* settled.

## Resolved documentation debt

The round-4 consolidation debts are closed:

1. **Canonical name:** `Limitful`
   ([D-162](./decisions.md#d-162-limitful-is-the-canonical-project-and-library-name)).
   Historical `Limitee` references remain only in provenance, historical
   decision text, and explanations of the rename.
2. **Coordination layering:** the backend-neutral public contract is
   [`SynchronizationProvider`](./utilities/synchronization-provider.md);
   [`RedisSynchronization` and `LooseRedisSynchronization`](./subsystems/redis-synchronization.md) are the
   concrete accurate and loose Redis implementations beneath it
   ([D-204](./decisions.md#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer),
   [D-206](./decisions.md#d-206-redis-ships-redissynchronization-and-looseredissynchronization);
   [D-163](./decisions.md#d-163-synchronizationprovider-is-the-backend-neutral-public-contract),
   [D-164](./decisions.md#d-164-redis-coordination-is-a-concrete-provider-under-the-neutral-contract)).
3. **Decision and matrix coverage:** `ThroughputController`,
   `AdaptiveCapacityPolicy`, `SynchronizationProvider`, and `Probe` now have
   durable decisions and `TC`, `AC`, `SP`, and `PB` behavioral cases.
