# SynchronizationProvider

> **Not in the package yet.** This page describes the design.
> [TypeScript v1](./README.md) follows
> [SynchronizationProvider](../../utilities/synchronization-provider.md).

A synchronization provider coordinates **permission**, never JavaScript
functions or queued payloads. Controllers keep their queues and execute their
tasks in the process that received them.

The TypeScript contract is structural. Custom providers implement an interface;
they do not subclass a Limitful base class.

## No synchronization is the simple default

```ts
const controller = createRateController({
  concurrency: 8,
  maxQueued: 100,
});
```

Omitting `synchronization` means one in-process budget. There is no hidden
singleton and installing `@limitful/redis` changes nothing by itself.

## Easy: inject one scope

```ts
const controller = createRateController({
  concurrency: 50,
  maxQueued: 1_000,
  synchronization: synchronization.scope("vendor-api"),
});
```

The controller asks the scope for permission at each launch. The task input and
function never cross the boundary.

## Moderate: several controllers, one provider

```ts
const chargeController = createRateController({
  concurrency: 40,
  maxQueued: 1_000,
  synchronization: synchronization.scope("payments:charge"),
});

const refundController = createThroughputController({
  limit: 500,
  per: minutes(1),
  strategy: { type: "sliding-window" },
  maxQueued: 5_000,
  synchronization: synchronization.scope("payments:refund"),
});

const charge = chargeController.wrap(chargeCard);
const refund = refundController.wrap(refundCard);
```

The provider owns backend membership and health. Each scope owns distinct limit
state. Sharing a provider does not accidentally merge scopes.

## Advanced: per-group scopes

```ts
const tenants = createDynamicGroupController<TenantRequest, TenantId>({
  groupBy: (input) => input.tenantId,
  configureGroup: (tenantId) => ({
    limit: tenantPolicy(tenantId).concurrency,
    per: null,
    maxQueued: 200,
    synchronization: synchronization.scope(
      `tenant:${encodeScopeSegment(tenantId)}`,
    ),
  }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 10_000,
  globalConcurrency: 500,
});
```

Scope names are operational identities, not hashes of arbitrary objects. The
application extracts a stable tenant/API-key identifier and encodes it with a
documented, collision-resistant scheme. Raw secrets should not appear in scope
names or telemetry.

## Structural contract

The exact method decomposition remains an implementation design, but the public
capabilities should resemble this semantic boundary:

```ts
export type SynchronizationCapability =
  | "membership"
  | "atomic-concurrency-claim"
  | "atomic-grouped-claim"
  | "atomic-throughput-reservation"
  | "leases"
  | "idempotent-identities"
  | "authoritative-time"
  | "configuration-epoch"
  | "health-and-degradation";

export interface SynchronizationProvider {
  readonly capabilities: ReadonlySet<SynchronizationCapability>;
  scope(name: string): SynchronizationScope;
  snapshot(): SynchronizationProviderSnapshot;
  subscribe(listener: (event: SynchronizationEvent) => void): () => void;
  close(): LimitfulPromise<void, SynchronizationCloseError>;
}

export interface SynchronizationScope {
  readonly name: string;
  readonly capabilities: ReadonlySet<SynchronizationCapability>;

  claim(
    request: SynchronizationClaim,
    options: Readonly<{ signal: AbortSignal }>,
  ): LimitfulPromise<ClaimDecision, SynchronizationError>;

  release(
    claim: GrantedClaim,
    options: Readonly<{ signal: AbortSignal }>,
  ): LimitfulPromise<void, SynchronizationError>;
}

export type ClaimDecision =
  | Readonly<{ type: "granted"; claim: GrantedClaim }>
  | Readonly<{
      type: "denied";
      retry: "when-signalled" | "at";
      retryAt?: CoordinationInstant;
    }>;
```

These methods follow the [result contract](./controller.md#results-and-promises).
A denied claim is a successful decision with `type: "denied"`. Only an
operation failure makes `orThrow()` throw.

Controller creators synchronously compare required capabilities with those
declared by the scope. A mismatch throws a configuration error naming the
missing capability; it does not degrade silently to a weaker promise.

## Accurate and loose semantics

| Mode     | Admission                                                         | Trade-off                                                                      |
| -------- | ----------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| Accurate | Backend atomically grants every item/reservation                  | Exact while healthy; backend traffic on the hot path                           |
| Loose    | Each process enforces a finite share derived from live membership | No per-item backend call; temporary bounded overshoot during membership change |

These modes are separate resources chosen at creation, not a mutable toggle.
An accurate provider may temporarily use its loose finite-share behavior during
an outage, as required by the fail-open contract.

## Idempotency

Every backend mutation carries a stable operation identity. For a concurrency
claim, identity contains at least:

```ts
type ClaimIdentity = Readonly<{
  scope: string;
  instanceIncarnation: string;
  controllerId: string;
  jobId: string;
  reservation: number;
}>;
```

Repeating the same uncertain claim returns its original grant or denial. A
release removes only that exact claim and is also repeatable. Membership and
claims are represented by identity sets/rows, not authoritative increment and
decrement counters.

`CallOptions.id` may contribute to correlation, but it is not trusted as the
complete claim identity: two controllers or process incarnations may use the
same caller ID legitimately.

This distributed idempotency is separate from application-operation
idempotency. Limitful can avoid reserving capacity twice; it cannot prove that a
payment, email, or database write happened exactly once.

## Failure and recovery

Backend calls have a finite timeout. On timeout or disconnection:

1. The provider emits a transition to `degraded`/`uncertain`.
2. Each controller continues with a finite local share derived from the last
   known membership and global limit.
3. Uncertain operations retain their idempotency identity.
4. Recovery reconciles membership, claims, and configuration epochs before any
   local share grows.
5. The snapshot never labels degraded local enforcement as an exact global
   guarantee.

A process starting with no last-known membership uses an explicit outage share
or the controller's configured local limit, matching the accepted portable
fail-open behavior.

## Ownership

A controller borrows its `SynchronizationScope`; closing the controller releases
its live claims but does not close the shared provider. The application closes
resources in this order:

```ts
const closed = await Promise.all([
  chargeController.close({ mode: "drain" }),
  refundController.close({ mode: "drain" }),
]);

const provider = await synchronization.close();
for (const result of [...closed, provider]) {
  if (!result.ok) report(result.error);
}
```

This prevents one controller from shutting down coordination still used by
another.

## Utility requirements

| Utility                | Required accurate capability                                                  |
| ---------------------- | ----------------------------------------------------------------------------- |
| RateController         | Atomic concurrency claim, identity, lease, health                             |
| ThroughputController   | Atomic reservation, authoritative time, identity, epoch, health               |
| GroupedRateController  | Atomic group plus global claim, identity, lease, health                       |
| DynamicGroupController | Capabilities required by each selected child policy                           |
| AsyncAccumulator       | Only explicit cross-process batch ownership; payload transfer is out of scope |

TypeScript has no `ParallelWorkers` integration.
