# Synchronization

A controller enforces its limit in one process. With a **synchronization scope**,
several controllers share one limit, also across processes.

```ts
const synchronization = createInMemorySynchronization();

const reads = createRateController({
  concurrency: 8,
  synchronization: synchronization.scope("vendor-api"),
});
const writes = createRateController({
  concurrency: 8,
  synchronization: synchronization.scope("vendor-api"),
});
```

`reads` and `writes` now run at most 8 tasks **together**. Each keeps its own
queue.

`createInMemorySynchronization()` shares limits within **one process**. To share
them between processes, use [`@limitful/redis`](./redis-synchronization.md), or
[write your own provider](#write-a-provider).

Without `synchronization`, nothing is shared and no scope is asked. The
language-neutral rules are in
[SynchronizationProvider](../../utilities/synchronization-provider.md).

## Providers and scopes

A provider is the connection to a backend. A scope is one shared limit, found by
its name.

```ts
function createPaymentControllers(provider: SynchronizationProvider) {
  return {
    charges: createRateController({
      concurrency: 40,
      synchronization: provider.scope("payments:charge"),
    }),
    refunds: createThroughputController({
      limit: 500,
      per: minutes(1),
      strategy: { type: "sliding-window" },
      synchronization: provider.scope("payments:refund"),
    }),
  };
}
```

- Scopes with different names share nothing. Equal names share one limit.
- Give all controllers of one scope the same kind of limit and the same numbers. If
  the numbers of time limits differ, a call starts only if all of them allow it. If
  the numbers of `concurrency` differ, each controller compares its own number with
  the tasks of all.
- The scope learns of an `update()` with the next call of that controller, and uses
  the old limit until then. So a raised limit takes effect once every open controller
  of the scope has made a call with it.
- Do not put secrets in a scope name.

You can use a scope with a rate, a throughput and a grouped controller. In a
[DynamicGroupController](./dynamic-group-controller.md#share-or-adapt-the-limit-of-a-group),
each group has its own scope.

Only the request for permission goes to the provider. Queues, inputs and tasks stay
in the process that received the call. There is no common order between processes.

## What changes for a controller

- Every start first needs an answer of the scope. A call that is denied stays in
  the queue and is tried again.
- `estimateStart()` is always `unknown`. `canStartNow()` knows only this process.
- Calls that wait for the answer do not count against `maxQueued`. A denied call goes
  back to the queue, which can then hold more than `maxQueued`, by at most the limit.
- A call with a lower priority may start first if both wait for an answer at the same
  time.
- `close()` also waits until everything is given back to the scope. If the scope does
  not answer, it waits at most two seconds after the last task. It does not close the
  provider.
- `startWithin(milliseconds(0))` allows one question to the scope: the call starts if
  the answer is yes, and times out if it is no or if there is none within two seconds.
- `adaptive` is refused, because every process would move the limit on its own.
- On a throughput controller, a `manual` quota is refused. `adjustQuota()` fails
  with `quota-is-shared`. So with a `reset` quota, a call may cost at most
  `quota.credits`. This holds for the groups of a dynamic group controller too.

## When the backend is lost

Work never stops. Each process continues with its share of the limit: the limit
divided by the last known number of processes. The share is rounded down, but it is
at least one task. With more processes than `limit`, the total can therefore be
higher than the limit.

If the scope does not take a slot back, the controller repeats that until it does, and
once more when it closes. Until then it counts as degraded, because other processes
miss that slot.
A group of a dynamic group controller that is idle is removed all the same, and its
open slots are still given back. So an outage does not use up `maxActiveGroups`.

So that memory stays bounded, a scope with 1024 open slots is not asked for a new start
until some of them are given back. Each process then uses its share, and says that it is
degraded. What other scopes have open never stops a scope from being asked. The groups
of a dynamic group controller keep at most 4096 open slots together. With one more, the
group with the most of them gives one up, if possible one of a claim without an answer.
A `synchronization-failed` event says so, and that slot may stay taken until the
provider closes, so calls of that group can wait that long.

Until the backend is back, the limit is not exact. When `health` is `healthy` again,
work that started without the backend may still run. You can see the state:

```ts
const synchronization = createInMemorySynchronization();
const controller = createRateController({
  concurrency: 8,
  synchronization: synchronization.scope("vendor-api"),
});

controller.subscribe((event) => {
  if (event.type === "synchronization-failed") report(event.error);
});

const shared = controller.snapshot().synchronization;
if (shared.type === "coordinated" && shared.health === "degraded") {
  console.warn(`Only a local share, last seen: ${shared.instances} processes`);
}
```

| Event | When |
| --- | --- |
| `synchronization-degraded` | The limit is now a local share |
| `synchronization-recovered` | The limit is shared again |
| `synchronization-failed` | The scope threw, rejected or gave an unusable answer. `operation` says to what |

## Modes

| `mode` | Who decides | Precision |
| --- | --- | --- |
| `accurate` | The backend, for every start | Exact while the backend is healthy |
| `loose` | Each process, with its share of the limit | Can be exceeded for a short time when processes come and go |
| `in-process` | This process | Exact for this process |

`accurate` costs a request per start. `loose` costs none.

## Close in the right order

Close the controllers first, then the provider. A controller only borrows its
scope.

```ts
const synchronization = createInMemorySynchronization();
const controller = createRateController({
  concurrency: 8,
  synchronization: synchronization.scope("vendor-api"),
});

await controller.close().orThrow();
await synchronization.close().orThrow();
```

If the in-memory provider is closed first, each of its controllers goes on with a
local share of its own. Together they can then exceed the limit.

## In-memory options

| Option | Default | Meaning |
| --- | --- | --- |
| `clock` | the system clock | The time source for time limits |
| `share` | the whole limit | The part of a limit that this process may use |

`share` is for provider authors. `(limit) => limit / instances` gives a process its
part of a limit. Its scopes also have `adopt(claim)`. It counts a claim that
another scope granted, so that running work still counts when a backend is lost. Call
`shareChanged()` on the provider when `share` may return more than before, so that
waiting calls ask again.

## Write a provider

A provider is an object with this shape. There is no base class. Answers are plain
results such as `{ ok: true, value: undefined }`, in any kind of promise.

<!-- dx: reference -->
```ts
export interface SynchronizationProvider {
  readonly mode: SynchronizationMode;
  readonly capabilities: ReadonlySet<SynchronizationCapability>;
  scope(name: string): SynchronizationScope;
  snapshot(): SynchronizationProviderSnapshot;
  subscribe(listener: (event: SynchronizationEvent) => void): () => void;
  close(): PromiseLike<Result<void, SynchronizationCloseError>>;
}

export interface SynchronizationScope {
  readonly name: string;
  readonly mode: SynchronizationMode;
  readonly capabilities: ReadonlySet<SynchronizationCapability>;
  claim(
    request: SynchronizationClaim,
    options: Readonly<{ signal: AbortSignal }>,
  ): PromiseLike<Result<ClaimDecision, SynchronizationError>>;
  release(
    claim: GrantedClaim,
    options: Readonly<{ signal: AbortSignal }>,
  ): PromiseLike<Result<void, SynchronizationError>>;
  forgetRule(controllerId: string): void;
  snapshot(): CoordinatedSnapshot;
  onChange(listener: () => void): () => void;
}
```

A claim asks for permission to start one job:

<!-- dx: reference -->
```ts
export type SynchronizationClaim =
  | Readonly<{
      type: "concurrency";
      identity: ClaimIdentity;
      limit: number;
    }>
  | Readonly<{
      type: "grouped-concurrency";
      identity: ClaimIdentity;
      group: string;
      limit: number;
      globalLimit?: number;
    }>
  | Readonly<{
      type: "throughput";
      identity: ClaimIdentity;
      cost: number;
      rule: ThroughputRule;
      epoch: number;
    }>;

export type ClaimIdentity = Readonly<{
  controllerId: string;
  jobId: string;
  reservation: number;
}>;

export type GrantedClaim = Readonly<{
  request: SynchronizationClaim;
  coordinated: boolean;
}>;

export type ClaimDecision =
  | Readonly<{ type: "granted"; claim: GrantedClaim }>
  | Readonly<{
      type: "denied";
      retry:
        | Readonly<{ type: "when-signalled" }>
        | Readonly<{ type: "after"; delay: Duration }>;
    }>;

export type SynchronizationError =
  | Readonly<{ type: "synchronization-failed"; cause: unknown }>
  | Readonly<{ type: "synchronization-closed" }>;

export type SynchronizationCloseError = Readonly<{
  type: "synchronization-close-failed";
  cause: unknown;
}>;
```

The rules for a scope:

- **`claim` always settles.** Give every request to the backend a timeout. If the
  backend cannot be reached, answer from a local share and set `coordinated` to
  false. That is not an error.
- **A denial is not an error either.** With `after`, the controller asks again after
  `delay`. With `when-signalled`, it waits until you call the `onChange` listeners.
  Use that only if you will call them. A signal may get lost on its way, so the
  controller asks again after five seconds all the same.
- **Repeating is harmless.** `controllerId` and `reservation` identify a claim.
  `jobId` is only for logs, because two jobs may have the same one. The same claim
  again gets the first answer and takes nothing more. Releasing twice, or releasing
  what is not held, changes nothing.
- **`release` always settles too, and is repeated until it works.** If it fails, the
  same claim comes again, with longer and longer pauses of up to ten seconds. Only
  `synchronization-closed` is final. A release may also come before the answer to its
  claim, and after the controller has closed. Its `signal` aborts when the controller
  has closed without waiting for it any longer.
- **Concurrency claims are released when the task ends.** Throughput claims are
  released only if the job never started. Return their credits then, but not those
  that have come back with time already.
- **An old rule never raises the limit.** `epoch` rises with every `update()` of a
  controller and orders the rules of that controller only. Its newest rule replaces
  the one before. Starts that were made before count under a new rule, and it never
  makes credits available at once.
- **Every rule has to allow a claim.** Controllers of a scope may have different rules.
  Grant a claim only if each of them allows it now, and then spend its cost under each
  of them. Otherwise spend nothing, and name the time at which all of them will allow
  it. Equal rules count as one. Each group of a dynamic group controller counts as a
  controller and has a `controllerId` of its own.
- **A job may cost more than the rule of another controller ever allows at once.** It
  starts when nothing else counts under that rule, and the next start waits until time
  has paid for it.
- **`forgetRule` ends the part of a controller.** It is called once, when the controller
  closes. It returns nothing, so repeat the request to your backend until it works. A
  claim that was sent before may arrive later and must not bring the rule back. A
  controller whose process is gone must not count either. Without throughput claims, the
  method can be empty.
- **A quota stays spent.** Rules with the same quota (`capacity`, `credits` and `every`)
  share what is spent of it. A rule that joins has no more left than any of them. When
  a rule goes but the scope stays, the others go on with what it had left. Without
  another one, keep that until the quota is whole again, for the next rule with it.
- **Call `onChange` listeners** when a denied claim may succeed now, and when the
  health changes.

### Capabilities

`capabilities` lists what a scope **always** guarantees. If it holds only under some
conditions, leave it out. A controller throws at creation if it needs more than the
scope declares, and the message names what is missing.

| Controller | Needs |
| --- | --- |
| All, in every mode | `membership`, `health-and-degradation` |
| Rate, `accurate` | Also `atomic-concurrency-claim`, `idempotent-identities`, `leases` |
| Grouped, `accurate` | Also `atomic-grouped-claim`, `idempotent-identities`, `leases` |
| Throughput, `accurate` | Also `atomic-throughput-reservation`, `authoritative-time`, `idempotent-identities`, `configuration-epoch` |
