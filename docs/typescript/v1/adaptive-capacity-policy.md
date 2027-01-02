# AdaptiveCapacityPolicy

Lets the limit of a controller follow the load.

```ts
const controller = createRateController({
  concurrency: 30,
  adaptive: createDefaultOverclockPolicy({ nominal: 20 }),
});
```

This controller normally runs up to 20 tasks at once. While queued work keeps
waiting, it goes up to 30.

The number you give the controller is always its **ceiling**. No policy can exceed
it. `nominal` is the normal capacity. Without `adaptive`, the limit never moves.

`adaptive` works on a [RateController](./rate-controller.md), where it moves
`concurrency`, and on a [ThroughputController](./throughput-controller.md), where
it moves `limit`. See [where it does not work](#where-it-does-not-work).

The language-neutral rules are in
[AdaptiveCapacityPolicy](../../utilities/adaptive-capacity-policy.md).

## The default policy

`createDefaultOverclockPolicy` goes to the ceiling when queued work has been held
back by the limit for `enterAfter`. It returns to `nominal`:

- when less than 80% of `nominal` has been in use for `exitAfter`. A
  ThroughputController first waits for as long as `nominal` needs to start about 20
  jobs, at most one `per`
- when a task ended as [`throttled` or `overloaded`](#say-what-an-outcome-means)
- when the [safety signal](#add-a-safety-signal) reaches 0.8, is too old or is
  invalid
- after `overclockFor`, even if the demand goes on
- when the controller closes

After that it waits for `cooldown` before it goes up again. It never goes below
`nominal`. For that, [write your own policy](#write-your-own-policy).

### Limits per minute or hour

With a `fixed-window` or `sliding-window`, going above `nominal` adds nothing to
the window that is already running. So `overclockFor` must be longer than `per`, or
the overclock may end before it starts more work. The default of 1 minute is too
short for a limit per minute or per hour:

```ts
const controller = createThroughputController({
  limit: 1_200,
  per: minutes(1),
  strategy: { type: "sliding-window" },
  adaptive: createDefaultOverclockPolicy({
    nominal: 600,
    overclockFor: minutes(5),
  }),
});
```

A `token-bucket` refills faster from the first moment.

## Say what an outcome means

Limitful does not guess whether a failure means that the other service has too
much to do. Tell it with `classify`:

```ts
const controller = createRateController({
  concurrency: 30,
  adaptive: createDefaultOverclockPolicy({
    nominal: 20,
    classify: (outcome) => {
      if (outcome.ok) return { type: "success" };
      const { error } = outcome;
      if (error.type === "timed-out") return { type: "overloaded" };
      return error.type === "task-threw" && isTooManyRequests(error.cause)
        ? { type: "throttled" }
        : { type: "transient-failure" };
    },
  }),
});
```

| Class | Use it for |
| --- | --- |
| `success` | The task worked |
| `throttled` | The service refused because of its own limit, such as HTTP 429 |
| `overloaded` | The service has too much to do, such as HTTP 503 |
| `transient-failure` | A failure that says nothing about capacity, such as a lost connection |
| `caller-error` | The request was wrong, such as HTTP 400 |
| `ignore`, `cancelled` | Leave it out |

These are the classes that [`withRetry`](./retry-decorator.md#what-is-retried)
uses. Only `throttled` and `overloaded` end an overclock. Without `classify`,
every failure is a `transient-failure`.

`classify` sees tasks that ran. It does not see cancelled calls or calls that never
started. It does not change what the caller gets. It must be fast and must not
return a promise. If it throws, there is one event for each task.

## Add a safety signal

`safety` returns a cached number from 0, no pressure, to 1. A
[Probe](./probe.md) fits:

```ts
const pressure = createProbe(readDatabasePressure, { every: seconds(2) });

const controller = createRateController({
  concurrency: 30,
  adaptive: createDefaultOverclockPolicy({
    nominal: 20,
    safety: () => pressure.current(),
  }),
});
```

If the reading is missing, too old or no number from 0 to 1, the controller returns
to its nominal capacity at once, also from a lower one. That holds for every policy.
So choose a `nominal` that is safe without any signal.

## Write your own policy

This one halves the capacity when the service says "too many requests". It returns
to normal after 30 quiet samples.

```ts
const halveWhenThrottled = createAdaptivePolicy({
  minimum: 4,
  classify: (outcome) =>
    !outcome.ok &&
    outcome.error.type === "task-threw" &&
    isTooManyRequests(outcome.error.cause)
      ? { type: "throttled" }
      : { type: "ignore" },
  initialState: { quietSamples: 0 },
  decide: ({ quietSamples }, sample) => {
    if (sample.outcome.type === "throttled") {
      return {
        state: { quietSamples: 0 },
        proposal: {
          type: "set",
          capacity: sample.effective / 2,
          reason: "downstream-throttled",
        },
      };
    }
    return {
      state: { quietSamples: quietSamples + 1 },
      proposal:
        quietSamples < 30
          ? { type: "keep", reason: "steady" }
          : { type: "nominal", reason: "recovered" },
    };
  },
});

const controller = createThroughputController({
  limit: 100,
  per: seconds(1),
  strategy: { type: "sliding-window" },
  adaptive: halveWhenThrottled,
});
```

`decide` gets its last state and a sample. It returns the next state and a
proposal: `keep`, `nominal`, or `set` with a `capacity`. It must be fast, free of
side effects, and must not return a promise.

If the state is a union, name its type: `createAdaptivePolicy<Mode>({ ... })`.

The sample has `ceiling`, `nominal`, `minimum`, `effective`, `phase`, `used`,
`isWarmingUp`, `queued`, `isSaturated`, `outcome`, `outcomes`, `safety`, `now` and
`elapsedMs`.

- `outcome` is the strongest class since the last sample, and `outcomes` counts all
  of them.
- `isSaturated` means that queued work is held back by this limit. Short bursts that
  `smooth` or a small token bucket spreads out do not count if they leave more than
  20% of the limit unused since the last sample.
- `used` is the number of running tasks, or the credits spent during the last `per`.
  Until a whole `per` has passed since work arrived or the capacity was raised, it is
  an estimate from that time.
- `isWarmingUp` is true while that time is too short for an estimate. `used` is then
  only what was spent so far, and a low value does not mean low demand yet. On a
  RateController it is always false.

Several controllers can use one policy. They share no state.

A plain function `(state, sample) => ({ state, proposal })` is a policy too. It has
no settings, so its nominal capacity is the ceiling, and it can only go below it.

## What the controller decides

A policy only proposes. The controller enforces these rules for every policy:

- The capacity stays between `minimum` and the ceiling. It is a whole number: a
  raise is rounded up, everything else down.
- A lower capacity, or `nominal`, applies at once. Running tasks are not stopped.
  The controller starts nothing new until it is below the limit again.
- A higher capacity applies only if every sample asks for it during `enterAfter`.
  In a window that is running, a raise gives back credits up to `nominal`, and none
  above it.
- Anything above `nominal` ends after `overclockFor`. Then `cooldown` begins.
- If the policy or `classify` throws, or returns something unusable, the
  capacity returns to `nominal` at once, also from a lower one. No call fails
  because of it.
- On a throughput controller, a policy moves only the limit. Quota, spacing and
  the capacity of a token bucket stay as they are.
- `controller.update()` moves the ceiling.
- After `close()`, the policy is not asked any more. A lowered capacity stays as it
  is during the whole drain.

The policy runs once per `every`, and only while there is work or the capacity is
not nominal. So an idle controller with a lowered capacity goes on asking. It never runs per call, and its timer does not keep a Node.js process
alive.

## Settings

Both creators take these:

| Setting | Default | Meaning |
| --- | --- | --- |
| `nominal` | the ceiling. **Required** for the default policy | The normal capacity |
| `every` | 1 second | The time between samples |
| `enterAfter` | 10 seconds | How long a policy has to ask for more |
| `overclockFor` | 1 minute | The longest time above `nominal`. Needs more than `per` for [a limit per window](#limits-per-minute-or-hour) |
| `cooldown` | 1 minute | The shortest time between two overclocks |
| `classify` | see [above](#say-what-an-outcome-means) | Says what the end of a task means |
| `safety` | none | Returns a cached [safety signal](#add-a-safety-signal) |

`createDefaultOverclockPolicy` also takes `exitAfter`, 5 seconds by default.
`createAdaptivePolicy` also takes `initialState`, `decide`, `minimum` (1 by
default) and `check`.

### Warnings

Settings that work but make no sense give a
[warning](./controller.md#warnings):

| Code | Meaning |
| --- | --- |
| `no-room-to-overclock` | `nominal` is not below the ceiling |
| `nominal-above-ceiling` | The same for your own policy, when `nominal` is above the ceiling |
| `minimum-above-nominal` | The policy can never lower the capacity |
| `overclock-too-short` | `overclockFor` is [not longer than `per`](#limits-per-minute-or-hour) |

They are found at creation, not again after `update()`. Your own
`check({ ceiling, per, strategy })` can return more of them. `per` and `strategy` are
undefined where the limit counts running tasks.

## See what it does

```ts
const controller = createRateController({
  concurrency: 30,
  adaptive: createDefaultOverclockPolicy({ nominal: 20 }),
});

controller.subscribe((event) => {
  if (event.type === "capacity-changed") {
    metrics.observe("capacity", event.effectiveCapacity);
  }
});

const { adaptive, effectiveConcurrency } = controller.snapshot();
console.log(effectiveConcurrency, adaptive?.phase, adaptive?.reason);
```

- `capacity-changed` has the previous, effective and nominal capacity, the `phase`
  and the `reason`.
- `adaptation-rejected` says why a proposal had no effect, such as
  `not-sustained`, `cooling-down` or `above-ceiling`.
- The `phase` is `nominal`, `lowered`, `overclocked` or `cooling-down`.
- On a throughput controller, the snapshot has `effectiveLimit` instead of
  `effectiveConcurrency`.

The set of reasons is fixed, so you can use `reason` as a metric label.

## Where it does not work

- **Together with `synchronization`.** Every process would move the shared limit on
  its own. The creator throws.
- **On a GroupedRateController.** The creator throws. In a
  [DynamicGroupController](./dynamic-group-controller.md#share-or-adapt-the-limit-of-a-group),
  each group can have its own policy.
