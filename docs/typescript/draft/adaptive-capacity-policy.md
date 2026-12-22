# AdaptiveCapacityPolicy — TypeScript-native draft

> Competing draft; see [README.md](./README.md). Canonical semantics remain in
> [AdaptiveCapacityPolicy](../../utilities/adaptive-capacity-policy.md).

Adaptive capacity is a pure state transition, not a mutable policy class. The
controller owns scheduling state; the policy only proposes a new effective
limit. The controller validates and clamps every proposal.

## Simple user: opt-in preset

```ts
const controller = createRateController({
  concurrency: 20,
  maxQueued: 500,
  adaptive: createDefaultOverclockPolicy({
    maximum: 30,
    enterAfter: seconds(10),
    exitAfter: seconds(5),
    cooldown: minutes(1),
  }),
});
```

There is no adaptive behavior unless the caller supplies a policy. Merely
creating a controller, subscribing to metrics, or supplying a probe does not
enable it.

## Advanced user: pure reducer

```ts
type AdaptiveCapacityPolicy = (
  previous: AdaptivePolicyState,
  sample: AdaptiveSample,
) => Readonly<{
  state: AdaptivePolicyState;
  proposal: CapacityProposal;
}>;

const policy: AdaptiveCapacityPolicy = (previous, sample) => {
  if (sample.safety.type === "stale") {
    return {
      state: previous,
      proposal: { type: "nominal", reason: "stale-safety-signal" },
    };
  }

  if (sample.outcome.type === "throttled") {
    return {
      state: recordPressure(previous, sample),
      proposal: {
        type: "set",
        capacity: Math.max(sample.minimum, sample.effective - 2),
        reason: "downstream-throttled",
      },
    };
  }

  return evaluateDemand(previous, sample);
};
```

The state is an immutable value returned to the owner; the policy does not keep
hidden timers or subscribe to anything.

## Types

```ts
export type OutcomeClass =
  | Readonly<{ type: "success" }>
  | Readonly<{ type: "throttled" }>
  | Readonly<{ type: "overloaded" }>
  | Readonly<{ type: "transient-failure" }>
  | Readonly<{ type: "caller-error" }>
  | Readonly<{ type: "ignore" }>;

export type CapacityProposal =
  | Readonly<{ type: "keep"; reason: CapacityReason }>
  | Readonly<{ type: "nominal"; reason: CapacityReason }>
  | Readonly<{
      type: "set";
      capacity: number;
      reason: CapacityReason;
    }>;
```

Reason values are a bounded string union suitable for metrics. Free-form
diagnostics may accompany raw events but never become metric labels.

## Runtime rules

- Evaluation is synchronous, cheap, and side-effect free.
- Remote measurements are read by a [`Probe`](./probe.md) and supplied as cached
  values; policy evaluation never performs I/O in the scheduler.
- Invalid output, a thrown policy, or stale/invalid safety data returns the
  controller to nominal capacity.
- Hysteresis, dwell, expiry, and cooldown are controller-enforced safeguards;
  one busy sample cannot overclock.
- A rate controller never exceeds its absolute concurrency ceiling.
- A throughput controller exceeds nominal only when the user explicitly
  supplies an absolute maximum and a policy authorized to request it.
- Cancellation is not a capacity signal.

## Event-loop lag is not downstream pressure

Node event-loop delay may be observed through an optional Node adapter, but core
does not automatically treat it as a reason to raise or lower capacity. High lag
can mean CPU work is blocking the process; increasing promise concurrency would
make that worse. Applications that use such a signal must normalize and classify
it explicitly.

## Shared classification with retry

`withRetry` and adaptive capacity use the same `OutcomeClass` vocabulary.
`throttled`, `overloaded`, and `transient-failure` are normally retryable;
`caller-error` is not. The retry policy and capacity policy remain separate
functions because retryability and safe capacity movement are different
decisions.
