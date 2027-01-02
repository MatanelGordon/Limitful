## Round 1 — 2026-12-19, tester model ChatGPT

Harness: `docs/rust/v1/_dx-harness/check.sh` -> checked=172 passed=172 failed=0 skipped=37

Rust 1.100.0, edition 2024. Of 209 fences, 7 became executable examples,
165 became integration-test crates, and 37 were explicitly marked fragments
in decisions.md. No standalone fence failed with the combined dependencies.
The install-only check below is deliberately separate. All three newcomer
programs also compiled. This is a **type check**, not evidence that a
`todo!()` stub enforces any runtime invariant.

### Blocking (must fix before v1)

- [B1] README.md § Install → Quick start — I got three **E0433** diagnostics
  compiling the fence at line 39 with just the advertised dependencies
  (local stub substituted for `limitful`): unresolved `reqwest` at snippet
  line 7, `futures` at 10 and `anyhow` at 4. Add `reqwest = "0.13"`,
  `futures = "0.3"` and `anyhow = "1"` to the example manifest, or lead
  with a dependency-free operation under the two listed dependencies.
  The next two examples also need `thiserror = "2"`.
- [B2] grouped-rate-controller.md § Quick start and dynamic-group-controller.md
  § Quick start — both `handle` functions build a new budget **per request**.
  Two simultaneous calls for one tenant never meet the same queue. The note
  after the code doesn't fix copy/paste. Move construction into a startup
  function and pass `&GroupedRateController<Tier>` / `&DynamicGroupController<String>`
  into `handle`; show two concurrent calls sharing it.
- [B3] README.md § Runtime model; controller.md § Cancellation and deadlines;
  decisions.md § RS-001 and RS-007 — limiting polls is not limiting every
  operation represented by a future. `limit.run(tokio::spawn(work()))`
  starts before admission; dropping the `JoinHandle` detaches. Started
  `spawn_blocking` work and remote writes can outlive a timeout too. Even
  reqwest 0.13.5 `send()` constructs a configured timeout synchronously
  (`async_impl/client.rs`, `execute_request`). Say “first poll is gated;
  dropping prevents further polls,” not “the work really stopped.” Construct
  the operation **inside** `async { ... }`; hold a permit in blocking work
  itself or keep its supervisor alive until it joins. I support inline +
  detached, not RS-007's unconditional physical-stop/slot guarantee.
- [B4] README.md § Advanced: the same controller, every seam; retry-decorator.md
  § Cancellation and deadlines — `shutdown` is visible only to individual
  charges. Cancellation mid-backoff sleeps through the delay and invokes the
  closure again (D-012); the upload workaround `run_until_cancelled` drops
  the **whole** inline operation, including a running write, unlike a
  `JobOptions` signal. Worse, an execution timeout can mean “charged, reply
  lost,” yet the example retries and prints “not charged.” Show an
  interruptible delay with a token-aware retry API or explicit loop that
  keeps polling a started charge, checks cancellation before re-entry, only
  retries transient errors and sends a stable idempotency key downstream.
  Label ambiguous outcomes for reconciliation. Reserve the drop pattern for
  cancellation-safe work.
- [B5] redis-synchronization.md § Keep raw API keys out of Redis and telemetry;
  dynamic-group-controller.md § Per-API-key throughput from a cached plan table
  and Observability — hashing only the scope leaves the raw `String` as the
  group's `Display` value, emitted in events and printed by `watch_tenants`.
  Resolve to an opaque stable account ID **before** `run`/`group`, key the
  plan map and scope on that ID, and never suggest logging raw keys. In
  § Per-tenant concurrency under a global ceiling, in axum use an authenticated
  tenant extension rather than treating a client-supplied header as identity.
- [B6] redis-synchronization.md § Cancellation and deadlines — ignoring the
  timeout on `limit.closed()` then releasing claims and membership lets a
  second instance start while the first still runs. `CancelPending` does not
  stop running work. Propagate the elapsed error to a supervisor **retaining**
  the sync/health handles, continue heartbeats and wait for actual completion
  before releasing. In § Quick start also save the request result, do ordered
  cleanup, then propagate `?`, including on failure.
- [B7] synchronization-provider.md § Write your own provider — `INSERT ...
  WHERE count(*) < limit` is not atomic admission across concurrent Postgres
  transactions: two distinct IDs can both see the last free slot. The sketch
  advertises leases, healthcheck and an unconditional healthy signal without
  demonstrating expiry, membership or outage handling. Specify a serialized
  per-scope transaction (lock a stable scope row, recognize repeated claim
  IDs, check and insert under the lock), unique identities, lease renewal and
  real health, or label it a non-accurate skeleton and stop declaring those
  capabilities. A uniqueness constraint alone doesn't enforce the ceiling.
- [B8] retry-decorator.md § Composition and async-accumulator.md § Composition
  — “use it only when” explicitly permits `limit.run(async { policy.run(..)
  .await })`, violating INV-6. Combining the recommended whole-batch retry
  with `.controller(limit)` has the same problem: that controller encloses
  the batch function. Mark both as counterexamples. Show retry **around**
  `limit.run(api.prices(&skus))` inside the batch function, without the outer
  controller, and distinguish a batching slot from a downstream permit.

### Should fix

- [S1] README.md § Two users, one surface and Naming across languages —
  builder settings preserve `run`, but per-call options require `run_with`,
  and dedup/classification require a wrapper and `call[_with]`. The naming
  table's `Retry::attempts(n).run(..)` omits the mandatory delay (no `run`
  on the intermediate state). Replace the strict-subset promise with this
  migration and show `.delay(d).run(..)`. Add `submit`/`submit_with`, both
  accumulators and `AdaptiveCapacityPolicy` to the mapping.
- [S2] decisions.md § RS-004 and RS-006; retry-decorator.md § Options and
  defaults — I disagree with panicking on `attempts(0)` for configuration
  read from a file. Prefer a fallible constructor or `NonZeroU32` plus a
  checked conversion. Specify the return type before choosing a delay and
  which options can precede it. Qualify “Undecided means required”:
  `execution_timeout`, `max_concurrent_batches`, `initial_tokens`,
  `fresh_for`, and retry priority are explicitly unset or use candidates.
  List per-option behavior on omission, and distinguish immutable builder
  settings from `ThroughputController::update`.
- [S3] dynamic-group-controller.md § Options and defaults; decisions.md
  § RS-004 — `configure_group` runs only on first use of a runtime key.
  `build()` cannot validate a missing child `max_queued`, zero `limit`, or
  incompatible per-child synchronization at startup. Specify a fallible
  policy constructor and the per-key error path, including whether invalid
  keys consume a group slot. Document how a waiting-room caller prevents
  eviction, and whether a retained `group(key)` pins a child or resolves it
  again after eviction. Map the required scheduler/priority seams from
  ADR-0012 to `Clock::sleep_until`/`JobOptions` or document the omission.
- [S4] controller.md § Per-call options: `JobOptions` vs rate-controller.md
  § Options and defaults — “cost rejected” vs “any value ≠ 1” leaves explicit
  `.cost(1)` ambiguous. Specify omitted vs explicit 1 vs 0 vs >1 and test
  each. State that `at` uses `tokio::time::Instant`; say whether cloning
  `within(d)` restarts the budget on each submission. In decisions.md
  § RS-016 the inner deadline doesn't cover the outer pacing wait: use one
  absolute start instant on **both** gates if 250 ms is the user budget.
- [S5] controller.md § Errors and outcomes — `RetryExhausted` does not prove
  execution: every attempt can be `QueueFull`. “Where nothing ran” also
  includes queued cancellation, pre-admission timeout and `Closed`; “safe to
  retry later” is wrong for cancellation. Tabulate `is_rejection()` exactly,
  distinguish retryability, and show how to inspect the ordered inner errors.
  Clarify in § Lifecycle and shutdown that `Closed` represents INV-10's
  terminal shutdown refusal, not a retryable task failure.
- [S6] controller.md § Wrap a function you call from many places and Detached
  jobs: `spawn`; decisions.md § RS-018 — a named `Controlled` alone doesn't
  make the capturing closure type nameable in a struct. Publish the actual
  generic signature and a storage example (generic field or construct locally
  from a stored handle). State `Send + 'static` bounds on spawned **outputs**
  `T, E` too. Reconcile static `Copy + Eq + Hash + Debug` keys with `Controller:
  Send + Sync + 'static` and the shorter RS-017 table. Say what group-handle
  `close` and `snapshot` affect; one-group drain isn't offered.
- [S7] rate-controller.md § Import a file without rejecting rows: bounded
  waiting and How it behaves — `bail!` drops `buffer_unordered` on the first
  non-task error, withdrawing other work and losing unsubmitted rows from
  the caller's accounting. A panic in an inline child also unwinds through
  `join_all`, despite “affects only itself” (RS-005). Keep row IDs, collect
  every result and report failed/unsubmitted IDs, or explicitly document
  fail-fast cancellation. Distinguish controller integrity from sibling
  futures in a shared parent task.
- [S8] retry-decorator.md § Fire-and-forget webhooks with `DeferredRetryQueue`
  — the only outcome channel is a `Finished` listener, but no requirement
  to register one, first-attempt capacity, or `CancelPending` disposition
  is specified. State what `max_queued` counts, when the driver starts, how
  to observe every accepted ID through shutdown, and what happens without
  a listener. Return refusal from `on_order_paid` to the durable caller,
  not just `eprintln!` and `()`. Include an idempotency key for retried POSTs.
- [S9] async-accumulator.md § Options and defaults and Undo work for callers
  who gave up: compensation — `Fn(Compensation) -> Fut` doesn't constrain
  `map_err(Into::into)`; the stub had to choose a target error. Document
  `Fut::Output`, lifetimes, and whether `Completed` contains **only affected**
  results; otherwise the example releases successful callers' holds too.
  Explain how affected inputs remain available after `Batch::into_vec()`
  moves non-`Clone` inputs. Give `flush()` a signature and show its D-131
  barrier, distinct from final `Drain`.
- [S10] async-accumulator.md § Bulk inserts from many producers, with a
  clean shutdown and Share a database budget between batches and ordinary
  queries — the recipe shows neither producer coordination nor error-path
  draining. Show cloned handles, stop intake, join producers without early
  `?`, then `close`/`closed`, then close the shared controller. Spell out
  `Send + 'static` and batch callback `Sync` bounds. `.controller(db_limit)`
  **moves** a handle; say “does not own shutdown” and pass `db_limit.clone()`
  to keep using it, not “borrowed.”
- [S11] weighted-async-accumulator.md § Bulk writes sized by row count of
  each item and Token-budgeted LLM batching under a throughput controller —
  `RunAlone` can exceed the promised 1,000-row maximum. Use `Reject` for a
  hard bound. `len()/4` is zero on short prompts and can undercount tokens;
  a throughput cost of 1 meters batches, not tokens. Use a tokenizer, a
  checked positive `u64` → `u32` sum and show `run_with` or rename the
  budget. In throughput-controller.md § Stay under an LLM provider's
  tokens-per-minute budget also use checked addition, explicit initial
  tokens and distinguish a burst-capable bucket from a rolling-minute cap.
- [S12] synchronization-provider.md § Errors and outcomes and Composition
  vs redis-synchronization.md § Accurate for payments, loose for analytics,
  one healthcheck — a loose provider is already an explicit choice; it
  doesn't require authoritative time per the neutral requirement matrix.
  Demonstrate `MissingCapability` using an **accurate** provider missing
  that capability. Publish the request shape for cost, epoch, group and
  global gates and a per-scope capability check. `AtomicClaim` alone can't
  distinguish atomic grouped claims from single-limit claims.
- [S13] synchronization-provider.md § Write your own provider; README.md
  § Pages; redis-synchronization.md § Options and defaults — the custom
  trait implementation doesn't show `provider.scope(name)` or `subscribe`;
  `SynchronizationScope::new(Arc::new(..), name)` is a different entry.
  Show which are inherent, trait or provided methods, and the object-safe
  `RedisAdapter` contract if intended, including error and future types.
  A marker stub is all the Redis adapter text supports. Document the
  `Capability` names vs TS `membership`, `atomic-concurrency-claim`,
  `atomic-grouped-claim`, `atomic-throughput-reservation`,
  `configuration-epoch` and `health-and-degradation`; `Healthcheck`,
  `AtomicClaim` and `HealthSignal` aren't just casing changes.
- [S14] redis-synchronization.md § Starting during an outage, Errors and
  outcomes and Testing — `get_connection_manager().await?` can fail before
  `.spawn()` and before `startup_local_share` can help. Show a lazy/offline
  adapter or narrow the guarantee. `b.close()` initiates graceful departure
  even without awaiting `closed()` (RS-008); membership falling to one
  doesn't prove TTL pruning. Give `FakeRedis` a lost-heartbeats control,
  assert membership just before expiry and `PeerEvicted` afterwards.
- [S15] testing.md § Step time by hand with `ManualClock`, Latches, not
  sleeps and Assert on events; rate-controller.md, grouped-rate-controller.md
  and dynamic-group-controller.md § Testing; decisions.md § RS-015 —
  `yield_now()` is not a submission barrier (Tokio § Non-guarantees). The
  second task can run first, or manual time can advance before it queues.
  Await a started oneshot, then a `JobQueued` latch or explicitly poll the
  second `Run` to `Pending` before asserting/advancing. In parallel-workers.md
  § Testing synchronize the initial sample before changing `desired`.
- [S16] retry-decorator.md § Testing and testing.md § Make randomness and
  coordination deterministic — zero slots **after** success says nothing
  about backoff; two failures say nothing about priority. Run a competing
  job during a paused delay and check actual order against an ordinary
  queued job for draws on both sides of the threshold. In adaptive-capacity-policy.md
  § Testing the test named for stale safety uses `Safety::Absent` and a
  different reducer. Test the recipe's actual stale branch and add a
  paused-clock controller test for dwell/cooldown. This is the only one
  of the 12 utility pages without a fake-time example of its own.
- [S17] observability.md § Listen to events and Controller events vs
  retry-decorator.md § Observability and decisions.md § RS-010 — “owned,
  `Clone`” doesn't hold for a borrowed error with arbitrary `E`. Cloning
  a reference doesn't make it `'static`. Show converting `RetryEvent<'_, E>`
  and `DeferredRetryEvent<'_, E>` into owned summaries before channel send.
  I disagree with promising synchronous delivery on the committing thread,
  outside locks, **and** global commit order per utility without a
  serialization/reentrancy contract. Show how concurrent commits and
  callbacks that call `close` avoid inversion/deadlock, or specify weaker
  ordering with sequence numbers. Qualify panic isolation for unwind builds.
- [S18] observability.md § Controller events; controller.md § Shed load
  early; retry-decorator.md § Options and defaults — naming rule 2 drift:
  TS `controllerId/taskName/jobId/occurredAt/queuedForMs/durationMs` become
  `controller/task/job/at/queued_for/ran_for`, `controller-state-changed`
  becomes `StateChanged`, `startsIn` becomes `wait()`, and `RetryContext`
  becomes `AttemptContext`. Use `controller_id/task_name/job_id/occurred_at`,
  `ControllerStateChanged`, `starts_in` etc., or record the deliberate
  `Duration`/Rust changes in the DR and README. Likewise reconcile
  `OverMaxPolicy` → `OverMax` (weighted-async-accumulator.md § Differences)
  and `Probe`'s bare read `timeout` (probe.md § Options and defaults):
  TS uses that name, but README says “never a bare timeout”; explicitly
  scope the ban to admission stages or use `execution_timeout` consistently.
- [S19] probe.md § React to changes with `watch` and Observability;
  decisions.md § RS-013 — readers **can** block writers while holding a
  `watch::Ref` (Tokio watch.rs § `borrow`). Keep the clone-before-await
  example and explain why. `changed()` skips the initially observed value;
  check it first if a low quota already matters. Resolve `history_capacity`
  today vs a future `history()` read, and distinguish `probe.on_event` on
  a live handle from the README builder-only rule. Specify whether a
  concurrent forced refresh joins the current read or queues one subsequent
  read as in TS § Scheduling.
- [S20] parallel-workers.md § Composition and A fixed pool of pollers with
  their own pacing — mapping `QueueFull` to `Ok(())` reports a completed
  invocation and can tight-loop; the `?` before the poller sleep skips
  pacing on every failure. Count refusals, sleep/yield outside the slot on
  both paths and return the real outcome. Define the last-owner drop signal
  for looping tasks in decisions.md § RS-008; an internal task retaining
  its own handle can't rely on the last clone disappearing.
- [S21] observability.md § tracing and metrics — the two spans are created
  before `request` is entered, so lexical nesting of `instrument` calls
  doesn't establish the claimed parent or exclude queue time from the
  inner span's lifetime. Create the child inside the admitted async block
  under the entered request span. The detached infinite metrics loop owns
  a controller clone forever; select on `closed()`/a stop token and return
  a join handle.
- [S22] throughput-controller.md § A daily SMS quota with steady pacing
  and Follow a provider's limit changes at runtime — `adjust_quota` has no
  signature or failure example, `Quota::refill` lacks TS `initialCredits`,
  and “next window” is unclear for sliding windows/token buckets. Specify
  adjustment type, initial balance, result/error, generation conflicts
  and activation point per strategy. Make unknown eligibility explicit for
  an empty manual quota rather than promising `Computed` unconditionally.

### Nice to have

- [N1] decisions.md § RS-009 option C and RS-010 option D — these are the
  two comment-only fences among 57 options. Show an actual 2021/MSRV manifest
  and a `tracing::debug!` statement as rejected alternatives. In § RS-011
  remove “shows both” or actually show rayon as well as `spawn_blocking`.
- [N2] grouped-rate-controller.md § Route unknown classes to a fallback
  group — every enum variant is configured, so `default_group` never runs.
  Return a fourth, unconfigured variant and show it landing in `Other`.
- [N3] controller.md § Shed load early and throughput-controller.md § Shed
  requests that would wait past the client's timeout — `as_secs().max(1)`
  rounds 2.9 s down to 2. Round fractional seconds **up** when generating
  `Retry-After`, e.g. `wait.as_secs().saturating_add(u64::from(wait.subsec_nanos() != 0)).max(1)`.
- [N4] integrations.md § deadpool and Streams — equal pool/controller
  sizes don't rule out connection creation, recycling or other pool users;
  a shared controller can reject even a correctly sized stream. Say which
  contention is bounded rather than promising `get()` never waits. Link
  `tokio_stream::StreamExt::chunks_timeout` explicitly from async-accumulator.md
  § How it behaves; it isn't a `futures::StreamExt` method.
- [N5] README.md § Install and integrations.md § axum/tower/reqwest —
  provide per-recipe Cargo features (`signal`, `test-util`, `tokio-util/rt`,
  `tower/timeout,util`, `reqwest/json`) and separate core's 1.85 target from
  the examples: cached `redis` 1.8.5, `deadpool-redis` 0.23.1 and `tonic`
  0.14.11 each declare Rust 1.88. Don't imply the whole set was tested on 1.85.

### Newcomer friction log

- `_dx-harness/newcomer/http.rs` — I got a shared limit and one borrowed
  call in two lines from README § Quick start, but had to recover the missing
  dependencies (B1). I needed integrations.md § Directly to include body
  reads, retry-decorator.md §§ How it behaves / Cancellation and deadlines
  to stop blanket retries, and controller.md § Cancellation and deadlines
  to distinguish latest start from a total time budget. I used a typed
  `&Error<reqwest::Error>` classifier, per-attempt `within`, plus a single
  outer timeout and child token for each GET. The extra `Option` from
  `run_until_cancelled` is real; this isn't the signal-only path for writes.
- `_dx-harness/newcomer/inserts.rs` — I had to combine three accumulator
  recipes. `tokio_postgres::Error` isn't `Clone`; sharing the underlying
  error in `Arc` and keeping one count-checked result per input worked.
  Cloning the writer without requiring `T: Clone`, the callback's `'static`
  boundary and when submission takes ownership weren't explicit. I kept
  all producers alive through their results, inspected both `JoinError`
  and the inner result, drained, dropped the writer, then joined the DB
  driver. A first-error `?` in the producer loop would skip cleanup.
- `_dx-harness/newcomer/tenants.rs` — I followed the throughput recipe,
  not the per-call quick start. I needed the mixed-policy example to
  understand when `.into()` is necessary, the key paragraph for `Display`,
  and observability.md to learn why `let _ = tenants.subscribe(...)` would
  immediately unsubscribe. I kept a named guard through shutdown and logged
  only bounded reasons/counts with `tracing`. No adapter needed.
- Harness assumptions are in `_dx-harness/README.md`. The largest guesses
  were callback outputs, event payload types, opaque builder states and
  missing adapter signatures, not imports for `run`. A deliberately broken
  `#[test]` produced `E0308`, exit nonzero, and still checked the next unit.

### What already works well (keep it)

- README.md § Which utility do I need? and controller.md § Submit work with
  `run` — the borrowed inline path is idiomatic; no effect runtime, wrapper
  hierarchy, or clone-per-input ritual. Cloning a handle to share a budget
  makes builder-only upgrades genuinely cheap.
- All 12 utility pages have a quick start, recipes, error handling,
  composition, defaults and a test section. All 18 RS records have a
  reasoned pick and alternatives. Keep the explicit owner question in
  RS-007, the sealed generic trait in RS-018, and separate adapters in RS-014.
- No default unbounded waiter queue found. The explicit `UnboundedWait`
  warning, `None` for unknown estimates, bounded event bridge with a loss
  counter, ordered retry errors and examples of normal retry outside
  admission are strong. No positive example intentionally retries a typed
  `Error::Cancelled`; interrupting the wait itself is the gap in B4.

### Author response

The Claude author took over from the Copilot author at `08d61c4` and applied
every round-1 finding. Harness after the fixes: `check.sh` →
checked=179 passed=179 failed=0 skipped=37 (before the round-2 rustfmt pass).

Blocking

- B1 — fixed. README § Install lists `anyhow`, `futures`, `reqwest`, and
  `thiserror` for the page's examples; the quick start compiles with exactly
  those.
- B2 — fixed. Both quick starts build the controller in a startup function,
  `handle` borrows `&GroupedRateController<Tier>` / `&DynamicGroupController<TenantId>`,
  and `main` runs two concurrent calls that share one group.
- B3 — fixed. README § Runtime model, controller.md § Cancellation and
  deadlines, RS-001, RS-007, and every page now say "the first poll is gated;
  dropping prevents further polls", never that the work stopped. Operations
  are built inside `async { .. }` (reqwest `send()` included); `run(tokio::spawn(..))`
  is called out; blocking work is awaited inside the job. RS-007 no longer
  promises a physical stop.
- B4 — fixed. New token-aware `Retry::run_with(JobOptions, |attempt| ..)`: the
  token ends a backoff at once, is checked before every re-entry, and is
  copied into each `attempt.job_options()`, so a started write finishes
  (D-182). README's payments example classifies only transient errors as
  retryable, sends the idempotency key downstream, and routes
  `TimedOut { Execution }` / `Cancelled { Executing }` to reconciliation;
  retry-decorator.md's upload recipe returns `Stored::Unknown` for those. The
  `run_until_cancelled` workaround is gone; dropping is reserved for
  cancellation-safe reads.
- B5 — fixed. Keys are opaque ids (`TenantId`, `AccountId`) resolved from the
  API key *before* `run`/`group`; plan maps, groups, and Redis scopes are keyed
  on them; nothing logs a raw key. The axum recipe reads an authenticated
  `TenantId` request extension and answers 401 without one.
- B6 — fixed. Redis quick start keeps the result, cleans up in order, then
  propagates. On a drain timeout `shutdown` returns `Err(StillRunning)` and
  keeps the sync and health handles (heartbeats continue, claims held); the
  page gives the two safe choices.
- B7 — fixed. The Postgres provider locks a per-scope row `FOR UPDATE`,
  recognizes repeated claim ids, counts and inserts under the lock, renews
  instance leases from a heartbeat, derives health from it, and declares only
  the capabilities it implements.
- B8 — fixed. Both § Composition sections put retry around the downstream
  `permit.run(..)` inside the batch function with no outer `.controller`,
  label the two INV-6 violations as counterexamples, and distinguish a
  batching slot from a downstream permit.

Should fix

- S1 — fixed. The "strict subset" sentence is replaced by a migration table
  (builder options → `run`; per-call → `run_with`; naming/dedup/classify →
  `wrap` + `call[_with]`; retry). Naming rows show `.delay(d).run(..)` and add
  both accumulators, `submit`/`submit_with`, and `AdaptiveCapacityPolicy`.
- S2 — fixed. `Retry::try_attempts(n) -> Result<NeedsDelay<E>, ConfigError>`
  beside the panicking literal form; `NeedsDelay<E>` and which options follow
  it are documented; the retry options table has a "When omitted" column.
  RS-004 now has three explicit treatments for `Undecided` (required, off when
  unset, spec candidate) and separates immutable builder values from
  `ThroughputController::update`.
- S3 — fixed. A key's policy is validated at child creation; an invalid one
  fails that submission with `Error::InvalidGroupConfiguration` (the C# name),
  creates no child, and consumes no slot. `GroupPolicy::rate/throughput(..).build()?`
  validates up front. Waiting-room callers keep a group live; `group(key)`
  stores the key and never pins a child. ADR-0012's scheduler maps to the
  group `clock` (`Clock::sleep_until`); priority is per job via `JobOptions`.
- S4 — fixed. controller.md tabulates `cost` omitted / `1` / `0` / `>1` per
  controller (any explicit cost is refused on rate controllers, as in
  TypeScript) and rate-controller.md tests each; `at` takes
  `tokio::time::Instant`; `within` restarts per submission. RS-016 uses one
  absolute `at` instant on both gates.
- S5 — fixed. The error table has "did it start", `is_rejection()`, and
  "worth retrying" columns; `is_rejection()` is exactly the admission refusals;
  an example inspects `RetryExhausted { errors }`. § Lifecycle says `Closed` is
  INV-10's terminal refusal.
- S6 — fixed. controller.md § Storing a wrapper gives `wrap`'s signature and
  three storage shapes (wrap at the call site, a generic field, a boxed
  function); `spawn` requires `T, E: Send + 'static`; key bounds are reconciled
  in the pages and RS-017; group handles have `snapshot()` (that group only)
  and no `close`/`subscribe`, since single-group drain is an open item.
- S7 — fixed. The import recipe keeps row ids, collects every outcome, and
  reports `failed` and `not_run` ids; fail-fast is documented as a choice.
  § How it behaves separates controller integrity from sibling futures in the
  same task.
- S8 — fixed. The webhook recipe sends a delivery-id idempotency header,
  classifies, copies each borrowed event into an owned record, returns
  `Result<JobId, Error<_>>` to the outbox, and states what `max_queued` counts,
  when the driver starts, behavior without a listener, and Drain vs
  CancelPending.
- S9 — fixed. Compensation receives an owned `Compensation<I, T, E>` with only
  the affected items (`I: Clone`), returns `Result<(), Box<dyn Error + Send + Sync>>`;
  `async fn flush(&self)` is a D-131 barrier with its own recipe and test.
- S10 — fixed. Producers use cloned handles in a `JoinSet`, stop intake, join
  without early `?`, then drain the accumulator, then the controller. Bounds
  are spelled out; `.controller(db_limit.clone())` "does not own shutdown".
- S11 — fixed. Weighted row writes use `OverMaxPolicy::Reject`; token counts use
  a tokenizer and a checked positive `u64`→`u32` sum spent through
  `run_with(cost)`. The throughput LLM recipe distinguishes a rolling-minute
  cap from a burst-capable bucket with explicit initial tokens.
- S12 — fixed. Capabilities are per scope; `ClaimRequest { claim_id, kind }`
  publishes concurrency, grouped, and throughput claim shapes; the
  `MissingCapability` example uses an accurate provider that cannot reserve
  throughput; loose providers never fail the check.
- S13 — fixed. synchronization-provider.md shows which methods are trait,
  inherent, or provided, has a § Capabilities name map (neutral / TypeScript /
  Rust), and `RedisAdapter` has a real object-safe contract.
- S14 — fixed. Redis clients are created lazily
  (`get_connection_manager_lazy`, `fred` `connect()`); `FakeRedis::simulate_crash`
  drives the test, which asserts two members just before `stale_after` and
  `PeerEvicted` after; `close()` is documented as a graceful departure.
- S15 — fixed. testing.md, the rate/grouped/dynamic tests, and RS-015 use a
  started `oneshot`, a `JobQueued` latch, or `futures::poll!` to `Pending`;
  no test uses `yield_now()` as a barrier. parallel-workers.md waits for the
  startup sample.
- S16 — fixed. The retry test runs a competing job during a paused backoff;
  testing.md asserts priority order against an ordinary queued job for draws
  on both sides of the threshold. adaptive-capacity-policy.md tests the
  recipe's own stale branch and adds a paused-clock dwell/cooldown test.
- S17 — fixed. observability.md § Delivery guarantees specifies serialized
  per-utility delivery in commit order, re-entrant calls without deadlock,
  owned vs borrowed payloads, and unwind-only panic isolation; RS-010 records
  it. retry-decorator.md converts `RetryEvent<'_, E>` to an owned summary.
- S18 — fixed. Event fields are `controller_id`, `task_name`, `job_id`,
  `occurred_at`, `queued_for`, `duration`; `ControllerStateChanged`;
  `starts_in()`; `RetryContext`; `OverMaxPolicy`. The `Duration` suffix rule is
  recorded in RS-010 and the README. Probe's read timeout is `refresh_timeout`
  (matching Go and Python), and the "never a bare `timeout`" rule is scoped to
  controller stages.
- S19 — fixed. `Probe::watch()` returns the `watch::Receiver`; `subscribe(listener)`
  is the live-handle event hook, as on every utility. The recipe checks the
  current value first, clones before awaiting, and explains the read lock. A
  forced refresh during a read coalesces into one following read;
  `history_capacity` is not exposed until a `history()` read ships.
- S20 — fixed. Pollers pace on every path, refusals are counted and backed off
  outside the slot, and the real outcome is returned. RS-008 defines the
  last-user-handle drop signal for task-owning utilities.
- S21 — fixed. The `db.query` span is created inside the admitted block under
  the entered request span; the metrics loop selects on `closed()` and returns
  its `JoinHandle`.
- S22 — fixed. `adjust_quota(QuotaAdjustment) -> Result<u32, QuotaAdjustmentError>`
  with a failure example; `Quota::Refill { initial_credits, .. }`;
  `UpdateError::{StaleGeneration { current }, Invalid, Closed}`; an activation
  table per strategy; an empty manual quota yields `None`, not `Computed`.

Nice to have

- N1 — fixed. RS-009 Option C shows the 2021/1.75 manifest and the 1.78-only
  `#[diagnostic::on_unimplemented]` it would forfeit; RS-010 Option D shows the
  core `tracing::debug!`; RS-011 no longer claims to show rayon.
- N2 — fixed. `Endpoint::Admin` has no group and lands in `Other`.
- N3 — fixed. `Retry-After` rounds fractional seconds up (controller.md,
  throughput-controller.md).
- N4 — fixed. deadpool and stream wording say which contention is bounded;
  async-accumulator.md links tokio-stream's `chunks_timeout`.
- N5 — fixed. integrations.md § Cargo features per recipe; README and
  research.md note that `redis`, `deadpool-redis`, and `tonic` need Rust 1.88.

## Round 2 — 2026-12-19, tester model Claude (Fable 5.1)

Harness: `docs/rust/v1/_dx-harness/check.sh` -> checked=180 passed=180 failed=0 skipped=37

Rust 1.100.0, edition 2024. Of 217 fences, 10 became executable examples, 170
became integration-test crates, and 37 (all in decisions.md: 37 of its 57
fences, the rejected DR options) are marked fragments. The run also
type-checks the three round-1 and three round-2 newcomer programs. Independent
re-verification, not trusting round 1:

- **The rustfmt gate is real.** Appending a compiling but unformatted block to
  README.md gave `checked=181 passed=180 failed=1 skipped=37`, exit 1, and
  stderr `README.md:430 § ... not rustfmt-clean (rustfmt --check --edition 2024)`;
  the page was reverted (`git checkout`) and the tree was clean. The unit test
  `test_a_compiling_but_unformatted_block_fails` passes too.
- **Stub vs docs.** A scratch script compared the first column of every
  "Options and defaults" table (every page) with the stub's method and field
  names: no drift. A second pass over every backticked `name(..)` in prose
  found only TypeScript/C# names in comparison tables and explicitly rejected
  or hypothetical APIs (`history()`, `deduplication_key`, `.limited(..)`).
  Three stub guesses were wrong in the other direction and are fixed in this
  round (the docs never state these signatures, which is S7/S8 below): the
  `limitful-metrics` and `limitful-opentelemetry` listeners returned bare
  `fn(&ControllerEvent)` pointers, which cannot carry the documented component
  label or meter — now `impl Fn(&ControllerEvent) + Send + Sync + 'static`;
  `limitful_reqwest::Rejected(())` carried nothing — now
  `Rejected(pub limitful::Error<Infallible>)`; `InMemorySynchronization` lacked
  the `close()`/`closed()` that synchronization-provider.md § What you
  implement lists for every Limitful provider. The harness is still 180/180
  after the fixes.
- **Cross-language spellings.** Every Go and Python cell in README § Siblings
  was checked against the sibling READMEs (`NewRateController`,
  `WithMaxQueued`, `c.Do`, `limitful.Call`, `Wrap`/`WithDeduplicateBy`,
  `DoWith`, `ErrQueueFull`, `errors.AsType[*limitful.TaskError]`,
  `WithAttempts`/`WithDelay`, `<-c.Done()`, `Subscribe(n)`/`WithObserver`,
  `synctest.Test`, `limitfultest.ManualClock`, `a.Submit(ctx, item)`;
  `RateController(8, max_queued=100)`, `run(fn, *args)`, `wrap(fn, name=..)`,
  `@controller.wrap`, `priority=5, deadline=1.0`, `QueueFullError`,
  `@limitful.retry(attempts=3, delay=0.2)`, `aclose(mode="drain")`,
  `with controller.subscribe(listener)`, `ManualClock()`/`clock.advance`,
  `controller.map(fn, items)`). All match; one nuance is N2.

Two fresh reviewers each read half of the utility pages against the stub with
a fixed checklist; every finding below that came from them was re-read at the
cited lines before it was kept, and their Blocking ratings were downgraded
where the controller's own invariant still holds (S6, S7).

### Blocking (must fix before v1)

- [B1] adaptive-capacity-policy.md § Quick start (lines 17–32) vs § Recipes ›
  "Overclock a throughput controller" (lines 120–140); throughput-controller.md
  § Options and defaults — the controller's builder number means opposite
  things. For `RateController::builder(30)` it is the **hard ceiling** and
  `DefaultOverclockPolicy::builder(30).nominal(20)` moves *inside* `1..=30`.
  For `ThroughputController::builder(100, ..)` it is the **nominal**, and
  `DefaultOverclockPolicy::builder(150)` moves *above* it. A reader who learned
  the rate page treats `limit` as the number the provider gave them and is
  surprised when the policy exceeds it; D-142 ("never raises a hard ceiling")
  is read two ways on two pages. Fix: one rule — the builder number is always
  the ceiling. Write the throughput example as
  `ThroughputController::builder(150, per, strategy).adaptive(DefaultOverclockPolicy::builder(150).nominal(100)..)`,
  state in both options tables "`concurrency`/`limit` is the ceiling; adaptive
  and sampler values are clamped to it", have `build()` reject a policy whose
  `maximum` exceeds the ceiling on *both* controllers, and record it as an RS
  record (it is a Rust surface rule) with a note on D-142.

### Should fix

Entries marked *(breaking after v1)* change a public type; settle them now.

- [S1] retry-decorator.md § Quick start, § How it behaves, § Options and
  defaults — `Retry::attempts(3).backoff(..).classify(|error| match error { Error::Task(e) if e.status() .. })`
  fails with **E0282** ("type annotations needed for `&RetryContext<'_, _>`")
  because nothing pins `E` before the classifier calls a method on it; the
  page's recipes only avoid this because they match on `Error::Task(PspError::..)`
  patterns, and the only turbofish on the page is in a test
  (`Retry::<Flaky>::attempts(2)`). Fix: say in § How it behaves "name `E` when
  nothing else does — a classifier that calls methods on the error, a policy
  stored before use: `Retry::<reqwest::Error>::attempts(3)` — and show it in
  the webhook recipe's sibling. (Hit in `newcomer/round2/http.rs`.)
- [S2] async-accumulator.md § How it behaves (lines 48–52), § Errors and
  outcomes (lines 479–480) — `E: Clone` is required because a whole-batch
  `Err(E)` is cloned to every caller as `Error::Task(E)`. Every realistic
  error (`reqwest::Error`, `tokio_postgres::Error`, `sqlx::Error`,
  `anyhow::Error`) is not `Clone`, so every real accumulator is
  `AsyncAccumulator<I, T, Arc<E>>` and per-item errors are needlessly
  `Arc`-wrapped too (the page's own § Share a database budget recipe and both
  newcomer `inserts.rs` do this). Worse, a caller cannot tell "my item failed"
  from "the batch failed": the page maps both to `Error::Task(PriceError::Unavailable)`.
  Fix *(breaking after v1)*: add `Error::BatchFailed(Arc<E>)` (or
  `Error::Batch { error: Arc<E>, batch_id }`) delivered to every caller of a
  failed batch, keep `Task(E)` for per-item results, and drop the `E: Clone`
  bound; `ItemOutcome::BatchFailed` takes the same `Arc<E>`. Record it in RS-005.
- [S3] Integer widths for one quantity *(breaking after v1)*. Concurrency is
  `usize` in `RateController::builder`, `GroupLimits::new`,
  `global_concurrency`, `RateSnapshot.effective_concurrency`,
  `GroupSnapshot.concurrency`, `SampleContext.concurrency`, every sampler, and
  `WorkerCountChanged { from, to }`, but `u32` in
  `ControllerEvent::EffectiveConcurrencyChanged { from, to }`,
  `CapacityProposal::Set { capacity }`, `AdaptiveSample { nominal, effective, minimum, maximum }`,
  `DefaultOverclockPolicy::builder(maximum)`, `ClaimKind::Concurrency { limit }`,
  `SyncHealth::Degraded { local_share }`, and `startup_local_share`.
  adaptive-capacity-policy.md:377 `f64::from(*to)` compiles only because the
  event disagrees with the snapshot field named at :384. Likewise weight is
  `u64` (`Fn(&I) -> u64`, `max_batch_weight`) while the cost it is spent as is
  `u32` (`JobOptions::cost`, throughput `limit`), forcing
  `u32::try_from(tokens)` at weighted-async-accumulator.md:207. Fix: counts
  and concurrency are `usize` everywhere; credits/cost/weight share one width
  (`u32` matches TypeScript's safe integers; `u64` if token budgets need it) —
  pick one and say so in RS-004.
- [S4] decisions.md § RS-004 (rule: "the value that **defines** the utility
  goes in `builder(..)`") vs dynamic-group-controller.md § Quick start
  (`builder(configure_group, idle_time_to_live, max_active_groups)`),
  weighted-async-accumulator.md (`builder(batch, weight, max_batch_weight, over_max)`),
  redis-synchronization.md (`RedisHealthcheck::builder(adapter, key_prefix, heartbeat_every, stale_after)`)
  — mandatory is not defining: `max_queued` is mandatory and is a named
  method, yet these three builders take two to three positional values, two of
  them a `Duration` pair that compiles when swapped (the swap is caught, but
  only at `spawn()` by the `stale_after > heartbeat_every` check,
  redis-synchronization.md:375). Fix: one positional value per builder (the
  closure/adapter), everything else a named method that is required
  (`ConfigError::Missing { option }`), exactly as `max_queued` already is; the
  quick starts lose their three inline comments explaining argument order.
- [S5] rate-controller.md § Options and defaults — `concurrency_sampler` and
  `adaptive` both "set an effective concurrency ≤ N" and can both be
  configured; nothing says which wins, whether they compose (min? last
  writer?), or whether `build()` rejects both. parallel-workers.md has the same
  pair (`sampler`, `adaptive`). Fix: state the rule in both tables (suggest:
  `build()` returns `ConfigError::Invalid` when both are set; one seam per
  controller) and in RS-011.
- [S6] parallel-workers.md § Recipes › order consumers (line 98,
  `backlog.current().map(|depth| ..)`) and rate-controller.md § Back off
  concurrency when replicas lag (line 179, `replica_lag.current()?`) —
  probe.md:54–55 says `current()` returns the last value "even while the
  source is down", so a stale measurement becomes a trusted sample, against
  D-183 (stale, failed, or missing samples **hold** the count). The ceiling
  still holds, so not Blocking, but both recipes teach the wrong read. Fix:
  `probe.snapshot().fresh_value().map(..)` (stale → `None` → hold), as
  probe.md:351 and adaptive-capacity-policy.md:211 already do.
- [S7] observability.md § metrics (line 222), § OpenTelemetry (lines 268–274),
  § tracing (line 195) — the adapter functions are used but never given a
  signature anywhere in the docs, so a reader (and the harness) must guess;
  the round-1 guess, a bare `fn(&ControllerEvent)`, cannot carry the
  documented `component` label, `Meter`, `attributes`, or `allow_task_names`.
  Fix: publish the signatures on the page and in integrations.md:
  `limitful_metrics::controller_listener(component: &str) -> impl Fn(&ControllerEvent) + Send + Sync + 'static`,
  `ControllerMetrics::listener(&self) -> impl Fn(..) + ..`, and say what
  `observe_rate` returns and when its gauges are read.
- [S8] integrations.md § As reqwest-middleware (line 308) — "rejections arrive
  as `reqwest_middleware::Error::Middleware` wrapping `limitful_reqwest::Rejected`"
  but `Rejected`'s contents are never defined, so a caller cannot tell
  `QueueFull` from `TimedOut { stage }` or compute `Retry-After`. Fix: define
  `pub struct Rejected(pub limitful::Error<Infallible>)` (what the stub now
  models) with a downcast example on the page.
- [S9] synchronization-provider.md § Cancellation and deadlines (lines
  532–534) — "a job releases its claim ... when its `run` future is dropped":
  `Drop` cannot await `release()`, so for a synchronized controller the Rust
  hard-cancel path (`timeout`, `select!`, an axum disconnect) has no stated
  release mechanism. Fix: name it — a releaser task owned by the scope that
  `Drop` hands the `Claim` to, with lease expiry (`Leases`) as the backstop
  when the process dies — and tell provider authors a release may arrive late,
  from another task, or never.
- [S10] synchronization-provider.md § Capabilities (lines 480–486) — the Loose
  column says "same" as the Accurate cell for three rows, contradicting lines
  39–42 and 522–524 ("a loose provider needs only `Membership` and
  `HealthAndDegradation`"); § Options and defaults (line 453) says the backend
  timeout is applied by the provider while § Differences (line 673) says
  Limitful drops the `BoxFuture` at the timeout. Fix: write `Membership,
  HealthAndDegradation` in every Loose cell; pick one owner of the timeout and
  say it in both places.
- [S11] redis-synchronization.md § Accurate for payments, loose for analytics
  (lines 104–138) — `limits()` returns `(RedisHealthcheck, Limits)` and drops
  `accurate` and `loose`; the scopes keep them alive, but the caller has no
  handle to `close()`, so the ordered shutdown the same page prescribes (lines
  421–456) is impossible for this code. Fix: return the two synchronizers with
  the healthcheck.
- [S12] grouped-rate-controller.md § Errors and outcomes (line 353) "a running
  job is never cancelled by a group's drain" vs § Options and defaults (line
  304) "draining one group alone — not offered; a `group(key)` handle has no
  `close`". Fix: "by `close(Shutdown::Drain)`". § Testing (lines 497–499): if
  Premium were blocked the test hangs instead of failing — wrap the await in
  `tokio::time::timeout(Duration::from_secs(1), ..)` (instant under paused
  time) and assert `Ok`.
- [S13] grouped-rate-controller.md § Observability (lines 459–466),
  observability.md § Controller events, controller.md § Errors and outcomes —
  events carry the key as `group: Option<String>` and `Error::UnmatchedGroup { group: String }`,
  and for static keys that string is the `Debug` form (`StaticKey: Debug`,
  controllers.rs:169), which the page then recommends as a metric label.
  `Debug` output is not a stable contract. Fix *(breaking after v1)*: require
  `Display` on static keys as `DynamicKey` already does, state "the `Display`
  form" wherever a group appears as text, and consider `group: Option<Arc<str>>`
  to match `task_name`.
- [S14] parallel-workers.md § Testing (lines 513–518) and
  adaptive-capacity-policy.md § Testing (line 554) — both tests assume the
  **first** `WorkerCountChanged` / `EffectiveConcurrencyChanged` event is the
  one they want (`to == 2`, `to == 30`), so they depend on whether applying
  the initial count or `nominal` emits an event, which neither § How it
  behaves states (`builder(30).nominal(20)` may emit `30 → 20` at start). Fix:
  state "applying the initial value emits no event" on both pages, or make the
  tests drain events until the expected value.
- [S15] throughput-controller.md § Recipes (lines 180–182) — at 10/s,
  `Pacing::Smooth` already spaces starts 100 ms apart, so
  `.minimum_start_spacing(Duration::from_millis(50))` is a no-op and the
  comment hides it. Fix: use a value above `per / limit` and say "the stricter
  gate wins".
- [S16] weighted-async-accumulator.md § Testing (lines 426–428) — asserting
  only `total <= 10` per batch lets a one-item-per-batch implementation pass.
  Fix: assert the batch weights (`[8, 10, 2]`: 4+4 | 4+6 | 2 via the interval
  flush) so the test proves both batching and the budget.
- [S17] parallel-workers.md § Observability (`WorkerStopped { reason: String }`,
  printed `{reason:?}` at line 456 as if it were an enum) and probe.md § Errors
  and outcomes (`ProbeFailure { kind }` carries no cause although `builder`
  demands `E: std::error::Error + Send + Sync + 'static`, and lines 157/306
  format `{failure}` as if it said something) — stringly or empty error
  payloads *(breaking after v1)*. Fix: `reason: StopReason { ScaledDown, Closed }`;
  `ProbeFailureKind::Failed(Arc<dyn Error + Send + Sync>)` (or a `source`
  field) with `Error::source()`.
- [S18] probe.md § React to changes with `watch` (line 164) — "`changed()`
  fails only once every `Probe` handle is gone", but `alert_on_quota(quota: Probe<u64>, ..)`
  owns a handle for the whole loop, so the last-handle drop cannot happen
  while it runs; only an explicit `close()` ends the loop. Fix: reword, or
  take a `watch::Receiver` instead of the handle.
- [S19] integrations.md § Streams (lines 394–397) — "returning early from the
  loop drops the stream": the stream is already `collect()`ed before the `for`
  loop, so nothing in flight is dropped there. Fix: tie the warning to a
  `while let Some(..) = stream.next().await` loop. § Cargo features per
  recipe (lines 471–490): no rows for `limitful-{tracing,metrics,opentelemetry}`
  and their facades although the brief asks for features per recipe. Fix: add
  three rows pointing at observability.md's blocks.
- [S20] testing.md § Make randomness and coordination deterministic (lines
  219–227) — the semaphore gains one permit per `JobQueued` and the test
  assumes exactly two queued jobs; observability.md:89 ("a job entered the
  queue") does not say whether a job that starts at once also emits
  `JobQueued`. If it does, the permits are already there and the test proves
  nothing. Fix: filter by `job_id` as the latch recipe (lines 138–141) does,
  and state on observability.md that `JobQueued` fires only for jobs that
  wait.

### Nice to have

- [N1] decisions.md — 37 of 57 fences are fragments; across the folder that
  is 37/217 = 17%, above the brief's 15% cap. All are rejected DR options,
  which legitimately cannot compile. Either accept the ratio in the brief for
  `decisions.md` or show the two or three comment-only rejected options as
  prose.
- [N2] README.md § Siblings › Close — Go's README (lines 425–426, 620) says
  `c.Close(limitful.Drain)` **blocks** until drained and `<-c.Done()` is for
  other goroutines; the Rust row reads as if both are needed. Say "(blocks)".
- [N3] decisions.md § RS-009 § Why — "1.85 brings async closures" is cited,
  but no documented API uses `AsyncFn`; every callback is `Fn(..) -> Fut`.
  The features actually relied on are edition-2024 capture rules and 1.78's
  `#[diagnostic::on_unimplemented]`. Cite those, or lower the MSRV to what is
  used; a library's MSRV claim should name the feature that forces it.
- [N4] Public enums without stated derives — `Pacing`, `OverMaxPolicy`,
  `Safety`, `StartupSampling`, `RetryPriority` are builder inputs users will
  log and compare; say they are `Debug + Clone + Copy + PartialEq`. Uneven
  re-exports: `Quota` at the root but `QuotaAdjustment`, `QuotaAdjustmentError`,
  `UpdateError` only under `limitful::throughput::`; `ProbeFailure` only under
  `limitful::probe::` though root types expose it. Re-export all or none.
- [N5] observability.md lines 80–85 and README § Conventions present
  `occurred_at` as *the* event field, but only `ControllerEvent` has it;
  `AccumulatorEvent`, `WorkerEvent`, `ProbeEvent`, `SynchronizationEvent` do
  not. Also `occurred_at: tokio::time::Instant` is monotonic, so the tracing
  and OTel adapters cannot export a wall-clock timestamp; consider a
  `SystemTime` sibling for exporters.
- [N6] observability.md — prose says `limitful-tracing` emits "Limitful's own
  events" and `limitful-metrics` publishes gauges, but only `ControllerEvent`
  and `RateSnapshot` have entry points (`observe_rate`, `record_rate_snapshot`);
  accumulator, worker, probe, and synchronization events have none. Say
  "controller events" or add them. Hand-rolled metric names are dotted
  (`payments.queue_wait_seconds`) while the crate's are Prometheus-style
  (`limitful_jobs_started_total`); pick one. `#[tracing::instrument(skip(..))]`
  is the idiomatic outer span and is never shown.
- [N7] redis-synchronization.md — `OutageMembership` has one variant and
  `outage_membership(Frozen)` sets the only value, which is the default: a
  knob that does nothing today, and the enum is not `#[non_exhaustive]`.
  `startup_local_share(2)` is one `u32` for every scope regardless of each
  utility's limit (80 vs 20,000 in the first recipe); say what "2" means for a
  throughput scope. The options table should say which builder
  (`HealthBuilder` vs the synchronizer builders) each option belongs to.
- [N8] synchronization-provider.md — which handle emits which
  `SynchronizationEvent` is never stated (healthcheck: `MembershipChanged`,
  `PeerEvicted`; synchronizer: `Degraded`, `Recovered`); `ClaimDecision::Denied { retry_at }`
  never says what a controller does with `retry_at`; `SynchronizationScope::name()/capabilities()`
  and `ProviderHealth::last_known_members()` exist in the stub but not in the
  docs. `Capabilities = HashSet<Capability>` allocates per `build()` check
  where a `Copy` bitset (`enumset`) is the native shape, and `scope: &str` on
  every trait call could be a `&ScopeName` newtype so a claim id cannot be
  passed as a scope. § Testing (line 650) says "a heartbeat times out (500 ms)"
  but `FakeRedis::set_available(false)` fails every call at once.
- [N9] testing.md — line 141 `while queued_rx.recv().await.as_deref() != Some("second") {}`
  spins forever if the sender drops (`None != Some(..)`); use
  `while let Some(id) = .. { if id == "second" { break } }`. Line 99's
  "non-tokio executor" row contradicts RS-009 (and `Clock` returns
  `tokio::time::Instant`). Line 20 says case IDs go above each test but no
  example carries one. research.md § Toolchain facts does not record the
  alternatives weighed for `BoxFuture` (`async-trait`, `trait-variant` +
  `dynosaur`) or for `Capabilities`.
- [N10] Smaller per-page items from the reviewers, each verified at the line:
  throughput-controller.md — `QuotaAdjusted { balance }` is never shown
  although line 234 says adjustments wake queued sends; lines 355–370
  estimate-then-run is a TOCTOU where `StartDeadline::within(2s)` is the
  atomic form; `update`/`adjust_quota` are `async` while line 234 says
  "applies at once" (say what is awaited). grouped-rate-controller.md —
  lines 428–429 "routing runs on every call" is a TypeScript leftover; lines
  266–269 `can_start_now` then `call` is a race, say the decision may be
  stale. weighted-async-accumulator.md — line 207 `total_weight().unwrap_or(0)`
  would submit cost 0 and fail the batch as `InvalidJobOptions` (`expect` or
  an error); `BatchReason::Weight`, the one reason specific to this type, is
  never shown; bare `as u64` casts at lines 96 and 154. parallel-workers.md —
  `InvocationFailed { error: String }` conflates a `Display`ed error and a
  panic payload, and `E: Display` is weaker than every other utility's
  `E: Error`; lines 136–138 `Ok(())` on an empty source re-invokes at once
  (the tight loop line 192 warns about); `sampler` here vs
  `concurrency_sampler` on `RateBuilder` for the same seam — cross-link.
  probe.md — `ProbeEvent` has `probe: Arc<str>` and no `occurred_at`; the
  options table omits `SchedulerBuilder::clock`; lines 155–159 page on every
  republish while `last_failure` is set even with a healthy value.
  adaptive-capacity-policy.md — § Cancellation and deadlines (lines 279–305)
  exercises nothing adaptive (replace with a pure test that `outcomes` is
  unchanged after a cancelled job); lines 334–337 map `Cancelled`/`Closed` to
  `TransientFailure` (moot under INV-5 — say so); lines 441–445 mutate a local
  where a struct literal is idiomatic.
- [N11] `GroupPolicy::rate(limit)` vs `GroupLimits::new(concurrency)` vs
  `RateController::builder(concurrency)` — the contract's name for an
  in-flight ceiling is `concurrency`; `limit` is the throughput word. Rename
  the parameter (it shows in rustdoc).
- [N12] dynamic-group-controller.md § Recipes › Mixed policies — a
  `configure_group` whose arms return `RateGroup` and `ThroughputGroup` needs
  `-> GroupPolicy` plus `.into()` on each arm, or `.build()?` up front; say
  this once in § How it behaves (it is the first compile error a newcomer
  meets on this page). Also say whether a `JobRejected` for an unmatched key
  carries `group: Some(..)` (newcomer `tenants.rs` had to guess).
- [N13] retry-decorator.md — `Retry::run(|| fut)` and `controller.run(fut)`
  share a verb with different argument shapes (closure vs future). One
  sentence on why (a retry needs a fresh future per attempt) saves the
  "expected closure, found future" error.

### Devil's advocate

The strongest case against each pick, argued as a Rust user who did not write
the docs, then a verdict.

- [DA-RS-001] `run(future)` admits any future, including ones that already did
  work before admission (reqwest's `send()`, a `JoinHandle`), so every page
  must carry the "build it inside `async {}`" warning. A `run(|| fut)` /
  `FnOnce() -> Fut` shape — what tokio-retry, backon, and `Retry::run` itself
  take — makes laziness structural: the closure is called *after* admission,
  the warning disappears, and the cost is two characters. It also fits tower's
  model, where the request is handed in, not a running future. Against that:
  `timeout(d, fut)` and `Semaphore` set the Rust expectation that a future is
  a description, the closure form breaks `?` and borrowing less gracefully in
  the one-liner case, and `Controlled::call` already exists for the
  closure-shaped need. — Verdict: pick holds; keep the warning on every page.
- [DA-RS-002] One `Clone` handle that is both the budget and the shutdown
  surface means any clone can `close` it and the first mode wins — Go's docs
  state "the creator closes; borrowers never do" as a convention because the
  type does not. A split (an owner that closes, borrowed submitters that
  cannot) encodes the rule; `mpsc::Sender`/`Receiver` is the Rust precedent
  for asymmetric handles. Against: `TaskTracker`, `Semaphore::close`, and
  `broadcast::Sender` are all symmetric, and the split doubles the type count
  for a rule most services never need. — Verdict: pick holds; state the
  "creator closes" convention in controller.md § Lifecycle.
- [DA-RS-003] Without a typed input on `run`, deduplication requires
  restructuring a one-off call into `wrap`, and `JobOptions::id` is explicitly
  "not a dedup key" — the one piece of per-call metadata a caller already has
  (an idempotency key) cannot be used. The DR's own "what would change" names
  the fix, `JobOptions::deduplication_key(String)`; shipping it now costs one
  method and makes `run_with` complete. Against: two dedup paths to explain,
  and TypeScript deliberately kept dedup on the wrapper. — Verdict: pick
  holds; the `deduplication_key` option is a cheap follow-up if users ask.
- [DA-RS-004] The owner wants a simple user to "get the right thing from the
  smallest code"; a missing `max_queued` as a *startup* error is strictly
  worse than a *compile* error, and `bon`/typestate builders make the latter
  one derive with readable errors today. More concretely, the record's own
  rule ("the defining value is positional") is applied unevenly: three
  builders take two or three positional required values, two of them
  swappable `Duration`s, while `max_queued` — just as mandatory — is a named
  method. — Verdict: pick holds for builder + fallible `build()`; the
  positional rule should change to "one defining value, everything else
  named and required" (S4).
- [DA-RS-005] One flat `Error<E>` means `RateController::run` advertises
  fourteen variants of which five can never occur (`UnmatchedGroup`,
  `GroupCapacityReached`, `InvalidGroupConfiguration`, `ContractViolation`,
  `RetryExhausted`); the Effect-TS promise the owner wants — the signature
  says exactly what can fail — is weaker than per-utility enums with `From`
  into a shared currency would give, and `RetryExhausted { errors: Vec<Error<E>> }`
  makes the enum recursive. The accumulator pays extra: a whole-batch failure
  and a per-item failure are the same variant, and `E: Clone` is forced on
  every user. Against: one `QueueFull → 503` handler for every utility is
  worth more than precision in a limiter, and `#[non_exhaustive]` already
  forces the wildcard arm. — Verdict: pick holds for the flat enum; the
  accumulator's whole-batch case should become its own variant and lose the
  `Clone` bound (S2).
- [DA-RS-006] `Retry<E>` is generic over the error type, so one policy cannot
  be reused across operations with different errors (a `Retry<reqwest::Error>`
  cannot retry a database call), unlike TypeScript's error-agnostic
  `withRetry`; the typestate `NeedsDelay<E>` cannot be built from a config
  file without branching on delay kind; and `E` is often unresolvable until
  `classify` (S1). An error-agnostic policy with `classify(&dyn Error)` would
  share one policy service-wide at the cost of typed classification. Against:
  typed `classify` is the feature — matching `PspError::RateLimited { retry_after }`
  is exactly what the owner's "typed errors" asks for — and a policy per
  dependency is how services already organise retries. — Verdict: pick holds;
  fix the inference guidance.
- [DA-RS-007] Option C gives the same `CancellationToken` two timings: with
  `run` the caller learns of cancellation only when the work finishes; with
  `spawn` immediately. A reader who moves a call from `run` to `spawn` to
  "keep the work alive" silently changes when their `Cancelled { Executing }`
  arrives. The honest Rust position is Option A: dropping stops polling, a
  token on inline work is a cooperative hint, and anyone who needs
  run-to-completion spawns their own task — one semantics, no `spawn` verb to
  explain. Alternatively Option D (token = drop) is what every Rust developer
  expects a token on an inline future to do; D-182's "run to completion,
  discard the value" was written for runtimes that cannot stop work, and in
  Rust it makes `cancellation(token)` strictly worse than `select!` for reads.
  Against: C keeps D-182 for every signalled path and borrowing for the
  default path, which is a real achievement, and the asymmetry is tabulated
  in controller.md. — Verdict: needs owner decision (as the record says); if C
  stands, the two timings deserve one sentence in the README runtime model,
  not only the table.
- [DA-RS-008] "Last user handle dropped closes the pool" is the opposite of
  tokio's `JoinHandle` (drop detaches) and of every `Clone` resource handle
  in the ecosystem (`Pool`, `Client`, `Sender`), so `let _ = ..spawn()?;`
  silently stops a `ParallelWorkers` and the docs need `#[must_use]` to
  defend it; `JoinSet` aborts on drop, `TaskTracker` does nothing — there is
  no single precedent, so the least surprising rule is "nothing happens
  unless you call `close`". Also, "first mode wins" makes drain → cancel
  escalation impossible without a portable decision. Against: a pool whose
  handles are all gone can never be closed otherwise, and a graceful close
  (finish the current invocation) is the safe direction. — Verdict: pick
  holds; keep `#[must_use]` and the "never capture your own handle" warning.
- [DA-RS-009] An MSRV of 1.85 is aggressive for a library (this machine's
  default toolchain is 1.83; tokio's MSRV policy is far lower), and the
  stated reason — async closures — is unused by the API (every callback is
  `Fn(..) -> Fut`). Edition 2024 buys a library little in its public surface.
  A conservative MSRV widens adoption at no API cost. Against: by a 2026
  release 1.85 is nearly two years old, and the edition-2024 capture rules do
  simplify returned-future lifetimes in a library full of them. — Verdict:
  pick holds; the rationale should name the features actually used (N3).
- [DA-RS-010] Synchronous listeners on the committing thread put every
  listener's cost on the admission hot path of the whole controller — one
  `tracing` subscriber behind a mutex delays every job — and the delivery
  contract ("not always on your thread", handoff between drainers) is subtle
  to implement and to reason about. The ecosystem answer for events is a
  bounded channel with a visible drop counter (which observability.md already
  shows as the bridge) and `tracing` as the facade. Against: lossless delivery
  is non-negotiable for `DeferredRetryQueue`, whose `Finished` event *is* the
  outcome, and a lossy channel can be built from callbacks while the reverse
  cannot. — Verdict: pick holds; say in every options table that `on_event`
  runs on the hot path.
- [DA-RS-011] TypeScript and Python dropped `ParallelWorkers`; Rust has
  `JoinSet` and `TaskTracker`; sampled resizing is niche; and the utility adds
  a large surface (sampler, min/max, scaling delta, startup sampling, six
  events) that could be a short recipe. It also leaves two seams that set the
  same number on `RateController` (`concurrency_sampler` and `adaptive`) with
  no precedence rule. Against: retire-after-current-invocation, never exceed
  `max_workers`, hold on bad samples, survive failures (INV-8, D-183, D-176)
  are subtle and identical everywhere, and parity with C#/Go matters. —
  Verdict: pick holds; the sampler/adaptive precedence must be specified (S5).
- [DA-RS-012] A `.limited(controller, n)` adapter would stop users from
  hand-rolling `buffer_unordered(n)` with `n > concurrency + max_queued`, the
  mistake the docs currently prevent only with prose; governor ships exactly
  such a stream adapter. Against: it hides the one number the caller must
  size, adds a trait import, and the two-call form is universally known. —
  Verdict: pick holds.
- [DA-RS-013] Returning `tokio::sync::watch::Receiver` makes a tokio type
  part of Limitful's public API, contradicting the "admission core is
  runtime-free" story, and `T: Clone` plus a `ProbeSnapshot` clone per
  `borrow_and_update()` is more copying than a callback. Against: `watch` is
  the Rust "latest value plus change" idiom, tokio is already a hard
  dependency (RS-009), and the borrow/`mark_changed` traps are documented. —
  Verdict: pick holds.
- [DA-RS-014] Six crates to version, release, and discover; the largest
  ecosystem crates (tokio, reqwest, serde) use features, not siblings; the
  semver argument only bites for pre-1.0 public deps (tower, opentelemetry).
  Against: tower-http and tower-resilience split exactly this way when a
  dependency is heavy, and core provably carrying no OTel/Redis/logger
  dependency is a project rule. — Verdict: pick holds; `limitful-tracing` and
  `limitful-metrics` could be one `limitful-telemetry` crate with features.
- [DA-RS-015] `Clock::sleep_until -> BoxFuture<'static, ()>` allocates per
  timer where governor's and backon's generic `Clock`/`Sleeper` do not; and
  `ManualClock` introduces a second time model that does *not* move with
  tokio's auto-advance — a documented trap that paused tokio time alone would
  avoid. Against: D-103 makes the clock public API, a generic parameter would
  leak into every struct that stores a controller, and "assert the state at
  1.999 s" needs a clock that only moves when told. — Verdict: pick holds.
- [DA-RS-016] Nesting two controllers yields `Error<Error<E>>` and a
  `flatten` call — ceremony Effect avoids with one error channel; a small
  `Policy` pipeline would give one error type and one place to state order.
  Against: the pipeline adds a vocabulary and hides admission order; Rust
  pipelines of this kind have negligible adoption. — Verdict: pick holds.
- [DA-RS-017] Routing at every call site means there is no single place to
  audit which tier a request lands in, and a forgotten arm is a runtime
  `UnmatchedGroup` for a static enum the compiler could have checked (require
  every variant at `build()` via an exhaustive `groups` table). Against:
  `run` has no input to route on, a `match` the caller already has is the
  cheapest selector, and `default_group` covers the fallback. — Verdict: pick
  holds; static keys should require `Display` and the event text should say
  which form it is (S13).
- [DA-RS-018] Sealing `Controller` forbids the most common Rust testing move
  — a fake `impl Controller for AlwaysAdmit` to make a unit test independent
  of the real queue — and forbids user middleware controllers; tower's
  `Service` is open and trusted. Against: admission is an invariant and an
  outside implementation could claim a limit it does not enforce; fakes can
  be built with `RateController::builder(usize::MAX)` and a `ManualClock`. —
  Verdict: pick holds for v1; revisit unsealing with a documented contract
  once the implementation exists.
- [DA-max_queued] The project's own API philosophy says "every optional value
  has a default; a knob with no defensible default is a design problem with
  the knob", and TypeScript, C# (1,024), Go, and Python all face the same
  question; making `max_queued` required in Rust means the smallest correct
  program is not the smallest possible one, contrary to the owner's first
  priority. Against: a wrong default silently sized for every service is
  worse than one required line, and dropping a requirement later is
  non-breaking. — Verdict: needs owner decision; recommend adopting one
  portable default (B) before v1 so the quick start is one line shorter.

### Newcomer friction log

- `_dx-harness/newcomer/round2/http.rs` — README § Quick start plus § Advanced
  gave me a shared `RateController`, `StartDeadline::at` as one budget across
  attempts, and `Retry::run_with(options, |attempt| limit.run_with(attempt.job_options(), ..))`
  on the first try. The one compile error was **E0282** on the classifier
  (S1): `Retry::attempts(3).backoff(..).classify(|e| .. e.status() ..)` cannot
  infer `E`; I found `Retry::<Flaky>::attempts(2)` only in § Testing. I
  needed controller.md § Errors and outcomes to decide that
  `TimedOut { Execution }` is retryable for a GET, and integrations.md
  § Streams to size `buffer_unordered(64)` against `max_queued(64)`. Cancellation
  via `shutdown.child_token()` per request and `execution_timeout` for hung
  GETs were obvious from the tables.
- `_dx-harness/newcomer/round2/inserts.rs` — `tokio_postgres::Error` is not
  `Clone`, so the first thing I wrote was `type DbError = Arc<tokio_postgres::Error>`
  and `.map_err(Arc::new)?` inside the batch (S2). The batch function's
  double `Result` (`Result<Vec<Result<(), E>>, E>`) took one re-read of § How
  it behaves. `Batch<Reading>` derefs to a slice, so building the multi-row
  `INSERT` from `readings.iter()` needed no `into_vec()`. The accumulator
  page never shows `Overflow::Wait` on an accumulator, so I took
  `Overflow::Wait { max_waiting } + pre_admission_timeout` from
  rate-controller.md § Import a file. The recipe's `take_until` intake stop
  did not fit a plain `mpsc::Receiver`, so I wrote a `select!` loop; the
  shutdown order (stop intake → join producers without `?` → `close(Drain)`
  → `closed()`) came straight from § Bulk inserts.
- `_dx-harness/newcomer/round2/tenants.rs` — Building both `GroupPolicy`s with
  `.build()?` at startup (the plan-table recipe) avoided the `.into()` dance of
  the mixed-policy recipe (N12). `on_event` on the builder avoided the
  "dropped `Subscription` unsubscribes" trap that round 1 hit. I had to guess
  whether a `JobRejected` for an unknown tenant carries `group: Some(..)`
  (N12), and I mapped `RejectReason` to a fixed label set because the page
  says tenant ids are unbounded. `metrics::gauge!().increment/decrement` on
  `GroupCreated`/`GroupEvicted` and `tracing::warn!(%group, ?reason)` needed
  no adapter crate.
- Harness: the extraction, the rustfmt gate, and the stub were re-verified
  rather than trusted; three stub signatures were corrected (listeners,
  `Rejected`, in-memory lifecycle) and the gates are recorded in
  `_dx-harness/GATES.md § Round 2 (tester)`.

### What already works well (keep it)

- Every round-1 Blocking and Should-fix item is genuinely fixed in the pages,
  not only in the author response: quick starts build the controller once and
  share it, `run_with`/`attempt.job_options()` carries the token into each
  attempt, keys are opaque ids, the Postgres provider locks a scope row, and
  the Redis shutdown recipe orders CancelPending → wait → release → leave.
- The stub tracks the docs exactly at the table level (no option drift) and
  the harness is strict in the right places: formatting is part of the gate,
  tests are compiled as tests, and a missing artifact fails the run.
- `run(future)` inline with borrowing, one `Clone` handle per budget, the
  named `Run<F>`/`Submit<T, E>`/`JobHandle<T, E>` futures, `close(mode)` +
  `closed().await`, `Probe::watch()` on `tokio::sync::watch`, borrowed
  `RetryEvent<'_, E>`, and `#[tokio::test(start_paused = true)]` by default
  all read as native Rust, not as a port.
- controller.md § Errors and outcomes ("did it start / is_rejection / worth
  retrying") and the `cost` table are the two tables a newcomer actually
  needs, and every utility page has all ten sections with real fake-clock
  tests and three or more complete recipes.
- The decision records argue every rejected option in code, name their own
  weak points ("what would change this decision"), and keep the two portable
  questions (RS-007, the `max_queued` default) explicitly out of Rust's hands.

### Author response

All round-2 findings were applied by the Claude author with the stub kept in
sync. Harness after the fixes: `check.sh` → checked=186 passed=186 failed=0
skipped=39 (the 39 fragments are all rejected DR options in decisions.md).

Blocking

- B1 — fixed, though not as suggested. The neutral spec is deliberately
  asymmetric ([controller-specific bounds](../../utilities/adaptive-capacity-policy.md#controller-specific-bounds)):
  `N` is absolute for `RateController`, while a throughput `limit` is the
  nominal rate, which a policy may exceed only up to an explicit absolute
  maximum. The real problem was that the pages read two ways, so they now say
  it outright. adaptive-capacity-policy.md has a new § Ceiling or nominal
  table plus one example per controller. The rate options table calls
  `concurrency` the ceiling, and the throughput table calls `limit` the
  nominal and the policy's `maximum` the absolute ceiling. `build()`
  validation is stated for both. Your rule, "the builder number is always the
  ceiling", is now RS-019 Option B, coded, marked **needs owner decision**,
  and in the owner table. Option A, kept for now, can already express it as
  `builder(150)` + `.nominal(100)`.

Should fix

- S1 — fixed. retry-decorator.md § How it behaves says when to name `E`, and
  a new recipe uses `Retry::<reqwest::Error>::attempts(3)`; RS-006 records it.
- S2 — fixed (DA-RS-005). A whole-batch failure reaches every caller as
  `Error::BatchFailed { batch_id, error: Arc<E> }`; `Task(E)` stays per item;
  the `E: Clone` bound is gone (`E: Send + Sync + 'static`);
  `ItemOutcome::BatchFailed` holds `Arc<E>`. RS-005, both accumulator pages,
  controller.md's error table, and both newcomer `inserts.rs` follow.
- S3 — fixed. One rule, in RS-004: counts and concurrency are `usize`
  (`EffectiveConcurrencyChanged`, `CapacityProposal::Set`, `AdaptiveSample`,
  `DefaultOverclockPolicy`, `ClaimKind::Concurrency`, `SyncHealth`,
  `startup_local_share`, member counts); cost, credits, and weight are `u32`
  (weight function, `max_batch_weight`, `total_weight()`, event weights).
- S4 — fixed (DA-RS-004). Positional values are only what defines the
  utility, never a swappable pair; bounds are named and required.
  `DynamicGroupController::builder(configure).idle_time_to_live(d).max_active_groups(n)`,
  `WeightedAsyncAccumulator::builder(batch, weight).max_batch_weight(n).over_max(p)`,
  `ParallelWorkers::builder(work).max_workers(n)`,
  `DeferredRetryQueue::builder(task).attempts(n)`, and
  `RedisHealthcheck::builder(adapter).key_prefix(..).heartbeat_every(d).stale_after(d)`.
  RS-004 has a table of every builder; the quick-start argument-order comments
  are gone.
- S5 — fixed. One capacity seam per controller: `concurrency_sampler` +
  `adaptive` (rate) and `sampler` + `adaptive` (workers) make
  `build()`/`spawn()` return `ConfigError::Invalid`. Stated in both tables,
  both § How it behaves, and RS-011.
- S6 — fixed. Both samplers read `snapshot().fresh_value()`, so stale → `None`
  → hold, and the prose says why `current()` is the wrong read.
- S7 — fixed. observability.md § Adapter entry points publishes every adapter
  signature and what `observe_rate` returns; `limitful_tracing::controller_listener`
  now also returns `impl Fn(..) + Send + Sync + 'static`.
- S8 — fixed. `Rejected(pub limitful::Error<Infallible>)` is defined on
  integrations.md with a downcast example that tells `QueueFull` from a timeout.
- S9 — fixed. A dropped job's guard hands its `Claim` to a releaser task owned
  by the scope, and leases are the backstop for a dead process. Provider authors
  are told `release` may arrive late, from another task, twice, or never.
- S10 — fixed. Every Loose cell reads `Membership`, `HealthAndDegradation`. The
  provider owns the backend timeout, stated in both places.
- S11 — fixed. `limits()` returns `Coordination { health, accurate, loose }`
  with `Limits`, and `shut_down` closes in order.
- S12 — fixed. "by `close(Shutdown::Drain)`"; the test wraps Premium's run in a
  virtual 1 s `timeout` and asserts it completes.
- S13 — fixed. Static keys require `Display`, and events carry
  `group: Option<Arc<str>>` holding that text (also used by
  `UnmatchedGroup`). Every grouped example implements `Display`; RS-017
  records why.
- S14 — fixed. Both pages state that applying the initial value (nominal, or
  the initial worker count) emits no change event, and both tests rely on that
  stated rule.
- S15 — fixed. Spacing is 250 ms, above `per / limit`, and the comment says
  the stricter gate wins.
- S16 — fixed. The test asserts the batch weights `[8, 10, 2]`.
- S17 — fixed. `WorkerStopped { reason: StopReason }` (`ScaledDown`,
  `Closed`). `ProbeFailureKind::Failed(Arc<dyn Error + Send + Sync>)` with
  `source()`. `InvocationFailed` carries the error, and a new
  `InvocationPanicked` carries the panic message.
- S18 — fixed. `alert_on_quota` takes a `watch::Receiver`; a `run()` shows
  closing the probe and joining the loop.
- S19 — fixed. The early-return warning is tied to a `while let` loop over
  the stream, and three Cargo rows were added for the telemetry crates.
- S20 — fixed. The test sends `JobQueued` ids through a channel and waits for
  `"ordinary"` and `"retry"` by id. observability.md now says `JobQueued`
  fires only for jobs that wait.

Nice to have

- N1 — not fixed. The checker counts the fragment budget on user pages only,
  where there are 0 fragments in 163 blocks. All 39 fragments are rejected DR
  options in decisions.md, which by construction show APIs that do not exist.
  The comment-only ones were already replaced with code in round 1.
- N2 — fixed. § Siblings › Close now says Go's `Close` blocks and Rust's
  `close` returns at once, then `closed().await`. The table is re-synced with
  the current Go and Python READMEs.
- N3 — fixed. RS-009 now names the features it actually uses: edition-2024
  capture rules and 1.78's `#[diagnostic::on_unimplemented]`. No API takes an
  async closure.
- N4 — fixed. Builder-input enums derive `Debug, Clone, Copy, PartialEq`
  (`Eq` where possible). Every module's types are re-exported at the root.
  RS-004 says so.
- N5 — fixed. Only `ControllerEvent` and `ProbeEvent` carry `occurred_at`. It
  is monotonic, and exporters stamp `SystemTime::now()` in the listener.
- N6 — fixed. `limitful-tracing` covers controller events, and the other
  utilities' events are hand-written listeners. Metric naming is explained,
  and § tracing uses `#[tracing::instrument(skip(..))]`.
- N7 — fixed. `OutageMembership` is `#[non_exhaustive]` and the no-op call is
  removed. `startup_local_share` units are explained, and the options table
  has a Builder column.
- N8 — fixed, except the `ScopeName` newtype. The page says which handle emits
  which event, what happens on `retry_at`, and documents `name()`,
  `capabilities()`, and `last_known_members()`. `Capabilities` is a `Copy`
  bitset now, and the outage wording is fixed. No newtype: a provider only
  receives scope names Limitful hands it, and `ClaimId` is already a distinct
  type.
- N9 — fixed. The `while let` latch replaces the spinning loop. The clock row
  no longer promises a non-tokio executor. The case-ID note is explained, and
  research.md records the `BoxFuture` and `Capabilities` alternatives.
- N10 — fixed, except one item. Fixed:
  - Throughput: the top-up recipe names the `QuotaAdjusted { balance }` event, `StartDeadline` is the atomic form
    with the estimate as advice only, and the page says what `adjust_quota`
    awaits.
  - Grouped: the routing leftover is gone, and `can_start_now` is labelled
    possibly stale.
  - Weighted: `ok_or` replaces `unwrap_or(0)`, `BatchReason::Weight` is
    shown, and there are no bare casts.
  - Workers: the error and panic payloads are separate, `E: Error`, the idle
    loop is paced, and `sampler` is cross-linked to `concurrency_sampler`.
  - Probe: `probe_id`/`occurred_at`, a scheduler `clock` row, and pages are
    sent only when the condition changes.
  - Adaptive: a comment explains that `Cancelled`/`Closed` never reach the
    classifier (INV-5), and a struct literal replaces the mutation.

  Not changed: adaptive § Cancellation and deadlines keeps its example rather
  than a test. A test that observes `outcomes` needs a spying, impure reducer,
  which the page tells users not to write. § Testing already has the
  paused-clock controller test.
- N11 — fixed. `GroupPolicy::rate(concurrency)`.
- N12 — fixed. dynamic § How it behaves explains the `-> GroupPolicy` +
  `.into()` / `.build()?` choice, and says that `JobRejected` carries
  `group: Some(..)` for refused and invalid keys.
- N13 — fixed. The retry page explains why `Retry::run` takes a closure.

Devil's advocate

- DA-RS-001 → pick holds. A Rust future is already a description of work
  (`timeout(d, fut)`, `Semaphore`). The closure form costs borrowing
  ergonomics on the one-line call, and `Controlled::call` covers the
  closure-shaped need. The warning is a single rule ("build it inside
  `async { }`") stated in README, controller.md, and RS-001.
- DA-RS-002 → pick holds. Symmetric handles match `TaskTracker`,
  `Semaphore::close`, and `broadcast::Sender`. controller.md § Lifecycle now
  states "the creator closes; borrowers never do".
- DA-RS-003 → pick holds. `JobOptions::deduplication_key` stays the recorded
  follow-up in RS-003's "what would change"; two dedup paths are not worth it
  before users ask.
- DA-RS-004 → changed. Builder + fallible `build()` holds, but the positional
  rule is now "only what defines the utility, never a swappable pair;
  everything else named and required" (S4). RS-004 has a new rejected Option
  E (the first version), a comparison, a builder table, and a Why bullet
  crediting this argument.
- DA-RS-005 → changed for the accumulator. The flat enum holds: one
  `QueueFull → 503` handler for every utility is worth more than per-utility
  precision. But a whole-batch failure is now `BatchFailed { error: Arc<E> }`
  with no `E: Clone` (S2). RS-005's options, comparison (new rejected Option E:
  reuse `Task(E)`), decision, and why are revised.
- DA-RS-006 → pick holds. Typed `classify` is the feature, and one policy per
  dependency is how services organise retries. The inference guidance is
  fixed (S1).
- DA-RS-007 → still needs an owner decision (owner table; recommendation C).
  If C stands, the README runtime model now says in one sentence that the same
  token reports `Cancelled { Executing }` when the work ends on `run` but at
  once on `spawn`.
- DA-RS-008 → pick holds. A pool whose handles are all gone could otherwise
  never be closed, and the graceful close is the safe direction.
  `#[must_use]` and the "never capture your own handle" warning stay.
- DA-RS-009 → pick holds. 1.85 is nearly two years old at release, and the
  rationale now names the features actually used (N3).
- DA-RS-010 → pick holds. Lossless delivery is required for
  `DeferredRetryQueue`, and a lossy channel can be built from callbacks but
  not the reverse. Every options table's `on_event` row now says it runs
  synchronously on the admission hot path.
- DA-RS-011 → pick holds. Resizing rules (INV-8, D-183, D-176) are subtle and
  identical everywhere, and C# and Go keep the utility. The sampler/adaptive
  precedence is specified as mutually exclusive (S5).
- DA-RS-012 → pick holds. A `.limited(..)` trait would hide the one number the
  caller must size. RS-012's Why compares it with Python's `map` and C#'s
  `SelectControlled`.
- DA-RS-013 → pick holds. tokio is already a hard dependency (RS-009),
  `watch` is the Rust "latest value plus change" idiom, and its traps are
  documented.
- DA-RS-014 → pick holds, including against one `limitful-telemetry`. Features
  inside one crate would still tie `tracing` 0.1 and `metrics` 0.25 to one
  semver line, and the crates are used independently.
- DA-RS-015 → pick holds. One boxed future per timer is negligible beside a
  job, and a clock type parameter would leak into every struct that stores a
  controller. `ManualClock`'s independence is the point for "at 1.999 s"
  tests.
- DA-RS-016 → pick holds. The pipeline vocabulary hides admission order, and
  `Error::flatten` is one call.
- DA-RS-017 → pick holds. `run` has no input to route on, and a `match` the
  caller already has is the cheapest selector. Static keys now require
  `Display` (S13).
- DA-RS-018 → pick holds for v1. RS-018 now records unsealing behind a
  documented contract and conformance test once the implementation exists,
  and how to build a test fake today.
- DA-max_queued → still needs an owner decision (owner table). The owner table
  recommends adopting one portable default (B, 1,024) before v1. Rust keeps
  `max_queued` required until then, because dropping a requirement later is
  not a breaking change.
