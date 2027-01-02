# Retry (RetryDecorator)

Retry an operation a bounded number of times, with backoff. Put it **outside**
the controller, so every attempt re-enters admission and no slot is held while
waiting ([both orders](#composition) work). In Rust the RetryDecorator is a reusable policy value, `Retry<E>`,
that runs a closure ([RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller)).
For fire-and-forget retry, [spawn the retry](#fire-and-forget-webhooks-spawn-the-retry):
Rust v1 has no `DeferredRetryQueue` ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)).
Semantics: [RetryDecorator spec](../../utilities/retry-decorator.md).

## Quick start

```rust
use limitful::{Error, RateController, Retry};
use std::time::Duration;

pub async fn fetch_profile(
    limit: &RateController,
    client: &reqwest::Client,
    url: &str,
) -> Result<String, Error<reqwest::Error>> {
    Retry::new() // 3 executions in total, the first included, 100 ms apart
        .run(|| {
            limit.run(async {
                client
                    .get(url)
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await
            })
        })
        .await
}

// Without a controller, lift your error into Limitful's with `Error::Task`.
pub async fn fetch_plain(
    client: &reqwest::Client,
    url: &str,
) -> Result<String, Error<reqwest::Error>> {
    Retry::with_delay(Duration::from_millis(200))
        .attempts(5)
        .run(|| async { download(client, url).await.map_err(Error::Task) })
        .await
}

async fn download(client: &reqwest::Client, url: &str) -> Result<String, reqwest::Error> {
    client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await
}
```

A GET is safe to repeat. For anything that changes state, send a stable
idempotency key and decide which failures may repeat
([Cancellation and deadlines](#cancellation-and-deadlines)).

## How it behaves

- `attempts` counts **every** execution, including the first; `attempts(1)`
  means no retry ([D-010](../../decisions.md#d-010-the-retry-budget-is-named-attempts-and-includes-the-initial-execution)).
  There is no `retries` option anywhere.
- **The constructor picks the wait**, so a fixed delay and a backoff function
  cannot both be set
  ([D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)):
  `Retry::new()` (also `Default`) waits a fixed 100 ms with no jitter,
  `with_delay(d)` a fixed `d`, `with_backoff(|ctx| ..)` what the function
  returns, and `with_backoff_schedule(|| iterator)` what the iterator yields.
  Each makes 3 attempts until `.attempts(n)` says otherwise. A schedule that
  ends before the attempts do ends retrying, with `RetryExhausted`. A wait of
  zero still gives other tasks one turn before the next attempt.
- **By default only your own failure is retried**: `Error::Task`
  ([D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure)).
  `classify` replaces that rule, and may opt in the refusals and timeouts of a
  controller: `QueueFull`, `WaitingRoomFull`, `AlreadyQueued`, `UnmatchedGroup`,
  `GroupCapacityReached`, `TimedOut` (any stage), `BatchFailed`, and a nested
  `RetryExhausted`. A full queue means overload, and retrying adds to it; an
  execution timeout may follow an effect.
- **Some failures are always terminal** and `classify` never sees them:
  `Cancelled` from any source, `Closed`, `DeadlineUnreachable`,
  `InvalidJobOptions`, `InvalidGroupConfiguration`, `ContractViolation`
  (INV-5), and a missed deadline of the caller, which a later point describes.
  The `RetryExhausted` of a retry inside the attempt is as terminal when one of
  them ended it (its `ended_by`); one that only ran out of attempts can be
  opted in.
- **The result never says "nothing started" once an attempt may have run.** An
  attempt *may have run* unless it was refused, timed out waiting or was
  cancelled before it started. `Retry` sees only the error, so your own
  failure, an execution timeout and a batch failure all count as work that ran.
  - While no attempt may have run, a terminal failure is returned as itself.
  - After that, a terminal failure that says its own job never started
    (`Closed`, `DeadlineUnreachable`, a missed deadline, `InvalidJobOptions`,
    `InvalidGroupConfiguration`) is the `ended_by` of
    `RetryExhausted { errors, ended_by }`, beside the errors of the attempts
    before it. It is not an attempt, so it is not in `errors`.
  - A `ContractViolation` is returned as it is, also after earlier attempts:
    it is a bug in a batch function and not an exhausted retry, and it says by
    itself that work ran. The errors before it are then in the events only.
    The same holds for the terminal `RetryExhausted` of a retry inside the
    attempt.
  - So `error.is_rejection()` on the result of a retried call is `true` only
    if no attempt started, and a "nothing was sent" branch can rely on it.
    `Retry` judges that by the error each attempt returned: an attempt that
    [flattens](#composition) two controllers must do nothing of its own
    between them.
- **The caller's deadline is about the start of an attempt.** `Retry` sees only
  the deadline in the `JobOptions` given to its own `run_with`, and reads it on
  its own `clock`.
  - `StartDeadline::at(instant)` is one budget. If it has passed before the
    first attempt, nothing runs and the result is `DeadlineUnreachable`. A
    backoff that would end after it is not waited for, and the operation ends
    with `DeadlineUnreachable`. If a backoff's timer fires late, after the
    deadline, no attempt starts and the operation ends with
    `TimedOut { stage: PreAdmission }`.
  - `StartDeadline::within(d)` restarts for each attempt. It ends retrying
    when an attempt misses it, or when a controller refuses an attempt that
    cannot start in time (`DeadlineUnreachable`).
  - An attempt that began in time and fails later, even after the deadline, is
    a failure like any other: `classify` decides, it counts against
    `attempts`, and the budget only refuses the wait that would follow.
  - A controller reports a missed deadline as `TimedOut { stage: QueueWait }`
    wherever the job waited, in the queue or for room in it, like its own
    `queue_wait_timeout`. (An accumulator still answers `PreAdmission` for an
    item that waited for room; `Retry` takes both stages for the deadline.) When
    that error arrives and the attempt's deadline has passed (the `at` instant,
    or the moment `Retry` called your closure plus `within`), the caller's
    deadline was missed: the operation ends and `classify` is not asked. Before
    the deadline it is the controller's own timeout, which `classify` may opt
    in.
  - `Retry` cannot see which limit expired. A queue timeout that arrives after
    the deadline is taken for the missed deadline in two more cases: when the
    attempt started in time and a second controller inside it timed out later,
    and when your closure did slow work before it submitted, so that the
    controller counted `within` from a later moment.
  - Each of these ends comes alone while no attempt may have run, and as the
    `ended_by` of `RetryExhausted` after that.
- The closure creates a fresh future per attempt, so each attempt is a new
  `run`: it re-enters admission and the backoff holds no slot (INV-6,
  [D-015](../../decisions.md#d-015-awaited-retries-re-enter-normal-admission)).
  That is why `Retry::run` takes a **closure** while `controller.run` takes a
  **future**: a future runs to completion once, so a retry needs a way to make
  a new one for every attempt. Passing a future gives "expected closure, found
  future"; wrap it as `|| limit.run(..)`.
- **Name `E` when nothing else does.** `Retry<E>` learns its error type from
  the closure you pass to `run`, which comes last. A `classify` or backoff
  that only *matches* `Error::Task(MyError::Variant)` names the type itself,
  but one that calls a method on the error (`e.status()`), or a policy stored
  in a field before use, needs it spelled out —
  `Retry::<reqwest::Error>::new()` — or rustc reports E0282, "type
  annotations needed" ([recipe](#classify-http-errors-by-status-name-the-error-type)).
- **Cancellation** is a per-call `JobOptions` token passed to
  `policy.run_with(options, |attempt| ..)`. It interrupts a backoff at once, is
  checked before every re-entry, and travels into each attempt through
  `attempt.job_options()`: a queued attempt is withdrawn, and a running attempt
  is dropped at once. The result is always a plain `Cancelled`, whoever
  cancelled: a `Cancelled` from a controller's shutdown is as terminal
  ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped),
  [D-012](../../decisions.md#d-012-cancellation-is-terminal-during-retry)).
  - **Its stage speaks for the whole operation.** It is `Executing` once an
    attempt may have run, also when the cancellation ended a backoff or
    withdrew a later attempt from the queue. While every attempt was refused,
    it is the cancelled attempt's own stage, and `PreAdmission` for a cancelled
    backoff.
  - The errors of earlier attempts are not in a `Cancelled`. `on_event` sees
    every one of them (`AttemptFailed`).
  - **An attempt that ignores the token** is not interrupted. When it returns
    a failure after the token fired, the failure is not repeated, `classify` is
    not asked, no wait is announced and the result is `Cancelled`. When it
    returns a value, you get the value.
- **Dropping** the retry future instead (`select!`, `tokio::time::timeout`,
  `CancellationToken::run_until_cancelled`) ends a backoff at once, withdraws a
  queued attempt, and drops a running one. A request that attempt already sent
  may still complete on the server: for a write, the outcome is unknown.
- When attempts run out, the result is `Error::RetryExhausted { errors, ended_by: None }`
  with **every** attempt's error in order ([D-017](../../decisions.md#d-017-exhausted-retries-surface-an-aggregated-error)).
  `errors` has one entry per attempt, so `errors.len()` is the number of
  attempts that were made. All of them are kept until the operation ends: to
  retry until a deadline, give `attempts` a number you can afford, not
  `u32::MAX`.
- **A declined failure** (by `classify`, or by the default when there is no
  classifier, as for `QueueFull`) ends the operation at once. If it is the only
  failure it is returned as it is. If earlier attempts failed, the result is
  `RetryExhausted` as well, with every error in order and the declined one last
  (RD-009). So a failure you match on after a retry can be the error itself or
  the last of `errors`.
- **Spawning.** The future of `run` and `run_with` is `Send` when the closure,
  its futures and `T` are `Send` and `E` is `Send + Sync`. `Sync` is needed
  because the errors kept between attempts can share a batch's error
  (`BatchFailed` holds an `Arc<E>`).
- **Waiting needs a timer.** The default clock waits on tokio's timer, so a
  backoff outside a tokio runtime with time enabled panics. A `Clock` given to
  `.clock(..)` is used instead, and a policy that never waits needs neither.
- The classifier speaks the shared `OutcomeClass` vocabulary: `Throttled`,
  `Overloaded`, and `TransientFailure` retry; `Success`, `CallerError` and
  `Ignore` stop
  ([D-141](../../decisions.md#d-141-one-outcome-classification-vocabulary-is-shared-with-the-retry-predicate)).
  A class never changes the result: after `Success` the operation still
  returns the attempt's `Err`.

## Recipes

### Honor `Retry-After` and never retry caller errors

```rust
use limitful::{Error, OutcomeClass, RateController, Retry};
use std::time::Duration;

pub async fn charge(
    limit: &RateController,
    psp: &Psp,
    payment: &Payment,
) -> Result<Charge, Error<PspError>> {
    Retry::with_backoff(|ctx| match ctx.error {
        Error::Task(PspError::RateLimited { retry_after }) => *retry_after, // the server said when
        _ => Duration::from_millis(100) * 2u32.pow(ctx.attempt - 1),        // 100, 200, 400, 800 ms
    })
    .attempts(5)
    .classify(|error| match error {
        Error::Task(PspError::RateLimited { .. }) => OutcomeClass::Throttled,
        Error::Task(PspError::Unavailable) | Error::QueueFull => OutcomeClass::TransientFailure,
        _ => OutcomeClass::CallerError, // a bad request, or an outcome we cannot judge: stop
    })
    // The same key on every attempt: the provider charges once however often it is sent.
    .run(|| limit.run(psp.charge(payment, &payment.idempotency_key)))
    .await
}

// --- application types assumed by this example ---
pub struct Psp;
pub struct Payment {
    pub idempotency_key: String,
}
pub struct Charge;
#[derive(Debug, thiserror::Error)]
pub enum PspError {
    #[error("rate limited")]
    RateLimited { retry_after: Duration },
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("provider unavailable")]
    Unavailable,
}
impl Psp {
    async fn charge(&self, payment: &Payment, idempotency_key: &str) -> Result<Charge, PspError> {
        todo!()
    }
}
```

### Classify HTTP errors by status: name the error type

```rust
use limitful::{Error, OutcomeClass, RateController, Retry};
use reqwest::StatusCode;
use std::time::Duration;

pub async fn get_invoice(
    limit: &RateController,
    client: &reqwest::Client,
    url: &str,
) -> Result<String, Error<reqwest::Error>> {
    // `classify` calls `status()` on the error before anything else has fixed `E`,
    // so the turbofish names it; without it rustc stops with E0282.
    let policy = Retry::<reqwest::Error>::with_delay(Duration::from_millis(200)).classify(
        |error| match error {
            Error::Task(e) if e.status() == Some(StatusCode::TOO_MANY_REQUESTS) => {
                OutcomeClass::Throttled
            }
            Error::Task(e) if e.status() == Some(StatusCode::REQUEST_TIMEOUT) => {
                OutcomeClass::TransientFailure // 408: the server gave up waiting, not on the request
            }
            Error::Task(e) if e.status().is_some_and(|s| s.is_client_error()) => {
                OutcomeClass::CallerError // other 4xx: this request will never succeed
            }
            Error::Task(_) => OutcomeClass::TransientFailure,
            _ => OutcomeClass::CallerError, // refusals and timeouts: not retried, as by default
        },
    );
    // A GET is safe to repeat.
    policy
        .run(|| {
            limit.run(async {
                client
                    .get(url)
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await
            })
        })
        .await
}
```

A policy kept in a struct field (`retry: Retry<reqwest::Error>`) is named by
the field's type, so only free-standing policies need the turbofish.

### Exponential backoff with jitter from backon

```rust
use backon::{BackoffBuilder, ExponentialBuilder};
use limitful::{Error, Retry, ThroughputController};
use std::time::Duration;

pub async fn put_object(
    pace: &ThroughputController,
    s3: &ObjectStore,
    key: &str,
    body: &[u8],
) -> Result<(), Error<StoreError>> {
    // backon's builder produces an Iterator<Item = Duration>: no adapter crate needed.
    let policy = Retry::with_backoff_schedule(|| {
        ExponentialBuilder::default()
            .with_min_delay(Duration::from_millis(50))
            .with_max_delay(Duration::from_secs(5))
            .with_max_times(5) // backon's default is 3 delays, too few for 6 attempts
            .with_jitter()
            .build()
    })
    .attempts(6);
    // A PUT to the same key overwrites: repeating it cannot duplicate the object.
    policy.run(|| pace.run(s3.put(key, body))).await
}

// --- application types assumed by this example ---
pub struct ObjectStore;
#[derive(Debug, thiserror::Error)]
#[error("object store error")]
pub struct StoreError;
impl ObjectStore {
    async fn put(&self, key: &str, body: &[u8]) -> Result<(), StoreError> {
        todo!()
    }
}
```

If the schedule ends before the attempts do, retrying stops there and the
error is `RetryExhausted`.

### Retry counts that come from configuration

```rust
use limitful::{ConfigError, Retry};
use std::time::Duration;

pub struct Settings {
    pub crm_attempts: u32, // read from a file: 0 is possible
}

pub fn crm_retry(settings: &Settings) -> Result<Retry<CrmError>, ConfigError> {
    // `attempts(0)` panics like `slice::chunks(0)`; `try_attempts` reports it instead.
    Retry::with_delay(Duration::from_millis(250)).try_attempts(settings.crm_attempts)
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)]
#[error("crm error")]
pub struct CrmError;
```

### Jitter without a dependency, exact in tests

```rust
use limitful::{Error, RateController, Retry};
use std::time::Duration;

pub async fn lookup(
    limit: &RateController,
    dns: &Resolver,
    host: &str,
) -> Result<Vec<String>, Error<DnsError>> {
    // 100, 200, 400 ms, each shortened by up to half, so callers that failed together spread out.
    Retry::with_backoff(|ctx| {
        let full = Duration::from_millis(100) * 2u32.pow(ctx.attempt - 1);
        full.mul_f64(1.0 - ctx.random() / 2.0)
    })
    .attempts(4)
    .run(|| limit.run(dns.resolve(host)))
    .await
}

// --- application types assumed by this example ---
pub struct Resolver;
#[derive(Debug, thiserror::Error)]
#[error("dns error")]
pub struct DnsError;
impl Resolver {
    async fn resolve(&self, host: &str) -> Result<Vec<String>, DnsError> {
        todo!()
    }
}
```

`ctx.random()` returns a number from `0.0` up to, but not including, `1.0`.
Give the policy `.random(|| 0.5)` in a test and every wait is exact
([testing.md](./testing.md#make-randomness-and-coordination-deterministic)).
A schedule draws its own numbers: `.random(..)` does not reach backon's
`with_jitter()`.

### Not in Rust v1: retry priority modes

The three modes of [D-016](../../decisions.md#d-016-retry-scheduling-priority-is-configurable)
(full, none and probabilistic) are not in Rust v1: there is no `retry_priority`
option. Their rows in the shared matrix, RD-017 to RD-020, are still blocked:
how a retry is placed against queued work, and what keeps that work from
starving, is not decided. Until it is, give a repeat attempt a priority
yourself from `attempt.attempt`:

```rust
use limitful::{Error, JobOptions, RateController, Retry};
use std::time::Duration;

pub async fn sync_account(
    limit: &RateController,
    crm: &Crm,
    account: u64,
) -> Result<(), Error<CrmError>> {
    Retry::with_delay(Duration::from_millis(250))
        .attempts(4)
        .run_with(
            JobOptions::new().id(format!("crm-sync-{account}")),
            |attempt| {
                // Repeat attempts go ahead of new work, which has priority 0.
                let priority = if attempt.attempt > 1 { 1 } else { 0 };
                limit.run_with(attempt.job_options().priority(priority), crm.sync(account))
            },
        )
        .await
}

// --- application types assumed by this example ---
pub struct Crm;
#[derive(Debug, thiserror::Error)]
#[error("crm error")]
pub struct CrmError;
impl Crm {
    async fn sync(&self, account: u64) -> Result<(), CrmError> {
        todo!()
    }
}
```

This is the queue's ordinary `JobOptions::priority`, so its rule against
starvation applies: a queued job that was overtaken eight times in a row starts
next. A shared call (`share_job_by`) refuses a priority
([D-252](../../decisions.md#d-252-a-caller-joining-a-shared-job-keeps-its-own-start-deadline-id-and-cancellation)).

### Fire-and-forget webhooks: spawn the retry

Rust v1 has no `DeferredRetryQueue` ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)). A spawned task running `Retry`
does the same job, and the outcome goes wherever you send it:

```rust
use limitful::{Error, OutcomeClass, RateController, Retry};
use reqwest::StatusCode;
use std::time::Duration;
use tokio::{sync::mpsc, task::JoinSet};

/// Deliveries accepted and not yet finished: waiting, running, or between attempts.
const MAX_PENDING: usize = 10_000;

#[derive(Clone)]
pub struct Webhook {
    pub delivery_id: String, // stable across attempts: the receiver deduplicates on it
    pub url: String,
    pub body: String,
}

/// What the outbox learns about one delivery. Owned, so it can cross a channel.
pub struct Delivered {
    pub delivery_id: String,
    pub outcome: Result<(), String>,
}

/// Returns at once. `Err` gives the hook back: nothing will be sent, and the
/// outbox keeps the row to offer it again.
pub fn deliver(
    deliveries: &mut JoinSet<()>,
    limit: RateController,
    client: reqwest::Client,
    hook: Webhook,
    outcomes: mpsc::UnboundedSender<Delivered>,
) -> Result<(), Webhook> {
    while deliveries.try_join_next().is_some() {} // forget finished deliveries
    if deliveries.len() >= MAX_PENDING {
        return Err(hook);
    }
    deliveries.spawn(async move {
        // Name `E`: nothing before `run` says what the error type is.
        let outcome = Retry::<reqwest::Error>::with_backoff(|ctx| {
            Duration::from_secs(1) * 2u32.pow(ctx.attempt.min(8))
        })
        .attempts(8) // the first one included
        .classify(|error| match error {
            // 429 and 408 are client errors by number only: the receiver asks for a later try.
            Error::Task(e) if e.status() == Some(StatusCode::TOO_MANY_REQUESTS) => {
                OutcomeClass::Throttled
            }
            Error::Task(e) if e.status() == Some(StatusCode::REQUEST_TIMEOUT) => {
                OutcomeClass::TransientFailure
            }
            // The receiver refused this payload: sending it again cannot help.
            Error::Task(e) if e.status().is_some_and(|s| s.is_client_error()) => {
                OutcomeClass::CallerError
            }
            // Anything else, a full queue included: this delivery waits and tries again.
            _ => OutcomeClass::TransientFailure,
        })
        .run(|| {
            limit.run(async {
                client
                    .post(&hook.url)
                    .header("Idempotency-Key", &hook.delivery_id)
                    .body(hook.body.clone())
                    .send()
                    .await?
                    .error_for_status()
                    .map(drop)
            })
        })
        .await;
        let delivered = Delivered {
            delivery_id: hook.delivery_id.clone(),
            outcome: outcome.map_err(|e| e.to_string()),
        };
        if outcomes.send(delivered).is_err() {
            eprintln!(
                "outbox consumer is gone; outcome of {} not recorded",
                hook.delivery_id
            );
        }
    });
    Ok(())
}

/// Drain: every accepted delivery finishes, retries included.
pub async fn drain(deliveries: &mut JoinSet<()>) {
    while deliveries.join_next().await.is_some() {}
}
```

- **The bound is yours.** `MAX_PENDING` counts accepted deliveries that have
  not finished, retries included. A refusal hands the hook back, so nothing is
  accepted that will not be sent.
- **Every accepted delivery ends in exactly one `Delivered`**, success or
  failure. The channel is unbounded on purpose: dropping one would lose an
  outcome, and there is at most one per accepted delivery.
- **No slot is held between attempts**: each attempt re-enters `limit`.
- **Shutdown.** `drain` waits for every delivery, retries included.
  `deliveries.shutdown().await` instead aborts them at their next `.await`:
  use it only for deliveries the receiver deduplicates.

Deliveries live in memory and do not survive a restart
([INV-14](../../architecture.md#invariants)). For restart-safe delivery, put
`Retry` inside a durable job system's worker.

## Options and defaults

| Option | Type | Default | When omitted | Meaning |
| --- | --- | --- | --- | --- |
| Constructor | `new()`, `with_delay(Duration)`, `with_backoff(Fn(&RetryContext<E>) -> Duration)`, `with_backoff_schedule(Fn() -> impl Iterator<Item = Duration>)` | `new()` and `Default`: a fixed 100 ms, no jitter | — | Wait before each retry |
| `attempts` | `u32` (`.attempts(n)` / `.try_attempts(n)`) | 3 ([D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)) | 3. `attempts(0)` panics; `try_attempts(0)` returns `ConfigError::Invalid` | Total executions including the first |
| `classify` | `Fn(&Error<E>) -> OutcomeClass` | retry `Error::Task` only | Admission failures, timeouts and batch failures end the operation at once | Which failures retry; [terminal ones](#how-it-behaves) are never asked about |
| `random` | `Fn() -> f64`, from `0.0` up to, not including, `1.0` | The standard library's randomly seeded hasher; not for secrets | `ctx.random()` draws from that default | What `ctx.random()` returns inside a `with_backoff` function; give fixed numbers in tests. A number outside the range is moved to its nearest end, and one that is not finite becomes `0.0`. It does not reach a schedule, which draws its own |
| `clock` | `impl Clock` | `TokioClock` | Paused tokio time controls backoff; a backoff outside a tokio runtime panics | Backoff timer, and the time a deadline is read on |
| `on_event` | `Fn(&RetryEvent<'_, E>)` | none | No hook runs | Per-attempt hook: the operation's id, attempt, error, class, elapsed, next delay. Runs synchronously inside the retry loop, before the next attempt: keep it cheap and hand slow work to a channel |
| Per-call options | `JobOptions` (`run_with` argument) | `JobOptions::new()` (`run`) | No cancellation; attempts carry no id or deadline; the events carry a generated id | Token interrupts backoff; the deadline ends retrying; all of it is copied into every `attempt.job_options()` |
| Slot during backoff | — | released, not configurable | — | INV-6 |

A `Retry<E>` is immutable once built; `clone()` it to share it, and build a
new one to change it.

## Errors and outcomes

```rust
use limitful::{Error, RateController, Retry};
use std::time::Duration;

pub async fn refresh_token(limit: &RateController, idp: &Idp) -> anyhow::Result<Token> {
    let result = Retry::with_delay(Duration::from_millis(50))
        .run(|| limit.run(idp.refresh()))
        .await;
    match result {
        Ok(token) => Ok(token),
        Err(Error::RetryExhausted { errors, ended_by }) => {
            for (nth, error) in errors.iter().enumerate() {
                eprintln!("attempt {}: {error}", nth + 1);
            }
            match ended_by {
                // A deadline or a shutdown ended it: not an attempt, so not in `errors`.
                Some(ending) => anyhow::bail!("gave up after {} attempts: {ending}", errors.len()),
                None => anyhow::bail!("identity provider unavailable: {} attempts", errors.len()),
            }
        }
        Err(Error::Cancelled { stage }) => anyhow::bail!("cancelled during {stage:?}; not retried"),
        Err(Error::Closed) => anyhow::bail!("shutting down; nothing was sent"),
        Err(other) => Err(other.into()), // the only attempt was refused, as by QueueFull
    }
}

// --- application types assumed by this example ---
pub struct Idp;
pub struct Token;
#[derive(Debug, thiserror::Error)]
#[error("identity provider error")]
pub struct IdpError;
impl Idp {
    async fn refresh(&self) -> Result<Token, IdpError> {
        todo!()
    }
}
```

`RetryExhausted` does not prove anything ran: with a `classify` that retries
`QueueFull`, every attempt can be one. Inspect `errors` to see what each attempt actually got.
`errors` has exactly one entry per attempt, so `errors.len()` is the number of
attempts that were made.

It does not prove that the attempts ran out either. The last of `errors` can
be a declined failure that follows earlier ones. And `ended_by` is `Some` when
something else ended the operation after an attempt may have run: the caller's
deadline, `Closed`, or another refusal that is never repeated. That error is
not an attempt: it is in `ended_by` only, and the attempt it refused, if any,
is not counted.

The message counts attempts and names what ended them early: "failed after 3
attempts", or "gave up after 1 attempt: the start deadline cannot be met".
`source()` is the error of the last attempt, so a report of the whole chain
(`anyhow`'s `{:#}`) names the real failure, and the message does not repeat it.

A plain `Closed`, refusal or deadline means that no attempt started.

## Cancellation and deadlines

Writes need what a GET does not: a classifier that repeats only what is safe
to repeat, a stable idempotency key, and an honest answer when the outcome is
unknown. Cancellation drops a running write, and the request may already have
reached the store. Label such outcomes for reconciliation, not as failures.

```rust
use limitful::{
    CancelStage, CancellationToken, Error, JobOptions, OutcomeClass, RateController, Retry,
    StartDeadline, TimeoutStage,
};
use std::time::Duration;
use tokio::time::Instant;

pub enum Stored {
    Yes,
    No(String),
    /// An attempt started and its reply was lost: check the store before writing again.
    Unknown(String),
}

pub async fn store_invoice_pdf(
    limit: &RateController,
    store: &Store,
    pdf: &InvoicePdf,
    shutdown: CancellationToken,
) -> Stored {
    let policy = Retry::with_delay(Duration::from_secs(1))
        .attempts(5)
        .classify(|error| match error {
            // Repeated: after these failures nothing was written.
            Error::Task(StoreError::Unavailable) | Error::QueueFull => {
                OutcomeClass::TransientFailure
            }
            // Anything else ends the operation, an attempt whose reply was lost included.
            _ => OutcomeClass::CallerError,
        });
    let options = JobOptions::new()
        .id(format!("invoice-pdf-{}", pdf.number))
        .deadline(StartDeadline::at(Instant::now() + Duration::from_secs(30))) // no attempt starts after 30 s
        .cancellation(shutdown); // ends a backoff at once and drops a running PUT
    let result = policy
        .run_with(options, |attempt| {
            limit.run_with(
                attempt.job_options(),
                store.put(&pdf.object_key, &pdf.bytes),
            )
        })
        .await;
    match result {
        Ok(()) => Stored::Yes,
        Err(error) if write_may_have_happened(&error) => {
            Stored::Unknown(format!("{error}; reconcile {}", pdf.object_key))
        }
        Err(error) => Stored::No(error.to_string()),
    }
}

/// True when some attempt started and its result never reached us.
/// Several failed attempts arrive together in `RetryExhausted`.
fn write_may_have_happened(error: &Error<StoreError>) -> bool {
    match error {
        Error::Cancelled {
            stage: CancelStage::Executing,
        }
        | Error::TimedOut {
            stage: TimeoutStage::Execution,
        } => true,
        // What a retry was `ended_by` never started, so only the attempts count.
        Error::RetryExhausted { errors, .. } => errors.iter().any(write_may_have_happened),
        _ => false,
    }
}

// --- application types assumed by this example ---
pub struct Store;
pub struct InvoicePdf {
    pub number: u64,
    pub object_key: String,
    pub bytes: Vec<u8>,
}
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("store unavailable")]
    Unavailable,
    #[error("rejected: {0}")]
    Rejected(String),
}
impl Store {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        todo!()
    }
}
```

- The token in `run_with`'s options is checked before every attempt and
  interrupts a backoff at once. Copied into each attempt, it withdraws a queued
  attempt and drops a running one. Once an attempt may have run, the result is
  `Cancelled { stage: Executing }` whichever of the three it interrupted: the
  PUT may or may not have landed, hence `Unknown`. Only while every attempt was
  refused is the stage `Queued` or `PreAdmission`. To let a write finish when
  its caller leaves, run the whole retry in a task of its own, without the
  caller's token.
- **An unknown outcome always reaches you.** An attempt whose reply was lost is
  an execution timeout or a dropped attempt. This classifier declines the
  first, so it arrives alone or last in `RetryExhausted`, and a dropped attempt
  arrives as `Cancelled { stage: Executing }`. If you repeat execution timeouts
  too (safe for this PUT, which overwrites), they stay in `errors` when a
  deadline or a closed controller ends the operation later, which is then the
  `ended_by` of `RetryExhausted`. A cancellation that ends it later carries no
  errors, and is `Executing`. `write_may_have_happened` finds each of them.
- The price is one cautious answer. A backoff cancelled after a plain
  `Unavailable` reports `Executing` as well, so this function answers `Unknown`
  although that attempt wrote nothing: `Retry` does not know which of your
  failures leave no trace. For the exact answer, record each attempt's error
  from `on_event`: `AttemptFailed` carries it, with the `operation_id` of the
  call it belongs to. That is the `id` of the `JobOptions` given to `run_with`
  (here `invoice-pdf-N`), so one hook on a shared policy can keep the attempts
  of concurrent calls apart.
- `StartDeadline::at(instant)` is one absolute budget: copied into every
  attempt, it stops any attempt from *starting* after it.
  `StartDeadline::within(d)` is resolved when each attempt is submitted, so it
  bounds each attempt's queue wait separately and restarts per attempt.
  Limitful does not shorten a backoff to meet a deadline. A backoff that would
  end after `at` is not waited for, and the operation ends with
  `DeadlineUnreachable`: alone if no attempt may have run, and as the
  `ended_by` of `RetryExhausted` otherwise. An attempt that misses either deadline ends the
  operation, whatever `classify` says.
- A hard bound on the whole operation, running attempts included, is
  `tokio::time::timeout(d, policy.run(..))`. It drops the operation, so for
  this PUT the outcome is then unknown.

## Composition

Both orders work: Limitful accepts a retrying function inside a controller and
says nothing about it
([D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding)).

| Order | Slots and credits | Use it when |
| --- | --- | --- |
| Retry **outside** the controller (the usual choice) | Each attempt is admitted again. No slot is held while waiting, and a start-rate limit counts every attempt | Almost always: calls to a service that has its own limit |
| Retry **inside** the controller | One slot for all attempts and the waits between them. A start-rate limit counts one start and never sees the later attempts | The slot stands for the whole operation, which must not go back to the queue between attempts: an open upload session, a held lease |

```rust
use limitful::{AsyncAccumulator, Batch, ConfigError, Error, RateController, Retry};
use std::time::Duration;

// Recommended: retry ( controller ( call ) ).
pub async fn get_price(
    limit: &RateController,
    api: &Prices,
    sku: &str,
) -> Result<u64, Error<PriceError>> {
    Retry::new().run(|| limit.run(api.price(sku))).await
}

// The other order: controller ( retry ( call ) ). One slot until the whole sequence ends.
pub async fn price_holding_the_slot(
    limit: &RateController,
    api: &Prices,
    sku: &str,
) -> Result<u64, Error<PriceError>> {
    limit
        .run(async {
            Retry::new()
                .run(|| async { api.price(sku).await.map_err(Error::Task) })
                .await
        })
        .await
        .map_err(Error::flatten)
}

// Retry one caller's item: wrap `submit`. The item may land in a different batch next time.
pub async fn get_price_batched(
    loader: &AsyncAccumulator<String, u64, PriceError>,
    sku: &str,
) -> Result<u64, Error<PriceError>> {
    Retry::new().run(|| loader.submit(sku.to_owned())).await
}

// Retry a whole batch: inside the batch function, around the downstream permit.
pub fn loader(
    api: Prices,
    pricing_api: RateController,
) -> Result<AsyncAccumulator<String, u64, PriceError>, ConfigError> {
    AsyncAccumulator::builder(move |skus: Batch<String>| {
        let (api, pricing_api) = (api.clone(), pricing_api.clone());
        async move {
            let skus = skus.into_vec();
            let retry = Retry::with_delay(Duration::from_millis(50)).attempts(2);
            // Each attempt takes one pricing-API permit and returns it before the backoff (INV-6).
            match retry.run(|| pricing_api.run(api.prices(&skus))).await {
                Ok(prices) => Ok(prices),
                Err(Error::Task(error)) => Err(error),
                Err(other) => Err(PriceError::NotPriced(other.to_string())), // admission failures, exhausted attempts
            }
        }
    })
    .max_batch_size(100)
    .accumulation_interval(Duration::from_millis(10))
    .max_queued(10_000)
    .max_concurrent_batches(2) // batching slots: held by a batch from start to finish, backoff included
    .build() // no `.controller(pricing_api)`: it would hold one permit across every attempt and backoff
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Prices;
#[derive(Debug, Clone, thiserror::Error)]
pub enum PriceError {
    #[error("pricing unavailable")]
    Unavailable,
    #[error("not priced: {0}")]
    NotPriced(String),
}
impl Prices {
    async fn price(&self, sku: &str) -> Result<u64, PriceError> {
        todo!()
    }
    async fn prices(&self, skus: &[String]) -> Result<Vec<Result<u64, PriceError>>, PriceError> {
        todo!()
    }
}
```

A **batching slot** (`max_concurrent_batches`) is the accumulator's own
pipeline depth: a batch holds it until the batch function returns, retries
included, because the batch is still running. A **downstream permit**
(`pricing_api`, shared with every other caller of that API) must be free during
a backoff, so it is taken per attempt inside the retry.

**Two controllers around one attempt: flatten inside the attempt.** `Retry`
sees only the error an attempt returns, and it cannot look into your error
type. `tenant.run(global.run(..))` returns `Error<Error<E>>`, in which the
inner controller's `Closed`, `Cancelled` or `QueueFull` is `Task(Closed)` and
so on: your own failure as far as `Retry` can tell, and repeated by default.
Flatten inside the attempt, not after the retry:

```rust
use limitful::{Error, RateController, Retry};

pub async fn get_report(
    tenant: &RateController,
    global: &RateController,
    api: &Reports,
) -> Result<Report, Error<ReportError>> {
    Retry::new()
        .run(|| async {
            // The outer job is the inner call and nothing else.
            let nested = tenant.run(global.run(api.fetch())).await;
            nested.map_err(Error::flatten) // now `Closed` is `Closed`, and ends the operation
        })
        .await
}

// --- application types assumed by this example ---
pub struct Reports;
pub struct Report;
#[derive(Debug, thiserror::Error)]
#[error("report failed")]
pub struct ReportError;
impl Reports {
    async fn fetch(&self) -> Result<Report, ReportError> {
        todo!()
    }
}
```

Flatten only where the outer job is the inner call and nothing else, as here.
A flattened error speaks for the inner job. If the outer job did work of its
own before it asked the inner controller, an inner refusal still comes out as a
refusal: `is_rejection()` is `true`, and the retried call reports that nothing
started. `Retry` cannot see that work. When the outer job does some, match the
nested error inside the attempt instead of flattening it.

The inner order holds one permit across every attempt and every backoff:

- `limit.run(async { policy.run(..).await })` — the retry runs inside one job.
  Its `execution_timeout` covers all the attempts together, and during an
  outage the slot sits idle in backoff while the queue grows.
- `.controller(pricing_api)` on the accumulator **plus** a retry inside its
  batch function — the controller encloses the whole batch function. To free
  the permit between attempts, take it inside the retry instead, as above
  ([async-accumulator.md](./async-accumulator.md#share-a-database-budget-between-batches-and-ordinary-queries)).

## Observability

```rust
use limitful::{Error, OutcomeClass, RateController, Retry, RetryEvent};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::mpsc;

/// An owned copy of what a hook saw. `RetryEvent<'_, E>` borrows the attempt's error,
/// so it cannot leave the callback; this can.
#[derive(Debug)]
pub enum RetryNote {
    AttemptFailed {
        operation: String, // whose attempt: the `JobOptions::id` of the call, or a generated id
        attempt: u32,
        class: OutcomeClass,
        next_delay: Option<Duration>,
        error: String,
    },
    Exhausted {
        operation: String,
        attempts: u32,
        elapsed: Duration,
    },
}

pub fn instrumented(notes: mpsc::Sender<RetryNote>, dropped: Arc<AtomicU64>) -> Retry<ApiError> {
    Retry::with_delay(Duration::from_millis(200))
        .attempts(4)
        .on_event(move |event| {
            let note = match event {
                RetryEvent::AttemptFailed {
                    operation_id,
                    attempt,
                    class,
                    next_delay,
                    error,
                    ..
                } => {
                    metrics::counter!("api.retry_attempts", "class" => format!("{class:?}"))
                        .increment(1);
                    RetryNote::AttemptFailed {
                        operation: operation_id.to_string(),
                        attempt: *attempt,
                        class: *class,
                        next_delay: *next_delay,
                        error: error.to_string(),
                    }
                }
                RetryEvent::Exhausted {
                    operation_id,
                    attempts,
                    elapsed,
                    ..
                } => RetryNote::Exhausted {
                    operation: operation_id.to_string(),
                    attempts: *attempts,
                    elapsed: *elapsed,
                },
                _ => return,
            };
            // Never block inside a hook: a full channel counts the loss instead.
            if notes.try_send(note).is_err() {
                dropped.fetch_add(1, Ordering::Relaxed);
            }
        })
}

pub async fn ping(
    policy: &Retry<ApiError>,
    limit: &RateController,
    api: &Api,
) -> Result<(), Error<ApiError>> {
    policy.run(|| limit.run(api.ping())).await
}

// --- application types assumed by this example ---
pub struct Api;
#[derive(Debug, thiserror::Error)]
#[error("api error")]
pub struct ApiError;
impl Api {
    async fn ping(&self) -> Result<(), ApiError> {
        todo!()
    }
}
```

`RetryEvent<'_, E>` borrows the attempt's error
for the duration of the call, so hooks allocate nothing unless you do. It is
`Clone`, but a clone still borrows: it is never `'static`. Convert what you
need into an owned value, as `RetryNote` and the webhook recipe's `Delivered`
do, before sending it to a channel or a task.

Every event carries `operation_id`: the `id` of the `JobOptions` given to
`run_with`, or a generated `job-N` when there is none, as with `run`. It is
the same in all events of one call and differs between calls, so the hook of
a policy that many calls share can tell their attempts apart. With an `id` of
your own it is also the `job_id` in the controller's events of every attempt
that passes `attempt.job_options()` on. The enum is `#[non_exhaustive]`: a
`match` needs a `_` arm.

## Testing

```rust
use limitful::{
    CancelStage, CancellationToken, Error, JobOptions, OutcomeClass, RateController, Retry,
    RetryEvent,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::oneshot, time::Instant};

#[tokio::test(start_paused = true)]
async fn backoff_holds_no_slot_so_a_competitor_runs_during_the_delay() -> anyhow::Result<()> {
    let limit = RateController::builder(1).max_queued(10).build()?; // exactly one slot
    let log = Arc::new(Mutex::new(Vec::new()));
    let (failed_tx, failed_rx) = oneshot::channel();
    let failed_tx = Mutex::new(Some(failed_tx));
    let policy = Retry::<Flaky>::with_delay(Duration::from_millis(100))
        .attempts(2)
        .on_event(move |event| {
            if let RetryEvent::AttemptFailed { .. } = event {
                if let Some(tx) = failed_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }
        });

    let retrying = tokio::spawn({
        let (limit, log) = (limit.clone(), log.clone());
        async move {
            policy
                .run_with(JobOptions::new(), |attempt| {
                    let (log, first) = (log.clone(), attempt.attempt == 1);
                    limit.run_with(attempt.job_options(), async move {
                        log.lock()
                            .unwrap()
                            .push(if first { "attempt 1" } else { "attempt 2" });
                        if first { Err(Flaky) } else { Ok(()) }
                    })
                })
                .await
        }
    });

    failed_rx.await?; // attempt 1 failed: the retry is now inside its 100 ms backoff
    let start = Instant::now();
    let competitor = log.clone();
    limit
        .run(async move {
            competitor.lock().unwrap().push("competitor");
            Ok::<_, Flaky>(())
        })
        .await?;
    assert_eq!(start.elapsed(), Duration::ZERO); // the only slot was free mid-backoff (INV-6)

    retrying.await??;
    assert_eq!(
        *log.lock().unwrap(),
        ["attempt 1", "competitor", "attempt 2"]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancelling_during_a_backoff_returns_at_once() -> anyhow::Result<()> {
    let limit = RateController::builder(1).max_queued(10).build()?;
    let shutdown = CancellationToken::new();
    let policy = Retry::with_delay(Duration::from_secs(60)).attempts(5);
    let start = Instant::now();
    let cancel_after_one_second = {
        let shutdown = shutdown.clone();
        async move {
            tokio::time::sleep(Duration::from_secs(1)).await; // virtual time: inside the first backoff
            shutdown.cancel();
        }
    };

    let (result, ()) = tokio::join!(
        policy.run_with(
            JobOptions::new().cancellation(shutdown.clone()),
            |attempt| { limit.run_with(attempt.job_options(), async { Err::<(), _>(Flaky) }) }
        ),
        cancel_after_one_second,
    );
    // `Executing`, although a backoff was interrupted: attempt 1 ran, so work may have had an effect.
    assert!(matches!(
        result,
        Err(Error::Cancelled {
            stage: CancelStage::Executing
        })
    ));
    assert_eq!(start.elapsed(), Duration::from_secs(1)); // not 60 s: the backoff was interrupted (D-012)
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancellation_is_never_retried_even_if_classify_says_so() -> anyhow::Result<()> {
    let limit = RateController::builder(1).max_queued(10).build()?;
    let token = CancellationToken::new();
    token.cancel();
    let start = Instant::now();

    let result = Retry::with_delay(Duration::from_millis(10))
        .attempts(5)
        .classify(|_| OutcomeClass::Throttled) // "retry everything" — still ignored for cancellation
        .run(|| {
            limit.run_with(JobOptions::new().cancellation(token.clone()), async {
                Ok::<_, Flaky>(())
            })
        })
        .await;

    assert!(matches!(result, Err(Error::Cancelled { .. })));
    assert_eq!(start.elapsed(), Duration::ZERO); // no backoff was ever waited
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("flaky dependency")]
struct Flaky;
```

The first test proves INV-6 by observation: with one slot, a competing job
runs to completion while the retry waits, which is impossible if the backoff
held the slot. `unwrap()` on a test-local mutex is deliberate. Jitter is tested
with an injected `random`
([testing.md](./testing.md#make-randomness-and-coordination-deterministic)).

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Shape | `withRetry(fn, options)` returns a function | RetryDecorator wrapper | `Retry` policy value: `policy.run(\|\| ..)`, `policy.run_with(options, \|attempt\| ..)` | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Attempts | `attempts: number` | `Attempts` | `.attempts(n)` (panics on 0) or `.try_attempts(n)?`; default 3 | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Delay | `delay?` optional | — | Chosen by constructor: `new()` (100 ms), `with_delay`, `with_backoff`, `with_backoff_schedule` | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| What policy functions see | Backoff and classifier get one context: input, error, all errors so far, attempt, elapsed, random | — | Backoff: `RetryContext<'_, E>` with attempt, error, elapsed and `random()`. `classify`: the error. No item (the closure owns its input), no earlier errors and no metrics | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Retry priority | `retryPriority` | — | `retry_priority` is not in Rust v1 (RD-017 to RD-020 are blocked): set `priority` from `attempt.attempt` | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Backoff interop | Function | Delegate | Also any `Iterator<Item = Duration>` (backon) | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Aggregate | `retry-exhausted` with `errors`, `attempts` and a `reason` (`no-attempts-left`, `not-retryable`) | aggregate exception | `Error::RetryExhausted { errors, ended_by }`. The attempt count is `errors.len()`. No `reason`: `ended_by` holds the deadline or refusal that ended it early, and the events say the rest (`Exhausted`, `Stopped`) | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Cancellation | Signal | Token | Token in `run_with`'s `JobOptions`, or drop the future: both end a backoff and drop a running attempt | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| Hook payload | Owned event object with `callId` | — | Borrowed `RetryEvent<'_, E>` with `operation_id`; copy into an owned value to send it | [RS-010](./decisions.md#rs-010-how-are-events-delivered) |
| Deferred | `createDeferredRetryQueue` | — | None: `tokio::spawn` around `Retry::run` | [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |

### The same program, a different result

The two bindings do not behave alike in every case. These rows compare Rust
with the TypeScript retry engine as it was read for
[RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller), which
records them for the owner. C# was not compared.

| Topic | TypeScript | Rust |
| --- | --- | --- |
| Scope of the deadline | Counts until the first attempt has started. Later attempts have none | `at`: every attempt. `within`: each attempt by itself |
| A relative deadline | One budget from the call. Attempts that were refused get what is left of it | `within` starts again for each attempt. The budget is `at` |
| Exactly at the deadline | Too late | On time, as in a Rust controller |
| Terminal failures | `cancelled`, `controller-closed`, `invalid-call-options`. A classifier may repeat `deadline-unreachable` and the others | Also `DeadlineUnreachable`, `InvalidGroupConfiguration`, `ContractViolation` and a missed deadline |
| A terminal failure after an attempt ran | Returned as itself, `controller-closed` included | `Closed`, a refusal or a deadline is the `ended_by` of `RetryExhausted`, beside the errors of the attempts; while nothing may have run it is returned as itself |
| Deadline results | `deadline-unreachable` and the late `timed-out` arise only before a start, so they come alone | They also arise after attempts that ran, and are then the `ended_by` of `RetryExhausted` |
| A later attempt cancelled in the queue, after work ran | `cancelled`, stage `queued` | `Cancelled { stage: Executing }` |
| The token fires during an attempt that ignores it | Answers `cancelled` at once and lets the task go on; its value is lost | Waits for the attempt. A value is returned; a failure becomes `Cancelled` |
| Errors of a controller nested inside the attempt | Looked through: an inner cancellation is terminal, an inner refusal is not repeated by default | Seen only if the attempt [flattens](#composition) them |
| A policy function fails | Result `retry-policy-threw` with the errors so far | The panic unwinds into the caller, also from `on_event` |
| Events | `attempt-failed` only, and not for a terminal failure | `AttemptFailed` for every failed attempt, then `Succeeded`, `Exhausted` or `Stopped` |
| Job id | One generated id for all attempts, which the event carries as `callId` | The events carry one `operation_id` for all attempts: `JobOptions::id`, or a generated one. The jobs of the attempts get a new id each, unless `JobOptions::id` sets one |
| Cancel reason | `caller` or `shutdown` | None |
| A random source out of range | Passed on | Brought into `0.0..1.0` |
| Retry priority | Three modes | Not in Rust v1 |
