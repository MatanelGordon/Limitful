# Weighted batching: `AsyncAccumulator::weigh_by`

An [`AsyncAccumulator`](./async-accumulator.md) whose batches close on a
**weight** budget — tokens for an embeddings API, bytes for an upload, rows
for a bulk write — instead of (or as well as) an item count. In Rust this is
one builder option, `weigh_by`, not a second type ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)); everything else is
the accumulator you already know. Semantics:
[WeightedAsyncAccumulator spec](../../utilities/weighted-async-accumulator.md).

## Quick start

```rust
use limitful::{AsyncAccumulator, Batch, Error, OverMaxPolicy};
use std::time::Duration;

pub fn embedder(
    api: Embeddings,
) -> Result<AsyncAccumulator<String, Vec<f32>, EmbedError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |texts: Batch<String>| {
        let api = api.clone();
        async move { api.embed(&texts).await }
    })
    .weigh_by(
        |text: &String| count_tokens(text), // computed once, at submit
        8_000,                              // tokens per request
        OverMaxPolicy::Reject,              // a single text over 8,000 tokens is refused
    )
    .accumulation_interval(Duration::from_millis(20))
    .max_queued(10_000)
    .build()
}

pub async fn embed(
    embedder: &AsyncAccumulator<String, Vec<f32>, EmbedError>,
    text: String,
) -> Result<Vec<f32>, Error<EmbedError>> {
    embedder.submit(text).await
}

// --- application types assumed by this example ---
/// Your model's tokenizer (for example tiktoken). An estimate that undercounts breaks the budget.
fn count_tokens(text: &str) -> u32 {
    todo!()
}
#[derive(Clone)]
pub struct Embeddings;
#[derive(Debug, thiserror::Error)]
#[error("embeddings API error")]
pub struct EmbedError;
impl Embeddings {
    async fn embed(
        &self,
        texts: &[String],
    ) -> Result<Vec<Result<Vec<f32>, EmbedError>>, EmbedError> {
        todo!()
    }
}
```

## How it behaves

- `weight(&item)` runs **once**, at `submit`, and its result is stored with
  the item; batch formation only reads it
  ([D-052](../../decisions.md#d-052-item-weight-is-computed-once-at-insertion)).
  A heavy weight function costs the submitter, not the batching loop.
- A batch never exceeds `max_batch_weight`
  ([INV-9](../../architecture.md#invariants)). An item that does not fit stays
  first in line for the next batch; it is never split.
- An item heavier than the maximum on its own: `OverMaxPolicy::Reject` refuses it at
  submission; `OverMaxPolicy::RunAlone` runs it as a one-item batch — the only
  allowed overshoot ([D-051](../../decisions.md#d-051-a-single-over-max-item-runs-alone-in-flexible-mode-is-blocked-in-strict-mode)).
- `weigh_by(weight, max_batch_weight, over_max)` takes the weight function,
  the budget, and the over-max policy together, so a weighted accumulator
  without a budget or a policy does not compile. The three have different
  types, so they cannot be swapped by accident ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)).
- Weights are `u32`, the same width as `JobOptions::cost` and throughput
  credits, so a batch's `total_weight()` can be spent as a cost without a
  conversion. Measure larger quantities (bytes of multi-gigabyte objects) in
  coarser units, or saturate: an item weighing `u32::MAX` is simply over the
  maximum.
- Whole-batch and per-item failures are told apart exactly as in
  [AsyncAccumulator](./async-accumulator.md#how-it-behaves): `BatchFailed` for
  the batch, `Task` for the item, and no `E: Clone`.
- Peek, read weight, check budget, commit, and remove happen as one atomic
  step under the accumulator's lock, outside any user code
  ([D-053](../../decisions.md#d-053-the-weighted-admission-sequence-must-be-atomic)).
  The size and weight of the batch that is forming are kept up to date as
  items come and go, so handing an item over costs the same however many are
  queued.
- With a `max_batch_size` next to the weight budget, `max_queued` must be at
  least that size, as for an unweighted accumulator. A weight budget alone is
  not compared with `max_queued`: how many items fit depends on their weights.

## Recipes

### Upload batches bounded by bytes and by count

```rust
use limitful::{AsyncAccumulator, Batch, OverMaxPolicy};
use std::time::Duration;

pub struct Blob {
    pub key: String,
    pub bytes: Vec<u8>,
}

pub fn uploader(
    store: Store,
) -> Result<AsyncAccumulator<Blob, String, StoreError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |blobs: Batch<Blob>| {
        let store = store.clone();
        async move { store.put_many(blobs.into_vec()).await }
    })
    .weigh_by(
        // Saturates: a blob of 4 GiB or more weighs u32::MAX and goes alone.
        |blob: &Blob| u32::try_from(blob.bytes.len()).unwrap_or(u32::MAX),
        5_000_000,               // 5 MB per request...
        OverMaxPolicy::RunAlone, // ...except a single larger blob, which goes alone
    )
    .max_batch_size(100) // ...and never more than 100 blobs
    .accumulation_interval(Duration::from_millis(50))
    .max_queued(20_000)
    .max_concurrent_batches(3)
    .build()
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Store;
#[derive(Debug, thiserror::Error)]
#[error("store error")]
pub struct StoreError;
impl Store {
    async fn put_many(
        &self,
        blobs: Vec<Blob>,
    ) -> Result<Vec<Result<String, StoreError>>, StoreError> {
        todo!()
    }
}
```

Whichever bound is reached first closes the batch. Whether size and weight
bounds may be combined, and which takes precedence, is still an
[open item](../../utilities/weighted-async-accumulator.md#open-items); this
proposal closes on whichever binds first, as the TypeScript draft does.

### Bulk writes sized by row count of each item

```rust
use limitful::{AsyncAccumulator, Batch, Error, OverMaxPolicy};
use std::time::Duration;

pub struct OrderLines {
    pub order_id: u64,
    pub lines: Vec<Line>,
}

/// The database accepts at most this many bind rows per statement.
const MAX_ROWS: u32 = 1_000;

pub fn line_writer(
    db: Db,
) -> Result<AsyncAccumulator<OrderLines, (), DbError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |orders: Batch<OrderLines>| {
        let db = db.clone();
        async move {
            let count = orders.len();
            db.insert_lines(orders.into_vec()).await?; // one multi-row INSERT, never more than MAX_ROWS rows
            Ok((0..count).map(|_| Ok(())).collect()) // one Ok per row; E need not be Clone
        }
    })
    .weigh_by(
        // Saturates: an order with more than u32::MAX lines is simply over MAX_ROWS.
        |order: &OrderLines| u32::try_from(order.lines.len()).unwrap_or(u32::MAX),
        MAX_ROWS,
        OverMaxPolicy::Reject, // a hard bound: RunAlone would let one large order exceed it
    )
    .accumulation_interval(Duration::from_millis(25))
    .max_queued(5_000)
    .build()
}

pub async fn save(
    writer: &AsyncAccumulator<OrderLines, (), DbError>,
    order: OrderLines,
) -> Result<(), Error<DbError>> {
    // An order with more than MAX_ROWS lines, or with none, is refused with InvalidJobOptions:
    // split large orders before submitting them.
    writer.submit(order).await
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Db;
pub struct Line;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Db {
    async fn insert_lines(&self, orders: Vec<OrderLines>) -> Result<(), DbError> {
        todo!()
    }
}
```

### Token-budgeted LLM batching under a tokens-per-minute budget

```rust
use limitful::{AsyncAccumulator, Batch, Error, JobOptions, OverMaxPolicy, ThroughputController};
use std::{sync::Arc, time::Duration};

/// Tokens the model may spend on one label: counted with the prompt, so no item weighs zero.
const LABEL_TOKENS: u32 = 8;

pub fn classifier(
    llm: Llm,
    tokenizer: Arc<Tokenizer>,
    tokens_per_minute: ThroughputController, // built with a limit in tokens, not requests
) -> Result<AsyncAccumulator<String, Label, LlmError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |prompts: Batch<String>| {
        let (llm, budget) = (llm.clone(), tokens_per_minute.clone());
        async move {
            // The weights stored at submit, summed: this batch's real token cost. Always
            // `Some` with `weigh_by`; never fall back to 0, an invalid cost.
            let tokens = prompts.total_weight().ok_or(LlmError::Unweighted)?;
            let spend = JobOptions::new().cost(tokens); // spends `tokens` credits, not 1 per batch
            match budget.run_with(spend, llm.classify_many(&prompts)).await {
                Ok(labels) => Ok(labels),
                Err(Error::Task(error)) => Err(error),
                Err(other) => Err(LlmError::NotAdmitted(other.to_string())),
            }
        }
    })
    .weigh_by(
        // Saturating: a prompt too large to count is over the maximum and refused, never wrapped.
        move |prompt: &String| tokenizer.count(prompt).saturating_add(LABEL_TOKENS),
        4_000, // tokens per request
        OverMaxPolicy::Reject,
    )
    .accumulation_interval(Duration::from_millis(30))
    .max_queued(2_000)
    .build() // no `.controller(..)`: it would spend one credit per batch, whatever its size
}

// --- application types assumed by this example ---
/// Your model's tokenizer, for example tiktoken.
pub struct Tokenizer;
impl Tokenizer {
    fn count(&self, text: &str) -> u32 {
        todo!()
    }
}
#[derive(Clone)]
pub struct Llm;
pub struct Label;
#[derive(Debug, thiserror::Error)]
pub enum LlmError {
    #[error("LLM unavailable")]
    Unavailable,
    #[error("batch carried no weight")]
    Unweighted,
    #[error("not admitted: {0}")]
    NotAdmitted(String),
}
impl Llm {
    async fn classify_many(
        &self,
        prompts: &[String],
    ) -> Result<Vec<Result<Label, LlmError>>, LlmError> {
        todo!()
    }
}
```

`Batch::total_weight()` returns the sum of the weights computed at `submit`
as a `u32` (`None` only without `weigh_by`). With
`OverMaxPolicy::Reject` it never exceeds `max_batch_weight`, so it is spent as
the cost directly, with no conversion. `.controller(..)` would meter
*batches*, one credit each; spending the weight inside the batch function
meters *tokens*. The throughput controller decides whether its window is a
burst-capable bucket or a rolling minute
([throughput-controller.md](./throughput-controller.md)).

## Options and defaults

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| batch function | `Fn(Batch<I>) -> Fut` | **required** | As in [AsyncAccumulator](./async-accumulator.md#options-and-defaults) |
| `weigh_by` `weight` | `Fn(&I) -> u32 + Send + Sync + 'static` | **required** with `weigh_by` | Called once per item at submit; `Batch::total_weight()` sums the stored values |
| `weigh_by` `max_batch_weight` | `u32` | **required** with `weigh_by` | Budget per batch |
| `weigh_by` `over_max` | `OverMaxPolicy` (`Debug + Clone + Copy + PartialEq + Eq`) | `Undecided` ([open item](../../utilities/weighted-async-accumulator.md#open-items)), so **required** with `weigh_by` | `Reject` (strict: a hard bound) or `RunAlone` (flexible: one over-max item may exceed it alone) |
| `max_batch_size` | `usize` | none; unset means weight only | Optional count bound |
| Zero weight | — | `Undecided`; this proposal rejects with `InvalidJobOptions` at submit, as the TypeScript draft does | — |
| Panicking weight function | — | `Undecided`; this proposal lets the panic reach the submitter, whose item is not queued | — |
| Carried-over item priority | — | `Undecided`; this proposal keeps it first | — |
| `on_event` | `Fn(&AccumulatorEvent) + Send + Sync + 'static` | none | Runs synchronously on the submitting or batching task: keep it cheap and hand slow work to a channel |
| Everything else | — | As [AsyncAccumulator](./async-accumulator.md#options-and-defaults) | `build()` does not compile without `accumulation_interval`; `max_queued` defaults to 1,024 ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) |

## Errors and outcomes

```rust
use limitful::{AsyncAccumulator, Error};

pub async fn embed_document(
    embedder: &AsyncAccumulator<String, Vec<f32>, EmbedError>,
    text: String,
) -> Result<Vec<f32>, String> {
    embedder.submit(text).await.map_err(|error| match error {
        Error::InvalidJobOptions { reason } => format!("cannot embed: {reason}"), // over max with OverMaxPolicy::Reject, or zero weight
        Error::QueueFull => "embedding queue full".to_owned(),
        Error::ContractViolation { reason } => format!("API returned bad batch: {reason}"),
        Error::Task(EmbedError::TooLong) => "the API rejected the text".to_owned(),
        Error::Task(error) => error.to_string(),
        // The whole request failed: every text in it gets the same shared error.
        Error::BatchFailed { batch_id, error } => format!("batch {batch_id} failed: {error}"),
        other => other.to_string(),
    })
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)]
pub enum EmbedError {
    #[error("text too long")]
    TooLong,
    #[error("embeddings API unavailable")]
    Unavailable,
}
```

## Cancellation and deadlines

Identical to [AsyncAccumulator](./async-accumulator.md#cancellation-and-deadlines).
A carried-over item (one that did not fit the last batch) is still queued:
its token, its queue-wait timeout, and dropping its `Submit` future all still
remove it.

```rust
use limitful::{AsyncAccumulator, CancellationToken, Error, JobOptions};
use std::time::Duration;

pub async fn upload(
    up: &AsyncAccumulator<Vec<u8>, String, UpError>,
    bytes: Vec<u8>,
    gone: CancellationToken,
) -> anyhow::Result<String> {
    let submitted = up.submit_with(bytes, JobOptions::new().cancellation(gone));
    // A caller-side bound: on expiry the Submit future is dropped (your timeout, not a Limitful stage).
    let result: Result<String, Error<UpError>> =
        tokio::time::timeout(Duration::from_secs(10), submitted).await?;
    Ok(result?)
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)]
#[error("upload error")]
pub struct UpError;
```

Dropping the `Submit` future (as `timeout` does here) withdraws a queued item
or abandons a running one; the batch is never cancelled for one caller.

## Composition

```rust
use limitful::{AsyncAccumulator, Error, Retry};
use std::time::Duration;

pub async fn index(
    idx: &AsyncAccumulator<String, (), IndexError>,
    doc: String,
) -> Result<(), Error<IndexError>> {
    // Retry one document: it is re-weighed and may join a different batch.
    Retry::with_delay(Duration::from_millis(100))
        .run(|| idx.submit(doc.clone()))
        .await
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)]
#[error("index error")]
pub struct IndexError;
```

## Observability

```rust
use limitful::{AccumulatorEvent, AsyncAccumulator, BatchReason};

pub fn watch(acc: &AsyncAccumulator<String, Vec<f32>, EmbedError>) -> limitful::Subscription {
    acc.subscribe(|event| match event {
        // The one batch reason only `weigh_by` produces: the budget filled up.
        AccumulatorEvent::BatchStarted {
            size,
            reason: BatchReason::Weight,
            ..
        } => println!("batch of {size} texts closed by its token budget"),
        AccumulatorEvent::MaxBatch {
            weight: Some(weight),
            size,
            ..
        } => println!("closed at weight {weight} ({size} items)"),
        AccumulatorEvent::BatchExceeded {
            weight: Some(weight),
            carried_over,
            ..
        } => {
            println!("{carried_over} did not fit (batch at {weight}); it leads the next batch");
        }
        _ => {}
    })
}

pub fn current_weight(acc: &AsyncAccumulator<String, Vec<f32>, EmbedError>) -> Option<u32> {
    acc.snapshot().current_batch_weight
}

/// Queued items and their summed weight. The weight is `None` without `weigh_by`.
pub fn backlog(acc: &AsyncAccumulator<String, Vec<f32>, EmbedError>) -> (usize, Option<u64>) {
    let now = acc.snapshot();
    (now.queued, now.queued_weight)
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)]
#[error("embed error")]
pub struct EmbedError;
```

## Testing

```rust
use limitful::{AsyncAccumulator, Batch, OverMaxPolicy};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[tokio::test(start_paused = true)]
async fn batches_fill_up_to_the_weight_budget_and_never_past_it() -> anyhow::Result<()> {
    let batches: Arc<Mutex<Vec<u32>>> = Arc::default();
    let record = batches.clone();
    let acc = AsyncAccumulator::builder(move |items: Batch<u32>| {
        let record = record.clone();
        async move {
            record.lock().unwrap().push(items.iter().sum());
            Ok::<_, Never>(items.iter().map(|_| Ok(())).collect())
        }
    })
    .weigh_by(|weight: &u32| *weight, 10, OverMaxPolicy::Reject)
    .accumulation_interval(Duration::from_millis(5))
    .max_queued(100)
    .build()?;

    // All five are handed over at t = 0, in this order.
    let results = futures::future::join_all([4, 4, 4, 6, 2].map(|w| acc.submit(w))).await;
    assert!(results.iter().all(Result::is_ok));
    // 4+4 closes when the third 4 does not fit (it leads the next batch); 4+6 fills the budget
    // exactly; the lone 2 waited for the one batching slot, so it follows at once (D-046,
    // `BatchReason::Backlog`) and not after a 5 ms window. Proves batching *and* the bound (INV-9).
    assert_eq!(*batches.lock().unwrap(), vec![8, 10, 2]);
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("never happens")]
enum Never {}
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Create | `createWeightedAsyncAccumulator(batch, { weight, maxBatchWeight, overMax })` | — | `AsyncAccumulator::builder(batch).weigh_by(weight, max_batch_weight, over_max)` | [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |
| Over-max policy | `{ type: "reject" \| "run-alone" }` | — | `OverMaxPolicy::Reject \| OverMaxPolicy::RunAlone` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Weight type | `number` (finite positive integer) | — | `u32`, the width of `cost` and credits (negative is unrepresentable) | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Whole-batch error | Rejected promise | — | `Error::BatchFailed { batch_id, error: Arc<E> }` for every caller; no `E: Clone` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Resource type | Same interface as `AsyncAccumulator` | — | The same `AsyncAccumulator` type; weighting is a builder option | [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |
