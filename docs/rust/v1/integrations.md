# Integrations

Limitful plugs into the libraries a Rust service already uses. Most
integrations need **no adapter crate**: `run` takes any future, so wrapping a
call is one line. Adapter crates exist only where a framework has its own
extension trait ([RS-014](./decisions.md#rs-014-how-are-adapters-packaged)).

| Library | How | Crate |
| --- | --- | --- |
| axum | `run` in handlers; `ControllerLayer` + `HandleErrorLayer`; `from_fn_with_state` per tenant | core, `limitful-tower` |
| tonic | `run` inside the RPC method, mapped to `Status` | core |
| tower | `ControllerLayer` in a `ServiceBuilder` | `limitful-tower` |
| reqwest | `run(async { client.get(..).send().await })`; `ControllerMiddleware` for `reqwest-middleware` comes after v1 | core; `limitful-reqwest` after v1 |
| futures streams (fan-out) | `stream.map(\|x\| controller.run(work(x))).buffer_unordered(n)` | core |
| Redis commands | `run` around redis-rs calls; coordination across instances is [redis-synchronization.md](./redis-synchronization.md), in v1.1 | core; `limitful-redis` in v1.1 |
| deadpool | A bounded Limitful queue in front of `pool.get()` | core |
| tracing, metrics, OpenTelemetry | Listeners and exporters | `limitful-telemetry`, `limitful-opentelemetry`; see [observability.md](./observability.md) |

## axum

### In handlers (most precise)

```rust
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use limitful::{Error, RateController};
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    db: Arc<Db>,
    db_limit: RateController,
}

pub fn router(db: Db) -> Result<Router, limitful::ConfigError> {
    let state = AppState {
        db: Arc::new(db),
        db_limit: RateController::builder(20).max_queued(500).build()?,
    };
    Ok(Router::new()
        .route("/orders/{id}", get(get_order))
        .with_state(state))
}

async fn get_order(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> Result<Json<Order>, ApiError> {
    let order = state.db_limit.run(state.db.order(id)).await?;
    Ok(Json(order))
}

pub struct ApiError(Error<DbError>);

impl From<Error<DbError>> for ApiError {
    fn from(error: Error<DbError>) -> Self {
        Self(error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            Error::Task(DbError::NotFound) => StatusCode::NOT_FOUND,
            Error::Task(_) => StatusCode::INTERNAL_SERVER_ERROR,
            error if error.is_rejection() => StatusCode::SERVICE_UNAVAILABLE,
            Error::TimedOut { .. } => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::SERVICE_UNAVAILABLE,
        };
        (status, self.0.to_string()).into_response()
    }
}

// --- application types assumed by this example ---
pub struct Db;
#[derive(serde::Serialize)]
pub struct Order {
    pub id: u64,
}
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    #[error("order not found")]
    NotFound,
    #[error("database unavailable")]
    Unavailable,
}
impl Db {
    async fn order(&self, id: u64) -> Result<Order, DbError> {
        todo!()
    }
}
```

When the client disconnects, axum drops the handler future; a queued job is
removed and a running one is never polled again
([RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182)).
That is right for reads like this one. For a write that must not be abandoned
half-way, `spawn` it inside the handler and await the `JobHandle`: dropping the
handle detaches the job, which still finishes.

### As a layer on a group of routes

```rust
use axum::{
    Router,
    error_handling::HandleErrorLayer,
    http::{HeaderValue, StatusCode, header::RETRY_AFTER},
    response::{IntoResponse, Response},
    routing::post,
};
use limitful::{Error, ThroughputController, ThroughputStrategy};
use limitful_tower::ControllerLayer;
use std::{convert::Infallible, time::Duration};
use tower::ServiceBuilder;

pub fn exports() -> Result<Router, limitful::ConfigError> {
    let pace = ThroughputController::builder(
        10,
        Duration::from_secs(1),
        ThroughputStrategy::SlidingWindow,
    )
    .max_queued(100)
    .build()?;
    Ok(Router::new()
        .route("/exports", post(|| async { "queued" }))
        .route_layer(
            ServiceBuilder::new()
                .layer(HandleErrorLayer::new(rejected)) // outermost: turns Limitful errors into responses
                .layer(ControllerLayer::new(pace)), // admission happens in the response future, at its first poll; poll_ready is always ready
        ))
}

async fn rejected(error: Error<Infallible>) -> Response {
    match error {
        Error::QueueFull | Error::WaitingRoomFull => {
            let mut response = (StatusCode::TOO_MANY_REQUESTS, "slow down").into_response();
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from_static("1"));
            response
        }
        other => (StatusCode::SERVICE_UNAVAILABLE, other.to_string()).into_response(),
    }
}
```

`ControllerService` defers the inner service's `poll_ready` and `call` until
admission, so no inner readiness (for example a `Buffer` slot) is reserved
while a request waits in the queue. Per-tenant limits in axum use
`middleware::from_fn_with_state` with a `DynamicGroupController`
([recipe](./dynamic-group-controller.md#per-tenant-concurrency-under-a-global-ceiling-in-axum)).

## tonic

```rust
use limitful::{Error, RateController};
use tonic::{Request, Response, Status};

pub struct Inventory {
    limit: RateController,
    store: Store,
}

impl Inventory {
    /// The body of a generated `#[tonic::async_trait]` service method.
    pub async fn reserve(
        &self,
        request: Request<ReserveRequest>,
    ) -> Result<Response<ReserveReply>, Status> {
        let request = request.into_inner();
        let reply = self
            .limit
            .run(self.store.reserve(&request.sku, request.quantity))
            .await
            .map_err(to_status)?;
        Ok(Response::new(reply))
    }
}

fn to_status(error: Error<StoreError>) -> Status {
    match error {
        Error::Task(StoreError::OutOfStock) => Status::failed_precondition("out of stock"),
        Error::Task(other) => Status::internal(other.to_string()),
        Error::QueueFull | Error::WaitingRoomFull | Error::DeadlineUnreachable => {
            Status::resource_exhausted("inventory busy")
        }
        Error::TimedOut { .. } => Status::deadline_exceeded("inventory timed out"),
        Error::Cancelled { .. } => Status::cancelled("cancelled"),
        other => Status::unavailable(other.to_string()),
    }
}

// --- application types assumed by this example ---
pub struct Store;
pub struct ReserveRequest {
    pub sku: String,
    pub quantity: u32,
}
pub struct ReserveReply;
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("out of stock")]
    OutOfStock,
    #[error("store unavailable")]
    Unavailable,
}
impl Store {
    async fn reserve(&self, sku: &str, quantity: u32) -> Result<ReserveReply, StoreError> {
        todo!()
    }
}
```

Limiting inside the method keeps errors typed and lets you map each category
to the right gRPC code, which is why the method-level form is preferred.

A whole-server limit is a layer, given to `Server::builder().layer(..)`. tonic
turns a layer's error into a gRPC status only when the error is a `Status`, or
has one as a source. The error of a bare `ControllerLayer`, `Error<Infallible>`,
is neither: tonic then resets the HTTP/2 stream, and the client sees no status
and no message. So map the error to a `Status` directly outside the
`ControllerLayer`:

```rust
use limitful::{Error, RateController};
use limitful_tower::ControllerLayer;
use std::convert::Infallible;
use tonic::Status;
use tower::{Service, ServiceBuilder};

/// Puts every method of a server behind one controller. `routes` stands for
/// what tonic serves, which cannot fail: every error is the controller's.
pub fn limited<S, R>(
    limit: RateController,
    routes: S,
) -> impl Service<R, Response = S::Response, Error = Status>
where
    S: Service<R, Error = Infallible> + Clone,
{
    ServiceBuilder::new()
        .map_err(refused) // outside the controller: the client gets this status
        .layer(ControllerLayer::new(limit))
        .service(routes)
}

fn refused(error: Error<Infallible>) -> Status {
    match error {
        Error::QueueFull | Error::WaitingRoomFull | Error::DeadlineUnreachable => {
            Status::resource_exhausted("server busy")
        }
        Error::TimedOut { .. } => Status::deadline_exceeded("timed out"),
        Error::Cancelled { .. } => Status::cancelled("cancelled"),
        other => Status::unavailable(other.to_string()),
    }
}
```

For tonic's server, the same two layers are one argument:
`Server::builder().layer(ServiceBuilder::new().map_err(refused).layer(ControllerLayer::new(limit)).into_inner())`.

## tower

```rust
use limitful::{Error, RateController};
use limitful_tower::ControllerLayer;
use std::{sync::Arc, time::Duration};
use tower::{BoxError, ServiceBuilder, ServiceExt};

pub async fn geocode(
    limit: RateController,
    geo: Arc<Geo>,
    address: String,
) -> Result<Point, Error<BoxError>> {
    let service = ServiceBuilder::new()
        .layer(ControllerLayer::new(limit)) // outer: queue and admission
        .timeout(Duration::from_secs(2)) // inner: applies only once admitted (execution time)
        .service_fn(move |address: String| {
            let geo = geo.clone();
            async move { geo.lookup(&address).await.map_err(BoxError::from) }
        });
    service.oneshot(address).await
}

// --- application types assumed by this example ---
pub struct Geo;
pub struct Point;
#[derive(Debug, thiserror::Error)]
#[error("geocoder error")]
pub struct GeoError;
impl Geo {
    async fn lookup(&self, address: &str) -> Result<Point, GeoError> {
        todo!()
    }
}
```

Order matters as everywhere in tower: a `timeout` **outside** the controller
also counts time spent queued. Prefer the controller's own
`queue_wait_timeout` and `execution_timeout`, which report which stage
expired. tower's `retry` layer keeps only the last error; retry outside with
[`Retry`](./retry-decorator.md) when you need every attempt's error.

tower's `timeout`, `buffer`, and `load_shed` box the error of the service they
wrap, so that error must convert into a `BoxError`. `Error<E>` does while `E`
is an error type of yours or `Infallible`. With one of those layers inside the
controller as well, `E` is itself a `BoxError`, and `Error<BoxError>` is not a
`std::error::Error`. Convert it directly outside the `ControllerLayer` with
`limitful_tower::ControllerError`, which keeps the controller's error whole:

```rust
use limitful::{Error, RateController};
use limitful_tower::{ControllerError, ControllerLayer};
use std::{convert::Infallible, time::Duration};
use tower::{BoxError, ServiceBuilder, ServiceExt};

pub async fn measure(limit: RateController, address: String) -> Result<usize, String> {
    let service = ServiceBuilder::new()
        .timeout(Duration::from_secs(5)) // outside: queueing and running together
        .map_err(ControllerError::from) // Error<BoxError> becomes a std error
        .layer(ControllerLayer::new(limit))
        .timeout(Duration::from_secs(2)) // inside: running only; its error is a BoxError
        .service_fn(|address: String| async move { Ok::<_, Infallible>(address.len()) });

    let outcome: Result<usize, BoxError> = service.oneshot(address).await;
    outcome.map_err(|error| match error.downcast::<ControllerError>() {
        // The controller's outcome is still there, with its variant.
        Ok(error) => match error.into_inner() {
            Error::QueueFull => "busy, try again later".to_owned(),
            Error::Task(inner) => format!("the lookup failed: {inner}"),
            other => format!("not done: {other}"),
        },
        // An outer layer's own error, such as the outer timeout's `Elapsed`.
        Err(other) => format!("gave up: {other}"),
    })
}
```

An outer `load_shed` has nothing to shed, because `poll_ready` is always ready:
the controller's bounded queue does that work and fails with `Error::QueueFull`.

## reqwest

### Directly (preferred)

```rust
use limitful::{Error, RateController};

pub async fn get_json(
    limit: &RateController,
    client: &reqwest::Client,
    url: &str,
) -> Result<serde_json::Value, Error<reqwest::Error>> {
    // Admission covers sending and reading the body: the slot is held until the body is read.
    limit
        .run(async {
            client
                .get(url)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await
        })
        .await
}
```

### As `reqwest-middleware`

> **Not in Rust v1.** `limitful-reqwest` ships after v1 ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)). Until then,
> run the request directly, as above. The design below stands for when it ships.

<!-- dx: after-v1 -->
```rust
use limitful::{Error, RateController};
use limitful_reqwest::{ControllerMiddleware, Rejected};
use reqwest_middleware::{ClientBuilder, ClientWithMiddleware};

pub fn client(limit: RateController) -> ClientWithMiddleware {
    ClientBuilder::new(reqwest::Client::new())
        .with(ControllerMiddleware::new(limit)) // every request through this client is admitted first
        .build()
}

pub async fn ping(client: &ClientWithMiddleware) -> Result<u16, String> {
    match client.get("https://api.example.com/ping").send().await {
        Ok(response) => Ok(response.status().as_u16()),
        // Limitful's refusal arrives as Error::Middleware wrapping `Rejected(limitful::Error)`.
        Err(reqwest_middleware::Error::Middleware(error)) => match error.downcast_ref::<Rejected>()
        {
            Some(Rejected(Error::QueueFull | Error::WaitingRoomFull)) => {
                Err("busy: not sent, try again shortly".to_owned())
            }
            Some(Rejected(Error::TimedOut { stage })) => {
                Err(format!("not sent: timed out ({stage:?})"))
            }
            Some(Rejected(other)) => Err(format!("not sent: {other}")),
            None => Err(format!("another middleware failed: {error}")),
        },
        Err(error) => Err(format!("request failed: {error}")),
    }
}
```

`limitful_reqwest::Rejected` is `pub struct Rejected(pub limitful::Error<Infallible>)`:
the admission failure itself, so a caller can tell `QueueFull` from a timeout
and its stage. The middleware holds the slot only while the request is in
flight up to the response headers; reading the body afterwards is outside the limit. Use the
direct form when the body counts.

## Streams

Fan-out over many inputs is the standard `futures` combinator over `run`; no
Limitful helper is needed
([RS-012](./decisions.md#rs-012-do-the-accumulators-survive-stream-combinators)):

```rust
use futures::{StreamExt, stream};
use limitful::{Error, RateController};

/// Reprice every SKU through one shared pricing budget, keeping each SKU's outcome.
pub async fn reprice_all(
    pricing: &RateController,
    api: &PricingApi,
    skus: Vec<String>,
) -> Vec<(String, Result<Price, Error<PricingError>>)> {
    stream::iter(skus)
        .map(|sku| async move {
            let result = pricing.run(api.quote(&sku)).await;
            (sku, result)
        })
        .buffer_unordered(32) // at most 32 submitted at once; the controller decides how many run
        .collect()
        .await
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // 8 in flight and 24 queued: this loop's 32 submissions alone never see QueueFull.
    let pricing = RateController::builder(8).max_queued(24).build()?;
    let api = PricingApi;
    let skus = (1..=500).map(|n| format!("sku-{n}")).collect();

    let mut retry_later = Vec::new();
    for (sku, result) in reprice_all(&pricing, &api, skus).await {
        match result {
            Ok(price) => println!("{sku}: {} cents", price.cents),
            // Other callers share the controller and can fill its queue.
            Err(Error::QueueFull) => retry_later.push(sku),
            Err(error) => eprintln!("{sku}: {error}"),
        }
    }
    println!("{} SKUs to retry later", retry_later.len());
    Ok(())
}

// --- application types assumed by this example ---
pub struct PricingApi;
pub struct Price {
    pub cents: u64,
}
#[derive(Debug, thiserror::Error)]
#[error("pricing API error")]
pub struct PricingError;
impl PricingApi {
    async fn quote(&self, sku: &str) -> Result<Price, PricingError> {
        todo!()
    }
}
```

- `buffer_unordered(n)` bounds how many items are *submitted*; the controller
  bounds how many *run* and shares that budget with every other caller. Keep
  `n` at or below `concurrency + max_queued` (plus `max_waiting` in wait mode)
  so your own stream cannot overflow the queue.
- That sizing protects you from yourself only: other callers share the
  controller, so a correctly sized stream can still meet `QueueFull` when they
  fill the queue. Handle it per item, as above, or build the controller with
  `Overflow::Wait { max_waiting }` so the stream waits for room instead.
- Results arrive in completion order. `buffered(n)` keeps input order at the
  cost of head-of-line waiting; carrying the input (`(sku, result)`) is usually
  enough.
- The stream polls its futures only while you poll the stream. Limitful counts
  a start when it grants it, and the work of `run` begins at the next poll. So
  if the consumer is busy between items, jobs that a `ThroughputController`
  granted one by one begin together when the stream is polled again, and the
  downstream service sees a burst. A `RateController` is not affected: its
  slots stay held. When a limit on starts per period must hold at the moment
  the work begins, map to `controller.spawn(work(x))` instead of `run`, or
  drive the stream from a task of its own and send the results over a channel.
- `collect()` waits for every item before the loop starts, so nothing is in
  flight by then. If you consume the stream as it goes instead
  (`while let Some((sku, result)) = results.next().await`), returning early
  from *that* loop drops the stream: queued items are withdrawn and never run,
  running ones are no longer polled. Keep consuming when the caller needs a
  complete report
  ([rate-controller.md](./rate-controller.md#import-a-file-without-rejecting-rows-bounded-waiting)).
- For a single-producer batch pipeline with no per-item caller, use
  `tokio_stream::StreamExt::chunks_timeout` instead of an accumulator.

## Redis commands

Limiting the commands you send to Redis is ordinary `run`; coordinating limits
*through* Redis is [redis-synchronization.md](./redis-synchronization.md).

```rust
use limitful::{Error, RateController};
use redis::AsyncCommands;

pub async fn cached_profile(
    limit: &RateController,
    redis: &redis::aio::ConnectionManager,
    user: u64,
) -> Result<Option<String>, Error<redis::RedisError>> {
    let mut connection = redis.clone(); // ConnectionManager clones share one multiplexed connection
    limit
        .run(async move { connection.get(format!("profile:{user}")).await })
        .await
}
```

## deadpool

A pool bounds connections, but its waiters queue without a Limitful-style
bound, stage timeouts, or events. Put a controller in front, sized to the
pool, so overload is rejected early and visibly.

```rust
use deadpool_redis::{Config, Pool, Runtime};
use limitful::{Error, RateController};

pub fn pool_and_limit() -> anyhow::Result<(Pool, RateController)> {
    let pool = Config::from_url("redis://127.0.0.1/").create_pool(Some(Runtime::Tokio1))?;
    let max = pool.status().max_size;
    let limit = RateController::builder(max).max_queued(max * 10).build()?; // never more waiters than this
    Ok((pool, limit))
}

pub async fn incr(
    pool: &Pool,
    limit: &RateController,
    key: &str,
) -> Result<i64, Error<CacheError>> {
    limit
        .run(async {
            let mut connection = pool.get().await?;
            let value: i64 = deadpool_redis::redis::cmd("INCR")
                .arg(key)
                .query_async(&mut connection)
                .await?;
            Ok(value)
        })
        .await
}

#[derive(Debug, thiserror::Error)]
pub enum CacheError {
    #[error(transparent)]
    Pool(#[from] deadpool_redis::PoolError),
    #[error(transparent)]
    Redis(#[from] deadpool_redis::redis::RedisError),
}
```

With `concurrency` equal to the pool size, callers that go through this
controller never compete with each other inside `pool.get()`: Limitful's
bounded queue is their waiting room. `get()` can still wait for a connection
to be created or recycled, or for code that uses the pool without the
controller, so keep a pool `wait` timeout as well.

## Cargo features per recipe

Core needs only `limitful` and `tokio` with `rt` and `time`. The recipes on
these pages additionally use:

| Recipe | Add to `Cargo.toml` |
| --- | --- |
| `#[tokio::main]`, multi-threaded runtime | `tokio = { version = "1", features = ["macros", "rt-multi-thread"] }` |
| Shutdown on Ctrl-C / SIGTERM | `tokio` feature `signal` |
| `#[tokio::test(start_paused = true)]` | `tokio` feature `test-util` (dev-dependency) |
| `TaskTracker`, `CancellationToken` helpers | `tokio-util = { version = "0.7", features = ["rt"] }` |
| axum handlers and middleware | `axum = "0.8"` |
| `ControllerLayer`, tower `timeout` | `limitful-tower`, `tower = { version = "0.5", features = ["timeout", "util"] }` |
| reqwest with `.json()` | `reqwest = { version = "0.13", features = ["json"] }` |
| `reqwest-middleware` (after v1) | `limitful-reqwest`, `reqwest-middleware = "0.5"` |
| Streams (`buffer_unordered`) | `futures = "0.3"` |
| `chunks_timeout` | `tokio-stream = { version = "0.1", features = ["time"] }` |
| Redis commands; `limitful-redis` (v1.1) | `redis = { version = "1", features = ["tokio-comp", "connection-manager"] }` |
| deadpool | `deadpool-redis = "0.23"` |
| tonic | `tonic = "0.14"` |
| Controller events as `tracing` events | `limitful-telemetry = { version = "0.1", features = ["tracing"] }`, `tracing = "0.1"` ([observability](./observability.md#tracing)) |
| `metrics` counters, histograms, gauges | `limitful-telemetry = { version = "0.1", features = ["metrics"] }`, `metrics = "0.25"` plus your exporter ([observability](./observability.md#metrics)) |
| OpenTelemetry instruments | `limitful-opentelemetry`, `opentelemetry = "0.33"` plus your SDK ([observability](./observability.md#opentelemetry)) |

`redis` 1.x, `deadpool-redis` 0.23, and `tonic` 0.14 need Rust 1.88 or newer;
core's 1.86 MSRV does not extend to them. The documentation examples are
compile-checked together on current stable Rust.
