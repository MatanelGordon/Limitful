//! Round 2 newcomer program 1: call a flaky HTTP API with at most 8 requests
//! in flight, retrying transient failures, with a per-request deadline and
//! cancellation. Written from docs/rust/v1 alone (README, controller.md,
//! rate-controller.md, retry-decorator.md).

use futures::{StreamExt, stream};
use limitful::{
    CancellationToken, Error, JobOptions, OutcomeClass, RateController, Retry, Shutdown,
    StartDeadline, TimeoutStage,
};
use std::time::Duration;
use tokio::time::Instant;

/// One policy for the whole service: retry only what is safe and transient.
fn api_retry() -> Retry<reqwest::Error> {
    Retry::<reqwest::Error>::attempts(3) // nothing else pins E: the classifier calls methods on it
        .backoff(|ctx| Duration::from_millis(100) * 2u32.pow(ctx.attempt - 1)) // 100, 200 ms
        .classify(|error| match error {
            // The server said "later", or we could not reach it at all.
            Error::Task(e) if e.status() == Some(reqwest::StatusCode::TOO_MANY_REQUESTS) => {
                OutcomeClass::Throttled
            }
            Error::Task(e) if e.status().is_some_and(|s| s.is_server_error()) => {
                OutcomeClass::Overloaded
            }
            Error::Task(e) if e.is_connect() || e.is_timeout() => OutcomeClass::TransientFailure,
            // Our own queue was full: cheap to try again after the backoff.
            Error::QueueFull | Error::WaitingRoomFull => OutcomeClass::TransientFailure,
            // A GET is idempotent, so a lost reply may be repeated.
            Error::TimedOut {
                stage: TimeoutStage::Execution,
            } => OutcomeClass::TransientFailure,
            _ => OutcomeClass::CallerError, // 4xx, cancellation, closed: stop
        })
}

/// Fetch one order page. `request_gone` ends a backoff at once and withdraws a
/// queued attempt; a started GET is dropped on its own execution timeout only.
async fn fetch_page(
    limit: &RateController,
    retry: &Retry<reqwest::Error>,
    client: &reqwest::Client,
    page: u32,
    request_gone: CancellationToken,
) -> Result<String, Error<reqwest::Error>> {
    let options = JobOptions::new()
        .id(format!("orders-page-{page}"))
        .deadline(StartDeadline::at(Instant::now() + Duration::from_secs(5))) // one budget for all attempts
        .cancellation(request_gone);
    retry
        .run_with(options, |attempt| {
            limit.run_with(attempt.job_options(), async move {
                client
                    .get(format!("https://api.example.com/orders?page={page}"))
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await
            })
        })
        .await
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let limit = RateController::builder(8)
        .name("orders-api")
        .max_queued(64)
        .execution_timeout(Duration::from_secs(10)) // a hung GET frees its slot
        .build()?;
    let retry = api_retry();
    let client = reqwest::Client::new();
    let shutdown = CancellationToken::new();

    // 50 pages, never more than 8 in flight; buffer_unordered bounds submissions
    // below max_queued so nothing is rejected by our own queue.
    let mut results = stream::iter(1..=50u32)
        .map(|page| {
            let (limit, retry, client) = (&limit, &retry, &client);
            let gone = shutdown.child_token();
            async move { (page, fetch_page(limit, retry, client, page, gone).await) }
        })
        .buffer_unordered(64);

    let (mut fetched, mut failed) = (0usize, Vec::new());
    while let Some((page, result)) = results.next().await {
        match result {
            Ok(body) => {
                fetched += 1;
                println!("page {page}: {} bytes", body.len());
            }
            Err(Error::RetryExhausted { errors }) => {
                failed.push((page, format!("gave up after {} attempts", errors.len())));
            }
            Err(error) => failed.push((page, error.to_string())),
        }
    }
    println!("fetched {fetched}, failed {}", failed.len());
    for (page, why) in &failed {
        eprintln!("page {page}: {why}");
    }

    limit.close(Shutdown::Drain);
    tokio::time::timeout(Duration::from_secs(15), limit.closed()).await?;
    Ok(())
}
