use futures::{StreamExt, stream};
use limitful::{
    CancellationToken, Error, JobOptions, OutcomeClass, RateController, Retry, Shutdown,
    StartDeadline,
};
use std::time::Duration;

fn classify(error: &Error<reqwest::Error>) -> OutcomeClass {
    match error {
        Error::Task(e) if e.is_connect() || e.is_timeout() => OutcomeClass::TransientFailure,
        Error::Task(e) if matches!(e.status().map(|s| s.as_u16()), Some(408 | 502 | 503 | 504)) => {
            OutcomeClass::Overloaded
        }
        _ => OutcomeClass::Ignore, // including bad input, local overload and expired admission
    }
}

async fn fetch(
    client: &reqwest::Client,
    limit: &RateController,
    url: &str,
    stop: CancellationToken,
) -> anyhow::Result<String> {
    let retry = Retry::attempts(3)
        .delay(Duration::from_millis(200))
        .classify(classify);
    let request = retry.run(|| {
        let opts = JobOptions::new()
            .cancellation(stop.clone())
            .deadline(StartDeadline::within(Duration::from_secs(1)));
        // Both headers and body count against the same slot.
        limit.run_with(opts, async {
            client
                .get(url)
                .send()
                .await?
                .error_for_status()?
                .text()
                .await
        })
    });
    // Hard cancellation is intentional for a GET. Backoff is in the total budget.
    let result =
        tokio::time::timeout(Duration::from_secs(5), stop.run_until_cancelled(request)).await?;
    Ok(result.ok_or_else(|| anyhow::anyhow!("request cancelled"))??)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let limit = RateController::builder(8).max_queued(24).build()?;
    let client = reqwest::Client::new();
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let signal = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            stop.cancel();
        }
    });
    let urls: Vec<_> = std::env::args().skip(1).collect();
    let mut results = stream::iter(&urls)
        .map(|url| fetch(&client, &limit, url, shutdown.child_token()))
        .buffer_unordered(32);
    while let Some(result) = results.next().await {
        match result {
            Ok(body) => println!("fetched {} bytes", body.len()),
            Err(error) => eprintln!("GET failed: {error}"),
        }
    }
    limit.close(Shutdown::Drain);
    limit.closed().await;
    signal.abort();
    Ok(())
}
