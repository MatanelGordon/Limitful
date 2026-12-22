use limitful::{
    ControllerEvent, DynamicGroupController, GroupPolicy, Shutdown, ThroughputStrategy,
};
use std::time::Duration;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let tenants = DynamicGroupController::builder(|_: &String| {
        GroupPolicy::throughput(
            10,
            Duration::from_secs(1),
            ThroughputStrategy::SlidingWindow,
        )
        .max_queued(32)
        .queue_wait_timeout(Duration::from_secs(3))
    })
    .idle_time_to_live(Duration::from_secs(600))
    .max_active_groups(1_000)
    .global_concurrency(64)
    .name("tenant-reports")
    .build()?;
    let _events = tenants.subscribe(|event| match event {
        ControllerEvent::JobRejected { reason, .. } => tracing::warn!(?reason, "report refused"),
        ControllerEvent::GroupCapacityReached { active_groups, .. } => {
            tracing::warn!(active_groups = *active_groups, "tenant limit reached")
        }
        _ => {}
    });

    let client = reqwest::Client::new();
    // These are opaque account IDs from the authenticated job source, not API keys.
    let jobs = (0..60).map(|id| {
        let account = format!("account-{}", id % 3);
        let request = client.get(format!("https://reports.example.com/{account}/{id}"));
        tenants.run(account, async move {
            request.send().await?.error_for_status()?.bytes().await
        })
    });
    for result in futures::future::join_all(jobs).await {
        match result {
            Ok(bytes) => println!("report: {} bytes", bytes.len()),
            Err(_) => tracing::error!("report failed"),
        }
    }
    tenants.close(Shutdown::Drain);
    tenants.closed().await;
    Ok(())
}
