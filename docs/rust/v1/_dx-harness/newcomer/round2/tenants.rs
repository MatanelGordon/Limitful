//! Round 2 newcomer program 3: per-tenant throttling with dynamic groups, plus
//! an event hook wired to `tracing` and the `metrics` facade. Written from
//! docs/rust/v1 alone (dynamic-group-controller.md, observability.md,
//! controller.md).

use limitful::{
    ControllerEvent, DynamicGroupController, Error, GroupPolicy, JobOptions, RejectReason,
    Shutdown, StartDeadline, ThroughputStrategy,
};
use std::{collections::HashMap, fmt, sync::Arc, time::Duration};

/// Opaque id from authentication; never the API key itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantId(pub u64);
impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tenant-{}", self.0)
    }
}

#[derive(Clone, Copy)]
pub enum Plan {
    Free,
    Pro,
}

fn tenant_limits(
    plans: Arc<HashMap<TenantId, Plan>>,
) -> Result<DynamicGroupController<TenantId>, limitful::ConfigError> {
    // Validate both policies once, at startup; configure_group only picks one.
    let free =
        GroupPolicy::throughput(5, Duration::from_secs(1), ThroughputStrategy::SlidingWindow)
            .max_queued(20)
            .queue_wait_timeout(Duration::from_secs(2))
            .build()?;
    let pro = GroupPolicy::throughput(
        100,
        Duration::from_secs(1),
        ThroughputStrategy::token_bucket(200).with_initial_tokens(200),
    )
    .max_queued(500)
    .queue_wait_timeout(Duration::from_secs(2))
    .build()?;

    DynamicGroupController::builder(
        move |tenant: &TenantId| match plans.get(tenant) {
            Some(Plan::Free) => free.clone(),
            Some(Plan::Pro) => pro.clone(),
            None => GroupPolicy::reject(), // unknown tenant: UnmatchedGroup
        },
    )
    .idle_time_to_live(Duration::from_secs(15 * 60))
    .max_active_groups(50_000)
    .name("tenants")
    .global_concurrency(2_000) // throughput children have no concurrency bound of their own
    // Registered on the builder: sees every event from the first, no Subscription to keep alive.
    .on_event(|event| match event {
        ControllerEvent::JobRejected {
            group: Some(group),
            reason,
            ..
        } => {
            // Tenant ids are opaque but unbounded: a tracing field, never a metric label.
            tracing::warn!(target: "tenants", %group, ?reason, "request rejected");
            let reason = match reason {
                RejectReason::QueueFull => "queue_full",
                RejectReason::UnmatchedGroup => "unknown_tenant",
                RejectReason::GroupCapacityReached => "too_many_tenants",
                _ => "other",
            };
            metrics::counter!("tenants.rejected", "reason" => reason).increment(1);
        }
        ControllerEvent::GroupCreated { group, .. } => {
            tracing::info!(target: "tenants", %group, "tenant became active");
            metrics::gauge!("tenants.active").increment(1.0);
        }
        ControllerEvent::GroupEvicted { group, idle_for, .. } => {
            tracing::info!(target: "tenants", %group, idle_secs = idle_for.as_secs(), "tenant evicted");
            metrics::gauge!("tenants.active").decrement(1.0);
        }
        _ => {}
    })
    .build()
}

pub struct Hit;
#[derive(Debug, thiserror::Error)]
#[error("search failed")]
pub struct SearchError;

async fn search(_tenant: TenantId, _query: &str) -> Result<Vec<Hit>, SearchError> {
    todo!("the real search backend")
}

/// The request handler: one job in the tenant's own throughput group.
async fn handle(
    tenants: &DynamicGroupController<TenantId>,
    tenant: TenantId,
    query: &str,
) -> Result<Vec<Hit>, (u16, String)> {
    let options = JobOptions::new()
        .id(format!("{tenant}-search"))
        .deadline(StartDeadline::within(Duration::from_millis(800))); // the client won't wait longer
    match tenants
        .run_with(tenant, options, search(tenant, query))
        .await
    {
        Ok(hits) => Ok(hits),
        Err(Error::UnmatchedGroup { .. }) => Err((403, "no plan for this tenant".into())),
        Err(Error::QueueFull | Error::DeadlineUnreachable) => {
            Err((429, format!("{tenant} is over its rate")))
        }
        Err(Error::TimedOut { .. }) => Err((429, "waited too long for a slot".into())),
        Err(Error::GroupCapacityReached { .. }) => Err((503, "too many active tenants".into())),
        Err(Error::Task(error)) => Err((500, error.to_string())),
        Err(other) => Err((503, other.to_string())),
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().init();
    let plans = Arc::new(HashMap::from([
        (TenantId(1), Plan::Free),
        (TenantId(2), Plan::Pro),
    ]));
    let tenants = tenant_limits(plans)?;

    let (a, b) = tokio::join!(
        handle(&tenants, TenantId(1), "invoices"),
        handle(&tenants, TenantId(2), "invoices"),
    );
    for outcome in [a, b] {
        match outcome {
            Ok(hits) => println!("{} hits", hits.len()),
            Err((status, body)) => eprintln!("{status}: {body}"),
        }
    }
    let s = tenants.snapshot();
    println!("{} active tenants, {} refused", s.active_groups, s.refusals);

    tenants.close(Shutdown::Drain);
    tenants.closed().await;
    Ok(())
}
