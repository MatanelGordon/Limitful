//! DGC: closing a dynamic controller. The end of a grace period across groups
//! that share a ceiling.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{convert::Infallible, future::Future, pin::Pin, time::Duration};

use common::{LateClock, Log, Meter, PATIENCE, forever, record, runtime, threads, within};
use futures::FutureExt;
use limitful::{
    CancelStage, Clock, ControllerEvent, DynamicGroupController, Error, GroupPolicy, ManualClock,
    Shutdown,
};

const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);

type Key = &'static str;
type Job = Pin<Box<dyn Future<Output = Result<(), Error<Infallible>>> + Send>>;

/// A job that has been submitted and has not ended.
fn waiting(job: impl Future<Output = Result<(), Error<Infallible>>> + Send + 'static) -> Job {
    let mut job: Job = Box::pin(job);
    assert!((&mut job).now_or_never().is_none());
    job
}

fn count(events: &Log<ControllerEvent>, wanted: impl Fn(&ControllerEvent) -> bool) -> usize {
    events.all().iter().filter(|event| wanted(event)).count()
}

/// One slot and ten queue places for every key, and a second for running work
/// to end in once shutdown began.
fn a_second_of_grace<K>(_: &K) -> GroupPolicy {
    GroupPolicy::rate(1)
        .max_queued(10)
        .graceful_shutdown_period(SECOND)
        .into()
}

// DGC-023, D-248, with DGC-018: once the grace period of a drain is over,
// nothing queued starts, in whichever group. The timers are late here, so only
// the time of the next change counts: the global slot that the running job
// gives back starts nothing in the other group, whose period is over as well
#[test]
fn a_freed_slot_starts_nothing_in_a_group_whose_period_is_over() {
    within(PATIENCE, || {
        let runtime = runtime(false);
        let _inside = runtime.enter();
        let clock = LateClock::new();
        let tenants = DynamicGroupController::builder(a_second_of_grace::<Key>)
            .idle_time_to_live(TTL)
            .max_active_groups(4)
            .global_concurrency(1)
            .clock(clock.clone())
            .build()
            .unwrap();
        let events = record(&tenants);
        let running = waiting(tenants.run("a", forever()));
        let queued = waiting(tenants.run("b", forever()));

        tenants.close(Shutdown::Drain);
        clock.jump(SECOND);
        drop(running);
        assert_eq!(tenants.group("b").snapshot().in_flight, 0);
        let stage = CancelStage::Queued;
        assert_eq!(queued.now_or_never(), Some(Err(Error::Cancelled { stage })));
        let started = count(&events, |event| {
            matches!(event, ControllerEvent::JobStarted { .. })
        });
        assert_eq!(started, 1, "only the job that ran before the shutdown");
        assert!(tenants.closed().now_or_never().is_some());
    });
}

// DGC-023, D-248, with DGC-018: on four threads, a drain of two hundred groups
// behind four global slots. When the grace period ends, the groups' timers are
// woken one after the other, and the slots that the stopped work gives back
// start nothing in the groups whose timer has not run yet. Every job ends,
// the ceiling holds, and the controller closes
#[test]
fn a_drain_with_a_grace_period_and_a_ceiling_starts_nothing_late_on_four_threads() {
    const GROUPS: u32 = 200;
    const CEILING: usize = 4;
    let late = within(PATIENCE, || {
        threads(4).block_on(async {
            let mut late = Vec::new();
            for round in 0..5 {
                let clock = ManualClock::new();
                let tenants = DynamicGroupController::builder(a_second_of_grace::<u32>)
                    .idle_time_to_live(TTL)
                    .max_active_groups(GROUPS as usize)
                    .global_concurrency(CEILING)
                    .clock(clock.clone())
                    .build()
                    .unwrap();
                let events = record(&tenants);
                let meter = Meter::default();
                let jobs: Vec<_> = (0..GROUPS)
                    .map(|key| {
                        let meter = meter.clone();
                        let work = async move { meter.measure(forever()).await };
                        tenants.group(key).spawn(work)
                    })
                    .collect();
                let accepted = |event: &ControllerEvent| {
                    let started = matches!(event, ControllerEvent::JobStarted { .. });
                    started || matches!(event, ControllerEvent::JobQueued { .. })
                };
                while count(&events, accepted) < GROUPS as usize {
                    tokio::task::yield_now().await;
                }

                tenants.close(Shutdown::Drain);
                let end = clock.now() + SECOND;
                clock.advance(SECOND).await;
                for job in jobs {
                    assert!(matches!(job.await, Err(Error::Cancelled { .. })));
                }
                tenants.closed().await;
                let started_late = count(&events, |event| {
                    matches!(event, ControllerEvent::JobStarted { occurred_at, .. } if *occurred_at >= end)
                });
                if started_late > 0 {
                    late.push((round, started_late));
                }
                assert!(meter.peak() <= CEILING, "peak {}", meter.peak());
                assert_eq!(meter.current(), 0);
            }
            late
        })
    });
    assert!(late.is_empty(), "(round, jobs started late): {late:?}");
}
