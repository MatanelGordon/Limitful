//! DGC-026: a group adds nothing to admission. The queue, job option, shared
//! job and cancel-safety cases hold when the work goes through a group's child.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{convert::Infallible, future::Ready, pin::pin, time::Duration};

use common::{Held, Log, MS, hold_in, must_not_run, ok, record};
use futures::{future::join_all, poll};
use limitful::{
    AggregateExposure, CancelCause, CancelStage, CancellationToken, Controller, ControllerEvent,
    ControllerState, DynamicBuilder, DynamicGroup, DynamicGroupController, DynamicSnapshot, Error,
    GroupPolicy, GroupSnapshot, JobOptions, JobOutcome, ManualClock, Overflow, RateGroup, Run, Set,
    Shutdown, StartDeadline, ThroughputGroup, ThroughputStrategy, TimeoutStage,
};

const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);

type Key = &'static str;
type Tenants = DynamicGroupController<Key>;

/// A controller whose groups have one slot and the options `policy` adds, and
/// its group "acme".
fn acme(
    clock: &ManualClock,
    policy: impl Fn(RateGroup) -> RateGroup<Set> + Send + Sync + 'static,
) -> (Tenants, DynamicGroup<Key>) {
    let tenants = DynamicGroupController::builder(move |_: &Key| policy(GroupPolicy::rate(1)))
        .idle_time_to_live(TTL)
        .max_active_groups(4)
        .clock(clock.clone())
        .build()
        .unwrap();
    let group = tenants.group("acme");
    (tenants, group)
}

fn timed_out<T, E>(stage: TimeoutStage) -> Result<T, Error<E>> {
    Err(Error::TimedOut { stage })
}

fn cancelled<T, E>(stage: CancelStage) -> Result<T, Error<E>> {
    Err(Error::Cancelled { stage })
}

fn sizes(group: &DynamicGroup<Key>) -> (usize, usize, usize) {
    let now = group.snapshot();
    (now.in_flight, now.queued, now.waiting_for_queue)
}

// QA-001, QA-002, QA-003, QA-010: a child's queue takes jobs up to its bound,
// and by default refuses the next one at once
#[tokio::test]
async fn a_full_queue_refuses_by_default() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(2));
    let held = hold_in(&acme).await;
    let queued = [acme.spawn(ok()), tenants.group("acme").spawn(ok())];
    assert_eq!(sizes(&acme), (1, 2, 0));
    assert_eq!(acme.run(ok()).await, Err(Error::QueueFull));
    assert_eq!(tenants.run("acme", ok()).await, Err(Error::QueueFull));
    assert_eq!(sizes(&acme), (1, 2, 0));
    // The bound is the group's own: another key still has all of its room.
    tenants.run("globex", ok()).await.unwrap();
    held.finish(()).await;
    assert!(join_all(queued).await.iter().all(Result::is_ok));
}

// DGC-035 in place of QA-022: a child has no default bound, so zero is as valid
// as any other number the policy states
#[tokio::test]
async fn a_zero_length_queue_starts_or_refuses() {
    let (_tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(0));
    acme.run(ok()).await.unwrap();
    let held = hold_in(&acme).await;
    assert_eq!(acme.run(ok()).await, Err(Error::QueueFull));
    held.finish(()).await;
}

// QA-004, QA-005, QA-006: callers wait outside a full queue up to a bound, and
// get in as room appears
#[tokio::test]
async fn waiting_callers_are_bounded_and_get_in() {
    for max_queued in [0, 1] {
        let (_tenants, acme) = acme(&ManualClock::new(), move |group| {
            group
                .max_queued(max_queued)
                .overflow(Overflow::Wait { max_waiting: 2 })
        });
        let held = hold_in(&acme).await;
        let accepted: Vec<_> = (0..max_queued + 2).map(|_| acme.spawn(ok())).collect();
        assert_eq!(sizes(&acme), (1, max_queued, 2));
        assert_eq!(acme.run(ok()).await, Err(Error::WaitingRoomFull));
        held.finish(()).await;
        assert!(join_all(accepted).await.iter().all(Result::is_ok));
        assert_eq!(sizes(&acme), (0, 0, 0));
    }
}

// QA-020, and the Rust page: unbounded waiting takes any number of callers, the
// snapshot shows them, and a group with waiting callers is in use
#[tokio::test]
async fn unbounded_waiting_is_visible_and_keeps_the_group() {
    let clock = ManualClock::new();
    let tenants = DynamicGroupController::builder(|_: &Key| {
        GroupPolicy::rate(1)
            .max_queued(0)
            .overflow(Overflow::UnboundedWait)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .clock(clock.clone())
    .build()
    .unwrap();
    let acme = tenants.group("acme");
    let held = hold_in(&acme).await;
    let accepted: Vec<_> = (0..200).map(|_| acme.spawn(ok())).collect();
    assert_eq!(sizes(&acme), (1, 0, 200));
    clock.advance(TTL * 2).await;
    let full = Error::GroupCapacityReached {
        max_active_groups: 1,
    };
    assert_eq!(tenants.run("globex", must_not_run()).await, Err(full));
    held.finish(()).await;
    assert!(join_all(accepted).await.iter().all(Result::is_ok));
}

// QA-007: cancelling while waiting for room removes the caller for good
#[tokio::test]
async fn cancelling_outside_the_queue_is_final() {
    let (_tenants, acme) = acme(&ManualClock::new(), |group| {
        group
            .max_queued(0)
            .overflow(Overflow::Wait { max_waiting: 1 })
    });
    let held = hold_in(&acme).await;
    let token = CancellationToken::new();
    let options = JobOptions::new().cancellation(token.clone());
    let waiting = acme.spawn_with(options, must_not_run());
    assert_eq!(sizes(&acme), (1, 0, 1));
    token.cancel();
    assert_eq!(waiting.await, cancelled(CancelStage::PreAdmission));
    assert_eq!(sizes(&acme), (1, 0, 0));
    held.finish(()).await;
}

// QA-008, QA-012, QA-015: a queue wait expires exactly on time, and the job never runs
#[tokio::test]
async fn an_expired_queue_wait_removes_the_job() {
    let clock = ManualClock::new();
    let (tenants, acme) = acme(&clock, |group| {
        group.max_queued(5).queue_wait_timeout(SECOND)
    });
    let events = record(&tenants);
    let held = hold_in(&acme).await;
    let options = JobOptions::new().id("late");
    let mut queued = pin!(tenants.run_with("acme", options, must_not_run()));
    assert!(poll!(queued.as_mut()).is_pending());
    clock.advance(SECOND.saturating_sub(MS)).await;
    assert!(poll!(queued.as_mut()).is_pending());
    assert_eq!(sizes(&acme), (1, 1, 0));
    clock.advance(MS).await;
    // The caller's own timer has fired: its next poll has the engine decide.
    let outcome = poll!(queued.as_mut());
    assert_eq!(
        outcome,
        std::task::Poll::Ready(timed_out(TimeoutStage::QueueWait))
    );
    assert_eq!(sizes(&acme), (1, 0, 0), "removed, not only given up on");
    held.finish(()).await;
    acme.run(ok()).await.unwrap();
    let late: Vec<_> = events
        .outcomes()
        .into_iter()
        .filter(|(id, _)| id == "late")
        .collect();
    let expired = JobOutcome::TimedOut {
        stage: TimeoutStage::QueueWait,
    };
    assert_eq!(late, [("late".to_owned(), expired)]);
}

// QA-009, QA-011: a cancelled queued job never runs; older jobs are untouched
#[tokio::test]
async fn a_cancelled_queued_job_never_runs() {
    let (_tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(2));
    let held = hold_in(&acme).await;
    let kept = acme.spawn(ok());
    let removed = acme.spawn(must_not_run());
    removed.cancel();
    assert_eq!(removed.await, cancelled(CancelStage::Queued));
    held.finish(()).await;
    kept.await.unwrap();
}

// QA-014, QA-015: an execution timeout drops the work, then frees the slot
#[tokio::test]
async fn an_execution_timeout_drops_the_work() {
    struct Dropped(Log<&'static str>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.push("dropped");
        }
    }
    let clock = ManualClock::new();
    let (_tenants, acme) = acme(&clock, |group| {
        group.max_queued(5).execution_timeout(SECOND)
    });
    let log = Log::default();
    let guard = Dropped(log.clone());
    let mut job = pin!(acme.run(async move {
        let _guard = guard;
        std::future::pending::<Result<(), ()>>().await
    }));
    assert!(poll!(job.as_mut()).is_pending());
    clock.advance(SECOND).await;
    assert_eq!(job.await, timed_out(TimeoutStage::Execution));
    assert_eq!(log.all(), ["dropped"]);
    assert_eq!(sizes(&acme), (0, 0, 0));
}

// QA-015: the queue-wait clock stops once the job starts
#[tokio::test]
async fn the_queue_wait_clock_stops_at_the_start() {
    let clock = ManualClock::new();
    let (_tenants, acme) = acme(&clock, |group| {
        group.max_queued(5).queue_wait_timeout(SECOND)
    });
    let held = hold_in(&acme).await;
    clock.advance(SECOND * 10).await;
    held.finish(()).await;
}

// The shutdown half of QA-019: callers outside a child's queue were never
// admitted, so shutdown refuses them
#[tokio::test]
async fn shutdown_refuses_the_callers_outside_the_queue() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| {
        group
            .max_queued(0)
            .overflow(Overflow::Wait { max_waiting: 2 })
    });
    let held = hold_in(&acme).await;
    let waiting = acme.spawn(must_not_run());
    assert_eq!(sizes(&acme), (1, 0, 1));
    tenants.close(Shutdown::Drain);
    assert_eq!(waiting.await, Err(Error::Closed));
    held.finish(()).await;
    tenants.closed().await;
}

// A listener hears the first event of a submission only once the group exists,
// so it may submit work for the same key
#[tokio::test]
async fn a_listener_may_submit_to_the_new_group() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let outcomes = Log::default();
    let (inner, sink) = (tenants.clone(), outcomes.clone());
    tenants
        .subscribe(move |event| {
            let running = ControllerState::Running;
            if matches!(event, ControllerEvent::ControllerStateChanged { to, .. } if *to == running)
            {
                let queued = futures::executor::block_on(async {
                    let mut job = pin!(inner.run("acme", ok()));
                    poll!(job.as_mut()).is_ready()
                });
                sink.push((queued, inner.snapshot().active_groups));
            }
        })
        .detach();
    acme.run(ok()).await.unwrap();
    // The listener's job ran at once in the new group, ahead of the first one.
    assert_eq!(outcomes.all(), [(true, 1)]);
}

// QA-016: nothing enters a child's queue after shutdown begins
#[tokio::test]
async fn nothing_queues_after_shutdown() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let held = hold_in(&acme).await;
    tenants.close(Shutdown::Drain);
    assert_eq!(acme.run(ok()).await, Err(Error::Closed));
    assert_eq!(sizes(&acme), (1, 0, 0));
    held.finish(()).await;
    tenants.closed().await;
}

// QA-017: a slot and a cancellation that arrive together give one outcome
#[tokio::test]
async fn a_cancellation_racing_a_start_resolves_once() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let events = record(&tenants);
    let held = hold_in(&acme).await;
    let token = CancellationToken::new();
    let options = JobOptions::new().id("racer").cancellation(token.clone());
    let mut racer = pin!(acme.run_with(options, must_not_run()));
    assert!(poll!(racer.as_mut()).is_pending());
    token.cancel();
    held.finish(()).await; // frees the slot while the cancelled job is still queued
    assert_eq!(racer.await, cancelled(CancelStage::Queued));
    let outcomes = events.outcomes();
    assert_eq!(outcomes.iter().filter(|(id, _)| id == "racer").count(), 1);
}

// QA-021 as D-248 changed it: a caller's cancellation drops running work at once
#[tokio::test]
async fn cancelling_running_work_drops_it() {
    let (_tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let Held { job, .. } = hold_in(&acme).await;
    job.cancel();
    assert_eq!(job.await, cancelled(CancelStage::Executing));
    assert_eq!(sizes(&acme), (0, 0, 0));
}

// QA-023: with no execution timeout in the policy, running work is never timed out
#[tokio::test(start_paused = true)]
async fn work_is_not_timed_out_by_default() {
    let tenants = DynamicGroupController::builder(|_: &Key| GroupPolicy::rate(1).max_queued(1))
        .idle_time_to_live(TTL)
        .max_active_groups(1)
        .build()
        .unwrap();
    let year = SECOND * 60 * 60 * 24 * 365;
    let slept = tenants.run("acme", async {
        tokio::time::sleep(year).await;
        ok().await
    });
    assert_eq!(slept.await, Ok(()));
}

// A timeout needs a timer: outside a runtime the job is refused, not left untimed
#[test]
fn a_timeout_without_a_runtime_is_refused_not_ignored() {
    let (_tenants, acme) = acme(&ManualClock::new(), |group| {
        group.max_queued(1).queue_wait_timeout(SECOND)
    });
    let outcome = futures::executor::block_on(acme.run(ok()));
    assert!(matches!(outcome, Err(Error::InvalidJobOptions { .. })));
}

// JO-009, JO-010, JO-011, JO-012: priority orders a child's queue, never
// starves, and never outranks cancellation
#[tokio::test]
async fn priority_orders_a_groups_queue() {
    let (_tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(20));
    let held = hold_in(&acme).await;
    let order = Log::default();
    let submit = |name: usize, priority: i32| {
        let order = order.clone();
        acme.spawn_with(JobOptions::new().priority(priority), async move {
            order.push(name);
            ok().await
        })
    };
    let mut jobs = vec![submit(0, 0), submit(1, 0)];
    let urgent_but_cancelled = submit(99, 100);
    urgent_but_cancelled.cancel();
    jobs.extend((2..14).map(|name| submit(name, 1)));
    assert!(urgent_but_cancelled.await.is_err());
    held.finish(()).await;
    join_all(jobs).await;
    // Eight starts overtake the oldest job, then it runs; then eight more could.
    assert_eq!(order.all(), [2, 3, 4, 5, 6, 7, 8, 9, 0, 10, 11, 12, 13, 1]);
}

// JO-013, JO-014, JO-015, JO-017: a group's queries are honest, reserve nothing
// and create nothing
#[tokio::test]
async fn queries_reserve_and_create_nothing() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let options = JobOptions::new();
    // No child exists yet: the answer is the one a new group would give.
    assert!(acme.can_start_now(&options) && acme.can_start_now(&options));
    let now = acme.estimated_start_at(&options).unwrap();
    assert_eq!(now.starts_in(), Duration::ZERO);
    assert_eq!(tenants.snapshot().active_groups, 0);
    assert!(!acme.can_start_now(&JobOptions::new().cost(1)));

    let held = hold_in(&acme).await;
    assert!(!acme.can_start_now(&options));
    assert_eq!(acme.estimated_start_at(&options), None);
    assert!(tenants.group("globex").can_start_now(&options));
    held.finish(()).await;
    assert!(acme.can_start_now(&options));

    tenants.close(Shutdown::Drain);
    assert!(!acme.can_start_now(&options));
    assert!(!tenants.group("globex").can_start_now(&options));
}

// JO-013, JO-016: a query for a key without a child follows that key's policy
// and the room left for groups, and still creates nothing
#[tokio::test]
async fn queries_for_a_new_key_follow_its_policy() {
    let clock = ManualClock::new();
    let tenants = DynamicGroupController::builder(|key: &Key| -> GroupPolicy {
        match *key {
            "stranger" => GroupPolicy::reject(),
            "broken" => GroupPolicy::rate(0).max_queued(1).into(),
            "empty" => {
                let bucket = ThroughputStrategy::token_bucket(2, limitful::Start::Empty);
                GroupPolicy::throughput(2, SECOND, bucket)
                    .max_queued(1)
                    .into()
            }
            _ => GroupPolicy::rate(1).max_queued(1).into(),
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .clock(clock.clone())
    .build()
    .unwrap();
    let options = JobOptions::new();
    let wait = |key: Key| {
        let estimate = tenants.group(key).estimated_start_at(&options);
        estimate.map(|estimate| estimate.starts_in())
    };
    assert_eq!(wait("acme"), Some(Duration::ZERO));
    assert_eq!(wait("stranger"), None);
    assert_eq!(wait("broken"), None);
    assert_eq!(wait("empty"), Some(SECOND / 2), "the first token");
    assert_eq!(tenants.snapshot().active_groups, 0);

    // The only group slot is taken by a group in use, so a new key cannot start.
    let held = hold_in(&tenants.group("acme")).await;
    assert_eq!(wait("globex"), None);
    held.finish(()).await;
    clock.advance(TTL).await;
    assert_eq!(wait("globex"), Some(Duration::ZERO), "acme can make room");
    assert_eq!(tenants.snapshot().evictions, 0, "a query evicts nobody");
}

// JO-019, JO-020: a deadline is never rejected on a guess, and never starts late
#[tokio::test]
async fn an_expired_deadline_never_starts() {
    let clock = ManualClock::new();
    let (_tenants, acme) = acme(&clock, |group| group.max_queued(5));
    let held = hold_in(&acme).await;
    let options = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let mut late = pin!(acme.run_with(options.clone(), must_not_run()));
    assert!(poll!(late.as_mut()).is_pending());
    clock.advance(SECOND.saturating_sub(MS)).await;
    assert!(poll!(late.as_mut()).is_pending());
    clock.advance(MS).await;
    assert_eq!(late.await, timed_out(TimeoutStage::QueueWait));
    held.finish(()).await;
    acme.run_with(options, ok()).await.unwrap(); // `within` restarts per submission
}

// JO-018: a throughput child refuses a deadline it provably cannot meet
#[tokio::test]
async fn a_throughput_group_refuses_an_unreachable_deadline() {
    let clock = ManualClock::new();
    let tenants = DynamicGroupController::builder(|_: &Key| {
        GroupPolicy::throughput(1, SECOND, ThroughputStrategy::FixedWindow).max_queued(5)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .clock(clock.clone())
    .build()
    .unwrap();
    tenants.run("acme", ok()).await.unwrap();
    let soon = JobOptions::new().deadline(StartDeadline::within(SECOND / 2));
    let hopeless = tenants.run_with("acme", soon, must_not_run());
    assert_eq!(hopeless.await, Err(Error::DeadlineUnreachable));
}

// JO-021, JO-022: a token that fired before submission is an announced
// cancellation, and a detached job takes the same path as an awaited one
#[tokio::test]
async fn cancelled_and_detached_jobs_take_the_same_path() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let events = record(&tenants);
    let token = CancellationToken::new();
    token.cancel();
    let options = JobOptions::new().id("gone").cancellation(token);
    let gone = acme.run_with(options, must_not_run());
    assert_eq!(gone.await, cancelled(CancelStage::PreAdmission));

    let (done, finished) = tokio::sync::oneshot::channel();
    acme.spawn_with(JobOptions::new().id("detached"), async move {
        let _ = done.send(());
        ok().await
    })
    .detach();
    finished.await.unwrap();
    tenants.close(Shutdown::Drain);
    tenants.closed().await;
    let by_caller = JobOutcome::Cancelled {
        stage: CancelStage::PreAdmission,
        cause: CancelCause::Caller,
    };
    let expected = [
        ("gone".to_owned(), by_caller),
        ("detached".to_owned(), JobOutcome::Succeeded),
    ];
    assert_eq!(events.outcomes(), expected);
}

// JO-029, JO-030: a queued duplicate is refused by key within its group only
#[tokio::test]
async fn queued_duplicates_are_refused_per_group() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let fetch = |group: &DynamicGroup<Key>| {
        group
            .wrap(|_: u32| ok())
            .name("fetch")
            .deduplicate_by(ToString::to_string)
    };
    let (in_acme, in_globex) = (fetch(&acme), fetch(&tenants.group("globex")));
    let held = hold_in(&acme).await;
    let other = hold_in(&tenants.group("globex")).await;

    let first = in_acme.spawn(7);
    let duplicate = Error::AlreadyQueued {
        key: "7".to_owned(),
    };
    assert_eq!(in_acme.call(7).await, Err(duplicate));
    let elsewhere = in_globex.spawn(7); // the same key in another group is another job
    let different = in_acme.spawn(8);
    held.finish(()).await;
    other.finish(()).await;
    for job in [first, elsewhere, different] {
        job.await.unwrap();
    }
    in_acme.call(7).await.unwrap(); // nothing is queued under the key any more
}

// JO-031, JO-033, JO-036: identical calls through a group share one job of
// that group's child, and the event names the group
#[tokio::test]
async fn identical_calls_share_one_job_of_the_group() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let events = record(&tenants);
    let runs = Log::default();
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let load = acme
        .wrap({
            let (runs, gate) = (runs.clone(), gate.clone());
            move |n: u32| {
                let (runs, gate) = (runs.clone(), gate.clone());
                async move {
                    runs.push(n);
                    gate.acquire().await.unwrap().forget();
                    Ok::<_, Infallible>(n * 10)
                }
            }
        })
        .name("load")
        .share_job_by(ToString::to_string);

    let calls = (0..4).map(|n| load.call_with(7, JobOptions::new().id(format!("caller-{n}"))));
    let mut calls = pin!(join_all(calls));
    assert!(poll!(calls.as_mut()).is_pending());
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(sizes(&acme), (1, 0, 0));
    gate.add_permits(2);
    assert_eq!(calls.await, vec![Ok(70); 4]);
    assert_eq!(runs.all(), [7]);
    let joined: Vec<_> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            ControllerEvent::CallCoalesced {
                group,
                job_id,
                caller_id,
                ..
            } => Some((group, job_id.to_string(), caller_id.to_string())),
            _ => None,
        })
        .collect();
    let expected: Vec<_> = (1..4)
        .map(|n| {
            (
                Some("acme".into()),
                "caller-0".to_owned(),
                format!("caller-{n}"),
            )
        })
        .collect();
    assert_eq!(joined, expected);
    assert_eq!(load.call(7).await, Ok(70)); // nothing is cached
    assert_eq!(runs.all(), [7, 7]);

    let priced = load.call_with(7, JobOptions::new().cost(2)).await;
    assert!(matches!(priced, Err(Error::InvalidJobOptions { .. })));
}

// Cancel safety: a `Run` that was never polled submitted nothing, so it created no group
#[tokio::test]
async fn an_unpolled_run_creates_no_group() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let events = record(&tenants);
    drop(tenants.run("acme", ok()));
    drop(acme.run(ok()));
    drop(acme.wrap(|()| ok()).call(()));
    assert!(events.all().is_empty());
    assert_eq!(tenants.snapshot().active_groups, 0);
}

// Cancel safety: a `Run` dropped while waiting, queued or running leaves its
// group empty, and so evictable
#[tokio::test]
async fn a_dropped_run_leaves_its_group_empty() {
    let clock = ManualClock::new();
    let tenants = DynamicGroupController::builder(|_: &Key| {
        GroupPolicy::rate(1)
            .max_queued(1)
            .overflow(Overflow::Wait { max_waiting: 1 })
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .clock(clock.clone())
    .build()
    .unwrap();
    let events = record(&tenants);
    let acme = tenants.group("acme");
    let dropped = Log::default();
    let mut running = Box::pin(acme.run({
        let dropped = dropped.clone();
        async move {
            let _guard = OnDrop(move || dropped.push("work"));
            std::future::pending::<Result<(), Infallible>>().await
        }
    }));
    let mut queued = Box::pin(acme.run(ok()));
    let mut waiting = Box::pin(tenants.run("acme", ok()));
    assert!(poll!(running.as_mut()).is_pending());
    for job in [&mut queued, &mut waiting] {
        assert!(poll!(job.as_mut()).is_pending());
    }
    assert_eq!(sizes(&acme), (1, 1, 1));

    drop(waiting);
    drop(queued);
    assert_eq!(sizes(&acme), (1, 0, 0));
    drop(running);
    assert_eq!(dropped.all(), ["work"]);
    assert_eq!(sizes(&acme), (0, 0, 0));
    let stages: Vec<_> = events
        .outcomes()
        .into_iter()
        .map(|(_, outcome)| outcome)
        .collect();
    let by_caller = |stage| JobOutcome::Cancelled {
        stage,
        cause: CancelCause::Caller,
    };
    let expected = [
        by_caller(CancelStage::PreAdmission),
        by_caller(CancelStage::Queued),
        by_caller(CancelStage::Executing),
    ];
    assert_eq!(stages, expected);

    clock.advance(TTL).await;
    tenants.run("globex", ok()).await.unwrap();
    assert_eq!(tenants.snapshot().evictions, 1);
}

struct OnDrop<F: FnMut()>(F);
impl<F: FnMut()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

// Cancel safety: dropping `closed()` stops the wait, not the shutdown
#[tokio::test]
async fn dropping_closed_does_not_stop_the_shutdown() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let held = hold_in(&acme).await;
    tenants.close(Shutdown::Drain);
    {
        let mut closed = pin!(tenants.closed());
        assert!(poll!(closed.as_mut()).is_pending());
    }
    held.finish(()).await;
    tenants.clone().closed().await;
    tenants.closed().await; // and it resolves for everyone, as often as asked
}

// A listener may call back into the controller, and may panic
#[tokio::test]
async fn listeners_may_reenter_and_panic() {
    let (tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    let seen = Log::default();
    let (inner, sink) = (tenants.clone(), seen.clone());
    let _reentrant = tenants.subscribe(move |event| {
        if let ControllerEvent::GroupCreated { group, .. } = event {
            sink.push((group.clone(), inner.snapshot().active_groups));
            let _ = inner.group("acme").snapshot();
        }
    });
    tenants
        .subscribe(|_| panic!("a listener's own bug"))
        .detach();
    acme.run(ok()).await.unwrap();
    tenants.run("globex", ok()).await.unwrap();
    assert_eq!(
        seen.all(),
        [("acme".to_owned(), 1), ("globex".to_owned(), 2)]
    );
    assert!(tenants.snapshot().listener_panics >= 4);
    assert_eq!(
        acme.snapshot().listener_panics,
        tenants.snapshot().listener_panics
    );
}

#[test]
fn public_types_are_send_and_sync() {
    fn both<T: Send + Sync>() {}
    fn send<T: Send>() {}
    fn any_controller<C: Controller>() {}
    both::<Tenants>();
    both::<DynamicGroup<Key>>();
    both::<DynamicBuilder<Key>>();
    both::<DynamicBuilder<String, Set, Set>>();
    both::<GroupPolicy>();
    both::<RateGroup>();
    both::<ThroughputGroup<Set>>();
    both::<DynamicSnapshot>();
    both::<GroupSnapshot>();
    both::<AggregateExposure>();
    send::<Run<Ready<Result<(), ()>>>>();
    any_controller::<DynamicGroup<String>>();
}

// RS-018: a group handle is a `Controller`, so generic code takes it
#[tokio::test]
async fn a_group_handle_is_a_controller() {
    async fn through<C: Controller>(limit: &C) -> Result<u8, Error<Infallible>> {
        limit.run(async { Ok(1) }).await
    }
    let (_tenants, acme) = acme(&ManualClock::new(), |group| group.max_queued(5));
    assert_eq!(through(&acme).await, Ok(1));
    assert_eq!(through(&acme.clone()).await, Ok(1));
}
