//! JO and ER: what a caller may ask for, and what comes back.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    error::Error as _,
    panic::AssertUnwindSafe,
    pin::pin,
    sync::Arc,
    time::Duration,
};

use common::{Log, MS, Meter, hold, must_not_run, ok, record, settle};
use futures::{FutureExt, future::join_all, poll};
use limitful::{
    CancelCause, CancelStage, CancellationToken, ControllerEvent, Error, JobId, JobOptions,
    JobOutcome, ManualClock, Overflow, RateController, RejectReason, Shutdown, StartDeadline,
    ThroughputController, ThroughputStrategy, TimeoutStage,
};
use tokio::sync::{Barrier, Semaphore, oneshot};

const SECOND: Duration = Duration::from_secs(1);

fn one_slot() -> RateController {
    RateController::builder(1).build().unwrap()
}

// JO-002, JO-003, JO-004: options are independent; an id is only a label, and a
// missing one is generated and consistent across a job's events
#[tokio::test]
async fn ids_correlate_and_do_not_deduplicate() {
    let limit = one_slot();
    let events = record(&limit);
    let held = hold(&limit).await;
    let twins = [(); 2].map(|()| limit.spawn_with(JobOptions::new().id("twin"), ok()));
    held.finish(()).await;
    assert!(join_all(twins).await.iter().all(Result::is_ok));
    limit
        .run_with(JobOptions::new().priority(3), ok())
        .await
        .unwrap();
    let ids: Vec<_> = events.outcomes().into_iter().map(|(id, _)| id).collect();
    assert_eq!(ids[1..3], ["twin", "twin"]);
    let started = events.all().into_iter().any(
        |event| matches!(event, ControllerEvent::JobStarted { job_id, .. } if job_id.to_string() == ids[3]),
    );
    assert!(
        started,
        "the generated id names the same job in every event"
    );
}

// JO-004: a generated id is an id like any other: it is equal to its own text,
// and ids are equal exactly when their text is
#[tokio::test]
async fn a_generated_id_survives_text() {
    let limit = one_slot();
    let events = record(&limit);
    limit.run(ok()).await.unwrap();
    let generated = events.all().into_iter().find_map(|event| match event {
        ControllerEvent::JobStarted { job_id, .. } => Some(job_id),
        _ => None,
    });
    let id = generated.unwrap();
    let text = id.to_string();
    assert!(text.starts_with("job-"), "{text}");
    assert_eq!(JobId::from(text.clone()), id);
    assert_eq!(JobId::from(text.as_str()), id);
    assert_eq!(
        format!("{:?}", JobId::from(text.as_str())),
        format!("{id:?}")
    );
    let both = HashSet::from([id.clone(), JobId::from(text.clone())]);
    assert_eq!(both.len(), 1, "equal ids must hash alike");

    let number = text.trim_start_matches("job-");
    for other in [
        format!("job-0{number}"),
        format!("job-+{number}"),
        "job-".to_owned(),
    ] {
        assert_ne!(JobId::from(other.clone()), id, "{other}");
        assert_eq!(JobId::from(other.clone()).to_string(), other);
    }
    assert_eq!(
        JobId::from("report-42"),
        JobId::from(String::from("report-42"))
    );
    assert_ne!(JobId::from("report-42"), JobId::from("report-43"));
    let huge = "job-99999999999999999999999999";
    assert_eq!(JobId::from(huge).to_string(), huge);
}

// JO-008: a rate limit refuses any explicit cost instead of ignoring it
#[tokio::test]
async fn a_cost_is_refused() {
    let limit = one_slot();
    for cost in [0, 1, 7] {
        let refused = limit.run_with(JobOptions::new().cost(cost), ok()).await;
        assert!(
            matches!(refused, Err(Error::InvalidJobOptions { .. })),
            "cost {cost}"
        );
    }
}

// JO-009, JO-010, JO-011, JO-012: priority orders the queue, never starves, and
// never outranks cancellation
#[tokio::test]
async fn priority_orders_queued_work_only() {
    let limit = one_slot();
    let held = hold(&limit).await;
    let order = Log::default();
    let submit = |name: usize, priority: i32| {
        let order = order.clone();
        limit.spawn_with(JobOptions::new().priority(priority), async move {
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

// JO-009: priority changes the order and nothing else; the ceiling holds
// whatever priorities arrive
#[tokio::test]
async fn priority_never_exceeds_the_ceiling() {
    let limit = RateController::builder(2).build().unwrap();
    let (meter, pair) = (Meter::default(), Arc::new(Barrier::new(2)));
    let held = [hold(&limit).await, hold(&limit).await];
    let jobs: Vec<_> = (0..20)
        .map(|n| {
            let (meter, pair) = (meter.clone(), Arc::clone(&pair));
            let urgent = JobOptions::new().priority(n % 5 * 1_000);
            limit.spawn_with(urgent, async move {
                // Opens only when two jobs really run together.
                meter.measure(pair.wait()).await;
                ok().await
            })
        })
        .collect();
    assert_eq!(limit.snapshot().in_flight, 2);
    assert_eq!(meter.peak(), 0, "an urgent job overtook the ceiling");
    for held in held {
        held.finish(()).await;
    }
    let done = tokio::time::timeout(SECOND, join_all(jobs)).await.unwrap();
    assert!(done.iter().all(Result::is_ok));
    assert_eq!(meter.peak(), 2);
}

// JO-011: low priority work is not starved when its callers are impatient. A
// caller that gives up does not reset the count of starts that overtook the rest
#[tokio::test]
async fn impatient_low_priority_callers_are_not_starved() {
    let limit = one_slot();
    let (step, order) = (Arc::new(Semaphore::new(0)), Log::default());
    let submit = |name: &'static str, priority: i32, token: CancellationToken| {
        let (step, order) = (Arc::clone(&step), order.clone());
        let options = JobOptions::new().priority(priority).cancellation(token);
        limit.spawn_with(options, async move {
            order.push(name);
            step.acquire().await.unwrap().forget();
            ok().await
        })
    };
    let never = CancellationToken::new();
    let mut jobs = vec![submit("high", 1, never.clone())];
    let mut low = VecDeque::new();
    // One low and one high priority job arrive per start. Each low priority
    // caller leaves after 12 starts, all of which overtook its job.
    for _ in 0..200 {
        let token = CancellationToken::new();
        jobs.push(submit("low", 0, token.clone()));
        jobs.push(submit("high", 1, never.clone()));
        low.push_back(token);
        step.add_permits(1);
        settle().await;
        if low.len() == 12 {
            low.pop_front().unwrap().cancel();
            settle().await;
        }
    }
    let starts = order.all();
    let lows = starts.iter().filter(|name| **name == "low").count();
    // Every ninth start goes to the oldest job, which is of low priority.
    assert!(lows >= 20, "{lows} low priority starts in {}", starts.len());
    limit.close(Shutdown::CancelPending);
    join_all(jobs).await;
}

// JO-013, JO-014, JO-015, JO-017: queries are honest, free and not a reservation
#[tokio::test]
async fn queries_reserve_nothing() {
    let limit = one_slot();
    let options = JobOptions::new();
    assert!(limit.can_start_now(&options) && limit.can_start_now(&options));
    // Two callers were told yes. Both submit, and the ceiling still holds.
    let both = [limit.spawn(ok()), limit.spawn(ok())];
    let now = limit.snapshot();
    assert_eq!((now.in_flight, now.queued), (1, 1));
    assert!(join_all(both).await.iter().all(Result::is_ok));
    let limit = one_slot();
    let now = limit.estimated_start_at(&options).unwrap();
    assert_eq!(now.starts_in(), Duration::ZERO);
    assert_eq!(limit.snapshot().state, limitful::ControllerState::Created);
    let held = hold(&limit).await;
    assert!(!limit.can_start_now(&options));
    assert_eq!(
        limit.estimated_start_at(&options),
        None,
        "nobody knows when a slot frees"
    );
    held.finish(()).await;
    assert!(!limit.can_start_now(&JobOptions::new().cost(1)));
}

// JO-019, JO-020: a deadline is never rejected on a guess, and never starts late
#[tokio::test]
async fn an_expired_deadline_never_starts() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let options = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let mut late = pin!(limit.run_with(options.clone(), must_not_run()));
    assert!(poll!(late.as_mut()).is_pending());
    clock.advance(SECOND.saturating_sub(MS)).await;
    assert!(poll!(late.as_mut()).is_pending());
    clock.advance(MS).await;
    assert_eq!(
        late.await,
        Err(Error::TimedOut {
            stage: TimeoutStage::QueueWait
        })
    );
    held.finish(()).await;
    limit.run_with(options, ok()).await.unwrap(); // `within` restarts per submission
    let passed =
        JobOptions::new().deadline(StartDeadline::at(limitful::Clock::now(&clock) - SECOND));
    assert_eq!(
        limit.run_with(passed, ok()).await,
        Err(Error::DeadlineUnreachable)
    );
}

// JO-020 outside the queue: the caller's deadline is a queue-wait limit wherever
// the job waits (D-115), and the controller's own limit keeps its stage
#[tokio::test]
async fn a_deadline_outside_the_queue_is_a_queue_wait_timeout() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::UnboundedWait)
        .pre_admission_timeout(SECOND * 5)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let deadline = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let late = limit.spawn_with(deadline, must_not_run());
    let patient = limit.spawn(must_not_run());
    assert_eq!(limit.snapshot().waiting_for_queue, 2);
    clock.advance(SECOND).await;
    let timed_out = |stage| Err(Error::TimedOut { stage });
    assert_eq!(late.await, timed_out(TimeoutStage::QueueWait));
    clock.advance(SECOND * 4).await;
    assert_eq!(patient.await, timed_out(TimeoutStage::PreAdmission));
    held.finish(()).await;
}

// JO-013: a job whose deadline has passed or whose token has fired would be
// refused, so it cannot start now; the estimate is about the controller alone
#[tokio::test]
async fn a_job_that_would_be_refused_cannot_start_now() {
    let limit = one_slot();
    let now = tokio::time::Instant::now();
    let at = |instant| JobOptions::new().deadline(StartDeadline::at(instant));
    assert!(!limit.can_start_now(&at(now - SECOND)));
    assert!(limit.can_start_now(&at(now + SECOND * 3600)));
    let at_once = JobOptions::new().deadline(StartDeadline::within(Duration::ZERO));
    assert!(limit.can_start_now(&at_once));
    let token = CancellationToken::new();
    let cancellable = JobOptions::new().cancellation(token.clone());
    assert!(limit.can_start_now(&cancellable));
    token.cancel();
    assert!(!limit.can_start_now(&cancellable));
    let estimate = limit.estimated_start_at(&at(now - SECOND)).unwrap();
    assert_eq!(estimate.starts_in(), Duration::ZERO);
}

// JO-021: every submission gets exactly one outcome and exactly one terminal
// event, whichever way it ends: a job that was accepted finishes once, and a
// job that was refused is rejected once
#[tokio::test]
async fn every_submission_has_exactly_one_outcome() {
    #[allow(clippy::unused_async)]
    async fn boom() -> Result<(), &'static str> {
        panic!("boom")
    }
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .max_queued(3)
        .queue_wait_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&limit);
    let id = |id: &str| JobOptions::new().id(id);
    let (release, gate) = oneshot::channel::<()>();
    let held = limit.spawn_with(id("held"), async move {
        let _ = gate.await;
        Ok::<_, &str>(())
    });
    let timed_out = limit.spawn_with(id("timed-out"), must_not_run());
    clock.advance(SECOND / 2).await;
    let cancelled = limit.spawn_with(id("cancelled"), must_not_run());
    let succeeds = limit.spawn_with(id("succeeds"), ok());
    let overflow = limit.run_with(id("overflow"), must_not_run()).await;
    assert_eq!(overflow, Err(Error::QueueFull));
    let invalid = limit.run_with(id("invalid").cost(1), must_not_run()).await;
    assert!(matches!(invalid, Err(Error::InvalidJobOptions { .. })));
    let fired = CancellationToken::new();
    fired.cancel();
    let never_entered = id("already-cancelled").cancellation(fired);
    let stage = CancelStage::PreAdmission;
    let already_cancelled = Err(Error::Cancelled { stage });
    assert_eq!(
        limit.run_with(never_entered, must_not_run()).await,
        already_cancelled
    );
    cancelled.cancel();
    let stage = CancelStage::Queued;
    assert_eq!(cancelled.await, Err(Error::Cancelled { stage }));
    clock.advance(SECOND / 2).await;
    let waited = TimeoutStage::QueueWait;
    assert_eq!(timed_out.await, Err(Error::TimedOut { stage: waited }));
    let fails = limit.spawn_with(id("fails"), async { Err::<(), _>("down") });
    let panics = limit.spawn_with(id("panics"), boom());
    release.send(()).unwrap();
    held.await.unwrap();
    succeeds.await.unwrap();
    assert_eq!(fails.await, Err(Error::Task("down")));
    assert!(tokio::spawn(panics).await.unwrap_err().is_panic());
    limit.close(Shutdown::Drain);
    assert_eq!(
        limit.run_with(id("shut-out"), must_not_run()).await,
        Err(Error::Closed)
    );
    limit.closed().await;

    let mut endings: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for event in events.all() {
        let (job_id, ending) = match event {
            ControllerEvent::JobFinished {
                job_id, outcome, ..
            } => (job_id, format!("{outcome:?}")),
            ControllerEvent::JobRejected { job_id, reason, .. } => (job_id, format!("{reason:?}")),
            _ => continue,
        };
        endings.entry(job_id.to_string()).or_default().push(ending);
    }
    let cause = CancelCause::Caller;
    let outside = CancelStage::PreAdmission;
    let finished = |outcome: JobOutcome| vec![format!("{outcome:?}")];
    let rejected = |reason: RejectReason| vec![format!("{reason:?}")];
    let expected = BTreeMap::from([
        ("held".to_owned(), finished(JobOutcome::Succeeded)),
        (
            "timed-out".to_owned(),
            finished(JobOutcome::TimedOut { stage: waited }),
        ),
        (
            "cancelled".to_owned(),
            finished(JobOutcome::Cancelled { stage, cause }),
        ),
        ("succeeds".to_owned(), finished(JobOutcome::Succeeded)),
        ("overflow".to_owned(), rejected(RejectReason::QueueFull)),
        (
            "invalid".to_owned(),
            rejected(RejectReason::InvalidJobOptions),
        ),
        ("already-cancelled".to_owned(), {
            let stage = outside;
            finished(JobOutcome::Cancelled { stage, cause })
        }),
        ("fails".to_owned(), finished(JobOutcome::Failed)),
        ("panics".to_owned(), finished(JobOutcome::Panicked)),
        ("shut-out".to_owned(), rejected(RejectReason::Closed)),
    ]);
    assert_eq!(endings, expected);
}

// JO-022: a detached job takes the same path as an awaited one
#[tokio::test]
async fn a_detached_job_still_runs() {
    let limit = one_slot();
    let held = hold(&limit).await;
    let done = Log::default();
    let sink = done.clone();
    limit
        .spawn(async move {
            sink.push(());
            ok().await
        })
        .detach();
    held.finish(()).await;
    limit.close(limitful::Shutdown::Drain);
    limit.closed().await;
    assert_eq!(done.all().len(), 1);
}

// JO-029, JO-030: a queued duplicate is refused by key and name, and never attached
#[tokio::test]
async fn queued_duplicates_are_refused() {
    let limit = one_slot();
    let wrap = |name: &'static str| {
        limit
            .wrap(|n: u32| async move { Ok::<_, ()>(n) })
            .name(name)
            .deduplicate_by(u32::to_string)
    };
    let (charge, same_name, refund) = (wrap("charge"), wrap("charge"), wrap("refund"));
    let held = hold(&limit).await;
    let first = charge.spawn(7);
    let twin = Err(Error::AlreadyQueued { key: "7".into() });
    assert_eq!(charge.call(7).await, twin);
    assert_eq!(same_name.call(7).await, twin);
    let others = [charge.spawn(8), refund.spawn(7)];
    held.finish(()).await;
    assert_eq!(first.await, Ok(7));
    assert!(join_all(others).await.iter().all(Result::is_ok));
    assert_eq!(
        charge.call(7).await,
        Ok(7),
        "the key is free once the job starts"
    );
}

// JO-029, JO-030, R02-1: keys belong to a wrapper. Two wrappers that were given
// no name do not refuse each other's jobs; a wrapper shares its keys with its
// clones, and with the wrappers that carry the same name
#[tokio::test]
async fn unnamed_wrappers_do_not_share_keys() {
    let limit = one_slot();
    let keyed = |label: &'static str| {
        limit
            .wrap(move |order: u32| async move { Ok::<_, ()>((label, order)) })
            .deduplicate_by(u32::to_string)
    };
    let (charge, refund) = (keyed("charged"), keyed("refunded"));
    let held = hold(&limit).await;
    let charged = charge.spawn(7);
    // Another function's job with the same key is not a duplicate.
    let refunded = refund.spawn(7);
    let twin = Err(Error::AlreadyQueued { key: "7".into() });
    // The wrapper's own duplicates are, also through a clone.
    assert_eq!(charge.call(7).await, twin);
    assert_eq!(charge.clone().call(7).await, twin);
    assert_eq!(refund.clone().call(7).await, twin);

    // A name given after the key function counts, and joins the wrappers of that name.
    let named = keyed("named").name("charge");
    let same_name = limit
        .wrap(|order: u32| async move { Ok::<_, ()>(("named", order)) })
        .name("charge")
        .deduplicate_by(u32::to_string);
    let first_named = named.spawn(7);
    assert_eq!(same_name.call(7).await, twin);
    // A name is not a key of the unnamed: "charge" and the unnamed wrapper are apart.
    held.finish(()).await;
    assert_eq!(charged.await, Ok(("charged", 7)));
    assert_eq!(refunded.await, Ok(("refunded", 7)));
    assert_eq!(first_named.await, Ok(("named", 7)));
}

// JO-029 with D-037: a cancelled twin will never run, so it does not block its
// key, even if its own task has not noticed the cancellation yet
#[tokio::test]
async fn a_cancelled_twin_does_not_block_its_key() {
    let limit = one_slot();
    let charge = limit
        .wrap(|n: u32| async move { Ok::<_, ()>(n) })
        .deduplicate_by(u32::to_string);
    let held = hold(&limit).await;
    let ahead = limit.spawn(ok()); // keeps the twin from the head of the queue
    let first = charge.spawn(7);
    first.cancel();
    let second = charge.spawn(7);
    assert_eq!(limit.snapshot().queued, 2);
    held.finish(()).await;
    let stage = CancelStage::Queued;
    assert_eq!(first.await, Err(Error::Cancelled { stage }));
    assert_eq!(second.await, Ok(7));
    ahead.await.unwrap();
}

// JO-001: a job needs no options: every way to submit works with the function
// alone, and is the same job as one submitted with empty options
#[tokio::test]
async fn a_job_needs_no_options() {
    let limit = one_slot();
    let events = record(&limit);
    let double = limit.wrap(|n: u32| async move { Ok::<_, &str>(n * 2) });
    limit.run(ok()).await.unwrap();
    limit.spawn(ok()).await.unwrap();
    assert_eq!(double.call(2).await, Ok(4));
    assert_eq!(double.spawn(3).await, Ok(6));
    limit.run_with(JobOptions::new(), ok()).await.unwrap();
    limit.run_with(JobOptions::default(), ok()).await.unwrap();
    let outcomes = events.outcomes();
    assert_eq!(outcomes.len(), 6);
    assert!(
        outcomes
            .iter()
            .all(|(_, outcome)| *outcome == JobOutcome::Succeeded)
    );
}

// JO-005: options are read once, at submission. A `within` deadline counts from
// the submission of each job that carries it, and a priority is the one the job
// was submitted with
#[tokio::test]
async fn options_are_read_once_at_submission() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let soon = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let first = limit.spawn_with(soon.clone(), must_not_run());
    clock.advance(SECOND * 6 / 10).await;
    let second = limit.spawn_with(soon, must_not_run());
    clock.advance(SECOND * 4 / 10).await;
    let stage = TimeoutStage::QueueWait;
    assert!(first.is_finished() && !second.is_finished());
    assert_eq!(first.await, Err(Error::TimedOut { stage }));
    clock.advance(SECOND * 6 / 10).await;
    assert_eq!(second.await, Err(Error::TimedOut { stage }));

    // The order was decided when each job was submitted.
    let order = Log::default();
    let submit = |priority: i32| {
        let order = order.clone();
        limit.spawn_with(JobOptions::new().priority(priority), async move {
            order.push(priority);
            ok().await
        })
    };
    let jobs = [submit(1), submit(3), submit(2)];
    held.finish(()).await;
    join_all(jobs).await;
    assert_eq!(order.all(), [3, 2, 1]);
}

// JO-006, JO-007: a cost that is zero, or that no amount of waiting can pay,
// is refused at submission and announced; it never enters the queue
#[tokio::test(start_paused = true)]
async fn an_impossible_cost_fails_at_submission() {
    let pace = ThroughputController::builder(5, SECOND, ThroughputStrategy::FixedWindow)
        .build()
        .unwrap();
    let events = record(&pace);
    for cost in [0, 6, u32::MAX] {
        let refused = pace
            .run_with(JobOptions::new().cost(cost), must_not_run())
            .await;
        let Err(Error::InvalidJobOptions { reason }) = &refused else {
            panic!("cost {cost} was not refused: {refused:?}");
        };
        assert!(reason.contains("cost"), "{reason}");
        assert!(refused.unwrap_err().is_rejection());
    }
    let snapshot = pace.snapshot();
    assert_eq!((snapshot.queued, snapshot.totals.rejected), (0, 3));
    assert_eq!(snapshot.credits_available, 5, "a refusal spends nothing");
    let reasons: Vec<_> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            ControllerEvent::JobRejected { reason, .. } => Some(reason),
            _ => None,
        })
        .collect();
    assert_eq!(reasons, [RejectReason::InvalidJobOptions; 3]);
    // The largest cost that can ever be paid is accepted.
    pace.run_with(JobOptions::new().cost(5), ok())
        .await
        .unwrap();
}

// JO-027, JO-028: a snapshot shows how full the controller is (running, queued,
// waiting for room, and the credits a cost is paid from), and reading it
// reserves nothing
#[tokio::test(start_paused = true)]
async fn a_snapshot_shows_saturation_and_reserves_nothing() {
    let limit = RateController::builder(1)
        .max_queued(1)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let queued = limit.spawn(ok());
    let waiting = limit.spawn(ok());
    for _ in 0..3 {
        let now = limit.snapshot();
        let seen = (now.in_flight, now.queued, now.waiting_for_queue);
        assert_eq!(seen, (1, 1, 1));
        assert_eq!((now.concurrency, now.effective_concurrency), (1, 1));
    }
    // Looking did not take the place of the caller who is told that all is full.
    assert_eq!(limit.run(must_not_run()).await, Err(Error::WaitingRoomFull));
    held.finish(()).await;
    queued.await.unwrap();
    waiting.await.unwrap();
    let idle = limit.snapshot();
    assert_eq!(
        (idle.in_flight, idle.queued, idle.waiting_for_queue),
        (0, 0, 0)
    );

    let pace = ThroughputController::builder(5, SECOND, ThroughputStrategy::FixedWindow)
        .build()
        .unwrap();
    pace.run_with(JobOptions::new().cost(3), ok())
        .await
        .unwrap();
    for _ in 0..3 {
        assert_eq!(pace.snapshot().credits_available, 2);
    }
    pace.run_with(JobOptions::new().cost(2), ok())
        .await
        .unwrap();
    assert_eq!(pace.snapshot().credits_available, 0);
}

// ER-002: a failure comes back as a value. Nothing is thrown at the caller, who
// turns it into a panic or an early return only by saying so
#[tokio::test]
async fn a_failure_is_returned_not_thrown() {
    async fn checked(limit: &RateController) -> Result<u8, Error<&'static str>> {
        let value = limit.run(async { Err::<u8, _>("down") }).await?;
        Ok(value + 1)
    }
    let limit = RateController::builder(1).max_queued(0).build().unwrap();
    let failed = AssertUnwindSafe(limit.run(async { Err::<u8, _>("down") }))
        .catch_unwind()
        .await;
    assert_eq!(failed.unwrap(), Err(Error::Task("down")));
    assert_eq!(
        limit.spawn(async { Err::<u8, _>("down") }).await,
        Err(Error::Task("down"))
    );
    assert_eq!(checked(&limit).await, Err(Error::Task("down")));

    // A refusal is a value as well.
    let held = hold(&limit).await;
    let refused = AssertUnwindSafe(limit.run(must_not_run()))
        .catch_unwind()
        .await;
    assert_eq!(refused.unwrap(), Err(Error::QueueFull));
    let opted_in = AssertUnwindSafe(async { limit.run(must_not_run()).await.unwrap() })
        .catch_unwind()
        .await;
    assert!(opted_in.is_err(), "`unwrap` is the caller's own choice");
    held.finish(()).await;
}

// ER-001, ER-004, ER-005: a task failure is a value that keeps its cause, typed
// and unchanged, and speaks with that cause's own message
#[tokio::test]
async fn a_task_failure_exposes_its_cause() {
    let limit = one_slot();
    let outcome = limit
        .run(async { Err::<(), _>(std::io::Error::other("disk")) })
        .await;
    let error = outcome.unwrap_err();
    assert!(!error.is_rejection());
    assert_eq!(error.to_string(), "disk");
    let Error::Task(cause) = &error else {
        panic!("not a task failure: {error:?}");
    };
    assert_eq!(cause.kind(), std::io::ErrorKind::Other);
    // The message is the cause's own, so the chain goes on behind the cause.
    assert!(error.source().is_none());
}

// RS-005: nesting two controllers adds one level, and `flatten` removes it
#[tokio::test]
async fn nested_errors_flatten() {
    let (outer, inner) = (one_slot(), one_slot());
    let held = hold(&inner).await;
    let full = RateController::builder(1).max_queued(0).build().unwrap();
    let busy = hold(&full).await;
    let refused = outer.run(full.run(async { Err::<(), _>("x") })).await;
    assert_eq!(refused, Err(Error::Task(Error::QueueFull)));
    assert_eq!(refused.map_err(Error::flatten), Err(Error::QueueFull));
    held.finish(()).await;
    let failed = outer.run(inner.run(async { Err::<(), _>("x") })).await;
    assert_eq!(failed.map_err(Error::flatten), Err(Error::Task("x")));
    busy.finish(()).await;
}
