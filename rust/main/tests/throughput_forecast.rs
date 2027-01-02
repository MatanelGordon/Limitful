//! TC, JO: what a `ThroughputController` says about the future. Estimates,
//! deadlines that are refused at submission, and how a long queue is started.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};

use common::{Log, MS, ok};
use futures::FutureExt;
use limitful::{
    BoxFuture, CancellationToken, Clock, ControllerEvent, Error, JobHandle, JobOptions,
    ManualClock, Overflow, Quota, Start, StartDeadline, ThroughputBuilder, ThroughputController,
    ThroughputStrategy,
};
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);
const FIXED: ThroughputStrategy = ThroughputStrategy::FixedWindow;
const SLIDING: ThroughputStrategy = ThroughputStrategy::SlidingWindow;

fn per_second(limit: u32, strategy: ThroughputStrategy) -> ThroughputBuilder {
    ThroughputController::builder(limit, SECOND, strategy)
}

fn within(limit: Duration) -> JobOptions {
    JobOptions::new().deadline(StartDeadline::within(limit))
}

/// Submits a job whose work returns how long after `zero` it began.
fn timed(
    pace: &ThroughputController,
    clock: &ManualClock,
    zero: Instant,
    options: JobOptions,
) -> JobHandle<Duration, Infallible> {
    let clock = clock.clone();
    pace.spawn_with(options, async move { Ok(clock.now() - zero) })
}

/// One job per second, a queue wait of 1.5 s, two jobs queued at 0 s. The second
/// leaves the queue at 1.5 s, so a job submitted at 0.6 s starts at 2 s.
async fn behind_an_expiring_job(options: JobOptions) -> Result<Duration, Error<Infallible>> {
    let clock = ManualClock::new();
    let zero = clock.now();
    let pace = per_second(1, FIXED)
        .queue_wait_timeout(MS * 1500)
        .clock(clock.clone())
        .build()
        .unwrap();
    let _ahead: Vec<_> = (0..3).map(|_| pace.spawn(ok())).collect();
    clock.advance(MS * 600).await;
    let job = timed(&pace, &clock, zero, options);
    clock.advance(SECOND * 5).await;
    job.await
}

// JO-018 with D-115: a deadline is refused only on proof. A job ahead that runs
// out of time before it starts is not in the way
#[tokio::test]
async fn a_reachable_deadline_behind_an_expiring_job_is_accepted() {
    assert_eq!(
        behind_an_expiring_job(JobOptions::new()).await,
        Ok(SECOND * 2)
    );
    assert_eq!(
        behind_an_expiring_job(within(MS * 1400)).await,
        Ok(SECOND * 2)
    );
    let too_tight = behind_an_expiring_job(within(MS * 1300)).await;
    assert_eq!(too_tight, Err(Error::DeadlineUnreachable));
}

// JO-018 with D-115: jobs ahead whose token has fired will never start, so they
// do not make a deadline unreachable
#[tokio::test(start_paused = true)]
async fn a_reachable_deadline_behind_cancelled_jobs_is_accepted() {
    let pace = per_second(1, FIXED).build().unwrap();
    pace.run(ok()).await.unwrap();
    let token = CancellationToken::new();
    let _valid = pace.spawn(ok()); // starts at 1 s
    let _cancelled: Vec<_> = (0..5)
        .map(|_| pace.spawn_with(JobOptions::new().cancellation(token.clone()), ok()))
        .collect();
    token.cancel();
    let estimate = pace.estimated_start_at(&JobOptions::new()).unwrap();
    assert_eq!(estimate.starts_in(), SECOND * 2);
    assert_eq!(pace.run_with(within(SECOND * 2), ok()).await, Ok(()));
}

// JO-016 with D-114: no estimate for a job that would be refused, also when it is
// the waiting room that is full
#[tokio::test(start_paused = true)]
async fn no_estimate_for_a_job_the_waiting_room_would_refuse() {
    let pace = per_second(1, FIXED)
        .max_queued(1)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let _jobs: Vec<_> = (0..2).map(|_| pace.spawn(ok())).collect();
    let estimate = pace.estimated_start_at(&JobOptions::new()).unwrap();
    assert_eq!(
        estimate.starts_in(),
        SECOND * 2,
        "one place outside is left"
    );
    let _outside = pace.spawn(ok());
    assert_eq!(pace.estimated_start_at(&JobOptions::new()), None);
    assert_eq!(pace.run(ok()).await, Err(Error::WaitingRoomFull));
}

// JO-016: a caller outside a full queue enters it as soon as a job starts, so its
// priority counts from then on, and its estimate says so
#[tokio::test]
async fn an_estimate_from_the_waiting_room_matches_the_real_start() {
    let clock = ManualClock::new();
    let zero = clock.now();
    let pace = per_second(2, FIXED)
        .max_queued(2)
        .overflow(Overflow::Wait { max_waiting: 9 })
        .clock(clock.clone())
        .build()
        .unwrap();
    let _jobs: Vec<_> = (0..4).map(|_| pace.spawn(ok())).collect();
    let urgent = JobOptions::new().priority(5);
    let estimate = pace.estimated_start_at(&urgent).unwrap().starts_in();
    let job = timed(&pace, &clock, zero, urgent);
    clock.advance(SECOND * 5).await;
    assert_eq!((job.await.unwrap(), estimate), (SECOND, SECOND));
}

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u32) -> u32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        u32::try_from(self.0 % u64::from(sides)).unwrap()
    }

    fn chance(&mut self, one_in: u32) -> bool {
        self.roll(one_in) == 0
    }
}

/// A controller with random limits, a small queue and a waiting room.
fn any_controller(dice: &mut Dice, clock: &ManualClock) -> ThroughputController {
    let limit = dice.roll(3) + 2;
    let strategy = match dice.roll(3) {
        0 => FIXED,
        1 => SLIDING,
        _ => ThroughputStrategy::token_bucket(limit, Start::Full),
    };
    let overflow = if dice.chance(2) {
        Overflow::UnboundedWait
    } else {
        Overflow::Wait { max_waiting: 4 }
    };
    let mut builder = ThroughputController::builder(limit, MS * 700, strategy)
        .max_queued(dice.roll(4) as usize)
        .overflow(overflow)
        .clock(clock.clone());
    if dice.chance(2) {
        builder = builder.queue_wait_timeout(MS * (900 + 400 * dice.roll(5)));
    }
    if dice.chance(2) {
        builder = builder.pre_admission_timeout(MS * (500 + 400 * dice.roll(5)));
    }
    if dice.chance(3) {
        builder = builder.quota(Quota::Refill {
            capacity: 4,
            initial_credits: 2,
            credits: 1,
            every: MS * 900,
        });
    }
    builder.build().unwrap()
}

fn any_options(dice: &mut Dice) -> JobOptions {
    let priority = i32::try_from(dice.roll(3)).unwrap();
    JobOptions::new().priority(priority).cost(dice.roll(2) + 1)
}

// JO-016: an estimate is the moment the job really starts, through priorities,
// costs, a quota, a waiting room, timeouts of the jobs ahead and cancelled ones
#[tokio::test]
async fn an_estimate_is_the_real_start() {
    let mut compared = 0;
    for seed in 1..=400 {
        let mut dice = Dice(seed * 7919);
        let clock = ManualClock::new();
        let pace = any_controller(&mut dice, &clock);
        let token = CancellationToken::new();
        let ahead: Vec<_> = (0..dice.roll(9))
            .map(|_| {
                let mut options = any_options(&mut dice);
                if dice.chance(5) {
                    options = options.cancellation(token.clone());
                }
                if dice.chance(5) {
                    options = options.deadline(StartDeadline::within(MS * 1100));
                }
                pace.spawn_with(options, ok())
            })
            .collect();
        clock.advance(MS * 100 * dice.roll(12)).await;
        token.cancel();
        let zero = clock.now();
        let options = any_options(&mut dice);
        let estimate = pace.estimated_start_at(&options);
        let job = timed(&pace, &clock, zero, options);
        clock.advance(SECOND * 60).await;
        let Some(estimate) = estimate else { continue };
        match job.await {
            Ok(began) => assert_eq!(began, estimate.starts_in(), "seed {seed}"),
            // Its own waiting time ran out first: the estimate does not count that.
            Err(Error::TimedOut { .. }) => continue,
            Err(refused) => panic!("seed {seed}: estimated, then {refused:?}"),
        }
        compared += 1;
        drop(ahead);
    }
    assert!(compared > 150, "only {compared} estimates were compared");
}

// OB-004: a job that is refused leaves nothing behind. The snapshot shows no
// wait, because nobody waits
#[tokio::test(start_paused = true)]
async fn a_refused_job_leaves_no_eligibility_behind() {
    let pace = per_second(1, FIXED).max_queued(0).build().unwrap();
    pace.run(ok()).await.unwrap();
    assert_eq!(pace.run(ok()).await, Err(Error::QueueFull));
    let snapshot = pace.snapshot();
    assert_eq!((snapshot.queued, snapshot.next_eligible_in), (0, None));
}

type Hook = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

/// Runs a hook the next time anyone reads it, as another thread could.
#[derive(Clone)]
struct HookClock(Instant, Hook);

impl Clock for HookClock {
    fn now(&self) -> Instant {
        let hook = self.1.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        self.0
    }

    fn sleep_until(&self, _: Instant) -> BoxFuture<'static, ()> {
        Box::pin(pending())
    }
}

// OB-004: a snapshot is one moment. A job that starts while it is taken is in all
// of its numbers or in none
#[tokio::test]
async fn a_snapshot_is_one_moment() {
    let clock = HookClock(Instant::now(), Hook::default());
    let pace = per_second(5, FIXED).clock(clock.clone()).build().unwrap();
    let other = pace.clone();
    *clock.1.lock().unwrap() = Some(Box::new(move || {
        other.spawn(pending::<Result<(), Infallible>>()).detach();
    }));
    let now = pace.snapshot();
    assert_eq!((now.in_flight, now.credits_available), (1, 4), "{now:?}");
}

// TC-019 with D-166: a long run of starts is split into batches of 256, so that
// nobody waits long for the scheduler, and the next batch follows at once
#[tokio::test]
async fn a_long_run_of_starts_is_split_up() {
    let clock = ManualClock::new();
    let zero = clock.now();
    let pace = per_second(1000, FIXED)
        .clock(clock.clone())
        .build()
        .unwrap();
    let spent = (0..1000).filter(|_| pace.run(ok()).now_or_never() == Some(Ok(())));
    assert_eq!(spent.count(), 1000);
    let seen = Log::default();
    let (sink, reader) = (seen.clone(), pace.clone());
    let subscription = pace.subscribe(move |event| {
        if matches!(event, ControllerEvent::JobStarted { .. }) {
            sink.push(reader.snapshot().in_flight);
        }
    });
    let jobs: Vec<_> = (0..1000)
        .map(|_| timed(&pace, &clock, zero, JobOptions::new()))
        .collect();
    clock.advance(SECOND).await;
    // A listener hears of a start once the scheduler has let go: after each batch.
    let batches: Vec<_> = seen.all().chunk_by(|a, b| a == b).map(|b| b[0]).collect();
    assert_eq!(batches, [256, 512, 768, 1000]);
    for job in jobs {
        assert_eq!(
            job.await,
            Ok(SECOND),
            "every batch starts at the same moment"
        );
    }
    drop(subscription);
}

// JO-020 with TC-019: a start that is allowed at the very moment of a deadline
// wins, also when it is not in the first batch of that moment
#[tokio::test]
async fn a_start_in_a_later_batch_still_wins_over_its_deadline() {
    let clock = ManualClock::new();
    let pace = per_second(600, FIXED).clock(clock.clone()).build().unwrap();
    let spent = (0..600).filter(|_| pace.run(ok()).now_or_never() == Some(Ok(())));
    assert_eq!(spent.count(), 600);
    let jobs: Vec<_> = (0..600)
        .map(|_| pace.spawn_with(within(SECOND), ok()))
        .collect();
    clock.advance(SECOND).await;
    for job in jobs {
        assert_eq!(job.await, Ok(()));
    }
}
