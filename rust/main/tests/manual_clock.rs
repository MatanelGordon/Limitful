//! RS-015: `ManualClock` is a test tool, so it has to be exact itself.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    sync::{Arc, mpsc},
    task::{Context, Wake, Waker},
    time::Duration,
};

use common::{Log, must_not_run};
use futures::poll;
use limitful::{Clock, Error, ManualClock, RateController, TimeoutStage};

const SECOND: Duration = Duration::from_secs(1);

// RS-015: work that a timer set off runs at that timer's instant, however long
// the chain of jobs is
#[tokio::test]
async fn a_step_lets_the_work_it_woke_run_at_its_instant() {
    const JOBS: usize = 3_000;
    let clock = ManualClock::new();
    let start = clock.now();
    let limit = RateController::builder(1)
        .max_queued(JOBS)
        .clock(clock.clone())
        .build()
        .unwrap();
    let timer = clock.clone();
    let first = limit.spawn(async move {
        timer.sleep_until(start + SECOND).await;
        Ok::<_, Infallible>(())
    });
    let ran_at = Log::default();
    for _ in 0..JOBS {
        let (sink, clock) = (ran_at.clone(), clock.clone());
        let job = limit.spawn(async move {
            sink.push(clock.now() - start);
            Ok::<_, Infallible>(())
        });
        job.detach();
    }
    clock.advance(SECOND * 3).await;
    let ran = ran_at.all();
    assert_eq!(ran.len(), JOBS, "jobs were left behind");
    let late = ran.iter().filter(|at| **at != SECOND).count();
    assert_eq!(
        late, 0,
        "jobs saw a later instant than the one that freed them"
    );
    first.await.unwrap();
}

// RS-015: a chain that never uses the clock still gets its turns, and `advance`
// returns when nothing is left to do
#[tokio::test]
async fn work_that_ignores_the_clock_runs_before_time_moves_on() {
    let clock = ManualClock::new();
    let start = clock.now();
    let seen = Log::default();
    let (sleeper, sink) = (clock.clone(), seen.clone());
    tokio::spawn(async move {
        sleeper.sleep_until(start + SECOND).await;
        let (send, receive) = tokio::sync::oneshot::channel();
        let clock = sleeper.clone();
        // A hop through another task that touches nothing but a channel.
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            let _ = send.send(());
        });
        receive.await.unwrap();
        sink.push(clock.now() - start);
    });
    clock.advance(SECOND * 5).await;
    assert_eq!(seen.all(), [SECOND]);
    assert_eq!(clock.now() - start, SECOND * 5);
}

// RS-015: a timeout fires at its instant, not a step later, with timers that
// are created while time moves
#[tokio::test]
async fn sleepers_come_and_go() {
    let clock = ManualClock::new();
    let start = clock.now();
    let woken = Log::default();
    for n in [3_u32, 1, 2] {
        let (clock, woken) = (clock.clone(), woken.clone());
        tokio::spawn(async move {
            clock.sleep_until(start + SECOND * n).await;
            woken.push((n, clock.now() - start));
            clock.sleep_until(start + SECOND * (n + 1)).await; // created during the advance
            woken.push((n + 10, clock.now() - start));
        });
    }
    let mut dropped = clock.sleep_until(start + SECOND);
    assert!(poll!(dropped.as_mut()).is_pending());
    drop(dropped);
    clock.advance(SECOND * 10).await;
    let mut seen = woken.all();
    seen.sort_unstable();
    let expected = [(1, 1), (2, 2), (3, 3), (11, 2), (12, 3), (13, 4)];
    assert_eq!(seen, expected.map(|(n, at)| (n, SECOND * at)));
    assert!(format!("{clock:?}").contains("sleepers: 0"), "{clock:?}");
}

// RS-015: a duration the clock cannot represent is a mistake in the test, and
// is not taken for zero
#[tokio::test]
#[should_panic(expected = "past the last instant")]
async fn advancing_past_the_end_of_time_panics() {
    ManualClock::new().advance(Duration::MAX).await;
}

struct ReadsClock(ManualClock);

// Not a no-op waker: dropping it reads the clock.
#[allow(clippy::manual_noop_waker)]
impl Wake for ReadsClock {
    fn wake(self: Arc<Self>) {}
}

impl Drop for ReadsClock {
    fn drop(&mut self) {
        let _ = self.0.now();
    }
}

// RS-015: a waker is the caller's code; it is cloned and dropped with the
// clock's lock released
#[test]
fn a_waker_is_never_touched_under_the_clock_lock() {
    let (done, finished) = mpsc::channel();
    // A deadlock would hang this thread, not the test.
    std::thread::spawn(move || {
        let clock = ManualClock::new();
        let soon = clock.now() + SECOND;
        let mut replaced = clock.sleep_until(soon);
        for _ in 0..2 {
            let waker = Waker::from(Arc::new(ReadsClock(clock.clone())));
            let _ = replaced.as_mut().poll(&mut Context::from_waker(&waker));
        }
        drop(replaced);
        let mut woken = clock.sleep_until(soon);
        let waker = Waker::from(Arc::new(ReadsClock(clock.clone())));
        let _ = woken.as_mut().poll(&mut Context::from_waker(&waker));
        drop(waker);
        futures::executor::block_on(clock.advance(SECOND));
        let _ = done.send(woken.as_mut().poll(&mut Context::from_waker(Waker::noop())));
    });
    let finished = finished.recv_timeout(SECOND * 20);
    assert!(finished.is_ok_and(|poll| poll.is_ready()), "deadlocked");
}

// RS-015: a clock chosen at run time and shared as `Arc<dyn Clock>` is a clock
#[tokio::test]
async fn a_shared_clock_is_a_clock() {
    let manual = ManualClock::new();
    let shared: Arc<dyn Clock> = Arc::new(manual.clone());
    let limit = RateController::builder(1)
        .queue_wait_timeout(SECOND)
        .clock(Arc::clone(&shared))
        .build()
        .unwrap();
    let held = common::hold(&limit).await;
    let queued = limit.spawn(must_not_run());
    manual.advance(SECOND).await;
    let stage = TimeoutStage::QueueWait;
    assert_eq!(queued.await, Err(Error::TimedOut { stage }));
    assert_eq!(shared.now(), manual.now());
    held.finish(()).await;
}
