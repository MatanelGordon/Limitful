//! Event delivery (D-268) while many threads commit at once: listeners that
//! panic, are slow, call back into the controller, subscribe and unsubscribe,
//! or close it. No event is lost, none is delivered recursively, every panic is
//! counted, and `closed()` resolves only after the listeners heard the end. See
//! `stress_support` for how to replay a seed.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod stress_support;

use std::{
    cell::Cell,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use common::{Meter, ok, threads};
use limitful::{
    CancellationToken, ControllerEvent, ControllerState, JobHandle, JobOptions, ManualClock,
    Overflow, RateController, Shutdown, Subscription,
};
use stress_support::{Dice, Ledger, boom, jobs::Delay, keep_moving, rounds, yields};
use tokio::{runtime::Handle, task::JoinSet};

thread_local! {
    /// Listener calls of this thread that have not returned.
    static DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Dice that many threads share.
#[derive(Clone)]
struct SharedDice(Arc<Mutex<Dice>>);

impl SharedDice {
    fn new(dice: Dice) -> Self {
        Self(Arc::new(Mutex::new(dice)))
    }

    fn below(&self, bound: u64) -> u64 {
        self.0.lock().unwrap().below(bound)
    }
}

/// What the listeners of a round share.
#[derive(Default)]
struct Round {
    limit: OnceLock<RateController>,
    recursed: AtomicUsize,
    events: AtomicU64,
    /// Jobs that a listener submitted.
    spawned: Mutex<Vec<JobHandle<(), std::convert::Infallible>>>,
    waiters: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    tokens: Mutex<Vec<CancellationToken>>,
    churned: Mutex<Vec<Subscription>>,
}

async fn wait_closed(limit: RateController, ledger: Ledger, meter: Meter) {
    limit.closed().await;
    ledger.check_complete_at_close();
    assert_eq!(meter.current(), 0, "work ran after `closed()`");
    let now = limit.snapshot();
    assert_eq!(
        (now.state, now.in_flight, now.queued, now.waiting_for_queue),
        (ControllerState::Closed, 0, 0, 0),
    );
}

/// A listener that submits, cancels, asks, subscribes and closes from inside
/// its own call.
fn calls_back(
    round: Arc<Round>,
    dice: SharedDice,
    runtime: Handle,
    ledger: Ledger,
    meter: Meter,
    close_at: Option<(u64, Shutdown)>,
) -> impl Fn(&ControllerEvent) + Send + Sync + 'static {
    move |_| {
        let depth = DEPTH.with(|depth| {
            depth.set(depth.get() + 1);
            depth.get()
        });
        if depth > 1 {
            round.recursed.fetch_add(1, Ordering::SeqCst);
        }
        let limit = round.limit.get().unwrap();
        let seen = round.events.fetch_add(1, Ordering::SeqCst) + 1;
        match dice.below(12) {
            0 => {
                let _ = (limit.snapshot(), limit.can_start_now(&JobOptions::new()));
                let _ = limit.estimated_start_at(&JobOptions::new());
            }
            1 if seen < 150 => {
                let _inside = runtime.enter();
                let job = limit.spawn(ok());
                round.spawned.lock().unwrap().push(job);
            }
            2 => {
                let token = round.tokens.lock().unwrap().pop();
                if let Some(token) = token {
                    token.cancel();
                }
            }
            3 => {
                let job = round.spawned.lock().unwrap().pop();
                if let Some(job) = job {
                    job.cancel();
                    round.spawned.lock().unwrap().push(job);
                }
            }
            4 => {
                let subscription = limit.subscribe(|_| {});
                let old = {
                    let mut churned = round.churned.lock().unwrap();
                    churned.push(subscription);
                    (churned.len() > 3).then(|| churned.remove(0))
                };
                drop(old);
            }
            5 if dice.below(8) == 0 => {
                let wait = wait_closed(limit.clone(), ledger.clone(), meter.clone());
                round.waiters.lock().unwrap().push(runtime.spawn(wait));
            }
            _ => {}
        }
        if let Some((_, mode)) = close_at.filter(|(at, _)| *at == seen) {
            let _inside = runtime.enter();
            limit.close(mode);
        }
        DEPTH.with(|depth| depth.set(depth.get() - 1));
    }
}

/// One producer: jobs with and without tokens, through handles and inline,
/// some cancelled from a plain thread, which then delivers on that thread.
async fn produce(
    limit: RateController,
    round: Arc<Round>,
    mut dice: Dice,
    meter: Meter,
    clock: ManualClock,
) {
    let mut inline = JoinSet::new();
    let mut handles = Vec::new();
    for _ in 0..14 {
        let token = CancellationToken::new();
        let options = JobOptions::new().cancellation(token.clone());
        if dice.one_in(3) {
            round.tokens.lock().unwrap().push(token);
        }
        let (meter, clock, delay) = (meter.clone(), clock.clone(), Delay::any(&mut dice));
        let work = async move {
            let inside = async {
                delay.pass(&clock).await;
                Ok::<(), std::convert::Infallible>(())
            };
            meter.measure(inside).await
        };
        match dice.below(3) {
            0 => handles.push(limit.spawn_with(options, work)),
            1 => {
                let run = limit.run_with(options, work);
                inline.spawn(run);
            }
            _ => {
                let handle = limit.spawn_with(options, work);
                thread::scope(|scope| {
                    scope.spawn(|| handle.cancel());
                });
                handles.push(handle);
            }
        }
        if dice.one_in(4) {
            yields(dice.below(4)).await;
        }
    }
    while let Some(done) = inline.join_next().await {
        let _ = done.unwrap();
    }
    for handle in handles {
        let _ = handle.await;
    }
}

/// A controller whose listeners are heard by `ledger`, panic now and then and
/// are slow now and then. Returns its ceiling and how many panics were thrown.
fn build(
    dice: &mut Dice,
    clock: &ManualClock,
    ledger: &Ledger,
) -> (RateController, usize, Arc<AtomicU64>) {
    let concurrency = usize::try_from(dice.between(1, 4)).unwrap();
    let panics = SharedDice::new(dice.fork(1));
    let slow = SharedDice::new(dice.fork(2));
    let thrown = Arc::new(AtomicU64::new(0));
    let count = Arc::clone(&thrown);
    let limit = RateController::builder(concurrency)
        .max_queued(usize::try_from(dice.between(1, 40)).unwrap())
        .overflow(Overflow::UnboundedWait)
        .clock(clock.clone())
        .on_event(ledger.listener())
        .on_event(move |_| {
            if panics.below(6) == 0 {
                count.fetch_add(1, Ordering::SeqCst);
                boom(0);
            }
        })
        .on_event(move |_| {
            if slow.below(5) == 0 {
                for _ in 0..slow.below(30) {
                    thread::yield_now();
                }
            }
        })
        .build()
        .unwrap();
    (limit, concurrency, thrown)
}

async fn round(seed: u64) {
    let mut dice = Dice::new(seed);
    let clock = ManualClock::new();
    let ledger = Ledger::default();
    let meter = Meter::default();
    let shared = Arc::new(Round::default());
    let close_at = dice.one_in(2).then(|| {
        let mode = if dice.one_in(2) {
            Shutdown::Drain
        } else {
            Shutdown::CancelPending
        };
        (dice.between(1, 120), mode)
    });
    let (limit, concurrency, thrown) = build(&mut dice, &clock, &ledger);
    assert!(shared.limit.set(limit.clone()).is_ok());
    let subscription = limit.subscribe(calls_back(
        Arc::clone(&shared),
        SharedDice::new(dice.fork(3)),
        Handle::current(),
        ledger.clone(),
        meter.clone(),
        close_at,
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let time = tokio::spawn(keep_moving(clock.clone(), Arc::clone(&stop)));
    let early: Vec<_> = (0..3)
        .map(|_| tokio::spawn(wait_closed(limit.clone(), ledger.clone(), meter.clone())))
        .collect();

    let mut producers = JoinSet::new();
    for producer in 0..4 {
        producers.spawn(produce(
            limit.clone(),
            Arc::clone(&shared),
            dice.fork(10 + producer),
            meter.clone(),
            clock.clone(),
        ));
    }
    // Subscribers come and go while the others commit.
    for _ in 0..40 {
        let subscription = limit.subscribe(|_| {});
        yields(dice.below(3)).await;
        drop(subscription);
    }
    while let Some(done) = producers.join_next().await {
        done.unwrap();
    }
    limit.close(Shutdown::Drain);
    wait_closed(limit.clone(), ledger.clone(), meter.clone()).await;
    for waiter in early {
        waiter.await.unwrap();
    }
    // A listener may still add to these while it is being emptied.
    loop {
        let job = shared.spawned.lock().unwrap().pop();
        let waiter = shared.waiters.lock().unwrap().pop();
        if job.is_none() && waiter.is_none() {
            break;
        }
        if let Some(job) = job {
            let _ = job.await;
        }
        if let Some(waiter) = waiter {
            waiter.await.unwrap();
        }
    }
    stop.store(true, Ordering::SeqCst);
    time.await.unwrap();

    ledger.check_lifecycles();
    assert_eq!(
        shared.recursed.load(Ordering::SeqCst),
        0,
        "a recursive call"
    );
    // A thread may still be telling of a submission that was refused.
    let counted = async {
        while limit.snapshot().listener_panics != thrown.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    };
    let counted = tokio::time::timeout(Duration::from_secs(30), counted).await;
    assert!(
        counted.is_ok(),
        "{} panics counted of {}",
        limit.snapshot().listener_panics,
        thrown.load(Ordering::SeqCst)
    );
    assert!(meter.peak() <= concurrency);
    drop(subscription);
    // The listeners hold the round, which holds the controller.
    shared.churned.lock().unwrap().clear();
}

// OB-001, OB-003, OB-008, LC-005: concurrent committers, and listeners that
// panic, are slow, call back and close
#[test]
fn no_event_is_lost_while_listeners_misbehave() {
    rounds(50, |seed| threads(4).block_on(round(seed)));
}
