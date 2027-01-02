//! Time as an injectable dependency.

use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker},
    time::Duration,
};

use tokio::time::Instant;

/// A boxed, sendable future.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Where a utility reads the time and waits for it.
///
/// The default, [`TokioClock`], follows tokio's clock, so
/// `#[tokio::test(start_paused = true)]` needs no injected clock.
pub trait Clock: Send + Sync + 'static {
    /// The current instant. It must never go backwards.
    fn now(&self) -> Instant;

    /// Resolves once [`now`](Clock::now) has reached `until`.
    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()>;
}

/// A shared clock is a clock, so a service can pick one at run time and hand
/// the same `Arc<dyn Clock>` to every utility.
impl<C: Clock + ?Sized> Clock for Arc<C> {
    fn now(&self) -> Instant {
        (**self).now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        (**self).sleep_until(until)
    }
}

/// Tokio's clock. Waiting needs a tokio runtime with time enabled
/// (`enable_time` or `enable_all` on the runtime builder; `#[tokio::main]` and
/// `#[tokio::test]` do it for you).
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioClock;

impl Clock for TokioClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep_until(until))
    }
}

/// A clock that moves only when a test calls [`advance`](ManualClock::advance).
///
/// Clones share one time line.
///
/// ```
/// use limitful::{Clock, ManualClock};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let clock = ManualClock::new();
/// let before = clock.now();
/// clock.advance(Duration::from_secs(60)).await;
/// assert_eq!(clock.now() - before, Duration::from_secs(60));
/// # }
/// ```
#[derive(Clone)]
pub struct ManualClock(Arc<Mutex<Timeline>>);

struct Timeline {
    now: Instant,
    next_id: u64,
    sleepers: BTreeMap<(Instant, u64), Waker>,
    /// Counts every use of the clock, so `advance` can tell that tasks are
    /// still working at the current instant.
    uses: u64,
}

/// How many yields in a row must pass without anybody using the clock before
/// `advance` takes the current instant for finished.
const QUIET_YIELDS: usize = 32;

impl ManualClock {
    /// A clock standing at the current instant.
    #[must_use]
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Timeline {
            now: Instant::now(),
            next_id: 0,
            sleepers: BTreeMap::new(),
            uses: 0,
        })))
    }

    /// Moves time forward by `duration`, stopping at every timer on the way and
    /// letting the work that each timer sets off run at that timer's instant.
    ///
    /// Before it starts and at every stop, `advance` yields to the runtime for
    /// as long as tasks keep using this clock: reading it, or creating, polling
    /// or dropping one of its sleeps. A Limitful utility reads its clock at
    /// every change of its state, so a chain of jobs of any length, each
    /// started by the one before, runs at the instant that set it off. Time
    /// moves on once 32 yields in a row have passed with the clock unused.
    /// Work that never uses the clock gets those 32 yields and no more.
    ///
    /// On a `current_thread` runtime, which `#[tokio::test]` uses, that makes
    /// the instants exact for work that goes through a utility with this clock.
    /// On a multi-threaded runtime other workers run at the same time, and one
    /// may be in the middle of work that has not reached the clock yet: the
    /// same rule usually covers it, but nothing guarantees it. Use a
    /// `current_thread` runtime for a test that asserts exact instants.
    ///
    /// A task that reads the clock in a loop without ever waiting keeps
    /// `advance` from returning, as it keeps tokio's paused clock from moving.
    ///
    /// Dropping the returned future leaves the clock at the last timer it reached.
    ///
    /// # Panics
    ///
    /// If `duration` reaches past the last instant the clock can represent. A
    /// step that large is a mistake in the test, and is not taken for zero.
    #[allow(clippy::panic)]
    pub async fn advance(&self, duration: Duration) {
        self.settle().await;
        let Some(target) = self.lock().now.checked_add(duration) else {
            panic!(
                "ManualClock::advance({duration:?}) reaches past the last instant the clock can represent"
            );
        };
        while let Some(waker) = self.step(target) {
            waker.wake();
            self.settle().await;
        }
        self.settle().await;
    }

    /// Yields until the tasks of this runtime have stopped using the clock.
    async fn settle(&self) {
        let mut seen = self.lock().uses;
        let mut quiet = 0;
        while quiet < QUIET_YIELDS {
            tokio::task::yield_now().await;
            let uses = self.lock().uses;
            quiet = if uses == seen { quiet + 1 } else { 0 };
            seen = uses;
        }
    }

    /// Moves to the next timer due by `target` and returns its waker, or moves to
    /// `target` when none is due.
    fn step(&self, target: Instant) -> Option<Waker> {
        let mut time = self.lock();
        match time.sleepers.first_key_value() {
            Some((&key, _)) if key.0 <= target => {
                time.now = time.now.max(key.0);
                time.sleepers.remove(&key)
            }
            _ => {
                time.now = time.now.max(target);
                None
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, Timeline> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Locks the time line for a use that `advance` must wait for.
    fn used(&self) -> MutexGuard<'_, Timeline> {
        let mut time = self.lock();
        time.uses = time.uses.wrapping_add(1);
        time
    }
}

impl Default for ManualClock {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for ManualClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let time = self.lock();
        f.debug_struct("ManualClock")
            .field("now", &time.now)
            .field("sleepers", &time.sleepers.len())
            .finish()
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Instant {
        self.used().now
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        drop(self.used());
        Box::pin(ManualSleep {
            clock: self.clone(),
            until,
            id: None,
        })
    }
}

struct ManualSleep {
    clock: ManualClock,
    until: Instant,
    id: Option<u64>,
}

impl Future for ManualSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        // A waker is the caller's code: it is cloned before the lock is taken,
        // and the one it replaces is dropped after the lock is released.
        let waker = cx.waker().clone();
        let (poll, _replaced) = {
            let mut time = this.clock.used();
            if time.now >= this.until {
                let registered = this.id.take();
                let waker = registered.and_then(|id| time.sleepers.remove(&(this.until, id)));
                (Poll::Ready(()), waker)
            } else {
                let id = *this.id.get_or_insert_with(|| {
                    time.next_id += 1;
                    time.next_id
                });
                (Poll::Pending, time.sleepers.insert((this.until, id), waker))
            }
        };
        poll
    }
}

impl Drop for ManualSleep {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            // The waker is dropped once the lock is released.
            let _waker = {
                let mut time = self.clock.used();
                time.sleepers.remove(&(self.until, id))
            };
        }
    }
}
