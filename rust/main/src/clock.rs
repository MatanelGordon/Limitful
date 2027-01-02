//! Time as an injectable dependency.

use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use tokio::{
    runtime::{Handle, Id},
    time::Instant,
};

use crate::events::drop_quietly;

/// A boxed, sendable future: what [`Clock::sleep_until`] returns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Where a utility reads the time and waits for it.
///
/// The default, [`TokioClock`], follows tokio's clock, so
/// `#[tokio::test(start_paused = true)]` needs no injected clock. Pass another
/// one to a builder's `clock` to step time by hand ([`ManualClock`]) or to
/// observe it.
///
/// Both methods are called from any thread, also while other calls are in
/// progress, and must not block.
///
/// # Examples
///
/// A clock that counts how often a utility waits:
///
/// ```
/// use limitful::{BoxFuture, Clock, TokioClock};
/// use std::sync::{
///     Arc,
///     atomic::{AtomicU32, Ordering},
/// };
/// use tokio::time::Instant;
///
/// #[derive(Clone, Default)]
/// struct CountingClock(Arc<AtomicU32>);
///
/// impl Clock for CountingClock {
///     fn now(&self) -> Instant {
///         TokioClock.now()
///     }
///
///     fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
///         self.0.fetch_add(1, Ordering::Relaxed);
///         TokioClock.sleep_until(until)
///     }
/// }
///
/// let clock = CountingClock::default();
/// let limit = limitful::RateController::builder(8).clock(clock.clone()).build()?;
/// # let _ = limit;
/// assert_eq!(clock.0.load(Ordering::Relaxed), 0); // nothing waits before the first job
/// # Ok::<(), limitful::ConfigError>(())
/// ```
pub trait Clock: Send + Sync + 'static {
    /// The current instant. It must never go backwards.
    fn now(&self) -> Instant;

    /// Resolves once [`now`](Clock::now) has reached `until`, and at once when
    /// it already has.
    ///
    /// The future may be dropped before it resolves: a utility drops a wait it
    /// no longer needs.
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

/// Tokio's clock, which every utility uses unless it is given another.
///
/// It follows paused tokio time, so `#[tokio::test(start_paused = true)]`
/// makes every timeout virtual.
///
/// # Panics
///
/// [`sleep_until`](Clock::sleep_until) panics outside a tokio runtime with
/// time enabled (`enable_time` or `enable_all` on the runtime builder;
/// `#[tokio::main]` and `#[tokio::test]` do it for you), like
/// `tokio::time::sleep_until`.
///
/// ```
/// use limitful::{Clock, TokioClock};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() {
/// let clock = TokioClock;
/// let start = clock.now();
/// clock.sleep_until(start + Duration::from_secs(60)).await; // virtual under paused time
/// assert_eq!(clock.now() - start, Duration::from_secs(60));
/// # }
/// ```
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

/// Finds out whether a clock can wait where a job is submitted.
///
/// Tokio's timers cannot on a runtime built without `enable_time`, and tokio
/// says so only by panicking when a sleep is made. Inside a timer task that
/// panic is swallowed and every timeout is silently off, so the question is
/// asked by the call that submits a job, whose answer can refuse it.
#[derive(Debug, Default)]
pub(crate) struct SleepCheck {
    /// The clock made a sleep where tokio could not: it needs none of tokio's
    /// timers, and is not asked again.
    needs_no_tokio_timer: AtomicBool,
    /// The latest runtime on which the clock could not wait. Asking is a panic
    /// that is caught, but the application's panic hook sees it, so that
    /// runtime is not asked again.
    cannot_wait: Mutex<Option<Id>>,
}

impl SleepCheck {
    /// Whether `clock` can wait on the current runtime. Call it with no lock
    /// held: the clock is the caller's code.
    ///
    /// Where tokio's timers work, `clock` is not asked, so a clock of the
    /// caller's own sees no call that is not a real wait. Where they do not,
    /// only a clock that needs none of them can still wait, and making it
    /// sleep once is the only way to find out.
    pub(crate) fn can_sleep(&self, clock: &dyn Clock) -> bool {
        if self.needs_no_tokio_timer.load(Ordering::Relaxed) {
            return true;
        }
        let runtime = Handle::try_current().ok().map(|handle| handle.id());
        if runtime.is_some() && *self.cannot_wait() == runtime {
            return false;
        }
        if makes(|| drop(tokio::time::sleep_until(Instant::now()))) {
            return true;
        }
        let alone = makes(|| drop(clock.sleep_until(clock.now())));
        if alone {
            self.needs_no_tokio_timer.store(true, Ordering::Relaxed);
        } else if runtime.is_some() {
            *self.cannot_wait() = runtime;
        }
        alone
    }

    fn cannot_wait(&self) -> MutexGuard<'_, Option<Id>> {
        self.cannot_wait
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Whether `sleep` ran without a panic.
fn makes(sleep: impl FnOnce()) -> bool {
    match catch_unwind(AssertUnwindSafe(sleep)) {
        Ok(()) => true,
        Err(payload) => {
            drop_quietly(payload);
            false
        }
    }
}

/// A clock that moves only when a test calls [`advance`](ManualClock::advance).
///
/// Clones share one time line. Give one clone to a builder's `clock` and keep
/// another to move the time. It needs no paused runtime and no `test-util`
/// feature of tokio.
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
    /// A clock standing at the current instant. It does not move by itself.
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
    /// # Cancel safety
    ///
    /// Dropping the returned future leaves the clock at the last timer it reached.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{Error, ManualClock, RateController, TimeoutStage};
    /// use std::{convert::Infallible, future::pending, time::Duration};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), limitful::ConfigError> {
    /// let clock = ManualClock::new();
    /// let limit = RateController::builder(1)
    ///     .execution_timeout(Duration::from_secs(5))
    ///     .clock(clock.clone())
    ///     .build()?;
    /// let stuck = limit.spawn(pending::<Result<(), Infallible>>());
    ///
    /// clock.advance(Duration::from_secs(5)).await;
    /// let stage = TimeoutStage::Execution;
    /// assert_eq!(stuck.await, Err(Error::TimedOut { stage }));
    /// # Ok(())
    /// # }
    /// ```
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    /// A clock on tokio's timers that counts the waits it is asked for.
    #[derive(Default)]
    struct Counting(AtomicUsize);

    impl Clock for Counting {
        fn now(&self) -> Instant {
            Instant::now()
        }

        fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            TokioClock.sleep_until(until)
        }
    }

    // Each way to ask is a panic, which reaches the application's panic hook, so
    // a runtime that cannot wait is asked only once
    #[test]
    fn a_runtime_that_cannot_wait_is_asked_once() {
        let (check, clock) = (SleepCheck::default(), Counting::default());
        for runtimes in 1..=2 {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("a runtime");
            runtime.block_on(async {
                for _ in 0..3 {
                    assert!(!check.can_sleep(&clock));
                }
            });
            assert_eq!(clock.0.load(Ordering::Relaxed), runtimes);
        }
    }
}
