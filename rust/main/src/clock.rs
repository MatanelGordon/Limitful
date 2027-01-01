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

/// Tokio's clock. Waiting needs a tokio runtime with time enabled.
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
}

/// How often `advance` yields at each step, so woken tasks run before time moves on.
const SETTLE_YIELDS: usize = 32;

impl ManualClock {
    /// A clock standing at the current instant.
    #[must_use]
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Timeline {
            now: Instant::now(),
            next_id: 0,
            sleepers: BTreeMap::new(),
        })))
    }

    /// Moves time forward by `duration`, stopping at every timer on the way and
    /// letting woken tasks run.
    ///
    /// On a `current_thread` runtime, which `#[tokio::test]` uses, tasks woken by
    /// a timer have run before this returns. On a multi-threaded runtime other
    /// workers may still be busy.
    ///
    /// Dropping the returned future leaves the clock at the last timer it reached.
    pub async fn advance(&self, duration: Duration) {
        settle().await;
        let target = {
            let time = self.lock();
            time.now.checked_add(duration).unwrap_or(time.now)
        };
        while let Some(waker) = self.step(target) {
            waker.wake();
            settle().await;
        }
        settle().await;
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
}

async fn settle() {
    for _ in 0..SETTLE_YIELDS {
        tokio::task::yield_now().await;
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
        self.lock().now
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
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
        let mut time = this.clock.lock();
        if time.now >= this.until {
            if let Some(id) = this.id.take() {
                time.sleepers.remove(&(this.until, id));
            }
            return Poll::Ready(());
        }
        let id = *this.id.get_or_insert_with(|| {
            time.next_id += 1;
            time.next_id
        });
        time.sleepers.insert((this.until, id), cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for ManualSleep {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            self.clock.lock().sleepers.remove(&(self.until, id));
        }
    }
}
