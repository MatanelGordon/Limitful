//! One timer task per engine, alive only while something is due.

use std::{
    future::{Future, poll_fn},
    panic::{AssertUnwindSafe, catch_unwind},
    pin::pin,
    sync::{
        Arc, Weak,
        atomic::{AtomicU8, Ordering},
    },
    task::Poll,
};

use tokio::{runtime::Handle, sync::Notify, time::Instant};

use super::Engine;
use crate::{Clock, events::drop_quietly};

/// Whether the timer task can sleep on the current runtime.
///
/// Tokio's clock cannot on a runtime built without `enable_time`, and tokio
/// says so only by panicking when a sleep is made. In the timer task that
/// panic would be swallowed and every timeout silently off, so the question is
/// asked here, by the call that submits a job, and the answer refuses the job.
///
/// Where tokio's timers work, `clock` is not asked: a clock of the caller's
/// own sees no call that is not a real wait. Where they do not, only a clock
/// that needs none of tokio's timers can still sleep, and making one sleep is
/// the only way to find out.
pub(super) fn can_sleep(clock: &dyn Clock) -> bool {
    let _ = (clock, makes(|| ()));
    Handle::try_current().is_ok()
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

/// Whether the timer task exists, and when it will wake.
#[derive(Default)]
pub(super) struct Timer {
    /// The moment the running task sleeps until; `None` when no task runs.
    armed: Option<Instant>,
    /// Counts the tasks started, so that an old one cannot disarm a newer one.
    generation: u64,
    /// Where to start the task when the current thread has no runtime.
    runtime: Option<Handle>,
    /// Whether the clock is known to sleep on the runtime of the submission
    /// at hand. The task never starts on a runtime where that was not checked.
    sleeps: bool,
}

impl Timer {
    /// Records what [`can_sleep`] found for the submission that follows, or
    /// `false` when that submission needs no timer and nothing was asked.
    pub(super) fn found(&mut self, sleeps: bool) {
        self.sleeps = sleeps;
    }

    /// Remembers the caller's runtime, if the task can run there. Returns
    /// whether timers can run at all.
    pub(super) fn attach(&mut self) -> bool {
        if let Some(handle) = self.here() {
            self.runtime = Some(handle);
        }
        self.runtime.is_some()
    }

    /// The caller's runtime, if the task can run there.
    pub(super) fn here(&self) -> Option<Handle> {
        Handle::try_current().ok().filter(|_| self.sleeps)
    }

    /// Starts the task on this runtime when the one seen last has shut down.
    pub(super) fn offer(&mut self, runtime: Handle) {
        self.runtime = Some(runtime);
    }

    /// Makes sure the task wakes no later than `due`. Returns `true` when the
    /// task is needed and the runtime for it turned out to have shut down.
    pub(super) fn arm(
        &mut self,
        due: Option<Instant>,
        engine: &Weak<Engine>,
        wake: &Arc<Notify>,
    ) -> bool {
        let Some(due) = due else { return false };
        match self.armed {
            Some(armed) if armed <= due => {}
            Some(_) => {
                self.armed = Some(due);
                wake.notify_one();
            }
            None => {
                let Some(runtime) = &self.runtime else {
                    return false;
                };
                self.armed = Some(due);
                self.generation += 1;
                let watch = Arc::new(AtomicU8::new(STARTING));
                let lifeline = Lifeline {
                    engine: engine.clone(),
                    generation: self.generation,
                    watch: Arc::clone(&watch),
                };
                runtime.spawn(drive(lifeline, Arc::clone(wake)));
                // A runtime that has shut down drops the task inside `spawn`.
                // Forget that runtime: the caller offers another one.
                let started =
                    watch.compare_exchange(STARTING, WATCHED, Ordering::AcqRel, Ordering::Acquire);
                if started.is_err() {
                    self.armed = None;
                    self.runtime = None;
                    return true;
                }
            }
        }
        false
    }

    /// Records what the running task will do next.
    pub(super) fn set(&mut self, next: Option<Instant>) {
        self.armed = next;
    }

    /// Records that the task of this generation is gone.
    pub(super) fn ended(&mut self, generation: u64) {
        if self.generation == generation {
            self.armed = None;
        }
    }
}

/// Sleeps until the next due moment, lets the engine act, and repeats. It ends
/// when nothing is due or the engine is gone, and never keeps the engine alive.
async fn drive(lifeline: Lifeline, wake: Arc<Notify>) {
    loop {
        let sleep = {
            let Some(engine) = lifeline.engine.upgrade() else {
                return;
            };
            let Some(next) = engine.tick() else { return };
            engine.clock().sleep_until(next)
        };
        let mut sleep = pin!(sleep);
        let mut woken = pin!(wake.notified());
        poll_fn(|cx| {
            if sleep.as_mut().poll(cx).is_ready() || woken.as_mut().poll(cx).is_ready() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

/// `arm` has not seen the task start yet.
const STARTING: u8 = 0;
/// The task tells the engine when it goes.
const WATCHED: u8 = 1;
/// The task is gone.
const GONE: u8 = 2;

/// Tells the engine that its timer task is gone, however it went.
///
/// It is an argument of the task, so it is dropped with a task that never ran,
/// as when the task's runtime shuts down first. The engine then starts a task
/// on a runtime that is left, so jobs waiting there keep their timeouts.
struct Lifeline {
    engine: Weak<Engine>,
    generation: u64,
    watch: Arc<AtomicU8>,
}

impl Drop for Lifeline {
    fn drop(&mut self) {
        // Dropped inside `spawn`: `arm` holds the engine's lock and sees it by itself.
        if self.watch.swap(GONE, Ordering::AcqRel) != WATCHED {
            return;
        }
        if let Some(engine) = self.engine.upgrade() {
            // A task that panicked would panic again: wait for the next commit.
            engine.timer_ended(self.generation, !std::thread::panicking());
        }
    }
}
