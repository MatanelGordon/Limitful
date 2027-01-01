//! One timer task per engine, alive only while something is due.

use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::{Arc, Weak},
    task::Poll,
};

use tokio::{runtime::Handle, sync::Notify, time::Instant};

use super::Engine;

/// Whether the timer task exists, and when it will wake.
#[derive(Default)]
pub(super) struct Timer {
    /// The moment the running task sleeps until; `None` when no task runs.
    armed: Option<Instant>,
    /// Counts the tasks started, so that an old one cannot disarm a newer one.
    generation: u64,
    /// Where to start the task when the current thread has no runtime.
    runtime: Option<Handle>,
}

impl Timer {
    /// Remembers the caller's runtime. Returns whether timers can run at all.
    pub(super) fn attach(&mut self) -> bool {
        if let Ok(handle) = Handle::try_current() {
            self.runtime = Some(handle);
        }
        self.runtime.is_some()
    }

    /// Makes sure the task wakes no later than `due`.
    pub(super) fn arm(&mut self, due: Option<Instant>, engine: &Weak<Engine>, wake: &Arc<Notify>) {
        let Some(due) = due else { return };
        match self.armed {
            Some(armed) if armed <= due => {}
            Some(_) => {
                self.armed = Some(due);
                wake.notify_one();
            }
            None => {
                let Some(runtime) = &self.runtime else { return };
                self.armed = Some(due);
                self.generation += 1;
                runtime.spawn(drive(engine.clone(), Arc::clone(wake), self.generation));
            }
        }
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
async fn drive(engine: Weak<Engine>, wake: Arc<Notify>, generation: u64) {
    let _disarm = Disarm(engine.clone(), generation);
    loop {
        let sleep = {
            let Some(engine) = engine.upgrade() else {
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

/// Lets a new task start if this one is dropped, as when its runtime shuts down.
struct Disarm(Weak<Engine>, u64);

impl Drop for Disarm {
    fn drop(&mut self) {
        if let Some(engine) = self.0.upgrade() {
            engine.timer_ended(self.1);
        }
    }
}
