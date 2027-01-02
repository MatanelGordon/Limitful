//! A job's own timer, kept by the future that runs the job.

use std::{
    sync::Mutex,
    task::{Context, Poll},
};

use tokio::{
    runtime::{Handle, Id},
    time::Instant,
};

use crate::{BoxFuture, Clock};

/// The wait for the moment at which a job's current stage runs out of time: its
/// deadline, its queue-wait, pre-admission or execution timeout.
///
/// The job's future holds it and polls it, so the wait is a timer of whichever
/// runtime polls that future. No other runtime can delay it by being idle,
/// blocked or gone, and a job that is not polled needs no timer: the engine
/// applies what is overdue whenever it changes.
#[derive(Default)]
pub(super) struct Alarm(Option<Set>);

struct Set {
    at: Instant,
    /// The runtime the wait was made in. A wait of another runtime is not
    /// trusted: that runtime may not be driven, and may be gone.
    runtime: Id,
    /// Only ever reached through `get_mut`. The mutex is here to make a future
    /// that is only `Send` shareable, as the job's future is.
    sleep: Mutex<BoxFuture<'static, ()>>,
}

impl Alarm {
    /// Whether the moment `due` has come. If not, the task of `cx` is woken
    /// when it does.
    ///
    /// Call it with no lock held: the clock is the caller's code.
    pub(super) fn poll(
        &mut self,
        due: Option<Instant>,
        clock: &dyn Clock,
        cx: &mut Context<'_>,
    ) -> bool {
        let (Some(at), Ok(runtime)) = (due, Handle::try_current()) else {
            // Nothing to wait for, or nothing here that could time the wait.
            self.0 = None;
            return false;
        };
        let runtime = runtime.id();
        if !matches!(&self.0, Some(set) if set.at == at && set.runtime == runtime) {
            // Drop the old wait first, and only then ask the clock for another.
            self.0 = None;
            let sleep = Mutex::new(clock.sleep_until(at));
            self.0 = Some(Set { at, runtime, sleep });
        }
        let Some(set) = &mut self.0 else { return false };
        let sleep = set
            .sleep
            .get_mut()
            .unwrap_or_else(|poison| poison.into_inner());
        match sleep.as_mut().poll(cx) {
            Poll::Ready(()) => {
                self.0 = None;
                true
            }
            Poll::Pending => false,
        }
    }

    pub(super) fn clear(&mut self) {
        self.0 = None;
    }
}
