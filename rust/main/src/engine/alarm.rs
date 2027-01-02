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

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        task::Waker,
        time::Duration,
    };

    use super::*;

    /// Counts the waits it is asked for. None of them ends.
    #[derive(Default)]
    struct Waits(AtomicUsize);

    impl Clock for Waits {
        fn now(&self) -> Instant {
            Instant::now()
        }

        fn sleep_until(&self, _: Instant) -> BoxFuture<'static, ()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(std::future::pending())
        }
    }

    fn runtime() -> tokio::runtime::Runtime {
        let mut builder = tokio::runtime::Builder::new_current_thread();
        builder.build().expect("a runtime")
    }

    // QA-014 across runtimes: a job's wait belongs to the runtime that polls the
    // job. It is made again when another runtime polls, and not at all outside one
    #[test]
    fn the_wait_follows_the_runtime_that_polls() {
        let (clock, mut alarm) = (Waits::default(), Alarm::default());
        let waits = || clock.0.load(Ordering::Relaxed);
        let cx = &mut Context::from_waker(Waker::noop());
        let due = Some(Instant::now() + Duration::from_secs(60));
        assert!(!alarm.poll(due, &clock, cx));
        assert_eq!(waits(), 0, "outside a runtime nothing can time the wait");
        let (first, second) = (runtime(), runtime());
        {
            let _inside = first.enter();
            assert!(!alarm.poll(due, &clock, cx));
            assert!(!alarm.poll(due, &clock, cx));
            assert_eq!(waits(), 1, "one wait for one moment");
            let later = due.map(|at| at + Duration::from_secs(1));
            assert!(!alarm.poll(later, &clock, cx));
            assert_eq!(waits(), 2, "another moment, another wait");
        }
        let _inside = second.enter();
        let later = due.map(|at| at + Duration::from_secs(1));
        assert!(!alarm.poll(later, &clock, cx));
        assert_eq!(waits(), 3, "another runtime, another wait");
        assert!(!alarm.poll(None, &clock, cx));
        assert!(alarm.0.is_none(), "nothing to wait for");
    }

    // The moment has come when the clock's wait ends, and only then
    #[test]
    fn the_alarm_goes_off_when_the_clocks_wait_ends() {
        let clock = crate::ManualClock::new();
        let mut alarm = Alarm::default();
        let cx = &mut Context::from_waker(Waker::noop());
        let (runtime, due) = (runtime(), clock.now() + Duration::from_secs(1));
        let _inside = runtime.enter();
        assert!(!alarm.poll(Some(due), &clock, cx));
        runtime.block_on(clock.advance(Duration::from_secs(1)));
        assert!(alarm.poll(Some(due), &clock, cx));
    }
}
