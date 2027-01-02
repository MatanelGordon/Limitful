//! One timer task per accumulator, alive only while something is due.

use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::{Arc, Weak},
    task::Poll,
};

use tokio::{sync::Notify, time::Instant};

use crate::BoxFuture;

/// What the timer task needs from its accumulator.
pub(super) trait Timed: Send + Sync {
    /// Does everything that is due and returns when to come back, if ever.
    fn tick(&self) -> Option<Instant>;

    fn sleep_until(&self, at: Instant) -> BoxFuture<'static, ()>;

    /// The task of this generation is gone. `lost` when its runtime dropped it.
    fn timer_ended(&self, generation: u64, lost: bool);
}

/// Whether the timer task exists, and when it will wake.
#[derive(Default)]
pub(super) struct Timer {
    /// The moment the running task sleeps until; `None` when no task runs.
    armed: Option<Instant>,
    /// Counts the tasks started, so that an old one cannot disarm a newer one.
    generation: u64,
}

/// What to do, once the lock is released, so that the timer wakes in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum Arm {
    #[default]
    Nothing,
    /// Wake the running task: something is due earlier than it expects.
    Wake,
    /// Start a task of this generation.
    Start(u64),
}

impl Timer {
    /// Makes sure a task wakes no later than `due`. A task is started only when
    /// there is a runtime to start it on.
    pub(super) fn arm(&mut self, due: Option<Instant>, can_start: bool) -> Arm {
        let Some(due) = due else { return Arm::Nothing };
        match self.armed {
            Some(armed) if armed <= due => Arm::Nothing,
            Some(_) => {
                self.armed = Some(due);
                Arm::Wake
            }
            None if can_start => {
                self.armed = Some(due);
                self.generation += 1;
                Arm::Start(self.generation)
            }
            None => Arm::Nothing,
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

/// Sleeps until the next due moment, lets the accumulator act, and repeats. It
/// ends when nothing is due or the accumulator is gone, and never keeps the
/// accumulator alive.
pub(super) async fn drive(home: Weak<dyn Timed>, wake: Arc<Notify>, generation: u64) {
    let mut ending = Ending {
        home: home.clone(),
        generation,
        lost: true,
    };
    loop {
        let sleep = {
            let next = home.upgrade().and_then(|home| {
                let next = home.tick()?;
                Some(home.sleep_until(next))
            });
            let Some(sleep) = next else {
                ending.lost = false;
                return;
            };
            sleep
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

/// Tells the accumulator that its timer task is gone, also when the task is
/// dropped with its runtime.
struct Ending {
    home: Weak<dyn Timed>,
    generation: u64,
    lost: bool,
}

impl Drop for Ending {
    fn drop(&mut self) {
        if let Some(home) = self.home.upgrade() {
            home.timer_ended(self.generation, self.lost);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_task_is_started_once_and_woken_for_an_earlier_moment() {
        let now = Instant::now();
        let later = now + Duration::from_secs(2);
        let mut timer = Timer::default();
        assert_eq!(timer.arm(None, true), Arm::Nothing);
        assert_eq!(timer.arm(Some(later), false), Arm::Nothing);
        assert_eq!(timer.arm(Some(later), true), Arm::Start(1));
        assert_eq!(timer.arm(Some(later), true), Arm::Nothing);
        assert_eq!(timer.arm(Some(now), true), Arm::Wake);
        timer.ended(0);
        assert_eq!(timer.arm(Some(now), true), Arm::Nothing);
        timer.ended(1);
        assert_eq!(timer.arm(Some(now), true), Arm::Start(2));
        timer.set(None);
        assert_eq!(timer.arm(Some(now), true), Arm::Start(3));
    }
}
