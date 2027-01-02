//! What an engine does as the child of a dynamic group controller.

use std::{sync::Arc, time::Duration};

use tokio::time::Instant;

use super::{Admitted, Engine, Request, State};
use crate::{Clock, ControllerState, error::Refusal};

/// The dynamic controller that owns a child engine.
pub(crate) struct Parent {
    /// Times the child's idleness. `None` when the child reads that same clock.
    pub(crate) clock: Option<Arc<dyn Clock>>,
    /// Called once the child has closed in a shutdown, with no lock held.
    pub(crate) closed: Box<dyn Fn() + Send + Sync>,
}

/// What a child did with a submission.
pub(crate) enum Entry {
    Decided(Result<Admitted, Refusal>),
    /// The child was evicted first and the job is untouched.
    Retired(Box<Request>),
}

impl Engine {
    /// The parent's time, when the engine's own clock is another one. It is read
    /// before the lock is taken, like every clock.
    pub(super) fn parent_now(&self) -> Option<Instant> {
        let clock = self.settings.parent.as_ref()?.clock.as_ref()?;
        Some(clock.now())
    }

    pub(super) fn tell_parent_closed(&self) {
        if let Some(parent) = &self.settings.parent {
            (parent.closed)();
        }
    }

    /// Accepts the job or refuses it, unless the engine was retired: then the
    /// request comes back, for the child that replaces this one.
    pub(crate) fn admit_live(self: &Arc<Self>, request: Request) -> Entry {
        let timer_here = self.timer_here(&request);
        let outcome = self.commit(|engine, state, effects| {
            if state.retired {
                return Err(request);
            }
            Ok(engine.admit(state, effects, request, timer_here))
        });
        match outcome {
            Ok(decided) => Entry::Decided(decided.map(|ticket| Admitted {
                engine: Arc::clone(self),
                ticket: Some(ticket),
                polling: false,
            })),
            Err(request) => Entry::Retired(Box::new(request)),
        }
    }

    /// Since when the engine holds no job, queued, running or waiting for room.
    /// `None` while it holds one. `now` is the parent's time.
    pub(crate) fn idle_since(&self, now: Instant) -> Option<Instant> {
        self.lock().idle_since(now)
    }

    /// Closes the engine for good if it has held no job for `at_least`, and
    /// returns how long it was idle. No job can enter between the check and the
    /// closing, and none enters afterwards.
    pub(crate) fn retire_if_idle(&self, now: Instant, at_least: Duration) -> Option<Duration> {
        let (idle_for, closer) = {
            let mut state = self.lock();
            let since = state.idle_since(now)?;
            let idle_for = now.saturating_duration_since(since);
            if state.phase == ControllerState::Closed || idle_for < at_least {
                return None;
            }
            state.retired = true;
            state.phase = ControllerState::Closed;
            state.abort_at = None;
            (idle_for, state.closer.take())
        };
        if let Some(closer) = closer {
            let _ = closer.complete(());
        }
        // Nothing is due any more: let the timer task end.
        self.wake.notify_one();
        Some(idle_for)
    }
}

impl State {
    /// Notes whether the engine holds a job, after a change.
    pub(super) fn track_idleness(&mut self, now: Instant) {
        if self.jobs.is_empty() {
            self.idle_since.get_or_insert(now);
        } else {
            self.idle_since = None;
        }
    }

    fn idle_since(&mut self, now: Instant) -> Option<Instant> {
        self.jobs
            .is_empty()
            .then(|| *self.idle_since.get_or_insert(now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        JobOptions, ManualClock, builder::QueueOptions, controller::request, engine::Gate,
        events::Hub,
    };

    const SECOND: Duration = Duration::from_secs(1);

    fn child(clock: &ManualClock) -> Arc<Engine> {
        let settings = QueueOptions::new(1).settings("owner".into(), Some("acme".into()));
        let gate = Gate::Slots {
            limit: 1,
            effective: 1,
        };
        Engine::new(
            settings,
            gate,
            Arc::new(clock.clone()),
            Hub::new(None),
            None,
            None,
        )
    }

    fn submit(engine: &Arc<Engine>) -> Entry {
        engine.admit_live(request(JobOptions::new()))
    }

    // DGC-010, DGC-011: an engine that holds a job does not retire, however
    // long ago it was created
    #[test]
    fn an_engine_with_a_job_does_not_retire() {
        let clock = ManualClock::new();
        let engine = child(&clock);
        let created = clock.now();
        let Entry::Decided(Ok(running)) = submit(&engine) else {
            panic!("the first job starts")
        };
        let Entry::Decided(Ok(queued)) = submit(&engine) else {
            panic!("the second job is queued")
        };
        let later = created + SECOND * 100;
        assert_eq!(engine.idle_since(later), None);
        assert_eq!(engine.retire_if_idle(later, SECOND), None);
        drop(running);
        assert_eq!(engine.retire_if_idle(later, SECOND), None, "one is left");
        drop(queued);
        assert_eq!(engine.idle_since(later), Some(created));
    }

    // DGC-016, DGC-012: a job that finds a child just after its eviction is
    // handed back untouched, so it can go to the child that replaces it
    #[test]
    fn a_retired_engine_hands_the_job_back() {
        let clock = ManualClock::new();
        let engine = child(&clock);
        let now = clock.now();
        // An engine that never held a job is idle from the first time it is asked.
        assert_eq!(engine.idle_since(now), Some(now));
        assert_eq!(engine.retire_if_idle(now + SECOND, SECOND * 2), None);
        assert_eq!(
            engine.retire_if_idle(now + SECOND * 2, SECOND * 2),
            Some(SECOND * 2)
        );

        let options = JobOptions::new().id("late");
        let Entry::Retired(untouched) = engine.admit_live(request(options)) else {
            panic!("a retired engine accepts nothing")
        };
        assert_eq!(untouched.options.id, Some("late".into()));
        let reading = engine.read();
        assert_eq!(reading.state, crate::ControllerState::Closed);
        assert_eq!(
            (reading.in_flight, reading.queued, reading.rejected),
            (0, 0, 0)
        );
        assert_eq!(
            engine.retire_if_idle(now + SECOND * 9, SECOND),
            None,
            "only once"
        );
        futures::executor::block_on(engine.closed());
    }

    // DGC-032: idleness is timed by the parent's clock when the child has its own
    #[test]
    fn idleness_follows_the_parents_clock() {
        let (own, parents) = (ManualClock::new(), ManualClock::new());
        let mut settings = QueueOptions::new(1).settings("owner".into(), Some("acme".into()));
        settings.parent = Some(Parent {
            clock: Some(Arc::new(parents.clone())),
            closed: Box::new(|| {}),
        });
        let gate = Gate::Slots {
            limit: 1,
            effective: 1,
        };
        let engine = Engine::new(settings, gate, Arc::new(own), Hub::new(None), None, None);
        let Entry::Decided(Ok(job)) = submit(&engine) else {
            panic!("the job starts")
        };
        drop(job);
        let emptied = parents.now();
        assert_eq!(engine.idle_since(emptied + SECOND), Some(emptied));
    }
}
