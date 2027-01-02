//! What an engine does as the child of a dynamic group controller.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::time::Instant;

use super::{Admitted, Engine, Request, State};
use crate::{Clock, ControllerState, Error, JobId, error::Refusal};

/// The dynamic controller that owns a child engine.
pub(crate) struct Parent {
    /// Times the child's idleness. `None` when the child reads that same clock.
    pub(crate) clock: Option<Arc<dyn Clock>>,
    /// Called once the child has closed in a shutdown, with no lock held.
    pub(crate) closed: Box<dyn Fn() + Send + Sync>,
    /// Set when the parent begins to cancel pending work. From then on no child
    /// starts or accepts a job, whether or not it has been told to close yet.
    pub(crate) cancelling: Arc<AtomicBool>,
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

    /// Whether the parent is cancelling its pending work: nothing starts here
    /// any more.
    pub(super) fn starts_are_over(&self) -> bool {
        let parent = self.settings.parent.as_ref();
        parent.is_some_and(|parent| parent.cancelling.load(Ordering::SeqCst))
    }

    /// Waits until a change that another thread is making has ended. A change
    /// that begins later sees everything set before this call.
    pub(crate) fn settle(&self) {
        drop(self.lock());
    }

    /// Accepts the job or refuses it, unless the engine was retired: then the
    /// request comes back, for the child that replaces this one.
    pub(crate) fn admit_live(self: &Arc<Self>, request: Request) -> Entry {
        let can_time = self.can_time(&request);
        let outcome = self.commit(|engine, state, effects| {
            if state.retired {
                return Err(Box::new(request));
            }
            if engine.starts_are_over() {
                // The parent is closing, and this child has not been told yet.
                let job_id = request.options.id.unwrap_or_else(JobId::generate);
                if let Some(callers) = &request.callers {
                    callers.end();
                }
                return Ok(Err(engine.reject(
                    state,
                    job_id,
                    request.task_name,
                    Error::Closed,
                )));
            }
            Ok(engine.admit(state, effects, request, can_time))
        });
        match outcome {
            Ok(decided) => {
                Entry::Decided(decided.map(|ticket| Admitted::new(Arc::clone(self), ticket)))
            }
            Err(request) => Entry::Retired(request),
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
            // Nothing is due any more: let the timer tasks end.
            state.timers.wake_all();
            (idle_for, state.closer.take())
        };
        if let Some(closer) = closer {
            let _ = closer.complete(());
        }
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

    const ONE_SLOT: Gate = Gate::Slots {
        limit: 1,
        effective: 1,
    };

    fn child(clock: &ManualClock) -> Arc<Engine> {
        let settings = QueueOptions::new(1).settings("owner".into(), Some("acme".into()));
        let clock = Arc::new(clock.clone());
        Engine::new(settings, ONE_SLOT, clock, Hub::new(None), None, None)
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
            cancelling: Arc::default(),
        });
        let engine = Engine::new(
            settings,
            ONE_SLOT,
            Arc::new(own),
            Hub::new(None),
            None,
            None,
        );
        let Entry::Decided(Ok(job)) = submit(&engine) else {
            panic!("the job starts")
        };
        drop(job);
        let emptied = parents.now();
        assert_eq!(engine.idle_since(emptied + SECOND), Some(emptied));
    }

    // DGC-023, D-248: once the parent cancels its pending work, a child that has
    // not been told to close yet starts nothing and accepts nothing
    #[test]
    fn a_child_of_a_cancelling_parent_starts_and_accepts_nothing() {
        let clock = ManualClock::new();
        let cancelling = Arc::new(AtomicBool::new(false));
        let mut settings = QueueOptions::new(1).settings("owner".into(), Some("acme".into()));
        settings.parent = Some(Parent {
            clock: None,
            closed: Box::new(|| {}),
            cancelling: Arc::clone(&cancelling),
        });
        let engine = Engine::new(
            settings,
            ONE_SLOT,
            Arc::new(clock),
            Hub::new(None),
            None,
            None,
        );
        let Entry::Decided(Ok(running)) = submit(&engine) else {
            panic!("the first job starts")
        };
        let Entry::Decided(Ok(queued)) = submit(&engine) else {
            panic!("the second job is queued")
        };

        cancelling.store(true, Ordering::SeqCst);
        drop(running);
        assert!(queued.watch().is_some_and(|job| !job.starts_now()));
        let Entry::Decided(Err(refusal)) = submit(&engine) else {
            panic!("nothing is accepted any more")
        };
        assert_eq!(refusal, Error::Closed);
        let reading = engine.read();
        assert_eq!((reading.in_flight, reading.queued), (0, 1));
    }
}
