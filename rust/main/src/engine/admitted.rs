//! A job the engine accepted, as the code outside the engine holds it.

use std::{
    sync::Arc,
    task::{Context, Poll},
};

use tokio::{
    runtime::{Handle, Id},
    time::Instant,
};

use super::{Effects, Engine, Request, State, Step, Ticket, alarm::Alarm};
use crate::{CancelStage, Clock, ControllerEvent, JobId, JobOutcome, RejectReason, error::Refusal};

/// A job the engine accepted, held by the future that runs it.
///
/// Dropping it reports the job, so declare it after the work: the work is then
/// gone before its slot is released.
pub(crate) struct Admitted {
    engine: Arc<Engine>,
    ticket: Option<Arc<Ticket>>,
    /// The job's own timer: the wait for the end of its execution.
    alarm: Alarm,
    /// The runtime whose timer task serves this job.
    home: Option<Id>,
    /// Set while the work is polled, and while it is dropped after it finished, so
    /// that an unwinding drop is a panic.
    pub(crate) polling: bool,
}

impl Admitted {
    pub(super) fn new(engine: Arc<Engine>, ticket: Arc<Ticket>) -> Self {
        Self {
            engine,
            ticket: Some(ticket),
            alarm: Alarm::default(),
            home: runtime_here(),
            polling: false,
        }
    }

    /// Whether the job is still the caller's to report.
    pub(crate) fn is_open(&self) -> bool {
        self.ticket.is_some()
    }

    /// What the job's future does next: `Pending` while the job waits for its
    /// start.
    ///
    /// A job that waits is timed by the engine's timer task on the runtime
    /// that polls it, so a job that is polled on another runtime than before
    /// takes its place there. Running work also has a wait of its own for its
    /// execution timeout. When that is up, the engine decides under its lock
    /// what it means.
    pub(crate) fn poll_step(&mut self, cx: &mut Context<'_>) -> Poll<Step> {
        let Some(ticket) = &self.ticket else {
            return Poll::Pending;
        };
        // Outside a runtime the job stays where it was served last.
        let here = runtime_here();
        if here.is_some() && here != self.home {
            self.home = here;
            self.engine.rehome(ticket.seq);
        }
        let mut step = Poll::Pending;
        for _ in 0..2 {
            let look = ticket.look(cx);
            step = look.step;
            if matches!(step, Poll::Ready(Step::Abort(_) | Step::Return(_))) {
                self.alarm.clear();
                return step;
            }
            // A job that waits needs no sleep of its own (D-166).
            let due = look.due.filter(|_| step.is_ready());
            if !self.alarm.poll(due, &**self.engine.clock(), cx) {
                return step;
            }
            self.engine.catch_up();
        }
        // A clock whose wait ended twice before its `now` got there: ask again
        // later instead of spinning here.
        cx.waker().wake_by_ref();
        step
    }

    pub(crate) fn watch(&self) -> Option<Watch> {
        self.ticket.as_ref().map(|ticket| Watch {
            engine: Arc::clone(&self.engine),
            ticket: Arc::clone(ticket),
        })
    }

    pub(crate) fn finish(&mut self, outcome: JobOutcome) {
        if let Some(ticket) = self.ticket.take() {
            self.engine.finish(&ticket, outcome);
        }
    }

    pub(crate) fn leave(&mut self) -> Option<Refusal> {
        self.ticket.take().map(|ticket| self.engine.leave(&ticket))
    }

    /// The engine already removed the job.
    pub(crate) fn release(&mut self) {
        self.ticket = None;
    }
}

fn runtime_here() -> Option<Id> {
    Handle::try_current().ok().map(|handle| handle.id())
}

impl Drop for Admitted {
    fn drop(&mut self) {
        if self.polling {
            self.finish(JobOutcome::Panicked);
        } else {
            self.leave();
        }
    }
}

/// Something that accepts jobs: an engine, or a group that picks one.
pub(crate) trait Admission: Send + Sync {
    fn admit(self: Arc<Self>, request: Request) -> Result<Admitted, Refusal>;

    /// The clock that times jobs admitted here.
    fn clock(&self) -> Arc<dyn Clock>;

    /// The clock that will time a job submitted now, for a call that reads its
    /// deadline before it submits. A dynamic group makes the key's child first,
    /// so a refusal can already be decided here: it is announced and returned.
    fn timeline(
        &self,
        _job_id: &JobId,
        _task_name: Option<&Arc<str>>,
    ) -> Result<Arc<dyn Clock>, Refusal> {
        Ok(self.clock())
    }

    /// Counts and announces a refusal decided before submission, and returns it.
    fn refuse(&self, job_id: JobId, task_name: Option<Arc<str>>, refusal: Refusal) -> Refusal;

    /// Announces that a call joined a job in flight.
    fn announce_coalesced(&self, task_name: Option<Arc<str>>, job_id: JobId, caller_id: JobId);
}

/// A look at an accepted job from outside the future that runs it.
pub(crate) struct Watch {
    engine: Arc<Engine>,
    ticket: Arc<Ticket>,
}

impl Watch {
    /// When the job started, if it did.
    pub(crate) fn started(&self) -> Option<Instant> {
        self.ticket.started()
    }

    /// Whether the job has started once everything due by now is done.
    pub(crate) fn starts_now(&self) -> bool {
        self.engine.resume();
        self.started().is_some()
    }

    /// The job's callers changed, or its token fired. A job that nobody wants any
    /// more leaves the queue now, not only when it reaches the head.
    pub(crate) fn review(&self) {
        let seq = self.ticket.seq;
        self.engine
            .commit(|engine, state, effects| engine.review(state, effects, seq));
    }

    /// What the caller gets once the job's future is gone: the engine's verdict,
    /// with the stage the job was in when it was taken out.
    pub(crate) fn left(&self) -> Refusal {
        self.ticket.refusal()
    }

    /// The stage that a caller leaving now is in.
    pub(crate) fn stage(&self) -> CancelStage {
        let state = self.engine.lock();
        match state.jobs.get(&self.ticket.seq) {
            Some(job) => job.place.cancel_stage(),
            // A job that started, unless the engine noted where else it was.
            None => self.ticket.taken_from().unwrap_or(CancelStage::Executing),
        }
    }

    /// False only when the job provably starts later than that.
    pub(crate) fn may_start_by(&self, start_by: Instant) -> bool {
        if self.started().is_some() {
            return true;
        }
        let now = self.engine.clock.now();
        let state = self.engine.lock();
        let now = now.max(state.now);
        let settings = &self.engine.settings;
        let start = state.start_of(settings, self.ticket.seq, (1, 0), now, Some(start_by));
        start_by >= now && start.is_none_or(|start| start <= start_by)
    }
}

impl Admission for Engine {
    fn admit(self: Arc<Self>, request: Request) -> Result<Admitted, Refusal> {
        let ticket = self.submit(request)?;
        Ok(Admitted::new(self, ticket))
    }

    fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.clock)
    }

    fn refuse(&self, job_id: JobId, task_name: Option<Arc<str>>, refusal: Refusal) -> Refusal {
        self.commit(|engine, state, _| engine.reject(state, job_id, task_name, refusal))
    }

    fn announce_coalesced(&self, task_name: Option<Arc<str>>, job_id: JobId, caller_id: JobId) {
        self.commit(|engine, state, _| {
            engine.announce(state, |controller_id, occurred_at| {
                ControllerEvent::CallCoalesced {
                    controller_id,
                    occurred_at,
                    task_name,
                    group: engine.settings.group.clone(),
                    job_id,
                    caller_id,
                }
            });
        });
    }
}

impl Engine {
    /// Starts, queues, parks or refuses a new job. The callers of a shared job
    /// that was accepted get their look at it here, under the lock, so before
    /// any listener hears of it.
    pub(super) fn admit(
        &self,
        state: &mut State,
        effects: &mut Effects,
        request: Request,
        can_time: bool,
    ) -> Result<Arc<Ticket>, Refusal> {
        let callers = request.callers.clone();
        let ticket = self.place(state, effects, request, can_time)?;
        if let (Some(callers), Some(engine)) = (callers, self.me.upgrade()) {
            let ticket = Arc::clone(&ticket);
            callers.accepted(Watch { engine, ticket });
        }
        Ok(ticket)
    }

    /// A job is polled on another runtime than before: that one serves it now.
    /// If the job needs a timer, that runtime is asked whether it has one.
    fn rehome(&self, seq: u64) {
        // The clock is the caller's code: it is asked with no lock held.
        let needs = self.timed
            || self
                .lock()
                .jobs
                .get(&seq)
                .is_some_and(|job| job.start_by.is_some());
        let timed = needs && self.times_here();
        self.commit(|_, state, _| state.rehome(seq, timed));
    }

    /// Announces a refusal and returns it.
    pub(super) fn reject(
        &self,
        state: &mut State,
        job_id: JobId,
        task_name: Option<Arc<str>>,
        refusal: Refusal,
    ) -> Refusal {
        if let Some(reason) = RejectReason::of(&refusal) {
            state.rejected += 1;
            self.announce(state, |controller_id, occurred_at| {
                ControllerEvent::JobRejected {
                    controller_id,
                    occurred_at,
                    task_name,
                    group: self.settings.group.clone(),
                    job_id,
                    reason,
                }
            });
        }
        refusal
    }
}
