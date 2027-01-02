//! Every state change of an engine. All of it runs under the engine's lock.

use std::sync::Arc;

use tokio::time::Instant;

use super::{
    Effects, Engine, Gate, Job, Place, Readiness, Request, State, Ticket, forecast::NEWCOMER,
    next_seq, ticket::Phase,
};
use crate::{
    CancelCause, CancelStage, ControllerEvent, ControllerState, Error, JobId, JobOutcome, Overflow,
    TimeoutStage, error::Refusal,
};

/// The most jobs started under one hold of the lock. The rest follows at once.
const MAX_STARTS: usize = 256;

impl Engine {
    /// [`admit`](Self::admit) without what it tells the callers of a shared job.
    pub(super) fn place(
        &self,
        state: &mut State,
        effects: &mut Effects,
        request: Request,
        can_time: bool,
    ) -> Result<Arc<Ticket>, Refusal> {
        let Request {
            options,
            task_name,
            dedupe,
            callers,
        } = request;
        let job_id = options.id.clone().unwrap_or_else(JobId::generate);
        if state.phase == ControllerState::Created {
            self.enter(state, ControllerState::Running);
        }
        // Time may have passed since the last commit: earlier jobs go first.
        self.advance(state, effects);

        let mut start_by = options
            .deadline
            .and_then(|deadline| deadline.resolve(state.now));
        if let (Some(callers), Some(start_by)) = (&callers, start_by) {
            callers.submitted(start_by);
        }
        // A twin that was cancelled or ran out of time will never run, though its
        // caller may not have taken it out yet: it does not hold the key.
        if let Some(&twin) = dedupe.as_ref().and_then(|key| state.keys.get(key)) {
            // Its place is free now, whatever becomes of the newcomer.
            if self.drop_if_stale(state, effects, twin) {
                self.pump(state, effects);
            }
        }
        let mut accepted = self.check(state, &options, dedupe.as_ref(), start_by, can_time);
        // The first caller's deadline is its own: others who joined its shared
        // job do not depend on it, and nothing is announced as refused for it.
        if matches!(accepted, Err(Error::DeadlineUnreachable))
            && callers.as_ref().is_some_and(|it| it.turn_first_away())
        {
            start_by = None;
            accepted = self.check(state, &options, dedupe.as_ref(), start_by, can_time);
        }
        let (cost, timed) = match accepted {
            Ok(accepted) => accepted,
            Err(refusal) => {
                if let Some(callers) = &callers {
                    callers.end();
                }
                return Err(self.reject(state, job_id, task_name, refusal));
            }
        };

        let seq = next_seq();
        effects.newcomer = Some(seq);
        let ticket = Ticket::new(seq, job_id, task_name);
        let job = Job {
            ticket: Arc::clone(&ticket),
            // Not admitted yet.
            place: Place::Waiting,
            priority: options.priority.unwrap_or(0),
            cost,
            submitted: state.now,
            start_by,
            timeout: None,
            expiry: None,
            cancellation: options.cancellation,
            callers,
            dedupe,
            runtime: None,
        };
        if job.is_cancelled() {
            self.announce_finished(state, &job, cancelled(CancelStage::PreAdmission));
            return Err(Error::Cancelled {
                stage: CancelStage::PreAdmission,
            });
        }

        state.admit_job(seq, job, timed);
        // A shared job takes its deadline from its callers, who may all be gone.
        if self.settle_callers(state, effects, seq, false) {
            return Err(ticket.refusal());
        }
        let nobody_ahead = state.queue.is_empty() && state.waiting.is_empty();
        if nobody_ahead && self.try_start(state, effects, seq) {
            return Ok(ticket);
        }
        let Err(refusal) = self.find_place(state, effects, seq) else {
            return Ok(ticket);
        };
        // It was never queued and never waited: only its runtime knows of it.
        if let Some(job) = state.jobs.remove(&seq) {
            state.revocable.remove(&seq);
            state.timers.leave(job.runtime);
            if let Some(callers) = job.callers {
                callers.end();
            }
        }
        // Only if this job is the one the engine waits with at the shared
        // ceiling. A queued head keeps its place in that line.
        if state.registered == Some(seq) {
            self.settle_registration(state, effects, None);
        }
        // Nobody waits for the moment this job looked at.
        self.pump(state, effects);
        let (id, name) = (ticket.job_id.clone(), ticket.task_name.clone());
        Err(self.reject(state, id, name, refusal))
    }

    /// Queues or parks the admitted job, or says why there is no place for it.
    fn find_place(
        &self,
        state: &mut State,
        effects: &mut Effects,
        seq: u64,
    ) -> Result<(), Refusal> {
        let mut swept = false;
        loop {
            let refusal = match self.settings.overflow {
                _ if state.queue.len() < state.max_queued => {
                    self.enqueue(state, effects, seq);
                    self.pump(state, effects);
                    return Ok(());
                }
                Overflow::Reject => Error::QueueFull,
                Overflow::Wait { max_waiting } if state.waiting.len() >= max_waiting => {
                    Error::WaitingRoomFull
                }
                Overflow::Wait { .. } | Overflow::UnboundedWait => {
                    self.park(state, effects, seq);
                    return Ok(());
                }
            };
            // A job that was cancelled or ran out of time will never run, though its
            // caller may not have taken it out yet: it does not hold a place.
            if swept || !self.drop_stale(state, effects) {
                return Err(refusal);
            }
            swept = true;
            self.pump(state, effects);
        }
    }

    /// Everything that can refuse a job before the queue is looked at. Returns
    /// the job's cost, and whether it needs a timer.
    fn check(
        &self,
        state: &mut State,
        options: &crate::JobOptions,
        dedupe: Option<&super::DedupeKey>,
        start_by: Option<Instant>,
        can_time: bool,
    ) -> Result<(u32, bool), Refusal> {
        if state.phase != ControllerState::Running {
            return Err(Error::Closed);
        }
        let cost = state.gate.cost(options)?;
        let timed = state.gate.is_timed()
            || start_by.is_some()
            || self.sampler.is_some()
            || self.settings.pre_admission_timeout.is_some()
            || self.settings.queue_wait_timeout.is_some()
            || self.settings.execution_timeout.is_some()
            || self.settings.graceful_shutdown_period.is_some();
        // The timers of this job run on the runtime of this call, and no other
        // runtime is relied on: one seen before may be idle or gone by now.
        // `can_time` is false where that runtime has no timer to wait with.
        if timed && (tokio::runtime::Handle::try_current().is_err() || !can_time) {
            return Err(Error::InvalidJobOptions {
                reason: "throughput limits, deadlines, timeouts, samplers and grace periods need a tokio runtime with time enabled; submit from inside one"
                    .into(),
            });
        }
        if let Some(key) = dedupe.filter(|key| state.keys.contains_key(*key)) {
            return Err(Error::AlreadyQueued { key: key.1.clone() });
        }
        if let Some(start_by) = start_by {
            let priority = options.priority.unwrap_or(0);
            let now = state.now;
            let newcomer = (cost, priority);
            let start = state.start_of(&self.settings, NEWCOMER, newcomer, now, Some(start_by));
            let too_late = start_by < now || start.is_some_and(|start| start > start_by);
            if too_late {
                return Err(Error::DeadlineUnreachable);
            }
        }
        Ok((cost, timed))
    }

    /// Applies everything that became due, in the order in which it became
    /// due, then starts what may start.
    pub(super) fn advance(&self, state: &mut State, effects: &mut Effects) {
        // Once the grace period is over nothing starts, however late this look
        // is (D-248). Until then, a start allowed at this very moment wins over
        // a deadline at this moment.
        let grace_over = state.abort_at.filter(|&at| at <= state.now);
        if grace_over.is_none() {
            self.pump(state, effects);
        }
        let until = grace_over.unwrap_or(state.now);
        while let Some(&(at, seq)) = state.expiries.first() {
            // A start that waits for the next batch still wins over its deadline.
            let starts_wait = grace_over.is_none() && effects.more;
            if at > until || starts_wait {
                break;
            }
            self.expire(state, effects, seq);
        }
        if grace_over.is_some() {
            self.abort_everything(state, effects);
        }
        self.pump(state, effects);
    }

    /// Starts jobs in order until the next one cannot start, and lets callers
    /// outside into the queue as room appears.
    pub(super) fn pump(&self, state: &mut State, effects: &mut Effects) {
        state.eligible_at = None;
        self.start_ready(state, effects);
        let known = std::mem::replace(&mut state.announced, state.eligible_at);
        if let Some(until) = state.eligible_at.filter(|&at| Some(at) != known) {
            self.announce(state, |controller_id, occurred_at| {
                ControllerEvent::EligibilityDelayed {
                    controller_id,
                    occurred_at,
                    group: self.settings.group.clone(),
                    until,
                }
            });
        }
    }

    fn start_ready(&self, state: &mut State, effects: &mut Effects) {
        loop {
            let next = state.queue.head().or_else(|| state.waiting.first());
            if let Some(seq) = next {
                if self.drop_if_stale(state, effects, seq) {
                    continue;
                }
                if effects.starts >= MAX_STARTS {
                    effects.more = true;
                    return;
                }
                if self.try_start(state, effects, seq) {
                    // Room goes to the callers outside at once, so that their
                    // priority counts for the very next start.
                    while self.let_one_in(state, effects) {}
                    continue;
                }
            } else {
                self.settle_registration(state, effects, None);
            }
            // A newcomer may outrank the head, so look again.
            if !self.let_one_in(state, effects) {
                return;
            }
        }
    }

    /// Moves the first caller outside into the queue, if there is room. Returns
    /// whether anything changed.
    fn let_one_in(&self, state: &mut State, effects: &mut Effects) -> bool {
        if state.queue.len() >= state.max_queued {
            return false;
        }
        let Some(seq) = state.waiting.first() else {
            return false;
        };
        // A caller that was cancelled or waited too long never enters, even
        // when room appears before its own task or the timer notices.
        if !self.drop_if_stale(state, effects, seq) {
            state.waiting.remove(seq);
            self.enqueue(state, effects, seq);
        }
        true
    }

    /// Removes a job that must not start any more but was not yet removed.
    pub(super) fn drop_if_stale(&self, state: &mut State, effects: &mut Effects, seq: u64) -> bool {
        if self.settle_callers(state, effects, seq, false) {
            return true;
        }
        let Some(job) = state.jobs.get(&seq) else {
            state.queue.remove(seq);
            state.waiting.remove(seq);
            return true;
        };
        if job.is_cancelled() {
            let stage = job.place.cancel_stage();
            let (refusal, outcome) = (Error::Cancelled { stage }, cancelled(stage));
            self.remove_unstarted(state, effects, seq, refusal, outcome);
            return true;
        }
        if job.expiry.is_some_and(|at| at < state.now) {
            self.expire(state, effects, seq);
            return true;
        }
        false
    }

    /// Starts the job if every gate agrees. This is the launch commit: from here
    /// on the slot is taken, whatever happens to the work.
    fn try_start(&self, state: &mut State, effects: &mut Effects, seq: u64) -> bool {
        let Some(job) = state.jobs.get(&seq) else {
            return false;
        };
        let cost = job.cost;
        match state.readiness(cost, state.now) {
            Readiness::Ready => {}
            Readiness::At(at) => {
                state.eligible_at = Some(at);
                self.settle_registration(state, effects, None);
                return false;
            }
            Readiness::Blocked => {
                self.settle_registration(state, effects, None);
                return false;
            }
        }
        if self.starts_are_over() {
            self.settle_registration(state, effects, None);
            return false;
        }
        if let Some(ceiling) = &self.ceiling {
            // The group's turn is that of its oldest waiting job, whichever of
            // its jobs `priority` picked to take it (D-186).
            let oldest = state.queue.iter().next().into_iter();
            let turn = oldest.chain(state.waiting.first()).fold(seq, u64::min);
            // Refused and noted as waiting in one step: see `acquire_or_register`.
            let taken = ceiling.acquire_or_register(turn, &self.me);
            self.settle_registration(state, effects, (!taken).then_some(turn));
            if !taken {
                return false;
            }
        }
        self.start(state, effects, seq);
        if let Gate::Credits(credits) = &mut state.gate {
            credits.spend(cost, state.now);
            let remaining = credits.quota.as_ref().map(|quota| quota.credits);
            self.announce(state, |controller_id, occurred_at| {
                ControllerEvent::CreditsSpent {
                    controller_id,
                    occurred_at,
                    group: self.settings.group.clone(),
                    cost,
                    remaining,
                }
            });
        }
        true
    }

    fn start(&self, state: &mut State, effects: &mut Effects, seq: u64) {
        if state.queue.head() == Some(seq) {
            state.queue.pop();
        } else {
            state.waiting.remove(seq);
        }
        state.in_flight += 1;
        state.revocable.remove(&seq);
        effects.starts += 1;
        let now = state.now;
        let expiry = self
            .settings
            .execution_timeout
            .and_then(|d| now.checked_add(d));
        let Some(job) = state.jobs.get_mut(&seq) else {
            return;
        };
        job.place = Place::Running {
            since: now,
            aborted: None,
        };
        let key = job.dedupe.take();
        let queued_for = now.saturating_duration_since(job.submitted);
        let ticket = Arc::clone(&job.ticket);
        if let Some(key) = key {
            state.keys.remove(&key);
        }
        // A job that had to wait is held back until the listeners were told
        // (D-268). The job being submitted never waited: its future is still in
        // this call, and it may run at once, inside a listener as well.
        let waited = effects.newcomer != Some(seq);
        // Before the expiry is set, which wakes running work to re-arm its
        // timer: this job is woken only once its start has been announced.
        ticket.start(now, waited);
        state.set_expiry(effects, seq, expiry);
        let started = |controller_id, occurred_at| ControllerEvent::JobStarted {
            controller_id,
            occurred_at,
            task_name: ticket.task_name.clone(),
            group: self.settings.group.clone(),
            job_id: ticket.job_id.clone(),
            queued_for,
        };
        if waited {
            let unheard = self.announce_start(state, Arc::clone(&ticket), started);
            effects.wakers.extend(unheard);
        } else {
            self.announce(state, started);
        }
    }

    /// Puts a job in the queue and starts its queue-wait clock.
    fn enqueue(&self, state: &mut State, effects: &mut Effects, seq: u64) {
        let now = state.now;
        let Some(job) = state.jobs.get_mut(&seq) else {
            return;
        };
        let timeout = self
            .settings
            .queue_wait_timeout
            .and_then(|d| now.checked_add(d));
        job.place = Place::Queued;
        job.timeout = timeout;
        let (priority, start_by) = (job.priority, job.start_by);
        let (dedupe, ticket) = (job.dedupe.clone(), Arc::clone(&job.ticket));
        state.keys.extend(dedupe.map(|key| (key, seq)));
        state.queue.push(seq, priority);
        state.set_expiry(effects, seq, earliest(timeout, start_by));
        let queue_depth = state.queue.len();
        self.announce(state, |controller_id, occurred_at| {
            ControllerEvent::JobQueued {
                controller_id,
                occurred_at,
                task_name: ticket.task_name.clone(),
                group: self.settings.group.clone(),
                job_id: ticket.job_id.clone(),
                queue_depth,
            }
        });
    }

    /// Lets a caller wait outside a full queue.
    fn park(&self, state: &mut State, effects: &mut Effects, seq: u64) {
        let now = state.now;
        let Some(job) = state.jobs.get_mut(&seq) else {
            return;
        };
        let timeout = self
            .settings
            .pre_admission_timeout
            .and_then(|d| now.checked_add(d));
        job.place = Place::Waiting;
        job.timeout = timeout;
        let (start_by, dedupe) = (job.start_by, job.dedupe.clone());
        state.keys.extend(dedupe.map(|key| (key, seq)));
        state.waiting.push(seq);
        state.set_expiry(effects, seq, earliest(timeout, start_by));
    }

    /// The job's current stage ran out of time.
    fn expire(&self, state: &mut State, effects: &mut Effects, seq: u64) {
        let Some(job) = state.jobs.get(&seq) else {
            // Never the case: a job takes its entry along when it leaves.
            state.expiries.pop_first();
            return;
        };
        // The deadline of a shared job moves with its callers: unless this is the
        // controller's own limit, ask them before giving up.
        let waits = !matches!(job.place, Place::Running { .. });
        if waits && job.callers.is_some() && job.timeout.is_none_or(|at| at > state.now) {
            self.settle_callers(state, effects, seq, true);
            return;
        }
        let stage = match job.place {
            // The caller's own deadline is a queue-wait limit wherever the job waits.
            Place::Waiting if job.start_by.is_some_and(|at| job.expiry == Some(at)) => {
                TimeoutStage::QueueWait
            }
            Place::Waiting => TimeoutStage::PreAdmission,
            Place::Queued => TimeoutStage::QueueWait,
            Place::Running { .. } => TimeoutStage::Execution,
        };
        let (refusal, outcome) = (Error::TimedOut { stage }, JobOutcome::TimedOut { stage });
        if stage == TimeoutStage::Execution {
            state.abort(effects, seq, refusal, outcome);
        } else {
            self.remove_unstarted(state, effects, seq, refusal, outcome);
        }
    }

    /// Takes out a job that never started, and tells its caller.
    pub(super) fn remove_unstarted(
        &self,
        state: &mut State,
        effects: &mut Effects,
        seq: u64,
        refusal: Refusal,
        outcome: JobOutcome,
    ) {
        let Some(job) = state.take(seq) else { return };
        effects.wakers.extend(job.ticket.set(Phase::Ended(refusal)));
        self.announce_finished(state, &job, outcome);
    }

    /// The caller went away, or the work it was told to drop is gone.
    pub(super) fn abandon(
        &self,
        state: &mut State,
        effects: &mut Effects,
        ticket: &Ticket,
    ) -> Refusal {
        let Some(job) = state.jobs.get(&ticket.seq) else {
            return ticket.refusal();
        };
        let stage = job.place.cancel_stage();
        if let Place::Running { aborted, .. } = job.place {
            let refusal = ticket.refusal();
            self.complete(
                state,
                effects,
                ticket.seq,
                aborted.unwrap_or(cancelled(stage)),
            );
            return refusal;
        }
        let refusal = Error::Cancelled { stage };
        self.remove_unstarted(
            state,
            effects,
            ticket.seq,
            refusal.clone(),
            cancelled(stage),
        );
        self.pump(state, effects);
        refusal
    }

    /// A started job is over: its slot goes to the next one.
    pub(super) fn complete(
        &self,
        state: &mut State,
        effects: &mut Effects,
        seq: u64,
        outcome: JobOutcome,
    ) {
        let Some(job) = state.take(seq) else { return };
        state.in_flight = state.in_flight.saturating_sub(1);
        state.sampling.completed += 1;
        if let Some(ceiling) = &self.ceiling {
            ceiling.release();
            effects.wake_ceiling = true;
        }
        self.announce_finished(state, &job, outcome);
        self.pump(state, effects);
    }

    /// Notes which job this engine waits for at the shared ceiling, if any, and
    /// withdraws the job it waited for before. Other engines may be waiting
    /// behind that one, so a withdrawal wakes them.
    fn settle_registration(
        &self,
        state: &mut State,
        effects: &mut Effects,
        waiting_for: Option<u64>,
    ) {
        let Some(ceiling) = &self.ceiling else { return };
        let before = std::mem::replace(&mut state.registered, waiting_for);
        if let Some(old) = before.filter(|&old| Some(old) != waiting_for) {
            effects.wake_ceiling |= ceiling.deregister(old);
        }
    }

    pub(super) fn enter(&self, state: &mut State, to: ControllerState) {
        let from = std::mem::replace(&mut state.phase, to);
        // A group's child is not a controller of its own to a listener.
        if self.settings.group.is_none() {
            self.announce(state, |controller_id, occurred_at| {
                ControllerEvent::ControllerStateChanged {
                    controller_id,
                    occurred_at,
                    from,
                    to,
                }
            });
        }
    }

    fn announce_finished(&self, state: &State, job: &Job, outcome: JobOutcome) {
        let duration = match job.place {
            Place::Running { since, .. } => state.now.saturating_duration_since(since),
            Place::Waiting | Place::Queued => std::time::Duration::ZERO,
        };
        self.announce(state, |controller_id, occurred_at| {
            ControllerEvent::JobFinished {
                controller_id,
                occurred_at,
                task_name: job.ticket.task_name.clone(),
                group: self.settings.group.clone(),
                job_id: job.ticket.job_id.clone(),
                outcome,
                duration,
            }
        });
    }
}

impl State {
    /// Notes when the job's current stage runs out of time. The engine's timer
    /// tasks wait for that moment, and so does the future of running work: it
    /// is woken if it has to wait for another.
    pub(super) fn set_expiry(&mut self, effects: &mut Effects, seq: u64, expiry: Option<Instant>) {
        let Some(job) = self.jobs.get_mut(&seq) else {
            return;
        };
        if let Some(old) = std::mem::replace(&mut job.expiry, expiry) {
            self.expiries.remove(&(old, seq));
        }
        if let Some(at) = expiry {
            self.expiries.insert((at, seq));
        }
        effects.wakers.extend(job.ticket.set_due(expiry));
    }

    /// Takes a job in, and notes the runtime it came from. `timed` says that
    /// the job needs a timer, so that runtime has been seen to have one.
    fn admit_job(&mut self, seq: u64, mut job: Job, timed: bool) {
        job.runtime = self.timers.enter(timed);
        if job.cancellation.is_some() || job.callers.is_some() {
            self.revocable.insert(seq);
        }
        self.jobs.insert(seq, job);
    }

    /// The job is polled on another runtime now: that one serves it.
    pub(super) fn rehome(&mut self, seq: u64, timed: bool) {
        if let Some(job) = self.jobs.get_mut(&seq) {
            let before = std::mem::replace(&mut job.runtime, self.timers.enter(timed));
            self.timers.leave(before);
        }
    }

    /// Tells running work to stop. Its slot stays taken until the work is dropped.
    pub(super) fn abort(
        &mut self,
        effects: &mut Effects,
        seq: u64,
        refusal: Refusal,
        outcome: JobOutcome,
    ) {
        self.set_expiry(effects, seq, None);
        let Some(job) = self.jobs.get_mut(&seq) else {
            return;
        };
        if let Place::Running { aborted, .. } = &mut job.place {
            if aborted.is_none() {
                *aborted = Some(outcome);
                let waker = job.ticket.set(Phase::Aborted(refusal));
                effects.wakers.extend(waker);
            }
        }
    }

    /// Removes a job from everywhere but the counters.
    pub(super) fn take(&mut self, seq: u64) -> Option<Job> {
        let job = self.jobs.remove(&seq)?;
        self.revocable.remove(&seq);
        if let Some(at) = job.expiry {
            self.expiries.remove(&(at, seq));
        }
        self.timers.leave(job.runtime);
        match job.place {
            Place::Queued => {
                self.queue.remove(seq);
            }
            Place::Waiting => {
                self.waiting.remove(seq);
            }
            Place::Running { .. } => {}
        }
        if !matches!(job.place, Place::Running { .. }) {
            job.ticket.take_from(job.place.cancel_stage());
        }
        if let Some(key) = &job.dedupe {
            self.keys.remove(key);
        }
        // From here on a call with the job's key starts a new one.
        if let Some(callers) = &job.callers {
            callers.end();
        }
        Some(job)
    }
}

impl Job {
    pub(super) fn is_cancelled(&self) -> bool {
        self.cancellation
            .as_ref()
            .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
    }
}

impl Place {
    pub(super) fn cancel_stage(&self) -> CancelStage {
        match self {
            Self::Waiting => CancelStage::PreAdmission,
            Self::Queued => CancelStage::Queued,
            Self::Running { .. } => CancelStage::Executing,
        }
    }
}

fn cancelled(stage: CancelStage) -> JobOutcome {
    JobOutcome::Cancelled {
        stage,
        cause: CancelCause::Caller,
    }
}

pub(super) fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}
