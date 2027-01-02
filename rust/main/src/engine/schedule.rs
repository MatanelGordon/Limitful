//! Every state change of an engine. All of it runs under the engine's lock.

use std::sync::Arc;

use tokio::time::Instant;

use super::{
    Effects, Engine, Gate, Job, Place, Readiness, Request, State, Ticket, next_seq, ticket::Phase,
};
use crate::{
    CancelCause, CancelStage, CapacityReason, ControllerEvent, ControllerState, Error, JobId,
    JobOutcome, Overflow, Shutdown, TimeoutStage, error::Refusal,
};

/// Stands for a job that is not submitted yet.
const NEWCOMER: u64 = u64::MAX;

impl Engine {
    /// Starts, queues, parks or refuses a new job.
    pub(super) fn admit(
        &self,
        state: &mut State,
        effects: &mut Effects,
        request: Request,
    ) -> Result<Arc<Ticket>, Refusal> {
        let Request {
            options,
            task_name,
            dedupe,
            callers,
        } = request;
        let job_id = options.id.clone().unwrap_or_else(JobId::generate);
        let has_runtime = state.timer.attach();
        if state.phase == ControllerState::Created {
            self.enter(state, ControllerState::Running);
        }
        // Time may have passed since the last commit: earlier jobs go first.
        self.advance(state, effects);

        let start_by = options
            .deadline
            .and_then(|deadline| deadline.resolve(state.now));
        let dedupe = dedupe.map(|key| (task_name.clone(), key));
        // A twin that was cancelled or ran out of time will never run, though its
        // caller may not have taken it out yet: it does not hold the key.
        if let Some(twin) = dedupe.as_ref().and_then(|key| state.keys.get(key)) {
            self.drop_if_stale(state, effects, *twin);
        }
        let accepted = self.check(state, &options, dedupe.as_ref(), start_by, has_runtime);
        let cost = match accepted {
            Ok(cost) => cost,
            Err(refusal) => return Err(self.reject(state, job_id, task_name, refusal)),
        };

        let seq = next_seq();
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
            runtime: tokio::runtime::Handle::try_current().ok(),
        };
        if job.is_cancelled() {
            self.announce_finished(state, &job, cancelled(CancelStage::PreAdmission));
            return Err(Error::Cancelled {
                stage: CancelStage::PreAdmission,
            });
        }

        state.jobs.insert(seq, job);
        // A shared job takes its deadline from its callers, who may all be gone.
        if self.settle_callers(state, effects, seq, false) {
            return Err(ticket.refusal());
        }
        let nobody_ahead = state.queue.is_empty() && state.waiting.is_empty();
        if nobody_ahead && self.try_start(state, effects, seq) {
            return Ok(ticket);
        }
        let mut swept = false;
        let refusal = loop {
            let refusal = match self.settings.overflow {
                _ if state.queue.len() < state.max_queued => {
                    self.enqueue(state, seq);
                    self.pump(state, effects);
                    return Ok(ticket);
                }
                Overflow::Reject => Error::QueueFull,
                Overflow::Wait { max_waiting } if state.waiting.len() >= max_waiting => {
                    Error::WaitingRoomFull
                }
                Overflow::Wait { .. } | Overflow::UnboundedWait => {
                    self.park(state, seq);
                    return Ok(ticket);
                }
            };
            // A job that was cancelled or ran out of time will never run, though its
            // caller may not have taken it out yet: it does not hold a place.
            if swept || !self.drop_stale(state, effects) {
                break refusal;
            }
            swept = true;
            self.pump(state, effects);
        };
        state.jobs.remove(&seq);
        // Only if this job is the one the engine waits with at the shared
        // ceiling. A queued head keeps its place in that line.
        if state.registered == Some(seq) {
            self.settle_registration(state, effects, None);
        }
        let (id, name) = (ticket.job_id.clone(), ticket.task_name.clone());
        Err(self.reject(state, id, name, refusal))
    }

    /// Everything that can refuse a job before the queue is looked at.
    fn check(
        &self,
        state: &mut State,
        options: &crate::JobOptions,
        dedupe: Option<&super::DedupeKey>,
        start_by: Option<Instant>,
        has_runtime: bool,
    ) -> Result<u32, Refusal> {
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
        if timed && !has_runtime {
            return Err(Error::InvalidJobOptions {
                reason: "throughput limits, deadlines, timeouts, samplers and grace periods need a tokio runtime; submit from inside one"
                    .into(),
            });
        }
        if let Some(key) = dedupe.filter(|key| state.keys.contains_key(*key)) {
            return Err(Error::AlreadyQueued { key: key.1.clone() });
        }
        if let Some(start_by) = start_by {
            let priority = options.priority.unwrap_or(0);
            let now = state.now;
            let too_late = start_by < now
                || state
                    .start_behind_queue(cost, priority, now)
                    .is_some_and(|start| start > start_by);
            if too_late {
                return Err(Error::DeadlineUnreachable);
            }
        }
        Ok(cost)
    }

    /// Applies everything that became due, then starts what may start.
    pub(super) fn advance(&self, state: &mut State, effects: &mut Effects) {
        // A start allowed at this very moment wins over a deadline at this moment.
        self.pump(state, effects);
        while let Some(&(at, seq)) = state.expiries.first() {
            if at > state.now {
                break;
            }
            self.expire(state, effects, seq);
        }
        if state.abort_at.is_some_and(|at| at <= state.now) {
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
            let next = state
                .queue
                .head()
                .or_else(|| state.waiting.front().copied());
            if let Some(seq) = next {
                if self.drop_if_stale(state, effects, seq) || self.try_start(state, effects, seq) {
                    continue;
                }
            } else {
                self.settle_registration(state, effects, None);
            }
            if state.queue.len() >= state.max_queued {
                return;
            }
            let Some(&seq) = state.waiting.front() else {
                return;
            };
            // A caller that was cancelled or waited too long never enters, even
            // when room appears before its own task or the timer notices.
            if self.drop_if_stale(state, effects, seq) {
                continue;
            }
            state.waiting.pop_front();
            // The newcomer may outrank the head, so look again.
            self.enqueue(state, seq);
        }
    }

    /// Removes a job that must not start any more but was not yet removed.
    pub(super) fn drop_if_stale(&self, state: &mut State, effects: &mut Effects, seq: u64) -> bool {
        if self.settle_callers(state, effects, seq, false) {
            return true;
        }
        let Some(job) = state.jobs.get(&seq) else {
            state.queue.remove(seq);
            state.waiting.retain(|&each| each != seq);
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
            // Refused and noted as waiting in one step: see `acquire_or_register`.
            let taken = ceiling.acquire_or_register(seq, &self.me);
            self.settle_registration(state, effects, (!taken).then_some(seq));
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
        } else if state.waiting.front() == Some(&seq) {
            state.waiting.pop_front();
        }
        state.in_flight += 1;
        let now = state.now;
        let expiry = self
            .settings
            .execution_timeout
            .and_then(|d| now.checked_add(d));
        state.set_expiry(seq, expiry);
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
        effects.wakers.extend(ticket.start(now));
        self.announce(state, |controller_id, occurred_at| {
            ControllerEvent::JobStarted {
                controller_id,
                occurred_at,
                task_name: ticket.task_name.clone(),
                group: self.settings.group.clone(),
                job_id: ticket.job_id.clone(),
                queued_for,
            }
        });
    }

    /// Puts a job in the queue and starts its queue-wait clock.
    fn enqueue(&self, state: &mut State, seq: u64) {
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
        state.set_expiry(seq, earliest(timeout, start_by));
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
    fn park(&self, state: &mut State, seq: u64) {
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
        state.waiting.push_back(seq);
        state.set_expiry(seq, earliest(timeout, start_by));
    }

    /// The job's current stage ran out of time.
    fn expire(&self, state: &mut State, effects: &mut Effects, seq: u64) {
        let Some(job) = state.jobs.get(&seq) else {
            state.expiries.retain(|&(_, each)| each != seq);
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

    pub(super) fn shut_down(&self, state: &mut State, effects: &mut Effects, mode: Shutdown) {
        let target = match (state.phase, mode) {
            (ControllerState::Created | ControllerState::Running, Shutdown::Drain) => {
                ControllerState::Draining
            }
            (
                ControllerState::Created | ControllerState::Running | ControllerState::Draining,
                Shutdown::CancelPending,
            ) => ControllerState::Cancelling,
            _ => return,
        };
        let period = self.settings.graceful_shutdown_period;
        // The period counts from the first call, so escalating does not extend it.
        if state.phase != ControllerState::Draining {
            state.abort_at = period.and_then(|period| state.now.checked_add(period));
        }
        self.enter(state, target);
        // Callers outside the queue were never admitted: refuse them.
        for seq in std::mem::take(&mut state.waiting) {
            let Some(job) = state.take(seq) else { continue };
            effects
                .wakers
                .extend(job.ticket.set(Phase::Ended(Error::Closed)));
            let (id, name) = (job.ticket.job_id.clone(), job.ticket.task_name.clone());
            self.reject(state, id, name, Error::Closed);
        }
        if target == ControllerState::Cancelling {
            self.cancel_queued(state, effects);
            if period.is_none() {
                self.abort_everything(state, effects);
            }
        }
        self.pump(state, effects);
    }

    /// Shutdown has waited long enough.
    fn abort_everything(&self, state: &mut State, effects: &mut Effects) {
        state.abort_at = None;
        self.cancel_queued(state, effects);
        let stage = CancelStage::Executing;
        let outcome = JobOutcome::Cancelled {
            stage,
            cause: CancelCause::Shutdown,
        };
        let running: Vec<u64> = state.jobs.keys().copied().collect();
        for seq in running {
            state.abort(effects, seq, Error::Cancelled { stage }, outcome);
        }
    }

    fn cancel_queued(&self, state: &mut State, effects: &mut Effects) {
        let stage = CancelStage::Queued;
        let outcome = JobOutcome::Cancelled {
            stage,
            cause: CancelCause::Shutdown,
        };
        let queued: Vec<u64> = state.queue.iter().collect();
        for seq in queued {
            self.remove_unstarted(state, effects, seq, Error::Cancelled { stage }, outcome);
        }
    }

    pub(super) fn close_if_done(&self, state: &mut State, effects: &mut Effects) {
        let closing = matches!(
            state.phase,
            ControllerState::Draining | ControllerState::Cancelling
        );
        if closing && state.jobs.is_empty() {
            self.enter(state, ControllerState::Closed);
            state.abort_at = None;
            effects.closed = state.closer.take();
        }
    }

    pub(super) fn apply_sample(
        &self,
        state: &mut State,
        effects: &mut Effects,
        sampled: Option<usize>,
        max_delta: usize,
    ) {
        // The controller closed while the sampler ran: nothing is left to report.
        if state.phase == ControllerState::Closed {
            return;
        }
        let (queued, in_flight) = (state.queue.len(), state.in_flight);
        self.announce(state, |controller_id, occurred_at| {
            ControllerEvent::Sample {
                controller_id,
                occurred_at,
                queued,
                in_flight,
            }
        });
        let (Gate::Slots { limit, effective }, Some(sampled)) = (&mut state.gate, sampled) else {
            return;
        };
        let from = *effective;
        let to = sampled.clamp(1, *limit).clamp(
            from.saturating_sub(max_delta),
            from.saturating_add(max_delta),
        );
        if to == from {
            return;
        }
        *effective = to;
        self.announce(state, |controller_id, occurred_at| {
            ControllerEvent::EffectiveConcurrencyChanged {
                controller_id,
                occurred_at,
                from,
                to,
                reason: CapacityReason::Sampled,
            }
        });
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

    fn enter(&self, state: &mut State, to: ControllerState) {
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
    /// When a new job would start behind everything accepted so far, if only
    /// time decides that.
    pub(super) fn start_behind_queue(
        &self,
        cost: u32,
        priority: i32,
        now: Instant,
    ) -> Option<Instant> {
        self.start_of(NEWCOMER, cost, priority, now)
    }

    /// When the job `target` would start, if only time decides that. The cost and
    /// the priority are those of a newcomer.
    pub(super) fn start_of(
        &self,
        target: u64,
        cost: u32,
        priority: i32,
        now: Instant,
    ) -> Option<Instant> {
        let Gate::Credits(credits) = &self.gate else {
            return None;
        };
        let rank = |seq: u64| self.jobs.get(&seq).map_or(priority, |job| job.priority);
        let mut queue = self.queue.clone();
        let mut outside = self.waiting.iter().copied().chain([NEWCOMER]);
        let order = std::iter::from_fn(|| {
            // With no queue at all, callers start straight from outside.
            while queue.len() < self.max_queued.max(1) {
                let Some(seq) = outside.next() else { break };
                queue.push(seq, rank(seq));
            }
            queue.pop()
        });
        let mut costs = Vec::with_capacity(self.queue.len() + self.waiting.len() + 1);
        for seq in order {
            costs.push(self.jobs.get(&seq).map_or(cost, |job| job.cost));
            if seq == target {
                break;
            }
        }
        credits.start_of_last(costs, now)
    }

    pub(super) fn set_expiry(&mut self, seq: u64, expiry: Option<Instant>) {
        let Some(job) = self.jobs.get_mut(&seq) else {
            return;
        };
        if let Some(old) = std::mem::replace(&mut job.expiry, expiry) {
            self.expiries.remove(&(old, seq));
        }
        if let Some(at) = expiry {
            self.expiries.insert((at, seq));
        }
    }

    /// Tells running work to stop. Its slot stays taken until the work is dropped.
    fn abort(&mut self, effects: &mut Effects, seq: u64, refusal: Refusal, outcome: JobOutcome) {
        self.set_expiry(seq, None);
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
    fn take(&mut self, seq: u64) -> Option<Job> {
        self.set_expiry(seq, None);
        let job = self.jobs.remove(&seq)?;
        match job.place {
            Place::Queued => {
                self.queue.remove(seq);
            }
            Place::Waiting => self.waiting.retain(|&each| each != seq),
            Place::Running { .. } => {}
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
    fn is_cancelled(&self) -> bool {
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
