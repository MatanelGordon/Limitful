//! The bounded queue, the gates and the lifecycle that every controller shares.
//!
//! One lock guards an engine's state. User code (work, listeners, samplers,
//! wakers) never runs while it is held: a commit collects its effects and runs
//! them after unlocking.

mod callers;
mod ceiling;
mod credits;
mod gate;
mod parent;
mod queue;
mod schedule;
mod ticket;
mod timer;
mod window;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicU64, Ordering},
    },
    task::Waker,
    time::Duration,
};

use asyncband::completion::{Completer, Completion};
use tokio::{runtime::Handle, sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;

pub(crate) use callers::Callers;
pub(crate) use ceiling::Ceiling;
pub(crate) use credits::{Balance, Change, Credits, Rate, Spacing};
pub(crate) use gate::{Gate, Readiness};
pub(crate) use parent::{Entry, Parent};
pub(crate) use ticket::{Step, Ticket};
pub(crate) use window::Rule;

use crate::{
    CancelStage, Clock, ControllerEvent, ControllerState, JobId, JobOptions, JobOutcome, Overflow,
    RejectReason, Shutdown, clock::SleepCheck, error::Refusal, events::Hub,
};
use queue::Queue;
use timer::Timer;

/// What a builder decided, fixed for the engine's life.
pub(crate) struct Settings {
    pub(crate) name: Arc<str>,
    pub(crate) group: Option<Arc<str>>,
    pub(crate) max_queued: usize,
    pub(crate) overflow: Overflow,
    pub(crate) pre_admission_timeout: Option<Duration>,
    pub(crate) queue_wait_timeout: Option<Duration>,
    pub(crate) execution_timeout: Option<Duration>,
    pub(crate) graceful_shutdown_period: Option<Duration>,
    /// Set when the engine is one group's child of a dynamic controller.
    pub(crate) parent: Option<Parent>,
}

/// One submission.
pub(crate) struct Request {
    pub(crate) options: JobOptions,
    pub(crate) task_name: Option<Arc<str>>,
    /// A queued job with the same key in the same namespace makes this one a
    /// duplicate.
    pub(crate) dedupe: Option<DedupeKey>,
    /// The callers of a job that several share. The deadline in `options` may then
    /// refuse the job, but the deadlines and tokens that stop it are theirs.
    pub(crate) callers: Option<Arc<Callers>>,
}

/// A caller-supplied function that lowers the effective concurrency.
pub(crate) struct Sampler {
    pub(crate) sample: SampleFn,
    pub(crate) every: Duration,
    pub(crate) max_delta: usize,
}

pub(crate) type SampleFn = Box<dyn Fn(&SampleContext) -> Option<usize> + Send + Sync>;

/// What a `concurrency_sampler` sees at each sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct SampleContext {
    /// The ceiling given to the builder.
    pub concurrency: usize,
    /// Jobs allowed in flight now.
    pub effective_concurrency: usize,
    /// Jobs running now.
    pub in_flight: usize,
    /// Jobs in the queue now.
    pub queued: usize,
    /// Jobs that finished running since the previous sample.
    pub completed_since_last_sample: u64,
}

pub(crate) struct Engine {
    me: Weak<Engine>,
    /// Whether every job needs the timer, whatever its options.
    timed: bool,
    sleeps: SleepCheck,
    settings: Settings,
    clock: Arc<dyn Clock>,
    hub: Arc<Hub<ControllerEvent>>,
    ceiling: Option<Arc<Ceiling>>,
    sampler: Option<Sampler>,
    wake: Arc<Notify>,
    closed: Completion<()>,
    state: Mutex<State>,
}

struct State {
    /// The latest time seen: it never goes back, whichever thread read the clock.
    now: Instant,
    phase: ControllerState,
    gate: Gate,
    max_queued: usize,
    jobs: BTreeMap<u64, Job>,
    queue: Queue,
    /// Callers waiting outside a full queue, in arrival order.
    waiting: VecDeque<u64>,
    in_flight: usize,
    /// When each job's current stage times out.
    expiries: BTreeSet<(Instant, u64)>,
    /// Namespaces and keys of jobs that have not started, for deduplication,
    /// and which job holds each.
    keys: HashMap<DedupeKey, u64>,
    /// When time alone lets the queue's head start.
    eligible_at: Option<Instant>,
    /// The `eligible_at` that listeners know about.
    announced: Option<Instant>,
    /// The job registered with the shared ceiling.
    registered: Option<u64>,
    /// When shutdown stops waiting for running work.
    abort_at: Option<Instant>,
    sampling: Sampling,
    timer: Timer,
    rejected: u64,
    closer: Option<Completer<()>>,
    /// Since when the engine holds no job, by the parent's clock if there is one.
    idle_since: Option<Instant>,
    /// Set when the parent evicted the engine: it accepts nothing any more.
    retired: bool,
}

pub(crate) type DedupeKey = (crate::wrap::Namespace, String);

#[derive(Default)]
struct Sampling {
    started: bool,
    /// The first sample is being taken: nothing starts until it is known.
    pending: bool,
    next: Option<Instant>,
    completed: u64,
    panics: u64,
}

struct Job {
    ticket: Arc<Ticket>,
    place: Place,
    priority: i32,
    cost: u32,
    submitted: Instant,
    /// The start deadline. For a shared job, the latest among its callers.
    start_by: Option<Instant>,
    /// When the controller's own limit on the current wait ends.
    timeout: Option<Instant>,
    /// When the current stage times out, mirrored in `State::expiries`.
    expiry: Option<Instant>,
    cancellation: Option<CancellationToken>,
    /// Who shares the job, if it is shared.
    callers: Option<Arc<Callers>>,
    dedupe: Option<DedupeKey>,
    /// The runtime the job was submitted from, which can take the timer task.
    runtime: Option<Handle>,
}

enum Place {
    Waiting,
    Queued,
    Running {
        since: Instant,
        /// Set once the engine told the work to stop.
        aborted: Option<JobOutcome>,
    },
}

/// What to do once the lock is released.
#[derive(Default)]
struct Effects {
    wakers: Vec<Waker>,
    wake_ceiling: bool,
    closed: Option<Completer<()>>,
}

/// The parts of an engine that change while it runs.
pub(crate) struct Adjustable<'a> {
    pub(crate) gate: &'a mut Gate,
    pub(crate) max_queued: &'a mut usize,
    /// The highest cost of a job that has not started.
    pub(crate) largest_queued: Option<u32>,
    pub(crate) now: Instant,
}

/// Builds the event that announces a change.
pub(crate) type ChangeEvent = Box<dyn FnOnce(Arc<str>, Instant) -> ControllerEvent>;

/// Counters and sizes, read together.
pub(crate) struct Reading {
    pub(crate) state: ControllerState,
    pub(crate) in_flight: usize,
    pub(crate) queued: usize,
    pub(crate) waiting: usize,
    pub(crate) rejected: u64,
    pub(crate) sampler_panics: u64,
}

/// A process-wide submission number, so jobs of different engines can be ordered.
fn next_seq() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

impl Engine {
    pub(crate) fn new(
        settings: Settings,
        gate: Gate,
        clock: Arc<dyn Clock>,
        hub: Arc<Hub<ControllerEvent>>,
        ceiling: Option<Arc<Ceiling>>,
        sampler: Option<Sampler>,
    ) -> Arc<Self> {
        let max_queued = settings.max_queued;
        let (closer, closed) = asyncband::completion::new();
        let now = clock.now();
        let timed = gate.is_timed()
            || sampler.is_some()
            || settings.pre_admission_timeout.is_some()
            || settings.queue_wait_timeout.is_some()
            || settings.execution_timeout.is_some()
            || settings.graceful_shutdown_period.is_some();
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            timed,
            sleeps: SleepCheck::default(),
            settings,
            clock,
            hub,
            ceiling,
            sampler,
            wake: Arc::new(Notify::new()),
            closed,
            state: Mutex::new(State {
                now,
                phase: ControllerState::Created,
                gate,
                max_queued,
                jobs: BTreeMap::new(),
                queue: Queue::default(),
                waiting: VecDeque::new(),
                in_flight: 0,
                expiries: BTreeSet::new(),
                keys: HashMap::new(),
                eligible_at: None,
                announced: None,
                registered: None,
                abort_at: None,
                sampling: Sampling::default(),
                timer: Timer::default(),
                rejected: 0,
                closer: Some(closer),
                idle_since: None,
                retired: false,
            }),
        })
    }

    pub(crate) fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    pub(crate) fn hub(&self) -> &Arc<Hub<ControllerEvent>> {
        &self.hub
    }

    /// Accepts a job or says why not. The outcome is announced either way.
    pub(crate) fn submit(&self, request: Request) -> Result<Arc<Ticket>, Refusal> {
        self.first_sample();
        let timer_here = self.timer_here(&request);
        self.commit(|engine, state, effects| engine.admit(state, effects, request, timer_here))
    }

    /// The caller left, or dropped work the engine had told it to stop.
    /// Call it after the work is dropped. Returns the job's outcome.
    pub(crate) fn leave(&self, ticket: &Ticket) -> Refusal {
        self.commit(|engine, state, effects| engine.abandon(state, effects, ticket))
    }

    /// The work ended by itself.
    pub(crate) fn finish(&self, ticket: &Ticket, outcome: JobOutcome) {
        self.commit(|engine, state, effects| {
            engine.complete(state, effects, ticket.seq, outcome);
        });
    }

    pub(crate) fn close(&self, mode: Shutdown) {
        self.commit(|engine, state, effects| engine.shut_down(state, effects, mode));
    }

    pub(crate) async fn closed(&self) {
        // The completer lives in `self` or in its hub, so it cannot be abandoned
        // while we wait.
        let _ = self.closed.wait().await;
    }

    /// Changes the gate or the queue bound, then starts what that allows.
    /// A refused change must leave the state as it was.
    pub(crate) fn reconfigure<R, E>(
        &self,
        closed: E,
        change: impl FnOnce(&mut Adjustable<'_>) -> Result<(R, ChangeEvent), E>,
    ) -> Result<R, E> {
        self.commit(|engine, state, effects| {
            if state.phase == ControllerState::Closed {
                return Err(closed);
            }
            let largest_queued = state
                .jobs
                .values()
                .filter(|job| !matches!(job.place, Place::Running { .. }))
                .map(|job| job.cost)
                .max();
            let (result, event) = change(&mut Adjustable {
                gate: &mut state.gate,
                max_queued: &mut state.max_queued,
                largest_queued,
                now: state.now,
            })?;
            engine.announce(state, event);
            engine.pump(state, effects);
            Ok(result)
        })
    }

    /// Starts what the shared ceiling now has room for.
    fn resume(&self) {
        self.commit(Self::pump);
    }

    /// Runs everything that is due and returns when to come back.
    fn tick(&self) -> Option<Instant> {
        self.sample_if_due();
        self.commit(|engine, state, effects| {
            engine.advance(state, effects);
            let next = state.next_due();
            state.timer.set(next);
            next
        })
    }

    /// The timer task of this generation is gone. With `restart`, another one
    /// starts for whatever is still due.
    fn timer_ended(&self, generation: u64, restart: bool) {
        if restart {
            self.commit(|_, state, _| state.timer.ended(generation));
        } else {
            self.lock().timer.ended(generation);
        }
    }

    /// When a job with these options would start, if time alone decides it.
    /// Changes nothing.
    pub(crate) fn estimate(&self, options: &JobOptions) -> Option<Duration> {
        let now = self.clock.now();
        let mut state = self.lock();
        let now = now.max(state.now);
        let cost = state.gate.cost(options).ok()?;
        let open = matches!(
            state.phase,
            ControllerState::Created | ControllerState::Running
        );
        let ceiling = self.ceiling.as_ref();
        if !open || ceiling.is_some_and(|ceiling| !ceiling.has_room(u64::MAX)) {
            return None;
        }
        if state.queue.is_empty() && state.waiting.is_empty() {
            return match state.readiness(cost, now) {
                Readiness::Ready => Some(Duration::ZERO),
                Readiness::At(at) if state.max_queued > 0 => Some(at - now),
                Readiness::At(_) | Readiness::Blocked => None,
            };
        }
        let refused =
            state.queue.len() >= state.max_queued && self.settings.overflow == Overflow::Reject;
        if refused {
            return None;
        }
        state
            .start_behind_queue(cost, options.priority.unwrap_or(0), now)
            .map(|at| at - now)
    }

    pub(crate) fn read(&self) -> Reading {
        self.lock().reading()
    }

    /// The counters and the gate of one moment, for a snapshot: the clock is
    /// read first, and then everything under one lock.
    pub(crate) fn read_with<R>(&self, read: impl FnOnce(Reading, &mut Gate, Instant) -> R) -> R {
        let now = self.clock.now();
        let mut state = self.lock();
        let now = now.max(state.now);
        read(state.reading(), &mut state.gate, now)
    }

    pub(crate) fn with_gate<R>(&self, read: impl FnOnce(&mut Gate, Instant) -> R) -> R {
        let now = self.clock.now();
        let mut state = self.lock();
        let now = now.max(state.now);
        read(&mut state.gate, now)
    }

    /// How long until the next queued job may start. Zero when something other
    /// than time holds it, `None` with an empty queue or a manual quota in the way.
    pub(crate) fn next_start_in(&self) -> Option<Duration> {
        let now = self.clock.now();
        let state = self.lock();
        state
            .eligible_at
            .map(|at| at.saturating_duration_since(now))
    }

    /// Runs the sampler once before the first job, so its value applies from the
    /// start. This is not a change, so no event announces it.
    ///
    /// The sampler runs without the lock, so other jobs may be submitted
    /// meanwhile: they wait in the queue until the value is known.
    fn first_sample(&self) {
        let Some(sampler) = &self.sampler else { return };
        let context = {
            let mut state = self.lock();
            if state.sampling.started || state.phase == ControllerState::Closed {
                return;
            }
            state.sampling.started = true;
            state.sampling.pending = true;
            state.sample_context()
        };
        let sampled = self.call_sampler(sampler, context);
        self.commit(|engine, state, effects| {
            state.sampling.pending = false;
            state.sampling.next = state.now.checked_add(sampler.every);
            if let (Gate::Slots { limit, effective }, Some(sampled)) = (&mut state.gate, sampled) {
                *effective = sampled.clamp(1, *limit);
            }
            engine.pump(state, effects);
        });
    }

    fn sample_if_due(&self) {
        let Some(sampler) = &self.sampler else { return };
        let now = self.clock.now();
        let context = {
            let mut state = self.lock();
            // A closed controller is over: its sampler is not called again.
            let closed = state.phase == ControllerState::Closed;
            if closed || state.sampling.next.is_none_or(|next| next > now) {
                return;
            }
            state.sampling.next = now.checked_add(sampler.every);
            state.sample_context()
        };
        let sampled = self.call_sampler(sampler, context);
        self.commit(|engine, state, effects| {
            engine.apply_sample(state, effects, sampled, sampler.max_delta);
        });
    }

    /// A panicking sampler holds the current value and is counted.
    fn call_sampler(&self, sampler: &Sampler, context: SampleContext) -> Option<usize> {
        let sampled = catch_unwind(AssertUnwindSafe(|| (sampler.sample)(&context)));
        sampled.unwrap_or_else(|payload| {
            crate::events::drop_quietly(payload);
            self.lock().sampling.panics += 1;
            None
        })
    }

    /// Changes the state under the lock, then runs the effects without it.
    /// The timer task is started or moved as the change requires.
    fn commit<R>(&self, change: impl FnOnce(&Self, &mut State, &mut Effects) -> R) -> R {
        let now = self.clock.now();
        let parent_now = self.parent_now();
        let mut effects = Effects::default();
        let result = {
            let mut state = self.lock();
            state.now = state.now.max(now);
            let result = change(self, &mut state, &mut effects);
            self.close_if_done(&mut state, &mut effects);
            let idle_from = parent_now.unwrap_or(state.now);
            state.track_idleness(idle_from);
            state.arm_timer(&self.me, &self.wake);
            result
        };
        for waker in effects.wakers {
            waker.wake();
        }
        if let Some(closer) = effects.closed {
            // Behind the last event, so that `closed` resolves only once the
            // listeners have seen everything, whichever thread delivers.
            self.hub.push_then(move || {
                let _ = closer.complete(());
            });
            self.tell_parent_closed();
        }
        if let (true, Some(ceiling)) = (effects.wake_ceiling, &self.ceiling) {
            ceiling.wake();
        }
        self.hub.deliver();
        result
    }

    /// Queues an event, stamped with the controller and the time of the commit.
    fn announce(&self, state: &State, event: impl FnOnce(Arc<str>, Instant) -> ControllerEvent) {
        self.hub
            .push(|| event(Arc::clone(&self.settings.name), state.now));
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // The timer task holds no strong reference: let it notice and end.
        self.wake.notify_one();
    }
}

impl State {
    fn reading(&self) -> Reading {
        Reading {
            state: self.phase,
            in_flight: self.in_flight,
            queued: self.queue.len(),
            waiting: self.waiting.len(),
            rejected: self.rejected,
            sampler_panics: self.sampling.panics,
        }
    }

    fn sample_context(&mut self) -> SampleContext {
        let (concurrency, effective_concurrency) = match self.gate {
            Gate::Slots { limit, effective } => (limit, effective),
            Gate::Credits(_) => (usize::MAX, usize::MAX),
        };
        SampleContext {
            concurrency,
            effective_concurrency,
            in_flight: self.in_flight,
            queued: self.queue.len(),
            completed_since_last_sample: std::mem::take(&mut self.sampling.completed),
        }
    }

    /// Whether a job of this cost could start now.
    fn readiness(&mut self, cost: u32, now: Instant) -> Readiness {
        if self.sampling.pending {
            return Readiness::Blocked;
        }
        self.gate.readiness(cost, self.in_flight, now)
    }

    /// Makes sure the timer task wakes by the next due moment. When the runtime
    /// seen last has shut down, the runtime of a job that is left takes the task.
    fn arm_timer(&mut self, engine: &Weak<Engine>, wake: &Arc<Notify>) {
        let due = self.next_due();
        if !self.timer.arm(due, engine, wake) {
            return;
        }
        for runtime in self.jobs.values().filter_map(|job| job.runtime.as_ref()) {
            self.timer.offer(runtime.clone());
            if !self.timer.arm(due, engine, wake) {
                return;
            }
        }
    }

    /// The next moment at which time alone changes something.
    fn next_due(&self) -> Option<Instant> {
        if self.phase == ControllerState::Closed {
            return None;
        }
        [
            self.expiries.first().map(|&(at, _)| at),
            self.eligible_at,
            self.abort_at,
            self.sampling.next,
        ]
        .into_iter()
        .flatten()
        .min()
    }
}

/// A job the engine accepted, held by the future that runs it.
///
/// Dropping it reports the job, so declare it after the work: the work is then
/// gone before its slot is released.
pub(crate) struct Admitted {
    engine: Arc<Engine>,
    ticket: Option<Arc<Ticket>>,
    /// Set while the work is polled, and while it is dropped after it finished, so
    /// that an unwinding drop is a panic.
    pub(crate) polling: bool,
}

impl Admitted {
    pub(crate) fn ticket(&self) -> Option<&Ticket> {
        self.ticket.as_deref()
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
            None if self.started().is_some() => CancelStage::Executing,
            None => CancelStage::Queued,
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
        let start = state.start_of(self.ticket.seq, 1, 0, now);
        start_by >= now && start.is_none_or(|start| start <= start_by)
    }
}

impl Admission for Engine {
    fn admit(self: Arc<Self>, request: Request) -> Result<Admitted, Refusal> {
        let ticket = self.submit(request)?;
        Ok(Admitted {
            engine: self,
            ticket: Some(ticket),
            polling: false,
        })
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
    /// Announces a refusal and returns it.
    fn reject(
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
