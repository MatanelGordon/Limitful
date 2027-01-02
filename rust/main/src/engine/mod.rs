//! The bounded queue, the gates and the lifecycle that every controller shares.
//!
//! One lock guards an engine's state. User code (work, listeners, samplers,
//! wakers) never runs while it is held: a commit collects its effects and runs
//! them after unlocking.

mod admitted;
pub(crate) mod alarm;
mod callers;
mod ceiling;
mod credits;
mod forecast;
mod gate;
mod parent;
mod queue;
mod sampling;
mod schedule;
mod shutdown;
mod ticket;
mod timer;
mod window;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::{Future, poll_fn},
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicU64, Ordering},
    },
    task::{Poll, Waker},
    time::Duration,
};

use asyncband::completion::{Completer, Completion};
use tokio::{
    runtime::{Handle, Id},
    sync::Notify,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

pub(crate) use admitted::{Admission, Admitted, Watch};
pub(crate) use callers::Callers;
pub(crate) use ceiling::Ceiling;
pub(crate) use credits::{Balance, Change, Credits, Rate, Spacing};
pub(crate) use gate::{Gate, GateReading, Readiness};
pub(crate) use parent::{Entry, Parent};
pub(crate) use ticket::{Step, Ticket};
pub(crate) use window::Rule;

use crate::{
    Clock, ControllerEvent, ControllerState, JobOptions, JobOutcome, Overflow, Shutdown,
    clock::SleepCheck,
    error::Refusal,
    events::{Hub, drop_quietly},
};
use alarm::Alarm;
use queue::{Queue, Room};
use sampling::Sampling;
use timer::{Launch, Timers};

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
    /// Whether every job needs a timer, whatever its options.
    timed: bool,
    /// Whether the clock can wait on the caller's runtime.
    sleeps: SleepCheck,
    settings: Settings,
    clock: Arc<dyn Clock>,
    hub: Arc<Hub<ControllerEvent>>,
    ceiling: Option<Arc<Ceiling>>,
    sampler: Option<Sampler>,
    closed: Completion<()>,
    /// Told when a shutdown begins or escalates, for the callers of `closed`.
    closing: Notify,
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
    waiting: Room,
    in_flight: usize,
    /// When each job's current stage times out. The engine's timer tasks wait
    /// for the earliest of them, and the engine applies whatever is overdue at
    /// every change.
    expiries: BTreeSet<(Instant, u64)>,
    /// Jobs that have not started and can stop being wanted without the engine
    /// hearing of it: those with a token or with shared callers.
    revocable: BTreeSet<u64>,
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
    timers: Timers,
    rejected: u64,
    closer: Option<Completer<()>>,
    /// Since when the engine holds no job, by the parent's clock if there is one.
    idle_since: Option<Instant>,
    /// Set when the parent evicted the engine: it accepts nothing any more.
    retired: bool,
}

pub(crate) type DedupeKey = (crate::wrap::Namespace, String);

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
    /// The runtime that polls the job, or else submitted it. It keeps a timer
    /// task of the engine for as long as the job is here.
    runtime: Option<Id>,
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
    /// A shutdown began or escalated.
    closing: bool,
    closed: Option<Completer<()>>,
    /// Jobs started under this hold of the lock.
    starts: usize,
    /// The job submitted under this hold of the lock. If it starts here, it
    /// never waited.
    newcomer: Option<u64>,
    /// More jobs can start: they do under the next hold, which follows at once.
    more: bool,
    /// Timer tasks to start.
    timers: Vec<Launch>,
}

/// The parts of an engine that change while it runs.
pub(crate) struct Adjustable<'a> {
    pub(crate) gate: &'a mut Gate,
    pub(crate) max_queued: &'a mut usize,
    /// The cost of every job that has not started.
    pub(crate) queued_costs: Vec<u32>,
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
    /// How long until the next queued job may start. Zero when something other
    /// than time holds it, `None` with an empty queue or a manual quota in the way.
    pub(crate) next_start_in: Option<Duration>,
    pub(crate) gate: GateReading,
}

/// Wakes what a caller's executor handed in. If that panics, the others are
/// still woken and the rest of the commit is still done.
fn shielded(wake: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(wake)) {
        drop_quietly(payload);
    }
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
            closed,
            closing: Notify::new(),
            state: Mutex::new(State {
                now,
                phase: ControllerState::Created,
                gate,
                max_queued,
                jobs: BTreeMap::new(),
                queue: Queue::default(),
                waiting: Room::default(),
                in_flight: 0,
                expiries: BTreeSet::new(),
                revocable: BTreeSet::new(),
                keys: HashMap::new(),
                eligible_at: None,
                announced: None,
                registered: None,
                abort_at: None,
                sampling: Sampling::default(),
                timers: Timers::default(),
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
        let can_time = self.can_time(&request);
        self.commit(|engine, state, effects| engine.admit(state, effects, request, can_time))
    }

    /// False if the job needs a timer and the caller's runtime cannot keep
    /// one: a runtime built without `enable_time` cannot wait by tokio's
    /// clock. Outside a runtime it is true, and `admit` refuses the job.
    ///
    /// Call it before the lock is taken: it may ask the clock, which is the
    /// caller's code.
    pub(super) fn can_time(&self, request: &Request) -> bool {
        let timed = self.timed || request.options.deadline.is_some();
        !timed || Handle::try_current().is_err() || self.sleeps.can_sleep(&*self.clock)
    }

    /// Whether this is a runtime on which the clock can wait. Call it with no
    /// lock held.
    fn times_here(&self) -> bool {
        Handle::try_current().is_ok() && self.sleeps.can_sleep(&*self.clock)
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

    /// Resolves once the shutdown has finished.
    ///
    /// The caller times the shutdown as well: every job here may sit on a
    /// runtime that nobody drives, and then no timer task acts.
    pub(crate) async fn closed(&self) {
        // The completer lives in `self`, so it cannot be abandoned while we wait.
        let mut done = pin!(self.closed.wait());
        let mut alarm = Alarm::default();
        loop {
            // Listen before looking, so that no shutdown slips in between.
            let mut begun = pin!(self.closing.notified());
            begun.as_mut().enable();
            let due = self.shutdown_due();
            let over = poll_fn(|cx| {
                if done.as_mut().poll(cx).is_ready() {
                    Poll::Ready(true)
                } else if begun.as_mut().poll(cx).is_ready() || alarm.poll(due, &*self.clock, cx) {
                    Poll::Ready(false)
                } else {
                    Poll::Pending
                }
            })
            .await;
            if over {
                return;
            }
            self.catch_up();
            // A clock whose wait ends too early must not make this spin.
            tokio::task::yield_now().await;
        }
    }

    /// When a caller of `closed` has to look: when a job runs out of time, or
    /// at the end of the grace period, after which nothing starts.
    fn shutdown_due(&self) -> Option<Instant> {
        let due = {
            let state = self.lock();
            let closing = matches!(
                state.phase,
                ControllerState::Draining | ControllerState::Cancelling
            );
            let expiry = state.expiries.first().map(|&(at, _)| at);
            closing
                .then(|| schedule::earliest(state.abort_at, expiry))
                .flatten()
        };
        due.filter(|_| self.times_here())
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
            // A job that will never run, though its caller has not taken it out
            // yet, is in no change's way. What it frees is filled either way.
            if engine.drop_stale(state, effects) {
                engine.pump(state, effects);
            }
            let queued_costs = state
                .jobs
                .values()
                .filter(|job| !matches!(job.place, Place::Running { .. }))
                .map(|job| job.cost)
                .collect();
            let (result, event) = change(&mut Adjustable {
                gate: &mut state.gate,
                max_queued: &mut state.max_queued,
                queued_costs,
                now: state.now,
            })?;
            engine.announce(state, event);
            engine.pump(state, effects);
            Ok(result)
        })
    }

    /// Starts what may start now.
    fn resume(&self) {
        self.commit(Self::pump);
    }

    /// [`resume`](Self::resume) for the shared ceiling, which is passing its
    /// slots on. No listener is called here: one that is busy would keep every
    /// group waiting for the free slots. Whoever woke the ceiling delivers once
    /// it is done.
    fn resume_for_ceiling(&self) {
        let _hold = self.hub.hold();
        self.resume();
    }

    /// Applies whatever is overdue. Whoever waited for a moment of the engine
    /// calls it: the engine then settles that under its lock.
    fn catch_up(&self) {
        self.commit(|_, _, _| ());
    }

    /// The timer task of one runtime looks: it runs everything that is due, and
    /// returns when to come back, or `None` if the task is to end.
    fn tick(&self, runtime: Id, generation: u64) -> Option<Instant> {
        self.sample_if_due();
        self.commit(|engine, state, effects| {
            engine.close_if_done(state, effects);
            let next = state.next_due();
            let sampling = state.sampling.next.is_some();
            state.timers.retime(runtime, generation, next, sampling)
        })
    }

    /// A timer task was dropped before it ended by itself. Never called with
    /// the lock held: tasks are started after it is released.
    fn timer_lost(&self, runtime: Id, generation: u64, panicked: bool) {
        self.lock().timers.lost(runtime, generation, panicked);
    }

    /// When a job with these options would start, if time alone decides it.
    /// Changes nothing.
    pub(crate) fn estimate(&self, options: &JobOptions) -> Option<Duration> {
        // Where a submission would be refused there is no estimate.
        if (self.timed || options.deadline.is_some()) && !self.times_here() {
            return None;
        }
        let now = self.clock.now();
        let mut state = self.lock();
        // The gate forgets what is older than this look, so no later commit may
        // decide with an earlier reading of the clock.
        let now = now.max(state.now);
        state.now = now;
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
                Readiness::At(at) if state.max_queued > 0 => {
                    Some(at.saturating_duration_since(now))
                }
                Readiness::At(_) | Readiness::Blocked => None,
            };
        }
        let no_place = match self.settings.overflow {
            Overflow::Reject => true,
            Overflow::Wait { max_waiting } => state.waiting.len() >= max_waiting,
            Overflow::UnboundedWait => false,
        };
        if state.queue.len() >= state.max_queued && no_place {
            return None;
        }
        let newcomer = (cost, options.priority.unwrap_or(0));
        let start = state.start_of(&self.settings, forecast::NEWCOMER, newcomer, now, None);
        start.map(|at| at.saturating_duration_since(now))
    }

    /// Reads the counters and the gate under one lock, so that a job which starts
    /// meanwhile is in all of the numbers or in none.
    pub(crate) fn read(&self) -> Reading {
        let now = self.clock.now();
        let mut state = self.lock();
        // As in `estimate`.
        let now = now.max(state.now);
        state.now = now;
        Reading {
            state: state.phase,
            in_flight: state.in_flight,
            queued: state.queue.len(),
            waiting: state.waiting.len(),
            rejected: state.rejected,
            sampler_panics: state.sampling.panics,
            next_start_in: state
                .eligible_at
                .map(|at| at.saturating_duration_since(now)),
            gate: state.gate.read(now),
        }
    }

    /// Changes the state under the lock, then runs the effects without it.
    ///
    /// Whatever time alone brought since the last change is applied first, so a
    /// late timer never lets a job start after its deadline or after the grace
    /// period. The timer tasks are started or moved as the change requires.
    fn commit<R>(&self, change: impl FnOnce(&Self, &mut State, &mut Effects) -> R) -> R {
        let (result, mut more) = self.commit_once(change);
        // A long run of starts is split up, so that nobody waits long for the lock.
        while more {
            more = self.commit_once(Self::pump).1;
        }
        result
    }

    /// One hold of the lock. Also returns whether more jobs can start at once.
    fn commit_once<R>(
        &self,
        change: impl FnOnce(&Self, &mut State, &mut Effects) -> R,
    ) -> (R, bool) {
        // This thread delivers what it commits, however it leaves from here.
        let _delivery = self.hub.delivery();
        let now = self.clock.now();
        let parent_now = self.parent_now();
        let mut effects = Effects::default();
        let result = {
            let mut state = self.lock();
            state.now = state.now.max(now);
            if state.is_overdue() {
                self.advance(&mut state, &mut effects);
            }
            let result = change(self, &mut state, &mut effects);
            self.close_if_done(&mut state, &mut effects);
            let idle_from = parent_now.unwrap_or(state.now);
            state.track_idleness(idle_from);
            let due = state.next_due();
            effects.timers = state.timers.arm(due, &self.me);
            result
        };
        for timer in effects.timers {
            timer.go();
        }
        for waker in effects.wakers {
            shielded(|| waker.wake());
        }
        if effects.closing {
            shielded(|| self.closing.notify_waiters());
        }
        // Before any listener can run: a free slot waits for none of them. A
        // child that closes has its end announced by the dynamic controller
        // right below.
        let woken = match &self.ceiling {
            Some(ceiling) if effects.wake_ceiling => {
                catch_unwind(AssertUnwindSafe(|| ceiling.wake()))
            }
            _ => Ok(()),
        };
        if let Some(closer) = effects.closed {
            // Behind every event so far, so that `closed` resolves only once the
            // listeners have seen everything, whichever thread delivers it.
            self.hub.push_then(move || {
                let _ = closer.complete(());
            });
            self.tell_parent_closed();
        }
        // Another group's clock may have panicked while it was offered the
        // slot. It goes on only now: the shutdown must be told all the same.
        if let Err(panic) = woken {
            resume_unwind(panic);
        }
        (result, effects.more)
    }

    /// Queues an event, stamped with the controller and the time of the commit.
    fn announce(&self, state: &State, event: impl FnOnce(Arc<str>, Instant) -> ControllerEvent) {
        self.hub
            .push(|| event(Arc::clone(&self.settings.name), state.now));
    }

    /// [`announce`](Self::announce) for a job that had to wait and starts: it
    /// runs only once the listeners were told. Returns who to wake if there is
    /// no listener to wait for.
    fn announce_start(
        &self,
        state: &State,
        job: Arc<Ticket>,
        event: impl FnOnce(Arc<str>, Instant) -> ControllerEvent,
    ) -> Option<Waker> {
        let event = || event(Arc::clone(&self.settings.name), state.now);
        self.hub.push_start(event, job)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // The timer tasks hold no strong reference: let them notice and end.
        let state = self.state.get_mut();
        state
            .unwrap_or_else(PoisonError::into_inner)
            .timers
            .wake_all();
    }
}

impl State {
    /// Whether a job of this cost could start now.
    fn readiness(&mut self, cost: u32, now: Instant) -> Readiness {
        if self.sampling.pending {
            return Readiness::Blocked;
        }
        self.gate.readiness(cost, self.in_flight, now)
    }

    /// Whether time alone has changed something since the last look.
    fn is_overdue(&self) -> bool {
        let passed = |at: Instant| at <= self.now;
        self.expiries.first().is_some_and(|&(at, _)| passed(at))
            || self.abort_at.is_some_and(passed)
            || self.eligible_at.is_some_and(passed)
    }

    /// The next moment at which time changes something: credits are back for
    /// the head of the queue, a job runs out of time, the grace period ends, or
    /// a sample is due.
    fn next_due(&self) -> Option<Instant> {
        if self.phase == ControllerState::Closed {
            return None;
        }
        let expiry = self.expiries.first().map(|&(at, _)| at);
        [self.eligible_at, self.abort_at, self.sampling.next, expiry]
            .into_iter()
            .flatten()
            .min()
    }
}
