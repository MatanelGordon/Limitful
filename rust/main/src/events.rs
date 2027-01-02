//! What a utility reports while it works, and how listeners receive it.

use std::{
    any::Any,
    cell::Cell,
    collections::{BTreeSet, HashMap, VecDeque},
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    task::Waker,
    time::Duration,
};

use tokio::time::Instant;

use crate::{CancelStage, GroupPolicy, JobId, TimeoutStage, error::Refusal};

/// Where a utility is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ControllerState {
    /// Built, and not used yet. Nothing runs in the background.
    Created,
    /// Accepting work.
    Running,
    /// Refusing new work and finishing everything already accepted.
    Draining,
    /// Refusing new work; everything queued was cancelled.
    Cancelling,
    /// Nothing is left to run.
    Closed,
}

/// Why a job was refused at admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RejectReason {
    /// The queue is full.
    QueueFull,
    /// The queue and its waiting room are full.
    WaitingRoomFull,
    /// The start deadline cannot be met.
    DeadlineUnreachable,
    /// A job with the same deduplication key is queued.
    AlreadyQueued,
    /// The job's options are invalid or unsupported.
    InvalidJobOptions,
    /// The utility is shutting down or closed.
    Closed,
    /// The group configuration refuses the key.
    UnmatchedGroup,
    /// Every group slot is taken.
    GroupCapacityReached,
    /// The configuration returned for the group is invalid.
    InvalidGroupConfiguration,
}

impl RejectReason {
    /// The reason behind a refusal, or `None` for an outcome that is not one.
    pub(crate) fn of(refusal: &Refusal) -> Option<Self> {
        use crate::Error;
        Some(match refusal {
            Error::QueueFull => Self::QueueFull,
            Error::WaitingRoomFull => Self::WaitingRoomFull,
            Error::DeadlineUnreachable => Self::DeadlineUnreachable,
            Error::AlreadyQueued { .. } => Self::AlreadyQueued,
            Error::InvalidJobOptions { .. } => Self::InvalidJobOptions,
            Error::Closed => Self::Closed,
            Error::UnmatchedGroup { .. } => Self::UnmatchedGroup,
            Error::GroupCapacityReached { .. } => Self::GroupCapacityReached,
            Error::InvalidGroupConfiguration { .. } => Self::InvalidGroupConfiguration,
            Error::TimedOut { .. }
            | Error::Cancelled { .. }
            | Error::ContractViolation { .. }
            | Error::BatchFailed { .. }
            | Error::RetryExhausted { .. }
            | Error::Task(_) => return None,
        })
    }
}

/// Who cancelled a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelCause {
    /// The caller: a token, a handle, or a dropped future.
    Caller,
    /// The utility shutting down.
    Shutdown,
}

/// How a job ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum JobOutcome {
    /// The work returned `Ok`.
    Succeeded,
    /// The work returned `Err`.
    Failed,
    /// The work panicked.
    Panicked,
    /// The job was cancelled.
    Cancelled {
        /// Where the job was.
        stage: CancelStage,
        /// Who cancelled it.
        cause: CancelCause,
    },
    /// A stage timeout expired.
    TimedOut {
        /// The stage that expired.
        stage: TimeoutStage,
    },
}

/// What moved a controller's effective concurrency.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CapacityReason {
    /// The `concurrency_sampler` returned another value.
    Sampled,
}

macro_rules! controller_events {
    ($($(#[$doc:meta])* $variant:ident { $($(#[$field_doc:meta])* $field:ident: $ty:ty),* $(,)? }),* $(,)?) => {
        /// One transition of a controller, as an owned value.
        ///
        /// Every variant carries `controller_id`, the controller's name, and
        /// `occurred_at`, the time by the controller's clock. The enum is
        /// `#[non_exhaustive]`, so a `match` needs a catch-all arm.
        ///
        /// # Examples
        ///
        /// ```
        /// use limitful::{ControllerEvent, JobOutcome, RateController};
        ///
        /// let limit = RateController::builder(8)
        ///     .name("payments")
        ///     .on_event(|event| match event {
        ///         ControllerEvent::JobRejected { reason, .. } => {
        ///             eprintln!("rejected: {reason:?}");
        ///         }
        ///         ControllerEvent::JobFinished { outcome: JobOutcome::Failed, duration, .. } => {
        ///             eprintln!("failed after {duration:?}");
        ///         }
        ///         _ => {}
        ///     })
        ///     .build()?;
        /// # let _ = limit;
        /// # Ok::<(), limitful::ConfigError>(())
        /// ```
        #[derive(Clone, Debug)]
        #[non_exhaustive]
        pub enum ControllerEvent {
            $(
                $(#[$doc])*
                $variant {
                    /// The controller's name.
                    controller_id: Arc<str>,
                    /// When it happened, by the controller's clock.
                    occurred_at: Instant,
                    $($(#[$field_doc])* $field: $ty,)*
                }
            ),*
        }

        impl ControllerEvent {
            /// The name of the controller that reported the event. Every variant
            /// has it, also the ones added later.
            #[must_use]
            pub fn controller_id(&self) -> &str {
                match self {
                    $(Self::$variant { controller_id, .. } => controller_id,)*
                }
            }

            /// When it happened, by the controller's clock. Every variant has it,
            /// also the ones added later.
            #[must_use]
            pub fn occurred_at(&self) -> Instant {
                match self {
                    $(Self::$variant { occurred_at, .. } => *occurred_at,)*
                }
            }
        }
    };
}

controller_events! {
    /// A job had to wait in the queue. A job admitted at once emits only `JobStarted`.
    JobQueued {
        /// The wrapper's name.
        task_name: Option<Arc<str>>,
        /// The group's key, as text.
        group: Option<Arc<str>>,
        /// The job.
        job_id: JobId,
        /// Jobs in the queue, this one included.
        queue_depth: usize,
    },
    /// A job was admitted, and its work may run.
    JobStarted {
        /// The wrapper's name.
        task_name: Option<Arc<str>>,
        /// The group's key, as text.
        group: Option<Arc<str>>,
        /// The job.
        job_id: JobId,
        /// Time from submission to start.
        queued_for: Duration,
    },
    /// An accepted job reached its one terminal outcome.
    JobFinished {
        /// The wrapper's name.
        task_name: Option<Arc<str>>,
        /// The group's key, as text.
        group: Option<Arc<str>>,
        /// The job.
        job_id: JobId,
        /// How it ended.
        outcome: JobOutcome,
        /// Time spent running; zero if it never started.
        duration: Duration,
    },
    /// Admission refused a job. Nothing ran.
    JobRejected {
        /// The wrapper's name.
        task_name: Option<Arc<str>>,
        /// The group's key, as text.
        group: Option<Arc<str>>,
        /// The job.
        job_id: JobId,
        /// Why.
        reason: RejectReason,
    },
    /// A call attached to a job that another call had already started.
    CallCoalesced {
        /// The wrapper's name.
        task_name: Option<Arc<str>>,
        /// The group's key, as text.
        group: Option<Arc<str>>,
        /// The shared job.
        job_id: JobId,
        /// The attaching caller's own id.
        caller_id: JobId,
    },
    /// A starting job spent its cost.
    CreditsSpent {
        /// The group's key, as text.
        group: Option<Arc<str>>,
        /// Credits spent.
        cost: u32,
        /// The quota balance left, if a quota is configured.
        remaining: Option<u32>,
    },
    /// The next queued job must wait for time to pass.
    EligibilityDelayed {
        /// The group's key, as text.
        group: Option<Arc<str>>,
        /// The earliest moment it can start.
        until: Instant,
    },
    /// `adjust_quota` changed the quota balance.
    QuotaAdjusted {
        /// The new balance.
        balance: u32,
    },
    /// `update` replaced the configuration.
    ConfigurationUpdated {
        /// The generation that was replaced.
        from_generation: u64,
        /// The generation now in force.
        to_generation: u64,
    },
    /// The number of jobs allowed in flight moved, at or below the ceiling.
    EffectiveConcurrencyChanged {
        /// The previous value.
        from: usize,
        /// The new value.
        to: usize,
        /// What moved it.
        reason: CapacityReason,
    },
    /// A dynamic controller created the child of a group, on the first
    /// submission for its key.
    GroupCreated {
        /// The group's key, as text.
        group: String,
        /// The policy `configure_group` chose for it.
        policy: GroupPolicy,
    },
    /// A dynamic controller removed an idle group to make room for another.
    GroupEvicted {
        /// The group's key, as text.
        group: String,
        /// How long the group had been without work.
        idle_for: Duration,
    },
    /// A dynamic controller refused a new group, because every group slot is
    /// taken by a group that is still in use.
    GroupCapacityReached {
        /// The refused key, as text.
        group: String,
        /// The groups that exist. That is the configured maximum, or fewer
        /// while other groups are being created: each of those holds a place
        /// too.
        active_groups: usize,
    },
    /// The controller moved to another lifecycle state.
    ControllerStateChanged {
        /// The previous state.
        from: ControllerState,
        /// The new state.
        to: ControllerState,
    },
    /// A periodic reading, taken whenever the sampler runs.
    Sample {
        /// Jobs in the queue.
        queued: usize,
        /// Jobs running.
        in_flight: usize,
    },
}

/// Keeps a listener attached. Dropping it detaches the listener.
///
/// A controller's `subscribe` returns it. Keep it for as long as the listener
/// should be called, or [`detach`](Self::detach) it to keep the listener for
/// the utility's life.
///
/// Once it is dropped the listener is not called again, also not for events
/// that were committed before and are still waiting for delivery. One exception: a call
/// that another thread has already begun, or is just beginning, still completes.
///
/// A listener that owns a handle to its own utility keeps it alive, and the
/// utility keeps the listener: neither is freed while the other lives. Drop
/// the `Subscription` to break that circle, or capture a `Weak` or a channel
/// instead of the handle.
///
/// ```
/// use limitful::RateController;
///
/// let limit = RateController::builder(8).build()?;
/// let subscription = limit.subscribe(|event| println!("{event:?}"));
/// drop(subscription); // the listener is not called any more
///
/// limit.subscribe(|event| println!("{event:?}")).detach(); // stays attached
/// # Ok::<(), limitful::ConfigError>(())
/// ```
#[must_use = "dropping a Subscription detaches its listener at once"]
pub struct Subscription(Option<Box<dyn FnOnce() + Send + Sync>>);

impl Subscription {
    /// A subscription that runs `on_drop` when it is dropped, for adapters that
    /// attach something of their own.
    ///
    /// `on_drop` runs at most once, and not at all after
    /// [`detach`](Self::detach).
    ///
    /// ```
    /// use limitful::Subscription;
    /// use std::sync::{
    ///     Arc,
    ///     atomic::{AtomicBool, Ordering},
    /// };
    ///
    /// let removed = Arc::new(AtomicBool::new(false));
    /// let flag = Arc::clone(&removed);
    /// let subscription = Subscription::new(move || flag.store(true, Ordering::Relaxed));
    /// drop(subscription);
    /// assert!(removed.load(Ordering::Relaxed));
    /// ```
    pub fn new(on_drop: impl FnOnce() + Send + Sync + 'static) -> Self {
        Self(Some(Box::new(on_drop)))
    }

    /// Keeps the listener attached for the utility's lifetime. The closure
    /// given to [`new`](Self::new) is dropped without being called.
    pub fn detach(mut self) {
        self.0 = None;
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if let Some(on_drop) = self.0.take() {
            on_drop();
        }
    }
}

impl fmt::Debug for Subscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subscription").finish_non_exhaustive()
    }
}

pub(crate) type Listener<V> = Arc<dyn Fn(&V) + Send + Sync>;

/// A job that had to wait and starts now. It does not run until the listeners
/// were told so.
pub(crate) trait Start: Send + Sync {
    /// Lets the job run, and returns who to wake for that.
    fn release(&self) -> Option<Waker>;
}

/// A number for the calling thread, never zero and never used twice. Its
/// thread-local has nothing to destroy, so it also works while a thread is
/// being torn down.
fn this_thread() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    thread_local! {
        static NUMBER: Cell<u64> = const { Cell::new(0) };
    }
    NUMBER.with(|number| {
        if number.get() == 0 {
            number.set(NEXT.fetch_add(1, Ordering::Relaxed));
        }
        number.get()
    })
}

/// Until it is dropped, [`Hub::deliver`] on this thread leaves the events of
/// its hub queued.
pub(crate) struct Hold<'a, V>(Option<&'a Hub<V>>);

impl<V> Drop for Hold<'_, V> {
    fn drop(&mut self) {
        let Some(hub) = self.0 else { return };
        let mine = this_thread();
        let mut state = hub.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(lane) = state.lanes.get_mut(&mine) {
            lane.holds -= 1;
            if lane.is_idle() {
                state.lanes.remove(&mine);
            }
        }
    }
}

/// Delivers when it is dropped, so that a way out that nobody thought of, a
/// panic included, does not leave this thread's events undelivered.
pub(crate) struct Delivery<'a, V: Send + 'static>(&'a Hub<V>);

impl<V: Send + 'static> Drop for Delivery<'_, V> {
    fn drop(&mut self) {
        self.0.deliver();
    }
}

/// Delivers one utility's events, each on the thread that committed it.
///
/// An event is queued for the committing thread while the change that caused
/// it is being committed, and that thread calls the listeners once every lock
/// is released. Nobody else delivers it, so listeners may run on several
/// threads at once. What a listener's own calls cause is queued behind, and
/// delivered after it returns.
pub(crate) struct Hub<V> {
    listening: AtomicUsize,
    panics: AtomicU64,
    state: Mutex<HubState<V>>,
}

struct HubState<V> {
    next_id: u64,
    listeners: Vec<Attached<V>>,
    /// What each thread has still to deliver. A thread with nothing queued,
    /// held or under way has no entry.
    lanes: HashMap<u64, Lane<V>>,
    next_event: u64,
    /// The events that are queued or being delivered, by number.
    undelivered: BTreeSet<u64>,
    /// What waits for every event numbered below its first field.
    thens: VecDeque<(u64, Then)>,
}

struct Lane<V> {
    /// Starts of jobs that wait for the listeners. They go first.
    starts: VecDeque<(u64, V, Arc<dyn Start>)>,
    queue: VecDeque<(u64, V)>,
    delivering: bool,
    holds: usize,
}

impl<V> Default for Lane<V> {
    fn default() -> Self {
        Self {
            starts: VecDeque::new(),
            queue: VecDeque::new(),
            delivering: false,
            holds: 0,
        }
    }
}

type Then = Box<dyn FnOnce() + Send>;

/// An event to deliver: its number, and the job that waits for it, if one does.
type Queued<V> = (u64, V, Option<Arc<dyn Start>>);

impl<V> Lane<V> {
    /// Nothing is queued, held or under way.
    fn is_idle(&self) -> bool {
        self.starts.is_empty() && self.queue.is_empty() && !self.delivering && self.holds == 0
    }

    fn next(&mut self) -> Option<Queued<V>> {
        let start = self.starts.pop_front();
        let start = start.map(|(number, event, job)| (number, event, Some(job)));
        start.or_else(|| {
            let next = self.queue.pop_front();
            next.map(|(number, event)| (number, event, None))
        })
    }
}

impl<V> HubState<V> {
    /// Numbers a new event and counts it as undelivered.
    fn number(&mut self) -> u64 {
        let number = self.next_event;
        self.next_event += 1;
        self.undelivered.insert(number);
        number
    }
}

struct Attached<V> {
    id: u64,
    /// Cleared when the subscription is dropped, so a delivery that copied the
    /// list earlier does not call the listener any more.
    live: Arc<AtomicBool>,
    listener: Listener<V>,
}

impl<V> Clone for Attached<V> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            live: Arc::clone(&self.live),
            listener: Arc::clone(&self.listener),
        }
    }
}

impl<V: Send + 'static> Hub<V> {
    /// A hub with the listeners that a builder collected, in the order given.
    pub(crate) fn new(listeners: impl IntoIterator<Item = Listener<V>>) -> Arc<Self> {
        let mut next_id = 0;
        let listeners: Vec<_> = listeners
            .into_iter()
            .map(|listener| {
                next_id += 1;
                Attached {
                    id: next_id - 1,
                    live: Arc::new(AtomicBool::new(true)),
                    listener,
                }
            })
            .collect();
        Arc::new(Self {
            listening: AtomicUsize::new(listeners.len()),
            panics: AtomicU64::new(0),
            state: Mutex::new(HubState {
                next_id,
                listeners,
                lanes: HashMap::new(),
                next_event: 0,
                undelivered: BTreeSet::new(),
                thens: VecDeque::new(),
            }),
        })
    }

    pub(crate) fn subscribe(
        self: &Arc<Self>,
        listener: impl Fn(&V) + Send + Sync + 'static,
    ) -> Subscription {
        let id = {
            let mut state = self.lock();
            let id = state.next_id;
            state.next_id += 1;
            state.listeners.push(Attached {
                id,
                live: Arc::new(AtomicBool::new(true)),
                listener: Arc::new(listener),
            });
            self.listening
                .store(state.listeners.len(), Ordering::Release);
            id
        };
        let hub = Arc::downgrade(self);
        Subscription::new(move || {
            if let Some(hub) = hub.upgrade() {
                hub.unsubscribe(id);
            }
        })
    }

    fn unsubscribe(&self, id: u64) {
        // The listener is dropped after the lock: it is the caller's code.
        let _removed = {
            let mut state = self.lock();
            let at = state.listeners.iter().position(|each| each.id == id);
            let removed = at.map(|at| state.listeners.remove(at));
            if let Some(removed) = &removed {
                removed.live.store(false, Ordering::Release);
            }
            self.listening
                .store(state.listeners.len(), Ordering::Release);
            removed
        };
    }

    /// Queues an event for this thread, which owes it a
    /// [`deliver`](Self::deliver). Nothing is built when nobody listens.
    pub(crate) fn push(&self, event: impl FnOnce() -> V) {
        if self.listening.load(Ordering::Acquire) > 0 {
            let event = event();
            let mine = this_thread();
            let mut state = self.lock();
            let number = state.number();
            let lane = state.lanes.entry(mine).or_default();
            lane.queue.push_back((number, event));
        }
    }

    /// [`push`](Self::push) for the start of a job that had to wait: `job` is
    /// released, and woken, as soon as this thread has told the listeners. Both
    /// go ahead of what else the thread has queued, so that a listener that is
    /// slow with another job's end does not keep this one waiting. When nobody
    /// listens the job is released at once, and this returns who to wake, for
    /// the caller to do once it holds no lock.
    pub(crate) fn push_start(
        &self,
        event: impl FnOnce() -> V,
        job: Arc<dyn Start>,
    ) -> Option<Waker> {
        if self.listening.load(Ordering::Acquire) == 0 {
            return job.release();
        }
        let event = event();
        let mine = this_thread();
        let mut state = self.lock();
        let number = state.number();
        let lane = state.lanes.entry(mine).or_default();
        lane.starts.push_back((number, event, job));
        None
    }

    /// Keeps this thread from calling the listeners, for a step that others
    /// wait for. Deliver once the guard is gone: listeners are the caller's
    /// code and may take any time.
    pub(crate) fn hold(&self) -> Hold<'_, V> {
        if self.listening.load(Ordering::Acquire) == 0 {
            return Hold(None);
        }
        let mine = this_thread();
        self.lock().lanes.entry(mine).or_default().holds += 1;
        Hold(Some(self))
    }

    /// A [`deliver`](Self::deliver) that happens when the guard is dropped.
    pub(crate) fn delivery(&self) -> Delivery<'_, V> {
        Delivery(self)
    }

    /// Has `then` wait for every event committed so far, by any thread. It runs,
    /// with no lock held, on the thread that delivers the last of them, or at
    /// the next [`deliver`](Self::deliver) if there is none.
    pub(crate) fn push_then(&self, then: impl FnOnce() + Send + 'static) {
        let mut state = self.lock();
        let barrier = state.next_event;
        state.thens.push_back((barrier, Box::new(then)));
    }

    /// Calls the listeners for everything this thread has queued. Call it with
    /// no lock held. Inside one of this hub's listeners it leaves the events to
    /// the call that is already delivering, so there is no recursion.
    pub(crate) fn deliver(&self) {
        self.run_ready();
        let mine = this_thread();
        match self.lock().lanes.get_mut(&mine) {
            Some(lane) if !lane.delivering && lane.holds == 0 => lane.delivering = true,
            _ => return,
        }
        // Nothing below unwinds: whatever is the caller's code is caught.
        loop {
            let (number, event, job, listeners) = {
                let mut state = self.lock();
                let Some((number, event, job)) = state.lanes.get_mut(&mine).and_then(Lane::next)
                else {
                    state.lanes.remove(&mine);
                    return;
                };
                (number, event, job, state.listeners.clone())
            };
            self.call(&event, listeners);
            if let Some(job) = job {
                shielded(move || {
                    if let Some(waker) = job.release() {
                        waker.wake();
                    }
                });
            }
            self.lock().undelivered.remove(&number);
            shielded(move || drop(event));
            self.run_ready();
        }
    }

    fn call(&self, event: &V, listeners: Vec<Attached<V>>) {
        for Attached { live, listener, .. } in listeners {
            // A listener that detached itself is dropped here, and what it
            // captured is the caller's code too: that may panic as well.
            let called = catch_unwind(AssertUnwindSafe(move || {
                // Detached since the list was copied, perhaps by a listener
                // called for this very event.
                if live.load(Ordering::Acquire) {
                    listener(event);
                }
                drop(listener);
            }));
            if let Err(payload) = called {
                self.panics.fetch_add(1, Ordering::Relaxed);
                drop_quietly(payload);
            }
        }
    }

    /// Runs what no longer waits for an event.
    fn run_ready(&self) {
        loop {
            let then = {
                let mut state = self.lock();
                let first = state.undelivered.first().copied();
                let ready = state
                    .thens
                    .front()
                    .is_some_and(|(barrier, _)| first.is_none_or(|first| first >= *barrier));
                ready.then(|| state.thens.pop_front()).flatten()
            };
            let Some((_, then)) = then else { return };
            shielded(then);
        }
    }

    /// Listener calls that panicked.
    pub(crate) fn panics(&self) -> u64 {
        self.panics.load(Ordering::Relaxed)
    }

    fn lock(&self) -> MutexGuard<'_, HubState<V>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Runs what may call the caller's code, and ends a panic of it here.
fn shielded(run: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(run)) {
        drop_quietly(payload);
    }
}

/// Drops what a panic carried. The value is the caller's, so dropping it may
/// panic again: that second panic must not leave the place that caught the first.
pub(crate) fn drop_quietly(payload: Box<dyn Any + Send>) {
    if let Err(second) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
        // Dropping this one could panic as well, and so on without an end.
        std::mem::forget(second);
    }
}

#[cfg(test)]
mod tests;
