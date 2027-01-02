//! What a utility reports while it works, and how listeners receive it.

use std::{
    any::Any,
    cell::Cell,
    collections::VecDeque,
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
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

thread_local! {
    /// The address of the hub whose listeners this thread is not to call for
    /// now. Zero for none.
    static HELD: Cell<usize> = const { Cell::new(0) };
}

/// Until it is dropped, [`Hub::deliver`] on this thread leaves the events of
/// its hub queued.
pub(crate) struct Hold(usize);

impl Drop for Hold {
    fn drop(&mut self) {
        let _ = HELD.try_with(|held| held.set(self.0));
    }
}

/// Delivers one utility's events in commit order, one listener call at a time.
///
/// Events are queued while the change that caused them is being committed, and
/// delivered once every lock is released. Whoever finds the hub idle delivers;
/// a thread that finds it busy leaves its events to the one already delivering.
pub(crate) struct Hub<V> {
    listening: AtomicUsize,
    panics: AtomicU64,
    state: Mutex<HubState<V>>,
}

struct HubState<V> {
    next_id: u64,
    listeners: Vec<Attached<V>>,
    pending: VecDeque<Pending<V>>,
    delivering: bool,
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

enum Pending<V> {
    Event(V),
    /// Runs once everything queued before it has been delivered.
    Then(Box<dyn FnOnce() + Send>),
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
                pending: VecDeque::new(),
                delivering: false,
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

    /// Queues an event. Nothing is built when nobody listens.
    pub(crate) fn push(&self, event: impl FnOnce() -> V) {
        if self.listening.load(Ordering::Acquire) > 0 {
            let event = event();
            self.lock().pending.push_back(Pending::Event(event));
        }
    }

    /// Keeps this thread from calling the listeners, for a step that others
    /// wait for. Deliver once the guard is gone: listeners are the caller's
    /// code and may take any time.
    pub(crate) fn hold(&self) -> Hold {
        let mine = std::ptr::from_ref(self).addr();
        Hold(HELD.try_with(|held| held.replace(mine)).unwrap_or(0))
    }

    fn is_held(&self) -> bool {
        let mine = std::ptr::from_ref(self).addr();
        HELD.try_with(|held| held.get() == mine).unwrap_or(false)
    }

    /// Queues `then` behind every event queued so far. It runs, with no lock
    /// held, on whichever thread delivers those events, after the last of them.
    pub(crate) fn push_then(&self, then: impl FnOnce() + Send + 'static) {
        self.lock().pending.push_back(Pending::Then(Box::new(then)));
    }

    /// Calls the listeners for everything queued. Call it with no lock held.
    pub(crate) fn deliver(&self) {
        if self.is_held() {
            return;
        }
        {
            let mut state = self.lock();
            if state.delivering || state.pending.is_empty() {
                return;
            }
            state.delivering = true;
        }
        // Nothing below should unwind, but a hub left busy would never deliver
        // again: whatever is still queued then waits for the next call.
        let busy = Busy(self);
        loop {
            let (event, listeners) = {
                let mut state = self.lock();
                match state.pending.pop_front() {
                    Some(Pending::Event(event)) => (event, state.listeners.clone()),
                    Some(Pending::Then(then)) => {
                        drop(state);
                        then();
                        continue;
                    }
                    None => {
                        state.delivering = false;
                        std::mem::forget(busy);
                        return;
                    }
                }
            };
            for Attached { live, listener, .. } in listeners {
                // Detached since the list was copied, perhaps by a listener
                // called for this very event.
                if !live.load(Ordering::Acquire) {
                    continue;
                }
                let event = &event;
                // A listener that detached itself is dropped here, and what it
                // captured is the caller's code too: that may panic as well.
                let called = catch_unwind(AssertUnwindSafe(move || {
                    listener(event);
                    drop(listener);
                }));
                if let Err(payload) = called {
                    self.panics.fetch_add(1, Ordering::Relaxed);
                    drop_quietly(payload);
                }
            }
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

/// Marks the hub idle again when a delivery unwinds.
struct Busy<'a, V: Send + 'static>(&'a Hub<V>);

impl<V: Send + 'static> Drop for Busy<'_, V> {
    fn drop(&mut self) {
        self.0.lock().delivering = false;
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
mod tests {
    use super::*;

    fn recorder() -> (Arc<Mutex<Vec<u32>>>, impl Fn(&u32) + Send + Sync + 'static) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        (seen, move |event: &u32| sink.lock().unwrap().push(*event))
    }

    // OB-002: with no listener, nothing is built and nothing fails
    #[test]
    fn nothing_is_built_without_a_listener() {
        let hub = Hub::<u32>::new(None);
        hub.push(|| unreachable!("no listener"));
        hub.deliver();
    }

    #[test]
    fn a_dropped_subscription_detaches_and_a_detached_one_stays() {
        let hub = Hub::new(None);
        let (dropped, listener) = recorder();
        drop(hub.subscribe(listener));
        let (kept, listener) = recorder();
        hub.subscribe(listener).detach();
        hub.push(|| 1);
        hub.deliver();
        assert!(dropped.lock().unwrap().is_empty());
        assert_eq!(*kept.lock().unwrap(), [1]);
    }

    // OB-003: a panicking listener is counted and the others still run
    #[test]
    fn a_panicking_listener_is_isolated() {
        #[allow(clippy::trivially_copy_pass_by_ref)]
        fn explode(_: &u32) {
            panic!("listener");
        }
        let hub = Hub::new(Some(Arc::new(explode) as Listener<u32>));
        let (seen, listener) = recorder();
        hub.subscribe(listener).detach();
        hub.push(|| 1);
        hub.push(|| 2);
        hub.deliver();
        assert_eq!(*seen.lock().unwrap(), [1, 2]);
        assert_eq!(hub.panics(), 2);
    }

    #[test]
    fn events_a_listener_causes_are_delivered_after_it_returns() {
        let hub = Hub::new(None);
        let (seen, record) = recorder();
        let inner = Arc::downgrade(&hub);
        hub.subscribe(move |event: &u32| {
            if *event == 1 {
                let hub = inner.upgrade().unwrap();
                hub.push(|| 2);
                hub.deliver();
            }
            record(event);
        })
        .detach();
        hub.push(|| 1);
        hub.deliver();
        assert_eq!(*seen.lock().unwrap(), [1, 2]);
    }

    // OB-003: the value a listener panicked with is the caller's too, and may
    // panic when it is dropped
    #[test]
    fn a_panic_payload_that_panics_when_dropped_is_isolated() {
        struct Explodes;
        impl Drop for Explodes {
            fn drop(&mut self) {
                assert!(std::thread::panicking(), "the payload's destructor");
            }
        }
        #[allow(clippy::trivially_copy_pass_by_ref)]
        fn explode(_: &u32) {
            std::panic::panic_any(Explodes);
        }
        let hub = Hub::new(Some(Arc::new(explode) as Listener<u32>));
        let (seen, listener) = recorder();
        hub.subscribe(listener).detach();
        hub.push(|| 1);
        hub.deliver();
        hub.push(|| 2);
        hub.deliver();
        assert_eq!(*seen.lock().unwrap(), [1, 2]);
        assert_eq!(hub.panics(), 2);
    }

    // OB-003: whatever unwinds out of a delivery, the hub delivers again
    #[test]
    fn a_delivery_that_unwinds_leaves_the_hub_usable() {
        struct Fragile(bool);
        impl Drop for Fragile {
            fn drop(&mut self) {
                assert!(
                    !self.0 || std::thread::panicking(),
                    "the event's destructor"
                );
            }
        }
        let hub = Hub::<Fragile>::new(None);
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        hub.subscribe(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
        })
        .detach();
        hub.push(|| Fragile(true));
        hub.push(|| Fragile(false));
        assert!(catch_unwind(AssertUnwindSafe(|| hub.deliver())).is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        hub.deliver();
        assert_eq!(calls.load(Ordering::SeqCst), 2, "the hub stayed busy");
    }

    // OB-001: a listener detached during an event is not called for that event
    #[test]
    fn a_listener_detached_by_another_is_not_called_for_the_same_event() {
        let hub = Hub::new(None);
        let victim: Arc<Mutex<Option<Subscription>>> = Arc::default();
        let slot = Arc::clone(&victim);
        hub.subscribe(move |_: &u32| drop(slot.lock().unwrap().take()))
            .detach();
        let (late, listener) = recorder();
        *victim.lock().unwrap() = Some(hub.subscribe(listener));
        hub.push(|| 1);
        hub.push(|| 2);
        hub.deliver();
        assert!(late.lock().unwrap().is_empty());
    }

    // OB-001: builder listeners are all attached, in the order given
    #[test]
    fn every_listener_given_at_creation_is_attached() {
        let (first, a) = recorder();
        let (second, b) = recorder();
        let listeners: Vec<Listener<u32>> = vec![Arc::new(a), Arc::new(b)];
        let hub = Hub::new(listeners);
        let (third, c) = recorder();
        let subscription = hub.subscribe(c);
        hub.push(|| 1);
        hub.deliver();
        drop(subscription);
        hub.push(|| 2);
        hub.deliver();
        assert_eq!(*first.lock().unwrap(), [1, 2]);
        assert_eq!(*second.lock().unwrap(), [1, 2]);
        assert_eq!(*third.lock().unwrap(), [1]);
    }

    // LC-005: what follows the last event runs after every listener saw it,
    // also when a listener caused it, and also when nobody listens
    #[test]
    fn a_then_runs_behind_the_events_queued_before_it() {
        let hub = Hub::new(None);
        let order = Arc::new(Mutex::new(Vec::new()));
        let (seen, inner) = (Arc::clone(&order), Arc::downgrade(&hub));
        hub.subscribe(move |event: &u32| {
            if *event == 1 {
                let hub = inner.upgrade().unwrap();
                hub.push(|| 2);
                let then = Arc::clone(&seen);
                hub.push_then(move || then.lock().unwrap().push("then"));
                hub.deliver();
            }
            seen.lock()
                .unwrap()
                .push(if *event == 1 { "one" } else { "two" });
        })
        .detach();
        hub.push(|| 1);
        hub.deliver();
        assert_eq!(*order.lock().unwrap(), ["one", "two", "then"]);

        let silent = Hub::<u32>::new(None);
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        silent.push_then(move || flag.store(true, Ordering::SeqCst));
        silent.deliver();
        assert!(ran.load(Ordering::SeqCst));
    }
}
