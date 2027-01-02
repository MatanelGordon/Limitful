//! How work for a key reaches the key's child, and what a query may say about
//! a key that has no child yet.

use std::{sync::Arc, time::Duration};

use tokio_util::sync::CancellationToken;

use super::registry::{Owner, Peek};
use crate::{
    CancelCause, CancelStage, Clock, ControllerEvent, DynamicKey, Error, JobId, JobOptions,
    JobOutcome, RejectReason,
    engine::{Admission, Admitted, Entry, Readiness, Request},
    error::Refusal,
};

/// One key of a dynamic controller. It stores the key and looks the child up
/// for every job, so it never keeps a group alive.
pub(super) struct Seat<K> {
    pub(super) owner: Arc<Owner<K>>,
    pub(super) key: K,
}

impl<K: DynamicKey> Owner<K> {
    /// Submits a job to the child of `key`.
    fn admit(&self, key: &K, mut request: Request) -> Result<Admitted, Refusal> {
        // A job whose token has already fired will never run. It must not
        // create a group, or cost an idle group its place.
        let token = request.options.cancellation.as_ref();
        if token.is_some_and(CancellationToken::is_cancelled) && self.find(key).is_none() {
            return Err(self.cancelled_before(key, request));
        }
        loop {
            let engine = match self.resolve(key) {
                Ok(engine) => engine,
                Err(refusal) => {
                    let job_id = request.options.id.unwrap_or_else(JobId::generate);
                    // Nobody joins a shared job once its refusal is announced.
                    if let Some(callers) = &request.callers {
                        callers.end();
                    }
                    return Err(self.refuse(key, job_id, request.task_name, refusal));
                }
            };
            match engine.admit_live(request) {
                Entry::Decided(outcome) => return outcome,
                // The child was evicted between the lookup and the submission.
                Entry::Retired(untouched) => request = *untouched,
            }
        }
    }

    /// Ends a job that was cancelled before it was submitted, for a key that has
    /// no child. It is announced as a child announces it.
    fn cancelled_before(&self, key: &K, request: Request) -> Refusal {
        let stage = CancelStage::PreAdmission;
        let config = &self.config;
        let job_id = request.options.id.unwrap_or_else(JobId::generate);
        config.hub.push(|| ControllerEvent::JobFinished {
            controller_id: Arc::clone(&config.name),
            occurred_at: config.clock.now(),
            task_name: request.task_name,
            group: Some(key.to_string().into()),
            job_id,
            outcome: JobOutcome::Cancelled {
                stage,
                cause: CancelCause::Caller,
            },
            duration: Duration::ZERO,
        });
        config.hub.deliver();
        Error::Cancelled { stage }
    }

    /// Announces a refusal that no child can announce, and returns it.
    fn refuse(
        &self,
        key: &K,
        job_id: JobId,
        task_name: Option<Arc<str>>,
        refusal: Refusal,
    ) -> Refusal {
        if let Some(reason) = RejectReason::of(&refusal) {
            let config = &self.config;
            config.hub.push(|| ControllerEvent::JobRejected {
                controller_id: Arc::clone(&config.name),
                occurred_at: config.clock.now(),
                task_name,
                group: Some(key.to_string().into()),
                job_id,
                reason,
            });
            config.hub.deliver();
        }
        refusal
    }
}

impl<K: DynamicKey> Seat<K> {
    /// How long a job with these options would wait, if that is known.
    ///
    /// For a key without a child the answer is the one a new child would give,
    /// which means asking `configure_group`. Nothing is created or reserved.
    pub(super) fn estimate(&self, options: &JobOptions) -> Option<Duration> {
        let config = &self.owner.config;
        match self.owner.peek(&self.key) {
            Peek::Live(engine) => return engine.estimate(options),
            Peek::NoRoom => return None,
            Peek::Room => {}
        }
        let blueprint = self.owner.ask(&self.key).blueprint().ok()??;
        let ceiling = config.ceiling.as_ref();
        if ceiling.is_some_and(|ceiling| !ceiling.has_room(u64::MAX)) {
            return None;
        }
        let now = blueprint.clock.as_ref().unwrap_or(&config.clock).now();
        let mut gate = blueprint.gate(now);
        let cost = gate.cost(options).ok()?;
        match gate.readiness(cost, 0, now) {
            Readiness::Ready => Some(Duration::ZERO),
            Readiness::At(at) if blueprint.queue.max_queued > 0 => Some(at - now),
            Readiness::At(_) | Readiness::Blocked => None,
        }
    }
}

impl<K: DynamicKey> Admission for Seat<K> {
    fn admit(self: Arc<Self>, request: Request) -> Result<Admitted, Refusal> {
        self.owner.admit(&self.key, request)
    }

    /// The clock of the key's child. For a key that has none yet, it is the
    /// clock the key's policy names, which means asking `configure_group`: a
    /// deadline must be read on the time line of the child that will take the
    /// job, and that child exists only after the submission.
    fn clock(&self) -> Arc<dyn Clock> {
        if let Some(engine) = self.owner.live_child(&self.key) {
            return Arc::clone(engine.clock());
        }
        let policy = self.owner.ask(&self.key);
        let named = policy.blueprint().ok().flatten();
        let named = named.and_then(|blueprint| blueprint.clock);
        named.unwrap_or_else(|| Arc::clone(&self.owner.config.clock))
    }

    fn refuse(&self, job_id: JobId, task_name: Option<Arc<str>>, refusal: Refusal) -> Refusal {
        match self.owner.live_child(&self.key) {
            Some(engine) => Admission::refuse(&*engine, job_id, task_name, refusal),
            None => self.owner.refuse(&self.key, job_id, task_name, refusal),
        }
    }

    fn announce_coalesced(&self, task_name: Option<Arc<str>>, job_id: JobId, caller_id: JobId) {
        if let Some(engine) = self.owner.live_child(&self.key) {
            return engine.announce_coalesced(task_name, job_id, caller_id);
        }
        let config = &self.owner.config;
        config.hub.push(|| ControllerEvent::CallCoalesced {
            controller_id: Arc::clone(&config.name),
            occurred_at: config.clock.now(),
            task_name,
            group: Some(self.key.to_string().into()),
            job_id,
            caller_id,
        });
        config.hub.deliver();
    }
}
