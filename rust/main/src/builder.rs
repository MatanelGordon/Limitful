//! Options that every queue owner takes, checked in one place.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use crate::{ConfigError, Overflow, engine::Settings};

/// The queue bound of a controller that does not set one.
pub(crate) const DEFAULT_MAX_QUEUED: usize = 1024;

#[derive(Debug, Clone)]
pub(crate) struct QueueOptions {
    pub(crate) max_queued: usize,
    pub(crate) overflow: Overflow,
    pub(crate) pre_admission_timeout: Option<Duration>,
    pub(crate) queue_wait_timeout: Option<Duration>,
    pub(crate) execution_timeout: Option<Duration>,
    pub(crate) graceful_shutdown_period: Option<Duration>,
}

impl QueueOptions {
    pub(crate) fn new(max_queued: usize) -> Self {
        Self {
            max_queued,
            overflow: Overflow::Reject,
            pre_admission_timeout: None,
            queue_wait_timeout: None,
            execution_timeout: None,
            graceful_shutdown_period: None,
        }
    }

    pub(crate) fn check(&self) -> Result<(), ConfigError> {
        positive("pre_admission_timeout", self.pre_admission_timeout)?;
        positive("queue_wait_timeout", self.queue_wait_timeout)?;
        positive("execution_timeout", self.execution_timeout)?;
        positive("graceful_shutdown_period", self.graceful_shutdown_period)?;
        if self.pre_admission_timeout.is_some() && self.overflow == Overflow::Reject {
            return Err(ConfigError::invalid(
                "pre_admission_timeout",
                "nobody waits for queue room under `Overflow::Reject`; set `overflow` to a waiting mode or remove the timeout",
            ));
        }
        Ok(())
    }

    pub(crate) fn settings(&self, name: Arc<str>, group: Option<Arc<str>>) -> Settings {
        Settings {
            name,
            group,
            max_queued: self.max_queued,
            overflow: self.overflow,
            pre_admission_timeout: self.pre_admission_timeout,
            queue_wait_timeout: self.queue_wait_timeout,
            execution_timeout: self.execution_timeout,
            graceful_shutdown_period: self.graceful_shutdown_period,
            parent: None,
        }
    }
}

pub(crate) fn positive(option: &'static str, value: Option<Duration>) -> Result<(), ConfigError> {
    if value == Some(Duration::ZERO) {
        return Err(ConfigError::invalid(option, "must be longer than zero"));
    }
    Ok(())
}

/// The given name, or `kind-N` with a number no other utility in this process has.
pub(crate) fn name_or_generated(name: Option<Arc<str>>, kind: &str) -> Arc<str> {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    name.unwrap_or_else(|| format!("{kind}-{}", NEXT.fetch_add(1, Ordering::Relaxed)).into())
}

/// The queue options as builder methods, for a builder with a `queue` field.
macro_rules! queue_methods {
    () => {
        /// What a full queue does with a new job. The default is
        /// [`Overflow::Reject`](crate::Overflow::Reject), which keeps memory
        /// bounded.
        pub fn overflow(mut self, overflow: $crate::Overflow) -> Self {
            self.queue.overflow = overflow;
            self
        }

        /// How long a caller may wait for room in a full queue. Needs an
        /// [`overflow`](Self::overflow) mode that waits. Not limited by default.
        ///
        /// A caller that waits longer gets
        /// [`Error::TimedOut`](crate::Error::TimedOut) with
        /// [`TimeoutStage::PreAdmission`](crate::TimeoutStage::PreAdmission), and
        /// its job never enters the queue. Zero is a configuration error, and
        /// so is this option under `Overflow::Reject`, where nobody waits.
        pub fn pre_admission_timeout(mut self, timeout: ::std::time::Duration) -> Self {
            self.queue.pre_admission_timeout = Some(timeout);
            self
        }

        /// How long a job may stay queued. An expired job is removed and never
        /// runs. Not limited by default.
        ///
        /// Its caller gets [`Error::TimedOut`](crate::Error::TimedOut) with
        /// [`TimeoutStage::QueueWait`](crate::TimeoutStage::QueueWait). Zero is
        /// a configuration error.
        pub fn queue_wait_timeout(mut self, timeout: ::std::time::Duration) -> Self {
            self.queue.queue_wait_timeout = Some(timeout);
            self
        }

        /// How long work may run before it is dropped. Not limited by default.
        ///
        /// The work future is not polled again, its place is released, and its
        /// caller gets [`Error::TimedOut`](crate::Error::TimedOut) with
        /// [`TimeoutStage::Execution`](crate::TimeoutStage::Execution). Effects
        /// the work already caused remain, so the outcome of a write is then
        /// unknown. Zero is a configuration error.
        pub fn execution_timeout(mut self, timeout: ::std::time::Duration) -> Self {
            self.queue.execution_timeout = Some(timeout);
            self
        }

        /// How long a shutdown waits for running work, counted from the first
        /// `close`. When it ends, running work is dropped and jobs still queued
        /// are cancelled.
        ///
        /// Without it, `CancelPending` drops running work at once, and `Drain`
        /// waits for as long as the work takes. Work that finishes within the
        /// period returns its own result. Zero is a configuration error.
        pub fn graceful_shutdown_period(mut self, period: ::std::time::Duration) -> Self {
            self.queue.graceful_shutdown_period = Some(period);
            self
        }
    };
}
pub(crate) use queue_methods;
