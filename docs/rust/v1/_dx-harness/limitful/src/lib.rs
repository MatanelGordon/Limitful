//! Proposal signatures only. None of these types schedules or executes work.
#![allow(unused_variables, dead_code)]

use std::{
    fmt,
    marker::PhantomData,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::time::Instant;
pub use tokio_util::sync::CancellationToken;

macro_rules! options {
    ($($name:ident: $ty:ty),* $(,)?) => {$(
        pub fn $name(self, value: $ty) -> Self { todo!() }
    )*};
}
macro_rules! observe {
    ($event:ty, $snapshot:ty) => {
        pub fn subscribe(&self, f: impl Fn(&$event) + Send + Sync + 'static) -> Subscription {
            todo!()
        }
        pub fn snapshot(&self) -> $snapshot {
            todo!()
        }
    };
}
macro_rules! lifecycle {
    ($($mode:ident)?) => {
        pub fn close(&self $(, $mode: Shutdown)?) { todo!() }
        pub async fn closed(&self) { todo!() }
    };
}
macro_rules! error_type {
    ($ty:ty) => {
        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                todo!()
            }
        }
        impl std::error::Error for $ty {}
    };
}
macro_rules! result_future {
    ($name:ident) => {
        #[must_use]
        pub struct $name<T, E>(PhantomData<Result<T, E>>);
        impl<T, E> Future for $name<T, E> {
            type Output = Result<T, Error<E>>;
            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                todo!()
            }
        }
    };
}

pub mod accumulator;
mod adaptive;
mod controllers;
mod events;
pub mod probe;
pub mod retry;
pub mod sync;
pub mod throughput;
// Every public type is reachable from the crate root as well as its module.
pub use accumulator::*;
pub use adaptive::*;
pub use controllers::*;
pub use events::*;
pub use probe::*;
pub use retry::*;
pub use sync::*;
pub use throughput::*;

/// Type-state marker: a required builder option has not been set (D-254).
pub struct Unset;
/// Type-state marker: a required builder option has been set.
pub struct Set;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub trait Clock: Send + Sync + 'static {
    fn now(&self) -> Instant;
    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()>;
}
#[derive(Clone)]
pub struct TokioClock;
#[derive(Clone)]
pub struct ManualClock(());
impl ManualClock {
    pub fn new() -> Self {
        todo!()
    }
    pub async fn advance(&self, duration: Duration) {
        todo!()
    }
}
macro_rules! clock {
    ($name:ident) => {
        impl Clock for $name {
            fn now(&self) -> Instant {
                todo!()
            }
            fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
                todo!()
            }
        }
    };
}
clock!(TokioClock);
clock!(ManualClock);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelStage {
    PreAdmission,
    Queued,
    Executing,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeoutStage {
    PreAdmission,
    QueueWait,
    Execution,
}
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Error<E> {
    QueueFull,
    WaitingRoomFull,
    DeadlineUnreachable,
    TimedOut { stage: TimeoutStage },
    Cancelled { stage: CancelStage },
    AlreadyQueued { key: String },
    InvalidJobOptions { reason: String },
    ContractViolation { reason: String },
    Closed,
    UnmatchedGroup { group: String },
    GroupCapacityReached { max_active_groups: usize },
    InvalidGroupConfiguration { group: String, reason: String },
    /// Accumulators only: the whole batch failed; every caller in it gets the same error.
    BatchFailed { batch_id: String, error: Arc<E> },
    RetryExhausted { errors: Vec<Error<E>>, ended_by: Option<Box<Error<E>>> },
    Task(E),
}
impl<E> Error<E> {
    pub fn is_rejection(&self) -> bool {
        todo!()
    }
}
impl<E> Error<Error<E>> {
    pub fn flatten(self) -> Error<E> {
        todo!()
    }
}
impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        todo!()
    }
}
impl<E: std::error::Error + 'static> std::error::Error for Error<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        todo!()
    }
}
#[derive(Debug)]
#[non_exhaustive]
pub enum ConfigError {
    Invalid {
        option: &'static str,
        reason: String,
    },
    Missing {
        option: &'static str,
    },
    MissingCapability {
        capability: sync::Capability,
        utility: &'static str,
    },
}
error_type!(ConfigError);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Overflow {
    Reject,
    Wait { max_waiting: usize },
    UnboundedWait,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shutdown {
    Drain,
    CancelPending,
}
#[derive(Clone, Debug)]
pub struct JobId(Arc<str>);
impl From<String> for JobId {
    fn from(id: String) -> Self {
        todo!()
    }
}
impl From<&str> for JobId {
    fn from(id: &str) -> Self {
        todo!()
    }
}
impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        todo!()
    }
}
#[derive(Clone, Copy)]
pub struct StartDeadline(());
impl StartDeadline {
    pub fn within(d: Duration) -> Self {
        todo!()
    }
    pub fn at(t: Instant) -> Self {
        todo!()
    }
}
#[derive(Clone)]
pub struct JobOptions(());
impl JobOptions {
    pub fn new() -> Self {
        todo!()
    }
    options!(id: impl Into<JobId>, priority: i32, cost: u32, deadline: StartDeadline,
        cancellation: CancellationToken);
}
#[derive(Debug, PartialEq, Eq)]
pub enum EstimateBasis {
    Computed,
    Statistical,
}
pub struct StartEstimate {
    pub basis: EstimateBasis,
}
impl StartEstimate {
    pub fn starts_in(&self) -> Duration {
        todo!()
    }
}
#[must_use]
pub struct Subscription(());
impl Subscription {
    pub fn new(on_drop: impl FnOnce() + Send + Sync + 'static) -> Self {
        todo!()
    }
    pub fn detach(self) {
        todo!()
    }
}
