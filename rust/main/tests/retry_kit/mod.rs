//! Helpers shared by the `retry*` test files.
#![allow(dead_code, unreachable_pub, clippy::unwrap_used, clippy::expect_used)]

use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use limitful::{BoxFuture, Clock, Error, Retry, RetryEvent};
use tokio::time::Instant;

use crate::common::{Log, MS};

pub const SECOND: Duration = Duration::from_secs(1);

pub type Outcome<E = &'static str> = Result<u32, Error<E>>;

/// Runs `policy` over these outcomes in order; returns the result and when each attempt began.
pub async fn replay<E>(policy: &Retry<E>, outcomes: Vec<Outcome<E>>) -> (Outcome<E>, Vec<u128>) {
    let zero = Instant::now();
    let mut began = Vec::new();
    let mut outcomes = outcomes.into_iter();
    let result = policy
        .run(|| {
            began.push(zero.elapsed().as_millis());
            let next = outcomes.next().expect("no further attempt");
            async move { next }
        })
        .await;
    (result, began)
}

pub fn failed(n: usize) -> Vec<Outcome> {
    vec![Err(Error::Task("down")); n]
}

/// What `n` failed attempts of [`down`] end in.
pub fn exhausted(n: usize) -> Outcome {
    Err(all_failed(vec![Error::Task("down"); n]))
}

/// What an operation returns when its attempts failed with these errors and nothing else ended it.
pub fn all_failed<E>(errors: Vec<Error<E>>) -> Error<E> {
    let ended_by = None;
    Error::RetryExhausted { errors, ended_by }
}

/// What it returns when `ending` ended it after attempts that failed with these errors.
pub fn cut_short<E>(errors: Vec<Error<E>>, ending: Error<E>) -> Error<E> {
    let ended_by = Some(Box::new(ending));
    Error::RetryExhausted { errors, ended_by }
}

/// An attempt that fails at once.
#[allow(clippy::unused_async)]
pub async fn down() -> Outcome {
    Err(Error::Task("down"))
}

/// A hook that writes every event to `events` without the operation's id, a failed attempt as
/// `attempt class next_delay`.
pub fn noting(
    events: &Log<String>,
) -> impl Fn(&RetryEvent<'_, &'static str>) + Send + Sync + 'static {
    let sink = events.clone();
    move |event| {
        sink.push(match *event {
            RetryEvent::AttemptFailed {
                attempt,
                class,
                next_delay,
                ..
            } => format!("{attempt} {class:?} {next_delay:?}"),
            RetryEvent::Succeeded {
                attempts, elapsed, ..
            } => format!("Succeeded {{ attempts: {attempts}, elapsed: {elapsed:?} }}"),
            RetryEvent::Exhausted {
                attempts, elapsed, ..
            } => format!("Exhausted {{ attempts: {attempts}, elapsed: {elapsed:?} }}"),
            RetryEvent::Stopped { error, .. } => format!("Stopped {{ error: {error:?} }}"),
            other => format!("{other:?}"),
        });
    }
}

/// A hook that writes every event to `events` in full.
pub fn verbatim(
    events: &Log<String>,
) -> impl Fn(&RetryEvent<'_, &'static str>) + Send + Sync + 'static {
    let sink = events.clone();
    move |event| sink.push(format!("{event:?}"))
}

/// Fails the test instead of hanging it when `work` never ends.
pub async fn ends<T>(work: impl Future<Output = T>) -> T {
    let limit = SECOND * 60;
    let ended = tokio::time::timeout(limit, work).await;
    ended.expect("the operation ends")
}

/// A clock whose every sleep ends 1 ms late, as a real timer may.
#[derive(Clone)]
pub struct Late(Arc<Mutex<Instant>>);

impl Late {
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }
}

impl Clock for Late {
    fn now(&self) -> Instant {
        *self.0.lock().unwrap()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        let time = Arc::clone(&self.0);
        Box::pin(async move { *time.lock().unwrap() = until + MS })
    }
}
