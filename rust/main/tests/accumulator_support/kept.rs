//! A submission that a task of its own keeps awaiting, as a caller does.

use std::{
    any::Any,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Wake, Waker},
};

use limitful::accumulator::Submit;

use super::{Boom, Outcome};

/// A `Submit` that is polled whenever it asks to be, by a task on the runtime
/// that created it, and by whoever awaits this. A `Submit` keeps its item's
/// time only while somebody polls it; a test that hands an item over and then
/// waits for something else would otherwise have a caller that is not waiting.
///
/// Dropping this drops the `Submit` at once, on the dropping task.
pub struct Kept(Arc<Shared>);

struct Shared {
    held: Mutex<Held>,
    wakers: Arc<Wakers>,
}

#[derive(Default)]
struct Held {
    submit: Option<Submit<u32, Boom>>,
    done: Option<Result<Outcome, Box<dyn Any + Send>>>,
}

/// Wakes the task that keeps the `Submit` polled and whoever awaits the result.
#[derive(Default)]
struct Wakers {
    keeper: Mutex<Option<Waker>>,
    awaiting: Mutex<Option<Waker>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Wake for Wakers {
    fn wake(self: Arc<Self>) {
        let wakers = [lock(&self.keeper).clone(), lock(&self.awaiting).clone()];
        wakers.into_iter().flatten().for_each(Waker::wake);
    }
}

impl Shared {
    /// Polls the `Submit` once and keeps what it returned or panicked with.
    fn poll(&self) -> Poll<()> {
        let mut held = lock(&self.held);
        let Some(submit) = held.submit.as_mut() else {
            return Poll::Ready(());
        };
        let waker = Waker::from(Arc::clone(&self.wakers));
        let mut cx = Context::from_waker(&waker);
        let polled = catch_unwind(AssertUnwindSafe(|| Pin::new(submit).poll(&mut cx)));
        let done = match polled {
            Ok(Poll::Pending) => return Poll::Pending,
            Ok(Poll::Ready(outcome)) => Ok(outcome),
            Err(panic) => Err(panic),
        };
        let finished = held.submit.take();
        held.done = Some(done);
        drop(held);
        drop(finished);
        Poll::Ready(())
    }
}

impl Kept {
    /// Must be called on a tokio runtime: the keeping task is spawned there.
    pub fn new(submit: Submit<u32, Boom>) -> Self {
        let shared = Arc::new(Shared {
            held: Mutex::new(Held {
                submit: Some(submit),
                done: None,
            }),
            wakers: Arc::default(),
        });
        let keeper = Arc::clone(&shared);
        drop(tokio::spawn(std::future::poll_fn(move |cx| {
            *lock(&keeper.wakers.keeper) = Some(cx.waker().clone());
            keeper.poll()
        })));
        Self(shared)
    }
}

impl Future for Kept {
    type Output = Outcome;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Outcome> {
        *lock(&self.0.wakers.awaiting) = Some(cx.waker().clone());
        // Also polled from here: the runtime of the keeping task may be gone.
        let _ = self.0.poll();
        match lock(&self.0.held).done.take() {
            None => Poll::Pending,
            Some(Ok(outcome)) => Poll::Ready(outcome),
            Some(Err(panic)) => resume_unwind(panic),
        }
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        let submit = lock(&self.0.held).submit.take();
        drop(submit);
    }
}
