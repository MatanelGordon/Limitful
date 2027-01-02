//! Waits for many futures at once, polling only those that asked for it.
//!
//! One task that polls every unfinished future at each wake-up does work of the
//! square of their number when they finish one by one, as the groups of a
//! dynamic controller do. Here each future has a waker of its own that notes
//! which one it is.

use std::{
    future::Future,
    mem,
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

pub(super) struct EachWoken<F> {
    children: Vec<Child<F>>,
    shared: Arc<Shared>,
    /// The futures that have not resolved yet.
    left: usize,
}

struct Child<F> {
    /// `None` once it has resolved.
    future: Option<Pin<Box<F>>>,
    bell: Arc<Bell>,
    waker: Waker,
}

#[derive(Default)]
struct Shared {
    /// The futures to poll next.
    woken: Mutex<Vec<usize>>,
    /// Who to wake when there is one.
    waiter: Mutex<Option<Waker>>,
}

/// The waker of one future.
struct Bell {
    index: usize,
    /// The index is in `Shared::woken` already.
    rung: AtomicBool,
    shared: Arc<Shared>,
}

impl<F: Future<Output = ()>> EachWoken<F> {
    pub(super) fn new(futures: impl IntoIterator<Item = F>) -> Self {
        let shared = Arc::<Shared>::default();
        let children: Vec<_> = futures
            .into_iter()
            .enumerate()
            .map(|(index, future)| {
                let bell = Arc::new(Bell {
                    index,
                    rung: AtomicBool::new(true),
                    shared: Arc::clone(&shared),
                });
                Child {
                    future: Some(Box::pin(future)),
                    waker: Waker::from(Arc::clone(&bell)),
                    bell,
                }
            })
            .collect();
        *lock(&shared.woken) = (0..children.len()).collect();
        Self {
            left: children.len(),
            children,
            shared,
        }
    }

    /// Polls the futures that were woken since the last call, all of them the
    /// first time. Ready once every one of them has resolved.
    pub(super) fn poll(&mut self, cx: &Context<'_>) -> Poll<()> {
        // A waker is the caller's code: cloned and dropped with no lock held.
        let waiter = cx.waker().clone();
        let before = lock(&self.shared.waiter).replace(waiter);
        drop(before);
        // Stored first: whatever rings after the list is taken finds it.
        let woken = mem::take(&mut *lock(&self.shared.woken));
        for index in woken {
            let Some(child) = self.children.get_mut(index) else {
                continue;
            };
            // Before the poll, which may ring again.
            child.bell.rung.store(false, Ordering::SeqCst);
            let Some(future) = &mut child.future else {
                continue;
            };
            let mut own = Context::from_waker(&child.waker);
            if future.as_mut().poll(&mut own).is_ready() {
                child.future = None;
                self.left -= 1;
            }
        }
        if self.left == 0 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl Wake for Bell {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.rung.swap(true, Ordering::SeqCst) {
            return;
        }
        lock(&self.shared.woken).push(self.index);
        let waiter = lock(&self.shared.waiter).take();
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::{future::poll_fn, sync::atomic::AtomicUsize};

    use super::*;

    /// A future that resolves once released, and counts its polls.
    #[derive(Default)]
    struct Gate {
        open: AtomicBool,
        polls: AtomicUsize,
        waker: Mutex<Option<Waker>>,
    }

    impl Gate {
        fn open(&self) {
            self.open.store(true, Ordering::SeqCst);
            if let Some(waker) = lock(&self.waker).take() {
                waker.wake();
            }
        }

        fn wait(self: &Arc<Self>) -> impl Future<Output = ()> + use<> {
            let gate = Arc::clone(self);
            poll_fn(move |cx| {
                gate.polls.fetch_add(1, Ordering::SeqCst);
                *lock(&gate.waker) = Some(cx.waker().clone());
                if gate.open.load(Ordering::SeqCst) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
        }
    }

    #[derive(Default)]
    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    // DGC-018: many futures that resolve one by one are each polled twice, not
    // once for every other one that resolves before them
    #[test]
    fn a_wake_up_polls_only_the_future_that_asked_for_it() {
        const FUTURES: usize = 1_000;
        let gates: Vec<_> = (0..FUTURES).map(|_| Arc::<Gate>::default()).collect();
        let mut all = EachWoken::new(gates.iter().map(Gate::wait));
        let woken = Arc::<Count>::default();
        let waker = Waker::from(Arc::clone(&woken));
        let cx = Context::from_waker(&waker);
        assert!(all.poll(&cx).is_pending());
        for (done, gate) in gates.iter().enumerate() {
            gate.open();
            assert_eq!(woken.0.load(Ordering::SeqCst), done + 1);
            assert_eq!(all.poll(&cx).is_ready(), done + 1 == FUTURES);
        }
        let polls: usize = gates.iter().map(|g| g.polls.load(Ordering::SeqCst)).sum();
        assert_eq!(polls, 2 * FUTURES);
    }

    // A future that wakes itself while it is polled is polled again
    #[test]
    fn a_future_that_wakes_itself_is_polled_again() {
        let mut polls = 0;
        let again = poll_fn(move |cx| {
            polls += 1;
            if polls == 3 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        });
        let mut all = EachWoken::new([again]);
        let woken = Arc::<Count>::default();
        let waker = Waker::from(Arc::clone(&woken));
        let cx = Context::from_waker(&waker);
        assert!(all.poll(&cx).is_pending());
        assert!(all.poll(&cx).is_pending());
        assert!(all.poll(&cx).is_ready());
        assert_eq!(woken.0.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn nothing_to_wait_for_is_ready_at_once() {
        let mut all = EachWoken::new(std::iter::empty::<std::future::Ready<()>>());
        assert!(all.poll(&Context::from_waker(Waker::noop())).is_ready());
    }
}
