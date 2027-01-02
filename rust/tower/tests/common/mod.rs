//! Services and latches shared by the tests. Nothing here sleeps.
#![allow(dead_code, unreachable_pub, clippy::unwrap_used, clippy::expect_used)]

use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

use limitful::{ControllerEvent, JobOutcome, RateController};
use tokio::sync::{Semaphore, mpsc};
use tower::Service;

/// What the inner service saw.
#[derive(Debug, Default)]
pub struct Seen {
    pub ready_polls: AtomicUsize,
    pub calls: AtomicUsize,
    pub running: AtomicUsize,
    pub peak: AtomicUsize,
    pub dropped_while_running: AtomicUsize,
}

impl Seen {
    pub fn ready_polls(&self) -> usize {
        self.ready_polls.load(Ordering::SeqCst)
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn running(&self) -> usize {
        self.running.load(Ordering::SeqCst)
    }

    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    pub fn dropped_while_running(&self) -> usize {
        self.dropped_while_running.load(Ordering::SeqCst)
    }
}

/// An inner service that echoes its request once the test lets it.
///
/// Every request reports on `started` when its future is first polled, then
/// waits for one permit of `release`.
#[derive(Clone)]
pub struct Echo {
    pub seen: Arc<Seen>,
    release: Arc<Semaphore>,
    started: mpsc::UnboundedSender<u32>,
    ready_error: Option<&'static str>,
}

/// The test's side of an [`Echo`].
pub struct Remote {
    pub seen: Arc<Seen>,
    release: Arc<Semaphore>,
    started: mpsc::UnboundedReceiver<u32>,
}

impl Remote {
    /// Lets `n` requests finish.
    pub fn release(&self, n: usize) {
        self.release.add_permits(n);
    }

    /// Waits until some request is inside the inner service, and says which.
    pub async fn started(&mut self) -> u32 {
        self.started.recv().await.expect("the service is alive")
    }
}

/// A gated echo service and the handle that releases it.
pub fn echo() -> (Echo, Remote) {
    let seen = Arc::new(Seen::default());
    let release = Arc::new(Semaphore::new(0));
    let (started, started_rx) = mpsc::unbounded_channel();
    let service = Echo {
        seen: Arc::clone(&seen),
        release: Arc::clone(&release),
        started,
        ready_error: None,
    };
    let remote = Remote {
        seen,
        release,
        started: started_rx,
    };
    (service, remote)
}

impl Echo {
    /// Makes `poll_ready` fail with `error`.
    pub fn failing_readiness(mut self, error: &'static str) -> Self {
        self.ready_error = Some(error);
        self
    }
}

struct Running(Arc<Seen>, bool);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::SeqCst);
        if !self.1 {
            self.0.dropped_while_running.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl Service<u32> for Echo {
    type Response = u32;
    type Error = &'static str;
    type Future = Pin<Box<dyn Future<Output = Result<u32, &'static str>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.seen.ready_polls.fetch_add(1, Ordering::SeqCst);
        Poll::Ready(self.ready_error.map_or(Ok(()), Err))
    }

    fn call(&mut self, request: u32) -> Self::Future {
        self.seen.calls.fetch_add(1, Ordering::SeqCst);
        let (seen, release, started) = (
            Arc::clone(&self.seen),
            Arc::clone(&self.release),
            self.started.clone(),
        );
        Box::pin(async move {
            let now = seen.running.fetch_add(1, Ordering::SeqCst) + 1;
            seen.peak.fetch_max(now, Ordering::SeqCst);
            let mut running = Running(seen, false);
            let _ = started.send(request);
            release.acquire().await.expect("never closed").forget();
            running.1 = true;
            if request == 0 {
                Err("zero is refused")
            } else {
                Ok(request)
            }
        })
    }
}

/// Every event of a controller, in order.
pub fn record(limit: &RateController) -> Arc<Mutex<Vec<ControllerEvent>>> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&log);
    limit
        .subscribe(move |event| sink.lock().unwrap().push(event.clone()))
        .detach();
    log
}

/// The outcome of each finished job, in order.
pub fn outcomes(log: &Mutex<Vec<ControllerEvent>>) -> Vec<JobOutcome> {
    let finished = |event: &ControllerEvent| match event {
        ControllerEvent::JobFinished { outcome, .. } => Some(*outcome),
        _ => None,
    };
    log.lock().unwrap().iter().filter_map(finished).collect()
}
