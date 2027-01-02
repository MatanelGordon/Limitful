//! Where a controller keeps its timer tasks: only on a runtime that one of its
//! jobs has shown to have a time driver. Alone in its file, because it watches
//! the process's panic hook.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use common::{PATIENCE, forever, hold, ok, settle, threads, within};
use limitful::{JobOptions, RateController, StartDeadline};

const HOUR: Duration = Duration::from_secs(3600);

// QA-014 across runtimes (INV-12): a plain job is accepted on a runtime without
// a time driver, and needs none. A job with a deadline on another runtime makes
// the controller keep timers there, and there only: nothing of the library
// panics on the runtime that has none
#[test]
fn a_plain_job_on_a_runtime_without_time_gets_no_timer_task() {
    within(PATIENCE, || {
        let panics = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&panics);
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            seen.fetch_add(1, Ordering::SeqCst);
            previous(info);
        }));
        let limit = RateController::builder(1).max_queued(100).build().unwrap();
        let timed = threads(1);
        let untimed = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let _held = timed.block_on(hold(&limit));
        let _queued = {
            let _inside = timed.enter();
            let deadline = StartDeadline::within(HOUR);
            limit.spawn_with(JobOptions::new().deadline(deadline), ok())
        };
        let plain = {
            let _inside = untimed.enter();
            limit.spawn(ok())
        };
        // Every change looks after the timers again.
        timed.block_on(async {
            for _ in 0..20 {
                limit.spawn(forever()).cancel();
                settle().await;
            }
        });
        // A task that the changes started there has run before this one ends.
        untimed.block_on(async { untimed.spawn(settle()).await.unwrap() });
        assert_eq!(panics.load(Ordering::SeqCst), 0, "a task panicked");
        drop((plain, untimed));
    });
}
