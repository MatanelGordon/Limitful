//! The engine's own timer tasks: one on each runtime that has a job here.
//!
//! A task waits for the earliest moment at which time changes something: a
//! job runs out of time, credits are back for the head of the queue, the grace
//! period ends, or a sample is due. So a queued job is timed whether or not
//! its future is polled, and no job that waits has a sleep of its own. Only
//! running work also times itself (see `alarm`).
//!
//! Every runtime with a job here has a task of its own, once one of its jobs
//! needed a timer: only such a job has shown that the runtime has a time
//! driver, and a task that sleeps where there is none panics. Each task does
//! the same work for everybody. A job counts for the runtime that polls it. So
//! a runtime that nobody drives, or whose thread is blocked, delays no timeout
//! of a job that is polled elsewhere, and a runtime that goes away takes only
//! its own task with it.

use std::{
    collections::HashMap,
    future::{Future, poll_fn},
    pin::pin,
    sync::{Arc, Weak},
    task::Poll,
};

use tokio::{
    runtime::{Handle, Id},
    sync::Notify,
    time::Instant,
};

use super::Engine;

/// The runtimes that jobs came from, and the timer task on each.
#[derive(Default)]
pub(super) struct Timers {
    homes: HashMap<Id, Home>,
    /// Counts the tasks started, so that an old one cannot stand for a newer one.
    generation: u64,
}

/// One runtime that jobs were submitted from.
struct Home {
    handle: Handle,
    /// Its jobs that are still in the engine.
    jobs: usize,
    task: Option<Task>,
    /// A task here was dropped without a panic: the runtime has shut down.
    gone: bool,
    /// A job that needs a timer came from here, so tasks may sleep here.
    timed: bool,
}

struct Task {
    /// The moment the task sleeps until.
    until: Instant,
    generation: u64,
    wake: Arc<Notify>,
}

/// A timer task to start once the engine is unlocked: a runtime that has shut
/// down drops the task inside `spawn`, and the task reports that to the engine.
pub(super) struct Launch {
    handle: Handle,
    lifeline: Lifeline,
    wake: Arc<Notify>,
}

impl Launch {
    pub(super) fn go(self) {
        drop(self.handle.spawn(drive(self.lifeline, self.wake)));
    }
}

impl Timers {
    /// Notes a job submitted from the current runtime, if there is one.
    /// `timed` says that the job needs a timer, which the caller has made sure
    /// this runtime has.
    pub(super) fn enter(&mut self, timed: bool) -> Option<Id> {
        let handle = Handle::try_current().ok()?;
        let id = handle.id();
        let home = self.homes.entry(id).or_insert_with(|| Home {
            handle: handle.clone(),
            jobs: 0,
            task: None,
            gone: false,
            timed: false,
        });
        if std::mem::take(&mut home.gone) {
            // The number now names a runtime that is alive: a job just came from it.
            home.handle = handle;
            home.timed = false;
        }
        home.timed |= timed;
        home.jobs += 1;
        Some(id)
    }

    /// The job that `enter` noted is no longer in the engine.
    pub(super) fn leave(&mut self, runtime: Option<Id>) {
        let Some(id) = runtime else { return };
        let Some(home) = self.homes.get_mut(&id) else {
            return;
        };
        home.jobs = home.jobs.saturating_sub(1);
        if home.jobs == 0 && home.task.is_none() {
            self.homes.remove(&id);
        }
    }

    /// Makes sure that on every runtime with a job here, and a time driver
    /// known, a task wakes no later than `due`. Returns the tasks to start. With nothing due, the tasks that
    /// still wait for something are told to look and end.
    pub(super) fn arm(&mut self, due: Option<Instant>, engine: &Weak<Engine>) -> Vec<Launch> {
        let mut launches = Vec::new();
        let Some(due) = due else {
            self.wake_all();
            return launches;
        };
        for (&runtime, home) in &mut self.homes {
            match &mut home.task {
                Some(task) if task.until <= due => {}
                Some(task) => {
                    task.until = due;
                    task.wake.notify_one();
                }
                None if home.jobs == 0 || home.gone || !home.timed => {}
                None => {
                    self.generation += 1;
                    let wake = Arc::new(Notify::new());
                    home.task = Some(Task {
                        until: due,
                        generation: self.generation,
                        wake: Arc::clone(&wake),
                    });
                    launches.push(Launch {
                        handle: home.handle.clone(),
                        lifeline: Lifeline {
                            engine: engine.clone(),
                            runtime,
                            generation: self.generation,
                            life: Life::Parked,
                        },
                        wake,
                    });
                }
            }
        }
        launches
    }

    /// The task of this runtime looked and now waits until `next`. Returns
    /// `next` if the task goes on, and `None` if it ends here: when nothing is
    /// due, or when its runtime has no job left and another task is there.
    /// While samples are due it does not end for that reason: the other task's
    /// runtime may not be driven, and sampling would stop with it.
    pub(super) fn retime(
        &mut self,
        runtime: Id,
        generation: u64,
        next: Option<Instant>,
        sampling: bool,
    ) -> Option<Instant> {
        let others = self
            .homes
            .values()
            .filter(|home| home.task.is_some())
            .count()
            > 1;
        let home = self.homes.get_mut(&runtime)?;
        let task = home
            .task
            .as_mut()
            .filter(|task| task.generation == generation)?;
        match next {
            Some(next) if home.jobs > 0 || sampling || !others => {
                task.until = next;
                Some(next)
            }
            _ => {
                home.task = None;
                if home.jobs == 0 {
                    self.homes.remove(&runtime);
                }
                None
            }
        }
    }

    /// The task of this generation was dropped before it ended by itself:
    /// it panicked, or else its runtime has shut down.
    pub(super) fn lost(&mut self, runtime: Id, generation: u64, panicked: bool) {
        let Some(home) = self.homes.get_mut(&runtime) else {
            return;
        };
        if home.task.as_ref().map(|task| task.generation) != Some(generation) {
            return;
        }
        home.task = None;
        // After a panic the next change starts another task. Nothing starts on
        // a runtime that has shut down.
        home.gone = !panicked;
        if home.jobs == 0 {
            self.homes.remove(&runtime);
        }
    }

    /// Lets every task look again, and end if nothing is due any more.
    pub(super) fn wake_all(&self) {
        for task in self.homes.values().filter_map(|home| home.task.as_ref()) {
            task.wake.notify_one();
        }
    }
}

/// Sleeps until the next due moment, lets the engine act, and repeats. It ends
/// when the engine says so or is gone, and never keeps the engine alive.
async fn drive(mut lifeline: Lifeline, wake: Arc<Notify>) {
    loop {
        lifeline.life = Life::Busy;
        let sleep = {
            let next = lifeline.engine.upgrade().and_then(|engine| {
                Some((engine.tick(lifeline.runtime, lifeline.generation)?, engine))
            });
            let Some((next, engine)) = next else {
                lifeline.life = Life::Over;
                return;
            };
            engine.clock().sleep_until(next)
        };
        let mut sleep = pin!(sleep);
        let mut woken = pin!(wake.notified());
        poll_fn(|cx| {
            // The clock is the caller's code, and may panic.
            lifeline.life = Life::Busy;
            let ready = sleep.as_mut().poll(cx).is_ready() || woken.as_mut().poll(cx).is_ready();
            lifeline.life = Life::Parked;
            if ready {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

/// What a timer task is doing, for whoever sees it dropped.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Life {
    /// Not started yet, or waiting: only a runtime that shuts down drops it now.
    Parked,
    /// Running: it is dropped here only by a panic of its own.
    Busy,
    /// Ended by itself, and the engine knows.
    Over,
}

/// Tells the engine that a timer task is gone, however it went.
///
/// It is an argument of the task, so it is dropped with a task that never ran,
/// as when the task's runtime has shut down already.
struct Lifeline {
    engine: Weak<Engine>,
    runtime: Id,
    generation: u64,
    life: Life,
}

impl Drop for Lifeline {
    fn drop(&mut self) {
        if self.life == Life::Over {
            return;
        }
        if let Some(engine) = self.engine.upgrade() {
            engine.timer_lost(self.runtime, self.generation, self.life == Life::Busy);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::runtime::{Builder, Runtime};

    use super::*;

    fn runtime() -> Runtime {
        Builder::new_current_thread().build().expect("a runtime")
    }

    /// Notes a job that comes from `runtime`.
    fn enter(timers: &mut Timers, runtime: &Runtime) -> Id {
        let _inside = runtime.enter();
        timers.enter(true).expect("inside a runtime")
    }

    /// The runtimes on which a task is to start, and the generation of each.
    fn started(launches: &[Launch]) -> Vec<(Id, u64)> {
        let each = |launch: &Launch| (launch.lifeline.runtime, launch.lifeline.generation);
        launches.iter().map(each).collect()
    }

    // QA-014 across runtimes (INV-12): every runtime with a job gets a task of
    // its own, so none of them depends on another being driven
    #[test]
    fn every_runtime_with_a_job_gets_a_task() {
        let (first, second) = (runtime(), runtime());
        let (mut timers, nobody) = (Timers::default(), Weak::new());
        let due = Instant::now() + Duration::from_secs(60);
        assert_eq!(timers.enter(true), None, "no runtime here");
        let a = enter(&mut timers, &first);
        assert!(timers.arm(None, &nobody).is_empty(), "nothing is due");
        assert_eq!(started(&timers.arm(Some(due), &nobody)), [(a, 1)]);
        assert!(timers.arm(Some(due), &nobody).is_empty(), "only once");
        let b = enter(&mut timers, &second);
        assert_eq!(started(&timers.arm(Some(due), &nobody)), [(b, 2)]);
        // An earlier moment starts nothing: the tasks are told to look again.
        assert!(
            timers
                .arm(Some(due - Duration::from_secs(1)), &nobody)
                .is_empty()
        );
    }

    // The same rule for tasks that end: a runtime without a job gives its task
    // up when another runtime has one, and the last task stays for what is due
    #[test]
    fn a_task_ends_with_its_runtimes_last_job_unless_it_is_the_only_one() {
        let (first, second) = (runtime(), runtime());
        let (mut timers, nobody) = (Timers::default(), Weak::new());
        let due = Instant::now() + Duration::from_secs(60);
        let (a, b) = (enter(&mut timers, &first), enter(&mut timers, &second));
        let tasks = started(&timers.arm(Some(due), &nobody));
        let generation = |id| tasks.iter().find(|task| task.0 == id).expect("started").1;
        timers.leave(Some(a));
        // A task without a job stays while samples are due.
        let sampled = timers.retime(a, generation(a), Some(due), true);
        assert_eq!(sampled, Some(due));
        assert_eq!(
            timers.retime(a, generation(a) + 9, Some(due), false),
            None,
            "not it"
        );
        assert_eq!(timers.retime(b, generation(b), Some(due), false), Some(due));
        assert_eq!(timers.retime(a, generation(a), Some(due), false), None);
        timers.leave(Some(b));
        assert_eq!(timers.retime(b, generation(b), Some(due), false), Some(due));
        assert_eq!(
            timers.retime(b, generation(b), None, false),
            None,
            "nothing is due"
        );
        assert!(timers.homes.is_empty());
    }

    // QA-014 across runtimes: a runtime whose jobs need no timer has not shown
    // that it has a time driver, and gets no task until one of them does
    #[test]
    fn a_runtime_gets_a_task_once_a_job_needed_a_timer_there() {
        let first = runtime();
        let (mut timers, nobody) = (Timers::default(), Weak::new());
        let due = Instant::now() + Duration::from_secs(60);
        let a = {
            let _inside = first.enter();
            timers.enter(false).expect("inside a runtime")
        };
        assert!(timers.arm(Some(due), &nobody).is_empty());
        assert_eq!(enter(&mut timers, &first), a);
        assert_eq!(started(&timers.arm(Some(due), &nobody)), [(a, 1)]);
    }

    // A runtime that shut down gets no second task, until a job comes from a
    // runtime with that number again. A task that panicked is replaced
    #[test]
    fn a_lost_task_is_replaced_only_if_its_runtime_lives() {
        let first = runtime();
        let (mut timers, nobody) = (Timers::default(), Weak::new());
        let due = Instant::now() + Duration::from_secs(60);
        let a = enter(&mut timers, &first);
        assert_eq!(started(&timers.arm(Some(due), &nobody)), [(a, 1)]);
        timers.lost(a, 1, true);
        assert_eq!(started(&timers.arm(Some(due), &nobody)), [(a, 2)]);
        timers.lost(a, 1, false);
        assert!(timers.arm(Some(due), &nobody).is_empty(), "an old task");
        timers.lost(a, 2, false);
        assert!(
            timers.arm(Some(due), &nobody).is_empty(),
            "the runtime is gone"
        );
        assert_eq!(enter(&mut timers, &first), a);
        assert_eq!(started(&timers.arm(Some(due), &nobody)), [(a, 3)]);
    }
}
