//! DGC: when `configure_group` is asked, and what a call or a query made from
//! inside it does.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use common::{Log, PATIENCE, hold_in, ok, record, runtime, within};
use futures::FutureExt;
use limitful::{
    ControllerEvent, DynamicGroupController, Error, GroupPolicy, JobOptions, Shutdown,
    StartDeadline,
};

const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);

type Key = &'static str;
type Tenants = DynamicGroupController<Key>;

/// A controller that notes every key `configure_group` is asked about. The
/// key "nobody" is refused.
fn noted(max_active_groups: usize) -> (Tenants, Log<Key>) {
    let asked = Log::default();
    let noting = asked.clone();
    let tenants = DynamicGroupController::builder(move |key: &Key| -> GroupPolicy {
        noting.push(*key);
        match *key {
            "nobody" => GroupPolicy::reject(),
            _ => GroupPolicy::rate(1).max_queued(1).into(),
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(max_active_groups)
    .build()
    .unwrap();
    (tenants, asked)
}

/// A controller whose `configure_group` can reach the controller itself.
fn reaching(configure: impl Fn(Key, &Tenants) + Send + Sync + 'static) -> Tenants {
    let reach: Arc<OnceLock<Tenants>> = Arc::default();
    let inside = Arc::clone(&reach);
    let tenants = DynamicGroupController::builder(move |key: &Key| {
        configure(key, inside.get().unwrap());
        GroupPolicy::rate(1).max_queued(1)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(8)
    .build()
    .unwrap();
    assert!(reach.set(tenants.clone()).is_ok());
    tenants
}

fn in_a_second() -> JobOptions {
    JobOptions::new().deadline(StartDeadline::within(SECOND))
}

/// One shared call for `key`, with and without a start deadline.
async fn shared(tenants: &Tenants, key: Key, options: JobOptions) -> Result<(), Error<Arc<()>>> {
    let load = tenants
        .group(key)
        .wrap(|_: u8| async { Ok::<_, ()>(()) })
        .share_job_by(ToString::to_string);
    load.call_with(1, options).await
}

fn rejected(events: &Log<ControllerEvent>) -> usize {
    let refusal = |event: &ControllerEvent| matches!(event, ControllerEvent::JobRejected { .. });
    events.all().iter().filter(|event| refusal(event)).count()
}

// DGC-034, D-230: a shared call that creates a group asks for its policy once,
// also when it has a start deadline to read on the group's clock
#[tokio::test]
async fn a_shared_call_configures_a_new_group_once() {
    let (tenants, asked) = noted(4);
    assert_eq!(shared(&tenants, "a", JobOptions::new()).await, Ok(()));
    assert_eq!(shared(&tenants, "b", in_a_second()).await, Ok(()));
    assert_eq!(asked.all(), ["a", "b"]);
}

// DGC-034, D-230: a shared call that is refused for its key asks once, and is
// announced once
#[tokio::test]
async fn a_shared_call_for_a_refused_key_asks_once() {
    let (tenants, asked) = noted(4);
    let events = record(&tenants);
    for options in [JobOptions::new(), in_a_second()] {
        let refused = shared(&tenants, "nobody", options).await;
        assert!(
            matches!(refused, Err(Error::UnmatchedGroup { .. })),
            "{refused:?}"
        );
    }
    assert_eq!(asked.all(), ["nobody", "nobody"]);
    assert_eq!(rejected(&events), 2);
}

// DGC-014, D-230: at the group limit nobody is asked about a new key, by a
// shared call either
#[tokio::test]
async fn a_shared_call_at_the_group_limit_asks_nobody() {
    let (tenants, asked) = noted(1);
    let events = record(&tenants);
    let held = hold_in(&tenants.group("a")).await;
    for options in [JobOptions::new(), in_a_second()] {
        let refused = shared(&tenants, "b", options).await;
        assert!(
            matches!(refused, Err(Error::GroupCapacityReached { .. })),
            "{refused:?}"
        );
    }
    held.finish(()).await;
    assert_eq!(asked.all(), ["a"]);
    assert_eq!(rejected(&events), 2);
}

// DGC-022, D-230: after `close` nobody is asked
#[tokio::test]
async fn a_shared_call_after_close_asks_nobody() {
    let (tenants, asked) = noted(1);
    tenants.close(Shutdown::Drain);
    for options in [JobOptions::new(), in_a_second()] {
        assert_eq!(shared(&tenants, "b", options).await, Err(Error::Closed));
    }
    assert_eq!(asked.all(), [""; 0]);
}

// DGC-034, D-230: a query creates nothing. It asks once for a key that could
// have a group, and not at all at the group limit or after `close`
#[tokio::test]
async fn a_query_asks_only_when_a_group_could_be_created() {
    let (tenants, asked) = noted(1);
    assert!(tenants.group("b").can_start_now(&in_a_second()));
    assert_eq!(asked.all(), ["b"]);

    let held = hold_in(&tenants.group("a")).await;
    for options in [JobOptions::new(), in_a_second()] {
        assert!(!tenants.group("b").can_start_now(&options));
        assert_eq!(tenants.group("b").estimated_start_at(&options), None);
    }
    held.finish(()).await;
    tenants.close(Shutdown::Drain);
    assert!(!tenants.group("b").can_start_now(&in_a_second()));
    assert_eq!(asked.all(), ["b", "a"]);
}

// DGC-034: a query from inside `configure_group` never asks it again. Two keys
// that ask about each other end with "not known", not with a full stack
#[test]
fn a_query_from_inside_configure_group_asks_nobody() {
    within(PATIENCE, || {
        let (asked, answers) = (Log::default(), Log::default());
        let (asking, answered) = (asked.clone(), answers.clone());
        let tiers = reaching(move |key, tiers| {
            asking.push(key);
            let other = tiers.group(if key == "free" { "premium" } else { "free" });
            // A start deadline reads the group's clock: the other way in.
            let by = JobOptions::new().deadline(StartDeadline::at(tokio::time::Instant::now()));
            for options in [JobOptions::new(), by] {
                let estimate = other.estimated_start_at(&options);
                answered.push((other.can_start_now(&options), estimate.is_some()));
            }
        });
        assert_eq!(tiers.run("free", ok()).now_or_never(), Some(Ok(())));
        assert_eq!(asked.all(), ["free"]);
        assert_eq!(answers.all(), [(false, false), (false, false)]);
    });
}

// DGC-034, D-230: from inside `configure_group` no call configures another
// group: a plain or shared call for a key without one is refused, whichever key
// it is. A key that has a group is served
#[test]
fn a_call_from_inside_configure_group_never_asks_it_again() {
    within(PATIENCE, || {
        let (asked, refused) = (Log::default(), Log::default());
        let (asking, noting) = (asked.clone(), refused.clone());
        let tiers = reaching(move |key, tiers| {
            asking.push(key);
            if key != "outer" {
                return;
            }
            for inner in ["outer", "new"] {
                let plain = tiers.run(inner, ok()).now_or_never();
                noting.push(matches!(
                    plain,
                    Some(Err(Error::InvalidGroupConfiguration { .. }))
                ));
                for options in [JobOptions::new(), in_a_second()] {
                    let shared = shared(tiers, inner, options).now_or_never();
                    noting.push(matches!(
                        shared,
                        Some(Err(Error::InvalidGroupConfiguration { .. }))
                    ));
                }
            }
            noting.push(tiers.run("old", ok()).now_or_never() == Some(Ok(())));
        });
        runtime(true).block_on(async {
            tiers.run("old", ok()).await.unwrap();
            tiers.run("outer", ok()).await.unwrap();
            // Nothing was left half made.
            tiers.run("new", ok()).await.unwrap();
        });
        assert_eq!(asked.all(), ["old", "outer", "new"]);
        assert_eq!(refused.all(), [true; 7]);
    });
}
