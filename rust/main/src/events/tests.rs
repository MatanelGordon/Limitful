use super::*;

fn recorder() -> (Arc<Mutex<Vec<u32>>>, impl Fn(&u32) + Send + Sync + 'static) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    (seen, move |event: &u32| sink.lock().unwrap().push(*event))
}

// OB-002: with no listener, nothing is built and nothing fails
#[test]
fn nothing_is_built_without_a_listener() {
    let hub = Hub::<u32>::new(None);
    hub.push(|| unreachable!("no listener"));
    hub.deliver();
}

#[test]
fn a_dropped_subscription_detaches_and_a_detached_one_stays() {
    let hub = Hub::new(None);
    let (dropped, listener) = recorder();
    drop(hub.subscribe(listener));
    let (kept, listener) = recorder();
    hub.subscribe(listener).detach();
    hub.push(|| 1);
    hub.deliver();
    assert!(dropped.lock().unwrap().is_empty());
    assert_eq!(*kept.lock().unwrap(), [1]);
}

// OB-003: a panicking listener is counted and the others still run
#[test]
fn a_panicking_listener_is_isolated() {
    #[allow(clippy::trivially_copy_pass_by_ref)]
    fn explode(_: &u32) {
        panic!("listener");
    }
    let hub = Hub::new(Some(Arc::new(explode) as Listener<u32>));
    let (seen, listener) = recorder();
    hub.subscribe(listener).detach();
    hub.push(|| 1);
    hub.push(|| 2);
    hub.deliver();
    assert_eq!(*seen.lock().unwrap(), [1, 2]);
    assert_eq!(hub.panics(), 2);
}

#[test]
fn events_a_listener_causes_are_delivered_after_it_returns() {
    let hub = Hub::new(None);
    let (seen, record) = recorder();
    let inner = Arc::downgrade(&hub);
    hub.subscribe(move |event: &u32| {
        if *event == 1 {
            let hub = inner.upgrade().unwrap();
            hub.push(|| 2);
            hub.deliver();
        }
        record(event);
    })
    .detach();
    hub.push(|| 1);
    hub.deliver();
    assert_eq!(*seen.lock().unwrap(), [1, 2]);
}

// OB-003: the value a listener panicked with is the caller's too, and may
// panic when it is dropped
#[test]
fn a_panic_payload_that_panics_when_dropped_is_isolated() {
    struct Explodes;
    impl Drop for Explodes {
        fn drop(&mut self) {
            assert!(std::thread::panicking(), "the payload's destructor");
        }
    }
    #[allow(clippy::trivially_copy_pass_by_ref)]
    fn explode(_: &u32) {
        std::panic::panic_any(Explodes);
    }
    let hub = Hub::new(Some(Arc::new(explode) as Listener<u32>));
    let (seen, listener) = recorder();
    hub.subscribe(listener).detach();
    hub.push(|| 1);
    hub.deliver();
    hub.push(|| 2);
    hub.deliver();
    assert_eq!(*seen.lock().unwrap(), [1, 2]);
    assert_eq!(hub.panics(), 2);
}

// OB-003: whatever unwinds out of a delivery, the hub delivers again
#[test]
fn a_delivery_that_unwinds_leaves_the_hub_usable() {
    struct Fragile(bool);
    impl Drop for Fragile {
        fn drop(&mut self) {
            assert!(
                !self.0 || std::thread::panicking(),
                "the event's destructor"
            );
        }
    }
    let hub = Hub::<Fragile>::new(None);
    let calls = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    hub.subscribe(move |_| {
        count.fetch_add(1, Ordering::SeqCst);
    })
    .detach();
    hub.push(|| Fragile(true));
    hub.push(|| Fragile(false));
    assert!(catch_unwind(AssertUnwindSafe(|| hub.deliver())).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    hub.deliver();
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the hub stayed busy");
}

// OB-001: a listener detached during an event is not called for that event
#[test]
fn a_listener_detached_by_another_is_not_called_for_the_same_event() {
    let hub = Hub::new(None);
    let victim: Arc<Mutex<Option<Subscription>>> = Arc::default();
    let slot = Arc::clone(&victim);
    hub.subscribe(move |_: &u32| drop(slot.lock().unwrap().take()))
        .detach();
    let (late, listener) = recorder();
    *victim.lock().unwrap() = Some(hub.subscribe(listener));
    hub.push(|| 1);
    hub.push(|| 2);
    hub.deliver();
    assert!(late.lock().unwrap().is_empty());
}

// OB-001: builder listeners are all attached, in the order given
#[test]
fn every_listener_given_at_creation_is_attached() {
    let (first, a) = recorder();
    let (second, b) = recorder();
    let listeners: Vec<Listener<u32>> = vec![Arc::new(a), Arc::new(b)];
    let hub = Hub::new(listeners);
    let (third, c) = recorder();
    let subscription = hub.subscribe(c);
    hub.push(|| 1);
    hub.deliver();
    drop(subscription);
    hub.push(|| 2);
    hub.deliver();
    assert_eq!(*first.lock().unwrap(), [1, 2]);
    assert_eq!(*second.lock().unwrap(), [1, 2]);
    assert_eq!(*third.lock().unwrap(), [1]);
}

// LC-005: what follows the last event runs after every listener saw it,
// also when a listener caused it, and also when nobody listens
#[test]
fn a_then_runs_behind_the_events_queued_before_it() {
    let hub = Hub::new(None);
    let order = Arc::new(Mutex::new(Vec::new()));
    let (seen, inner) = (Arc::clone(&order), Arc::downgrade(&hub));
    hub.subscribe(move |event: &u32| {
        if *event == 1 {
            let hub = inner.upgrade().unwrap();
            hub.push(|| 2);
            let then = Arc::clone(&seen);
            hub.push_then(move || then.lock().unwrap().push("then"));
            hub.deliver();
        }
        seen.lock()
            .unwrap()
            .push(if *event == 1 { "one" } else { "two" });
    })
    .detach();
    hub.push(|| 1);
    hub.deliver();
    assert_eq!(*order.lock().unwrap(), ["one", "two", "then"]);

    let silent = Hub::<u32>::new(None);
    let ran = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ran);
    silent.push_then(move || flag.store(true, Ordering::SeqCst));
    silent.deliver();
    assert!(ran.load(Ordering::SeqCst));
}
