package limitful

import (
	"runtime/debug"
	"sync"
	"time"
)

// EventKind identifies what an [Event] reports.
type EventKind int

// The kinds of events. Each comment names the fields an event of that kind
// sets besides Kind, OccurredAt and ControllerID.
const (
	// ItemComplete reports one job's terminal outcome, including a job that
	// never ran: JobID, TaskName, Group, Duration, Stage and Err.
	ItemComplete EventKind = iota + 1
	// Failed reports an error that no caller receives: Err, and JobID, BatchID
	// or WorkerID where one applies.
	Failed
	// CallCoalesced reports a call that joined another call's job: JobID is the
	// shared job. It can arrive after that job's ItemComplete.
	CallCoalesced
	// CreditsSpent reports credits taken by a start: JobID, Size and Current.
	CreditsSpent
	// EligibilityDelayed reports a job held back by the rate: JobID, Duration.
	EligibilityDelayed
	// QuotaAdjusted reports a change of the quota balance: Previous, Current.
	QuotaAdjusted
	// GroupCreated reports a new dynamic group: Group and Reason.
	GroupCreated
	// GroupEvicted reports an idle dynamic group's removal: Group.
	GroupEvicted
	// GroupCapacityReached reports a key refused at the group limit: Group.
	GroupCapacityReached
	// WorkerStart reports a worker that began its loop: WorkerID.
	WorkerStart
	// WorkerStop reports a worker that ended for good: WorkerID, Reason.
	WorkerStop
	// WorkerComplete reports one finished invocation: WorkerID, Duration, Err.
	WorkerComplete
	// WorkerIncrement reports an added worker: Current.
	WorkerIncrement
	// WorkerAmountChange reports a changed worker count: Previous, Current and
	// Desired.
	WorkerAmountChange
	// Sample reports a completed worker sample: Size (queued jobs), Current and
	// Desired.
	Sample
	// MaxBatch reports a batch closed at its bound: BatchID, Size and Weight.
	MaxBatch
	// BatchExceeded reports an item that did not fit the current batch: BatchID,
	// Size, Weight and JobID.
	BatchExceeded
	// CompensationError reports a failed compensation: BatchID, Size and Err.
	CompensationError
	// RetryFinished reports the end of a deferred retry: JobID, Attempts and Err.
	RetryFinished
	// CapacityChanged reports an accepted adaptation: Previous, Current and
	// Reason.
	CapacityChanged
	// CapacityRejected reports a refused adaptation: Desired, Current and
	// Reason.
	CapacityRejected
	// Refreshed reports one probe refresh: Duration and Err.
	Refreshed
	// Degraded reports a lost synchronization backend: Current, the number that
	// every limit is divided by from now on.
	Degraded
	// Reconciling reports that recovery from an outage began.
	Reconciling
	// Recovered reports that global coordination resumed: Current, as above.
	Recovered
)

var eventKindNames = [...]string{
	ItemComplete:         "item-complete",
	Failed:               "failed",
	CallCoalesced:        "call-coalesced",
	CreditsSpent:         "credits-spent",
	EligibilityDelayed:   "eligibility-delayed",
	QuotaAdjusted:        "quota-adjusted",
	GroupCreated:         "group-created",
	GroupEvicted:         "group-evicted",
	GroupCapacityReached: "group-capacity-reached",
	WorkerStart:          "worker-start",
	WorkerStop:           "worker-stop",
	WorkerComplete:       "worker-complete",
	WorkerIncrement:      "worker-increment",
	WorkerAmountChange:   "worker-amount-change",
	Sample:               "sample",
	MaxBatch:             "max-batch",
	BatchExceeded:        "batch-exceeded",
	CompensationError:    "compensation-error",
	RetryFinished:        "retry-finished",
	CapacityChanged:      "capacity-changed",
	CapacityRejected:     "capacity-rejected",
	Refreshed:            "refreshed",
	Degraded:             "degraded",
	Reconciling:          "reconciling",
	Recovered:            "recovered",
}

// String returns the kind's stable lower-case name.
func (k EventKind) String() string {
	if k > 0 && int(k) < len(eventKindNames) {
		return eventKindNames[k]
	}
	return "unknown"
}

// Event is one raw observation. Its [EventKind] says which fields are set; the
// others have their zero value.
type Event struct {
	Kind         EventKind
	OccurredAt   time.Time
	ControllerID string
	Duration     time.Duration
	Stage        Stage
	Err          error
	JobID        string
	TaskName     string
	Group        string
	WorkerID     string
	BatchID      string
	Reason       string
	Size         int
	Attempts     int
	Weight       int
	Previous     int
	Current      int
	Desired      int
}

// Subscription is one receiver's own stream of events. Call Stop when done.
type Subscription struct {
	// Events delivers the stream. It is closed by Stop, and by the owner once
	// its shutdown has delivered its last event.
	Events <-chan Event

	hub     *eventHub
	mu      sync.Mutex // guards the fields below and every send on events
	events  chan Event
	dropped uint64
	closed  bool
}

// Stop ends the stream and closes Events. Calling it again does nothing.
func (s *Subscription) Stop() {
	s.hub.remove(s)
	s.close()
}

// Dropped returns the number of events discarded because Events was full.
func (s *Subscription) Dropped() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dropped
}

func (s *Subscription) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.events)
	}
}

func (s *Subscription) offer(e Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	select {
	case s.events <- e:
	default:
		s.dropped++
	}
}

// eventHub delivers one owner's events to its observer and subscriptions.
// Never call emit while holding a lock: observers are caller code.
type eventHub struct {
	id       string
	clock    Clock
	observer func(Event)

	mu     sync.RWMutex
	subs   []*Subscription
	closed bool
}

func newEventHub(id string, clock Clock, observer func(Event)) *eventHub {
	return &eventHub{id: id, clock: clock, observer: observer}
}

// subscribe registers a receiver. A negative buffer counts as zero. After the
// hub has closed, the returned stream is already closed.
func (h *eventHub) subscribe(buffer int) *Subscription {
	events := make(chan Event, max(buffer, 0))
	s := &Subscription{Events: events, events: events, hub: h}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		s.close()
		return s
	}
	// Copy on write: emit iterates over the slice without the lock.
	h.subs = append(h.subs[:len(h.subs):len(h.subs)], s)
	return s
}

func (h *eventHub) remove(s *Subscription) {
	h.mu.Lock()
	defer h.mu.Unlock()
	kept := make([]*Subscription, 0, len(h.subs))
	for _, other := range h.subs {
		if other != s {
			kept = append(kept, other)
		}
	}
	h.subs = kept
}

// emit completes e with the owner's identity and the time, then delivers it on
// the calling goroutine. A panic in the observer is reported to the
// subscriptions, and to nobody if there are none.
func (h *eventHub) emit(e Event) {
	h.mu.RLock()
	subs := h.subs
	h.mu.RUnlock()
	if h.observer == nil && len(subs) == 0 {
		return
	}
	if e.ControllerID == "" {
		e.ControllerID = h.id
	}
	if e.OccurredAt.IsZero() {
		e.OccurredAt = h.clock.Now()
	}
	for _, s := range subs {
		s.offer(e)
	}
	if h.observer == nil {
		return
	}
	if err := protect(func() error { h.observer(e); return nil }); err != nil {
		failure := Event{Kind: Failed, OccurredAt: e.OccurredAt, ControllerID: h.id, Reason: "observer", Err: err}
		for _, s := range subs {
			s.offer(failure)
		}
	}
}

// close ends every subscription. Later events reach only the observer.
func (h *eventHub) close() {
	h.mu.Lock()
	subs := h.subs
	h.subs, h.closed = nil, true
	h.mu.Unlock()
	for _, s := range subs {
		s.close()
	}
}

// silent reports whether nobody listens, so that no event has to be built.
func (h *eventHub) silent() bool {
	if h.observer != nil {
		return false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.subs) == 0
}

// protect runs fn and turns a panic into a [*PanicError].
func protect(fn func() error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = &PanicError{Value: value, Stack: debug.Stack()}
		}
	}()
	return fn()
}
