package limitful

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

// ProbeScheduler decides when the probes that share it may refresh. Obtain one
// from [ProbeFactory] and pass it to [WithScheduler].
type ProbeScheduler interface {
	probeScheduler() *probeScheduler
}

// probeScheduler starts the refreshes of its probes. It keeps one timer, armed
// for the earliest due probe, and a goroutine only for each running refresh.
type probeScheduler struct {
	clock Clock
	limit int // refreshes running at once, or zero for no limit

	mu        sync.Mutex
	tasks     map[*probeTask]struct{} // every task that has not ended
	waiting   probeQueue
	running   int
	added     uint64
	stopTimer func() bool
	closed    bool
}

// probeTask is a probe as its scheduler sees it. It waits for its due instant,
// runs, and waits again, until stop ends it.
type probeTask struct {
	every   time.Duration
	refresh func() // measures, publishes and emits
	events  *eventHub
	done    chan struct{}
	ctx     context.Context // ends when the task is stopped
	cancel  context.CancelCauseFunc

	// The scheduler's lock guards the fields below.
	due      time.Time
	order    uint64 // breaks ties between equal due instants
	index    int    // position in the queue while waiting
	running  bool
	stopping bool
}

func newProbeScheduler(clock Clock, limit int) *probeScheduler {
	return &probeScheduler{clock: clock, limit: limit, tasks: make(map[*probeTask]struct{})}
}

func newProbeTask(every time.Duration, refresh func(), events *eventHub) *probeTask {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &probeTask{every: every, refresh: refresh, events: events, done: make(chan struct{}), ctx: ctx, cancel: cancel}
}

func (s *probeScheduler) probeScheduler() *probeScheduler { return s }

// add makes t due now.
func (s *probeScheduler) add(t *probeTask) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return &Error{Kind: ErrClosed}
	}
	s.tasks[t] = struct{}{}
	s.enqueue(t, s.clock.Now())
	s.dispatch()
	return nil
}

// stop ends t for good: now if it waits, or else when its cancelled refresh
// returns. Wait for that on t.done.
func (s *probeScheduler) stop(t *probeTask) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.end(t)
	s.dispatch()
}

// end is stop under the lock, without a dispatch.
func (s *probeScheduler) end(t *probeTask) {
	if t.stopping {
		return
	}
	t.stopping = true
	t.cancel(ErrClosed)
	if !t.running {
		heap.Remove(&s.waiting, t.index)
		s.retire(t)
	}
}

// close refuses new tasks and ends the present ones. It reports whether this
// was the first call.
func (s *probeScheduler) close() bool {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	s.closed = true
	tasks := make([]*probeTask, 0, len(s.tasks))
	for t := range s.tasks {
		tasks = append(tasks, t)
		s.end(t)
	}
	s.dispatch() // disarms the timer
	s.mu.Unlock()
	for _, t := range tasks {
		<-t.done
	}
	return true
}

func (s *probeScheduler) wake() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dispatch()
}

// dispatch starts every due task that the limit admits, then arms the timer
// for the next one. At the limit it arms nothing: the next refresh to end
// dispatches again. The lock is held.
func (s *probeScheduler) dispatch() {
	if s.stopTimer != nil {
		s.stopTimer()
		s.stopTimer = nil
	}
	now := s.clock.Now()
	for len(s.waiting) > 0 && (s.limit == 0 || s.running < s.limit) {
		if wait := s.waiting[0].due.Sub(now); wait > 0 {
			s.stopTimer = s.clock.AfterFunc(wait, s.wake)
			return
		}
		t := heap.Pop(&s.waiting).(*probeTask)
		t.running = true
		s.running++
		go s.run(t)
	}
}

func (s *probeScheduler) run(t *probeTask) {
	defer s.settle(t) // also when the refresh ends its goroutine
	t.refresh()
}

// settle ends one refresh. The next interval of its task starts here.
func (s *probeScheduler) settle(t *probeTask) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t.running = false
	s.running--
	if t.stopping {
		s.retire(t)
	} else {
		s.enqueue(t, s.clock.Now().Add(t.every))
	}
	s.dispatch()
}

func (s *probeScheduler) enqueue(t *probeTask, due time.Time) {
	s.added++
	t.due, t.order = due, s.added
	heap.Push(&s.waiting, t)
}

func (s *probeScheduler) retire(t *probeTask) {
	delete(s.tasks, t)
	t.events.close()
	close(t.done)
}

// probeQueue is a heap of waiting tasks, the earliest due first.
type probeQueue []*probeTask

func (q probeQueue) Len() int { return len(q) }

func (q probeQueue) Less(i, j int) bool {
	if order := q[i].due.Compare(q[j].due); order != 0 {
		return order < 0
	}
	return q[i].order < q[j].order
}

func (q probeQueue) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
	q[i].index, q[j].index = i, j
}

func (q *probeQueue) Push(x any) {
	t := x.(*probeTask)
	t.index = len(*q)
	*q = append(*q, t)
}

func (q *probeQueue) Pop() any {
	old := *q
	last := len(old) - 1
	t := old[last]
	old[last] = nil // release the probe
	*q = old[:last]
	return t
}
