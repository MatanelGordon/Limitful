package limitful_test

import (
	"context"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// trial is one submission of the model and what became of it.
type trial struct {
	cancel    context.CancelFunc
	ran       atomic.Int32 // how often the function was called
	returned  atomic.Int32 // how often Do returned
	announced atomic.Int32 // ItemComplete events
	err       error        // of Do, once it has returned
}

// model submits, cancels, finishes, expires and closes in the order that the
// input bytes say, and checks the invariants of a controller all the way.
type model struct {
	t       *testing.T
	c       *limitful.RateController
	n       int // concurrency
	queued  int // queue bound
	running meter
	mu      sync.Mutex
	trials  map[string]*trial
}

func newModel(t *testing.T, n, queued int, options ...limitful.RateOption) *model {
	m := &model{t: t, n: n, queued: queued, trials: map[string]*trial{}}
	m.c = newRate(t, n, append(options, limitful.WithMaxQueued(queued), limitful.WithObserver(m.observe))...)
	return m
}

func (m *model) observe(e limitful.Event) {
	m.checkBounds()
	if e.Kind != limitful.ItemComplete {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	job := m.trials[e.JobID]
	if job.returned.Load() != 0 {
		m.t.Errorf("%s: announced after its caller was released", e.JobID)
	}
	job.announced.Add(1)
}

func (m *model) checkBounds() {
	if s := m.c.Snapshot(); s.InFlight > m.n || s.Queued > m.queued || s.InFlight < 0 || s.Waiting < 0 || s.QueuedCost != s.Queued {
		m.t.Errorf("out of bounds: %+v", s.QueueSnapshot)
	}
}

// submit starts one call in the background.
func (m *model) submit(job limitful.JobOptions, work func(context.Context)) *trial {
	ctx, cancel := context.WithCancel(context.Background())
	tr := &trial{cancel: cancel}
	m.mu.Lock()
	job.ID = strconv.Itoa(len(m.trials))
	m.trials[job.ID] = tr
	m.mu.Unlock()
	go func() {
		err := m.c.DoWith(ctx, job, func(ctx context.Context) error {
			tr.ran.Add(1)
			m.running.during(func() { work(ctx) })
			return nil
		})
		tr.err = err
		tr.returned.Add(1)
	}()
	return tr
}

// finish closes the controller for good and checks every trial.
func (m *model) finish(mode limitful.ShutdownMode) {
	m.c.Close(mode)
	synctest.Wait()
	running, peak, _ := m.running.read()
	if running != 0 || peak > m.n {
		m.t.Errorf("%d still running, peak %d of %d", running, peak, m.n)
	}
	if s := m.c.Snapshot().QueueSnapshot; s != (limitful.QueueSnapshot{}) {
		m.t.Errorf("after Close: %+v", s)
	}
	for id, tr := range m.trials {
		tr.cancel()
		if tr.returned.Load() != 1 || tr.announced.Load() != 1 {
			m.t.Errorf("%s: %d outcomes, %d announcements", id, tr.returned.Load(), tr.announced.Load())
			continue
		}
		if _, refused := tr.err.(*limitful.Error); tr.err != nil && !refused {
			m.t.Errorf("%s: unexpected outcome %v", id, tr.err)
		}
		if ran := tr.ran.Load(); ran != callsFor(tr.err) {
			m.t.Errorf("%s: ran %d times, outcome %v", id, ran, tr.err)
		}
	}
}

// callsFor returns how often the function of a job with this outcome is called.
func callsFor(err error) int32 {
	refusal, refused := err.(*limitful.Error)
	if !refused || refusal.Stage == limitful.Execution || refusal.Stage == limitful.Executing {
		return 1
	}
	return 0
}

// play interprets script. Everything in it happens in virtual time.
func play(t *testing.T, script []byte) {
	synctest.Test(t, func(t *testing.T) {
		next := func() int {
			if len(script) == 0 {
				return 0
			}
			b := script[0]
			script = script[1:]
			return int(b)
		}
		options := []limitful.RateOption{}
		setup := next()
		if setup&1 != 0 {
			options = append(options, limitful.WithQueueWaitTimeout(time.Duration(1+next()%20)*time.Millisecond))
		}
		if setup&2 != 0 {
			options = append(options, limitful.WithExecutionTimeout(time.Duration(1+next()%20)*time.Millisecond))
		}
		if setup&4 != 0 {
			options = append(options, limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1+next()%4))
			if setup&8 != 0 {
				options = append(options, limitful.WithPreAdmissionTimeout(time.Duration(1+next()%20)*time.Millisecond))
			}
		}
		if setup&16 != 0 {
			options = append(options, limitful.WithGracefulShutdownPeriod(time.Duration(1+next()%20)*time.Millisecond))
		}
		if setup&32 != 0 {
			wish := next()
			options = append(options, limitful.WithSampleInterval(3*time.Millisecond), limitful.WithMaxScalingDelta(2),
				limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) {
					wish += 7
					return wish % 6, nil // zero is refused, more than N is clamped
				}))
		}
		m := newModel(t, 1+next()%4, 1+next()%5, options...)

		var trials []*trial
		mode := limitful.Drain
		for steps := 0; len(script) > 0 && steps < 500; steps++ {
			switch op := next(); op % 8 {
			case 0, 1, 2, 3: // submit
				arg := next()
				job := limitful.JobOptions{Priority: op/8%11 - 5}
				if arg&1 != 0 {
					job.Deadline = time.Now().Add(time.Duration(arg/8) * time.Millisecond)
				}
				spend, stubborn := time.Duration(arg%16)*time.Millisecond, arg&2 != 0
				trials = append(trials, m.submit(job, func(ctx context.Context) {
					select {
					case <-time.After(spend):
					case <-ctx.Done():
						if stubborn {
							time.Sleep(spend)
						}
					}
				}))
			case 4, 5: // cancel
				if len(trials) > 0 {
					trials[next()%len(trials)].cancel()
				}
			case 6: // let time pass
				time.Sleep(time.Duration(next()%10) * time.Millisecond)
			case 7: // rarely, begin to close
				if op > 224 {
					mode = limitful.ShutdownMode(next() % 2)
					go m.c.Close(mode)
				}
			}
			if op := next(); op%2 == 0 {
				synctest.Wait()
			}
			m.checkBounds()
		}
		m.finish(mode)
	})
}

// FuzzController is the model test. `go test` runs the seeds; `go test -fuzz
// FuzzController` searches for more.
//
// INV-2, INV-3, INV-4, QA-009, QA-010, QA-012, JO-021: whatever happens in
// whatever order, no more than N functions run, the queue keeps its bound,
// every call has one outcome, and a function is called exactly once if the
// outcome says the job started and never if it says it did not.
func FuzzController(f *testing.F) {
	random := rand.New(rand.NewPCG(1, 2))
	for range 300 {
		script := make([]byte, 40+random.IntN(400))
		for i := range script {
			script[i] = byte(random.Uint32())
		}
		f.Add(script)
	}
	f.Fuzz(play)
}

// The same invariants with real goroutines racing each other on real time.
func TestInvariantsUnderContention(t *testing.T) {
	m := newModel(t, 4, 8, limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(8),
		limitful.WithQueueWaitTimeout(200*time.Microsecond), limitful.WithExecutionTimeout(time.Millisecond))
	var callers sync.WaitGroup
	var launched, refusals atomic.Int64
	for caller := range 32 {
		callers.Go(func() {
			random := rand.New(rand.NewPCG(7, uint64(caller)))
			for range 300 {
				ctx, cancel := context.WithCancel(t.Context())
				switch random.IntN(4) {
				case 0:
					cancel()
				case 1:
					time.AfterFunc(time.Duration(random.IntN(100))*time.Microsecond, cancel)
				}
				id := strconv.Itoa(caller) + "/" + strconv.Itoa(random.Int())
				m.mu.Lock()
				m.trials[id] = &trial{cancel: cancel}
				m.mu.Unlock()
				err := m.c.DoWith(ctx, limitful.JobOptions{ID: id, Priority: random.IntN(11) - 5}, func(context.Context) error {
					m.running.during(func() {})
					return nil
				})
				cancel()
				launched.Add(int64(callsFor(err)))
				if err != nil {
					refusals.Add(1)
				}
			}
		})
	}
	callers.Wait()
	m.c.Close(limitful.Drain)
	if _, peak, runs := m.running.read(); peak > 4 || runs == 0 || int64(runs) != launched.Load() || refusals.Load() == 0 {
		t.Errorf("peak %d, %d runs for %d launched jobs, %d refusals", peak, runs, launched.Load(), refusals.Load())
	}
	for id, tr := range m.trials {
		if tr.announced.Load() != 1 {
			t.Errorf("%s: announced %d times", id, tr.announced.Load())
		}
	}
}
