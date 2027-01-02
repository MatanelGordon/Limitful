package limitful

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

var (
	errQuota     = errors.New("quota")
	errSaturated = errors.New("saturated")
	errBlip      = errors.New("blip")
	errBadInput  = errors.New("bad input")
	errOther     = errors.New("other")
)

func classifyForTest(err error) OutcomeClass {
	switch {
	case errors.Is(err, errQuota):
		return Throttled
	case errors.Is(err, errSaturated):
		return Overloaded
	case errors.Is(err, errBlip):
		return TransientFailure
	case errors.Is(err, errBadInput):
		return CallerError
	}
	return Ignore
}

// plant is a controller reduced to what an adaptation sees of it. Like a real
// one it reads the adaptation under its own lock.
type plant struct {
	adaptation *adaptation

	mu     sync.Mutex
	demand adaptiveLoad
	limit  int
	events []Event
}

func (p *plant) adaptiveLoad() adaptiveLoad {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.demand
}

func (p *plant) adaptiveResize() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.limit = p.adaptation.effective()
}

func (p *plant) snapshot() CapacitySnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.adaptation.snapshot()
}

func (p *plant) record(e Event) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, e)
}

// take returns the events since the last call in a short form.
func (p *plant) take() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var short []string
	for _, e := range p.events {
		switch e.Kind {
		case CapacityChanged:
			short = append(short, fmt.Sprintf("%d->%d %s", e.Previous, e.Current, e.Reason))
		case CapacityRejected:
			short = append(short, fmt.Sprintf("%d!=%d %s", e.Desired, e.Current, e.Reason))
		default:
			short = append(short, fmt.Sprintf("%v %s", e.Kind, e.Reason))
		}
	}
	p.events = nil
	return short
}

func (p *plant) load(used, queued int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.demand = adaptiveLoad{used: used, queued: queued, busy: used+queued > 0}
}

func (p *plant) wantLimit(t *testing.T, want int) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.limit != want || p.adaptation.effective() != want {
		t.Errorf("the owner enforces %d and the adaptation says %d, want %d", p.limit, p.adaptation.effective(), want)
	}
}

func (p *plant) wantEvents(t *testing.T, want ...string) {
	t.Helper()
	if got := p.take(); !slices.Equal(got, want) {
		t.Errorf("got events %q, want %q", got, want)
	}
}

func newPlant(t *testing.T, ceiling int, options ...RateOption) *plant {
	t.Helper()
	p := &plant{}
	c, err := resolve(append(options, WithObserver(p.record)), RateOption.rateOption)
	if err != nil {
		t.Fatal(err)
	}
	p.adaptation, err = newAdaptation(c, 1, ceiling, newEventHub("plant", c.clock, c.observer), p)
	if err != nil {
		t.Fatal(err)
	}
	p.adaptiveResize()
	return p
}

// evaluations lets n evaluations happen, each after one success when working.
func (p *plant) evaluations(n int, working bool) {
	for range n {
		// Taking a lock here makes what the test changed visible to the timer.
		p.adaptation.effective()
		if working {
			p.adaptation.finished(time.Now(), nil)
		}
		time.Sleep(evaluateEvery)
		synctest.Wait()
	}
}

// overclock brings a plant with [DefaultOverclockPolicy] to its ceiling.
func (p *plant) overclock(t *testing.T) {
	t.Helper()
	p.load(p.adaptation.effective(), 5)
	p.adaptation.begin()
	p.evaluations(raiseAfter, true)
	if s := p.snapshot(); s.Effective != s.Maximum {
		t.Fatalf("not overclocked: %+v", s)
	}
	p.load(p.adaptation.effective(), 5)
	p.take()
}

func follow(target *int) AdaptiveCapacityPolicy {
	return AdaptiveCapacityFunc(func(Observation) CapacityProposal {
		return CapacityProposal{Target: *target, Reason: "test"}
	})
}

// steppedClock is a clock whose time can be changed, as no clock should be.
type steppedClock struct {
	systemClock
	mu     sync.Mutex
	offset time.Duration
}

func (c *steppedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Round(0).Add(c.offset)
}

func (c *steppedClock) step(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offset += d
}
