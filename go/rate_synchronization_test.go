package limitful_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// question is one claim that waits for the test's answer.
type question struct {
	ctx    context.Context
	claim  limitful.SynchronizationClaim
	answer chan reply
}

type reply struct {
	decision limitful.ClaimDecision
	err      error
}

func (q question) grant() {
	q.answer <- reply{decision: limitful.ClaimDecision{Granted: &limitful.GrantedClaim{Claim: q.claim}}}
}

func (q question) deny(retryAfter time.Duration) {
	q.answer <- reply{decision: limitful.ClaimDecision{RetryAfter: retryAfter}}
}

func (q question) fail(err error) { q.answer <- reply{err: err} }

// manualScope lets the test decide. It answers late on purpose: even a claim
// whose context has ended waits for the test.
type manualScope struct {
	questions chan question

	mu        sync.Mutex
	health    limitful.ProviderSnapshot
	watchers  map[int]func()
	released  []string
	withdrawn []string
	giveBack  func() error // called by Release and Withdraw, if set
	stopping  func()       // called when a registration ends, if set
}

func newManualScope() *manualScope {
	return &manualScope{questions: make(chan question, 100), watchers: map[int]func(){}}
}

func (s *manualScope) Name() string { return "manual" }

func (s *manualScope) Capabilities() limitful.Capabilities {
	return (&limitful.InMemorySynchronization{}).Capabilities()
}

func (s *manualScope) Snapshot() limitful.ProviderSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.health
}

func (s *manualScope) Claim(ctx context.Context, claim limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	q := question{ctx, claim, make(chan reply)}
	s.questions <- q
	r := <-q.answer
	return r.decision, r.err
}

func (s *manualScope) Release(ctx context.Context, grant limitful.GrantedClaim) error {
	return s.take(ctx, &s.released, grant)
}

func (s *manualScope) Withdraw(ctx context.Context, grant limitful.GrantedClaim) error {
	return s.take(ctx, &s.withdrawn, grant)
}

func (s *manualScope) take(ctx context.Context, back *[]string, grant limitful.GrantedClaim) error {
	s.mu.Lock()
	*back = append(*back, grant.Claim.ID)
	giveBack := s.giveBack
	s.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if giveBack != nil {
		return giveBack()
	}
	return nil
}

func (s *manualScope) Notify(changed func()) func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := len(s.watchers)
	s.watchers[id] = changed
	return func() {
		s.mu.Lock()
		delete(s.watchers, id)
		s.mu.Unlock()
		if s.stopping != nil {
			s.stopping()
		}
	}
}

func (s *manualScope) notify() {
	s.mu.Lock()
	watchers := []func(){}
	for _, changed := range s.watchers {
		watchers = append(watchers, changed)
	}
	s.mu.Unlock()
	for _, changed := range watchers {
		changed()
	}
}

func (s *manualScope) become(health limitful.ProviderSnapshot) {
	s.mu.Lock()
	s.health = health
	s.mu.Unlock()
	s.notify()
}

// open returns how many claims wait for an answer, once everything has settled.
func (s *manualScope) open() int {
	synctest.Wait()
	return len(s.questions)
}

func (s *manualScope) wantBack(t *testing.T, released, withdrawn int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.released) != released || len(s.withdrawn) != withdrawn {
		t.Errorf("%d released and %d withdrawn, want %d and %d", len(s.released), len(s.withdrawn), released, withdrawn)
	}
}

// bubble runs a test on virtual time.
func bubble(name string, t *testing.T, test func(*testing.T)) {
	t.Run(name, func(t *testing.T) { synctest.Test(t, test) })
}

func settled(t *testing.T, done <-chan error) error {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-done:
		return err
	default:
		t.Fatal("the caller still waits")
		return nil
	}
}

// SP-001, SP-002, SP-028: only the controller that was given a scope uses it.
// The one beside it starts its jobs without asking anybody.
func TestOnlyTheControllerWithAScopeIsCoordinated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		shared, local := newRate(t, 1, limitful.WithSynchronization(scope)), newRate(t, 1)
		wantNil(t, local.Do(t.Context(), nothing))
		if n := scope.open(); n != 0 {
			t.Errorf("the local controller made %d claims", n)
		}
		done := submit(t.Context(), shared, nothing)
		if n := scope.open(); n != 1 {
			t.Fatalf("the shared controller made %d claims", n)
		}
		wantNil(t, local.Do(t.Context(), nothing))
		q := <-scope.questions
		if q.claim.ID == "" || q.claim != (limitful.SynchronizationClaim{ID: q.claim.ID, Limit: 1, Cost: 1}) {
			t.Errorf("claim %+v", q.claim)
		}
		q.grant()
		wantNil(t, settled(t, done))
		local.Close(limitful.Drain)
		shared.Close(limitful.Drain)
		scope.wantBack(t, 1, 0)
	})
}

// SP-002, LC-007: two controllers on one scope share its limit, a drain waits
// for what the other one holds, and a closed controller holds nothing.
func TestControllersShareOneLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		provider, err := limitful.NewInMemorySynchronization()
		if err != nil {
			t.Fatal(err)
		}
		replica, err := provider.Join()
		if err != nil {
			t.Fatal(err)
		}
		first := newRate(t, 3, limitful.WithSynchronization(provider.Scope("orders")))
		second := newRate(t, 3, limitful.WithSynchronization(replica.Scope("orders")))
		held := []*heldJob{hold(t.Context(), first), hold(t.Context(), first), hold(t.Context(), second)}
		waiting := submit(t.Context(), second, nothing)
		synctest.Wait()
		closed := make(chan struct{})
		go func() { second.Close(limitful.Drain); close(closed) }()
		synctest.Wait()
		if s := second.Snapshot(); s.InFlight != 1 || s.Queued != 1 {
			t.Errorf("beyond the shared limit: %+v", s.QueueSnapshot)
		}
		held[0].finish(nil)
		wantNil(t, settled(t, waiting))
		held[2].finish(nil)
		<-closed
		replica.Close()
		if n := provider.Snapshot().LiveInstances; n != 1 {
			t.Errorf("%d instances after Close", n)
		}
		more := []*heldJob{hold(t.Context(), first), hold(t.Context(), first)}
		for _, h := range append(more, held[1]) {
			h.finish(nil)
		}
		first.Close(limitful.Drain)
		provider.Close()
	})
}

// LC-007: Close returns after the scope has every claim back, and the scope
// never calls the controller again.
func TestCloseWaitsForTheScope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		slow := make(chan struct{})
		scope.giveBack = func() error { <-slow; return nil }
		c := newRate(t, 1, limitful.WithSynchronization(scope))
		done := submit(t.Context(), c, nothing)
		synctest.Wait()
		next := submit(t.Context(), c, nothing)
		(<-scope.questions).grant()
		wantNil(t, settled(t, done)) // the caller need not wait for the scope
		if n := scope.open(); n != 0 {
			t.Error("the slot was used again before the scope had it back")
		}
		closed := make(chan struct{})
		go func() { c.Close(limitful.Drain); close(closed) }()
		slow <- struct{}{}
		(<-scope.questions).grant()
		wantNil(t, settled(t, next))
		select {
		case <-closed:
			t.Error("Close returned before the last claim was released")
		default:
		}
		close(slow)
		<-closed
		scope.wantBack(t, 2, 0)
		if len(scope.watchers) != 0 {
			t.Error("still registered with the scope")
		}
	})
}

// SP-010: an outage, the reconciliation and the recovery are events of the
// controller, also an outage that is older than its first job.
func TestHealthOfTheScopeIsAnnounced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen recorder
		scope := newManualScope()
		scope.health = limitful.ProviderSnapshot{LiveInstances: 3, LimitDivisor: 3, Degraded: true}
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(seen.observe))
		done := submit(t.Context(), c, nothing)
		(<-scope.questions).grant()
		wantNil(t, settled(t, done))
		scope.notify() // nothing new
		scope.become(limitful.ProviderSnapshot{LiveInstances: 3, LimitDivisor: 3, Degraded: true, Reconciling: true})
		scope.become(limitful.ProviderSnapshot{LiveInstances: 2, LimitDivisor: 1})
		scope.become(limitful.ProviderSnapshot{LiveInstances: 2, LimitDivisor: 2, Degraded: true})
		c.Close(limitful.Drain)
		var got []string
		for _, e := range seen.events {
			if e.Kind != limitful.ItemComplete {
				got = append(got, e.Kind.String()+" "+string(rune('0'+e.Current)))
			}
		}
		if want := []string{"degraded 3", "reconciling 3", "recovered 1", "degraded 2"}; !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
	})
}

// SP-027: no job starts before the scope has let it, and a denied one stays queued.
// It asks again after the time the scope names, or when the scope
// says so, and a notification that overtakes the denial is not lost.
func TestDeniedJobAsksAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 1, limitful.WithSynchronization(scope))
		done := submit(t.Context(), c, nothing)
		first := <-scope.questions
		first.deny(time.Second)
		start := time.Now()
		second := <-scope.questions
		if waited := time.Since(start); waited != time.Second || second.claim.ID == first.claim.ID {
			t.Errorf("asked again after %v with ID %s after %s", waited, second.claim.ID, first.claim.ID)
		}
		second.deny(0)
		time.Sleep(time.Hour)
		if n := scope.open(); n != 0 {
			t.Error("asked again without a reason")
		}
		scope.notify()
		third := <-scope.questions
		scope.notify()
		third.deny(time.Hour)
		if n := scope.open(); n != 1 {
			t.Fatal("the notification that overtook the denial was lost")
		}
		(<-scope.questions).deny(time.Hour)
		if n := scope.open(); n != 0 {
			t.Error("asked again too early")
		}
		scope.notify()
		(<-scope.questions).grant()
		wantNil(t, settled(t, done))
		c.Close(limitful.Drain)
		scope.wantBack(t, 1, 0)
	})
}

// After a denial one claim goes ahead and every grant doubles the number, so a
// freed slot does not make the whole queue ask.
func TestClaimsAfterADenialStartSlowly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 8, limitful.WithSynchronization(scope))
		for range 20 {
			submit(t.Context(), c, func(ctx context.Context) error { <-ctx.Done(); return nil })
		}
		if n := scope.open(); n != 8 {
			t.Fatalf("%d claims for 8 free slots", n)
		}
		for range 8 {
			(<-scope.questions).deny(0)
		}
		scope.notify()
		for _, want := range []int{1, 2, 5} {
			if n := scope.open(); n != want {
				t.Fatalf("%d claims, want %d", n, want)
			}
			for range want {
				(<-scope.questions).grant()
			}
		}
		synctest.Wait()
		c.Close(limitful.CancelPending)
		scope.wantBack(t, 8, 0)
	})
}

// A denied job goes back to its place, so the queue keeps its order.
func TestDeniedJobsKeepTheirOrder(t *testing.T) {
	type number struct{}
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 3, limitful.WithSynchronization(scope))
		for i, priority := range []int{0, 0, 0, 5, 0} {
			ctx := context.WithValue(t.Context(), number{}, i)
			submitWith(ctx, c, limitful.JobOptions{Priority: priority}, nothing)
			synctest.Wait()
		}
		asked := map[any]question{}
		for range 3 {
			q := <-scope.questions
			asked[q.ctx.Value(number{})] = q
		}
		for _, i := range []int{1, 2, 0} {
			asked[i].deny(0)
			synctest.Wait()
		}
		scope.notify()
		for _, want := range [][]int{{3}, {0, 1}, {2, 4}} {
			if n := scope.open(); n != len(want) {
				t.Fatalf("%d claims, want those of %v", n, want)
			}
			var round []question
			for range want {
				q := <-scope.questions
				if !slices.Contains(want, q.ctx.Value(number{}).(int)) {
					t.Errorf("job %v is asked about instead of %v", q.ctx.Value(number{}), want)
				}
				round = append(round, q)
			}
			for _, q := range round {
				q.grant()
			}
		}
		c.Close(limitful.Drain)
	})
}

// A job can leave while the scope decides. Its caller does not wait for the
// answer, a grant that comes too late is withdrawn, and Close waits for that.
func TestJobLeavesDuringItsClaim(t *testing.T) {
	type leave struct {
		options []limitful.RateOption
		by      func(cancel context.CancelFunc, c *limitful.RateController)
		kind    error
		stage   limitful.Stage
	}
	for name, test := range map[string]leave{
		"cancelled": {
			by:   func(cancel context.CancelFunc, _ *limitful.RateController) { cancel() },
			kind: limitful.ErrCancelled, stage: limitful.Queued,
		},
		"timed out": {
			options: []limitful.RateOption{limitful.WithQueueWaitTimeout(time.Second)},
			by:      func(context.CancelFunc, *limitful.RateController) { time.Sleep(time.Second) },
			kind:    limitful.ErrTimedOut, stage: limitful.QueueWait,
		},
		"cancel-pending": {
			by:   func(_ context.CancelFunc, c *limitful.RateController) { go c.Close(limitful.CancelPending) },
			kind: limitful.ErrCancelled, stage: limitful.Queued,
		},
	} {
		for answer, late := range map[string]func(question){
			"granted": question.grant,
			"denied":  func(q question) { q.deny(time.Hour) },
			"failed":  func(q question) { q.fail(q.ctx.Err()) },
		} {
			bubble(name+" and "+answer, t, func(t *testing.T) {
				var seen recorder
				scope := newManualScope()
				c := newRate(t, 1, append(test.options, limitful.WithSynchronization(scope), limitful.WithObserver(seen.observe))...)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := submit(ctx, c, mustNotRun(t))
				q := <-scope.questions
				if q.ctx.Err() != nil {
					t.Error("the claim was called off too early")
				}
				test.by(cancel, c)
				wantRefusal(t, settled(t, done), test.kind, test.stage)
				if q.ctx.Err() == nil {
					t.Error("the scope was not told that nobody waits for the answer")
				}
				closed := make(chan struct{})
				go func() { c.Close(limitful.Drain); close(closed) }()
				synctest.Wait()
				select {
				case <-closed:
					t.Error("Close did not wait for the claim")
				default:
				}
				late(q)
				<-closed
				withdrawn := 0
				if answer == "granted" {
					withdrawn = 1
				}
				scope.wantBack(t, 0, withdrawn)
				if failed := seen.of(limitful.Failed); len(failed) != 0 {
					t.Errorf("nothing failed: %v", failed)
				}
			})
		}
	}
}

// Until the scope has a late grant back, it would deny the next job.
func TestLateGrantIsReturnedBeforeTheNextClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		slow := make(chan struct{})
		scope.giveBack = func() error { <-slow; return nil }
		c := newRate(t, 1, limitful.WithSynchronization(scope))
		ctx, cancel := context.WithCancel(t.Context())
		gone := submit(ctx, c, mustNotRun(t))
		q := <-scope.questions
		next := submit(t.Context(), c, nothing)
		cancel()
		wantRefusal(t, settled(t, gone), limitful.ErrCancelled, limitful.Queued)
		q.grant()
		if n := scope.open(); n != 0 {
			t.Errorf("%d claims before the scope has the late grant back", n)
		}
		close(slow)
		(<-scope.questions).grant()
		wantNil(t, settled(t, next))
		c.Close(limitful.Drain)
		scope.wantBack(t, 1, 1)
	})
}

// stoppedTimers is a clock whose timers are late.
type stoppedTimers struct{}

func (stoppedTimers) Now() time.Time                              { return time.Now() }
func (stoppedTimers) AfterFunc(time.Duration, func()) func() bool { return func() bool { return true } }

// A grant that comes after the job's time is over does not start it, even if
// the timer has not fired.
func TestGrantAfterTheTimeIsOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithClock(stoppedTimers{}),
			limitful.WithQueueWaitTimeout(time.Second))
		done := submit(t.Context(), c, mustNotRun(t))
		q := <-scope.questions
		time.Sleep(time.Second + 1)
		q.grant()
		wantRefusal(t, settled(t, done), limitful.ErrTimedOut, limitful.QueueWait)
		c.Close(limitful.Drain)
		scope.wantBack(t, 0, 1)
	})
}

// A scope that fails altogether never stops the work. The controller goes on
// under its own limit and says so.
func TestBrokenScopeLeavesTheLocalLimit(t *testing.T) {
	broken := errors.New("broken")
	synctest.Test(t, func(t *testing.T) {
		var seen recorder
		scope := newManualScope()
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(seen.observe))
		release := make(chan struct{})
		first := submitWith(t.Context(), c, limitful.JobOptions{ID: "first"}, func(context.Context) error { <-release; return nil })
		synctest.Wait()
		second := submit(t.Context(), c, nothing)
		(<-scope.questions).fail(broken)
		if n := scope.open(); n != 0 || c.Snapshot().InFlight != 1 {
			t.Errorf("%d more claims, %+v", n, c.Snapshot().QueueSnapshot)
		}
		failed := seen.of(limitful.Failed)
		if len(failed) != 1 || failed[0].JobID != "first" || failed[0].Reason != "synchronization" || !errors.Is(failed[0].Err, broken) {
			t.Errorf("events %+v", failed)
		}
		close(release)
		wantNil(t, settled(t, first))
		(<-scope.questions).grant()
		wantNil(t, settled(t, second))
		c.Close(limitful.Drain)
		scope.wantBack(t, 1, 0) // the scope never had the first one
	})
	bubble("provider closed first", t, func(t *testing.T) {
		provider, err := limitful.NewInMemorySynchronization()
		if err != nil {
			t.Fatal(err)
		}
		c := newRate(t, 1, limitful.WithSynchronization(provider.Scope("orders")))
		held := hold(t.Context(), c)
		provider.Close()
		queued := submit(t.Context(), c, nothing)
		held.finish(nil)
		wantNil(t, settled(t, queued))
		c.Close(limitful.Drain)
	})
	bubble("panic", t, func(t *testing.T) {
		var seen recorder
		c := newRate(t, 1, limitful.WithSynchronization(panickingScope{newManualScope()}), limitful.WithObserver(seen.observe))
		wantNil(t, c.Do(t.Context(), nothing))
		c.Close(limitful.Drain)
		if failed := seen.of(limitful.Failed); len(failed) != 1 || !errors.As(failed[0].Err, new(*limitful.PanicError)) {
			t.Errorf("events %+v", failed)
		}
	})
	bubble("release", t, func(t *testing.T) {
		var seen recorder
		scope := newManualScope()
		scope.giveBack = func() error { return broken }
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(seen.observe))
		for range 2 {
			done := submit(t.Context(), c, nothing)
			(<-scope.questions).grant()
			wantNil(t, settled(t, done))
		}
		c.Close(limitful.Drain)
		if failed := seen.of(limitful.Failed); len(failed) != 2 || !errors.Is(failed[0].Err, broken) {
			t.Errorf("events %+v", failed)
		}
	})
}

type panickingScope struct{ *manualScope }

func (panickingScope) Claim(context.Context, limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	panic("broken")
}

// While the scope decides, a job counts as queued. That refuses no job that a
// local controller would have started at once, and a denial brings the bound
// back.
func TestQueueBoundWhileTheScopeDecides(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 3, limitful.WithMaxQueued(1), limitful.WithSynchronization(scope))
		var accepted []<-chan error
		for range 4 {
			accepted = append(accepted, submit(t.Context(), c, nothing))
			synctest.Wait()
		}
		wantRefusal(t, settled(t, accepted[3]), limitful.ErrQueueFull, "")
		if s := c.Snapshot(); s.Queued != 3 || s.InFlight != 0 {
			t.Errorf("%+v", s.QueueSnapshot)
		}
		(<-scope.questions).deny(0)
		synctest.Wait()
		if c.CanStartNow(limitful.JobOptions{}) {
			t.Error("a job was denied and waits")
		}
		wantRefusal(t, c.Do(t.Context(), nothing), limitful.ErrQueueFull, "")
		(<-scope.questions).grant()
		(<-scope.questions).grant()
		scope.notify()
		(<-scope.questions).grant()
		for _, done := range accepted[:3] {
			wantNil(t, settled(t, done))
		}
		if !c.CanStartNow(limitful.JobOptions{}) {
			t.Error("as far as this controller knows, a job can start")
		}
		if _, ok := c.EstimatedStartAt(limitful.JobOptions{}); ok {
			t.Error("only the scope knows when a job starts")
		}
		c.Close(limitful.Drain)
	})
}

// SP-003: a scope that cannot keep the limit is refused at construction.
func TestRateControllerRefusesAWeakScope(t *testing.T) {
	c, err := limitful.NewRateController(1, limitful.WithSynchronization(weakScope{newManualScope()}))
	if c != nil || !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("got %v, %v", c, err)
	}
}

type weakScope struct{ *manualScope }

func (weakScope) Capabilities() limitful.Capabilities { return limitful.Capabilities{Mode: "weak"} }

// An observer that ends its goroutine, as t.FailNow does, must not take a claim
// or a wake-up with it.
func TestObserverThatLeavesLosesNoClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(func(e limitful.Event) {
			if e.Kind != limitful.ItemComplete {
				runtime.Goexit()
			}
		}))
		failing := submit(t.Context(), c, nothing)
		(<-scope.questions).fail(errors.New("broken"))
		wantNil(t, settled(t, failing))
		done := submit(t.Context(), c, nothing)
		(<-scope.questions).deny(0)
		synctest.Wait()
		for _, degraded := range []bool{true, false} {
			go scope.become(limitful.ProviderSnapshot{Degraded: degraded})
			synctest.Wait()
			if n := len(scope.questions); n != 1 {
				t.Fatalf("%d claims after the notification", n)
			}
			if degraded {
				(<-scope.questions).deny(0)
				synctest.Wait()
			}
		}
		scope.giveBack = func() error { runtime.Goexit(); return nil }
		(<-scope.questions).grant()
		wantNil(t, settled(t, done))
		c.Close(limitful.Drain)
	})
}

// The outcome of one job and the claim for the next one, or the release of its
// own, can follow from the same change. An observer that leaves at the outcome
// must not take them with it.
func TestObserverThatLeavesAtAnOutcomeLosesNoClaim(t *testing.T) {
	bubble("release", t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
		first, second := submit(t.Context(), c, nothing), submit(t.Context(), c, nothing)
		(<-scope.questions).grant()
		synctest.Wait()
		scope.wantBack(t, 1, 0)
		(<-scope.questions).grant()
		wantNil(t, settled(t, first))
		wantNil(t, settled(t, second))
		c.Close(limitful.Drain)
	})
	bubble("next claim", t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithClock(stoppedTimers{}),
			limitful.WithQueueWaitTimeout(time.Second), limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
		expired := submit(t.Context(), c, mustNotRun(t))
		q := <-scope.questions
		time.Sleep(time.Second + 1)
		next := submit(t.Context(), c, nothing)
		synctest.Wait()
		q.grant()
		wantRefusal(t, settled(t, expired), limitful.ErrTimedOut, limitful.QueueWait)
		scope.wantBack(t, 0, 1)
		if n := scope.open(); n != 1 {
			t.Fatalf("%d claims for the next job", n)
		}
		(<-scope.questions).grant()
		wantNil(t, settled(t, next))
		c.Close(limitful.Drain)
	})
}

// LC-007: whatever a scope does when the controller leaves it, Close ends.
func TestCloseSurvivesABrokenScope(t *testing.T) {
	for name, stopping := range map[string]func(){
		"panic":  func() { panic("broken") },
		"goexit": runtime.Goexit,
	} {
		bubble(name, t, func(t *testing.T) {
			scope := newManualScope()
			scope.stopping = stopping
			c := newRate(t, 1, limitful.WithSynchronization(scope))
			stream := c.Subscribe(1)
			go c.Close(limitful.Drain)
			synctest.Wait()
			select {
			case <-c.Done():
			default:
				t.Fatal("the shutdown never ends")
			}
			if e, ok := <-stream.Events; ok != (name == "panic") || ok && !errors.As(e.Err, new(*limitful.PanicError)) {
				t.Errorf("got %+v", e)
			}
		})
	}
}

type blindScope struct{ *manualScope }

func (blindScope) Snapshot() limitful.ProviderSnapshot { panic("broken") }

// A scope that cannot tell its health still decides about the jobs.
func TestScopeWithoutHealthKeepsDeciding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen recorder
		scope := blindScope{newManualScope()}
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(seen.observe))
		done := submit(t.Context(), c, nothing)
		(<-scope.questions).grant()
		wantNil(t, settled(t, done))
		c.Close(limitful.Drain)
		if failed := seen.of(limitful.Failed); len(failed) != 1 || !errors.As(failed[0].Err, new(*limitful.PanicError)) {
			t.Errorf("events %+v", failed)
		}
	})
}

// The health is announced by the first caller. An observer that is slow about it
// or submits a job itself holds up nobody else.
func TestFirstJobsDoNotWaitForTheAnnouncementOfAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		scope.health = limitful.ProviderSnapshot{LiveInstances: 2, LimitDivisor: 2, Degraded: true}
		var c *limitful.RateController
		c = newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.Degraded {
				if err := c.Do(t.Context(), nothing); err != nil {
					t.Error(err)
				}
			}
		}))
		done := submit(t.Context(), c, nothing)
		for range 2 {
			if scope.open() != 1 {
				t.Fatal("no claim")
			}
			(<-scope.questions).grant()
		}
		wantNil(t, settled(t, done))
		c.Close(limitful.Drain)
	})
}

// A job the scope is asked about does not take the other free slots.
func TestCanStartNowBesideAClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 2, limitful.WithSynchronization(scope))
		var accepted []<-chan error
		for _, want := range []bool{true, true, false} {
			if got := c.CanStartNow(limitful.JobOptions{}); got != want {
				t.Errorf("with %d claims: %v, want %v", len(accepted), got, want)
			}
			if want {
				accepted = append(accepted, submit(t.Context(), c, nothing))
				synctest.Wait()
			}
		}
		for _, done := range accepted {
			(<-scope.questions).grant()
			defer func() { wantNil(t, <-done) }()
		}
		c.Close(limitful.Drain)
	})
}
