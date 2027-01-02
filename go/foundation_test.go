package limitful

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestErrorMatchesItsCategoryAndCause(t *testing.T) {
	err := error(&Error{Kind: ErrCancelled, Stage: Executing, JobID: "job-7", Cause: context.DeadlineExceeded})
	for _, target := range []error{ErrCancelled, context.DeadlineExceeded} {
		if !errors.Is(err, target) {
			t.Errorf("%v does not match %v", err, target)
		}
	}
	for _, target := range []error{ErrTimedOut, ErrClosed, nil} {
		if errors.Is(err, target) {
			t.Errorf("%v matches %v", err, target)
		}
	}
	const want = "limitful: cancelled at executing (job-7): context deadline exceeded"
	if err.Error() != want {
		t.Errorf("got %q, want %q", err, want)
	}
	if got := (&Error{}).Error(); got != "limitful: error" {
		t.Errorf("zero value: %q", got)
	}
	if errors.Is(&Error{}, nil) {
		t.Error("zero value matches nil")
	}
}

func TestTaskErrorUnwrapsToTheFunctionsError(t *testing.T) {
	cause := errors.New("declined")
	err := fmt.Errorf("charge: %w", &TaskError{Err: cause})
	if !errors.Is(err, cause) {
		t.Errorf("%v does not match its cause", err)
	}
	if task, ok := errors.AsType[*TaskError](err); !ok || task.Err != cause {
		t.Errorf("no task error in %v", err)
	}
}

func TestRetryExhaustedErrorMatchesEveryAttempt(t *testing.T) {
	first, second := errors.New("first"), errors.New("second")
	err := &RetryExhaustedError{Attempts: 2, errs: []error{first, second}}
	for _, target := range []error{ErrRetryExhausted, first, second} {
		if !errors.Is(err, target) {
			t.Errorf("does not match %v", target)
		}
	}
	err.Unwrap()[0] = nil
	if !errors.Is(err, first) {
		t.Error("a caller changed the error through Unwrap")
	}
	if err.Last() != second || !strings.Contains(err.Error(), "2 attempts: second") {
		t.Errorf("last %v, text %q", err.Last(), err)
	}
	if (&RetryExhaustedError{}).Last() != nil {
		t.Error("zero value has a last error")
	}
}

func TestNamesAreStable(t *testing.T) {
	seen := map[string]EventKind{}
	for kind := ItemComplete; kind <= Recovered; kind++ {
		name := kind.String()
		if name == "" || name == "unknown" || name != strings.ToLower(name) || strings.ContainsAny(name, " _") {
			t.Errorf("event kind %d has name %q", kind, name)
		}
		if other, taken := seen[name]; taken {
			t.Errorf("kinds %d and %d are both %q", kind, other, name)
		}
		seen[name] = kind
	}
	for got, want := range map[string]string{
		EventKind(0).String():              "unknown",
		EventKind(999).String():            "unknown",
		PreAdmission.String():              "pre-admission",
		TransientFailure.String():          "transient-failure",
		OutcomeClass(-1).String():          "unknown",
		Drain.String():                     "drain",
		CancelPending.String():             "cancel-pending",
		ShutdownMode(9).String():           "shutdown-mode(9)",
		UnboundedWait.String():             "unbounded-wait",
		Overflow(9).String():               "overflow(9)",
		SamplingImmediate.String():         "immediate",
		SamplingDeferred.String():          "deferred",
		StartupSampling(9).String():        "startup-sampling(9)",
		(ConfigWarning{"A", "b"}).String(): "A: b",
	} {
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}

func rate(options ...RateOption) (*config, error) { return resolve(options, RateOption.rateOption) }

func TestOptionDefaults(t *testing.T) {
	c, err := rate()
	if err != nil {
		t.Fatal(err)
	}
	// D-240: every queue is bounded at 1024 unless configured.
	if c.maxQueued != 1024 || c.overflow != Reject || c.executionTimeout != 0 {
		t.Errorf("unexpected defaults: %+v", c)
	}
	// D-249: three attempts, 100 ms apart.
	if c.attempts != 3 || c.delay != 100*time.Millisecond {
		t.Errorf("retry defaults: %d attempts, %v", c.attempts, c.delay)
	}
	if c.has("WithMaxQueued") {
		t.Error("an unset option counts as given")
	}
}

func TestLastValueOfAnOptionWins(t *testing.T) {
	c, err := rate(WithMaxQueued(-1), WithMaxQueued(5), WithMaxQueued(7))
	if err != nil {
		t.Fatalf("a replaced value was validated: %v", err)
	}
	if c.maxQueued != 7 || !c.has("WithMaxQueued") {
		t.Errorf("max queued %d", c.maxQueued)
	}
}

func TestInvalidOptionsAreNamed(t *testing.T) {
	for _, test := range []struct {
		name   string
		option option
	}{
		{"WithMaxQueued", WithMaxQueued(0).(option)},
		{"WithOverflow", WithOverflow(Overflow(7)).(option)},
		{"WithMaxWaiting", WithMaxWaiting(-1).(option)},
		{"WithPreAdmissionTimeout", WithPreAdmissionTimeout(0).(option)},
		{"WithQueueWaitTimeout", WithQueueWaitTimeout(-1).(option)},
		{"WithExecutionTimeout", WithExecutionTimeout(0).(option)},
		{"WithGracefulShutdownPeriod", WithGracefulShutdownPeriod(0).(option)},
		{"WithClock", WithClock(nil).(option)},
		{"WithObserver", WithObserver(nil).(option)},
		{"WithSynchronization", WithSynchronization(nil).(option)},
		{"WithAdaptive", WithAdaptive(AdaptiveCapacityFunc(nil)).(option)},
		{"WithClassify", WithClassify(nil).(option)},
		{"WithSafety", WithSafety(nil).(option)},
		{"WithSample", WithSample(nil).(option)},
		{"WithSampleInterval", WithSampleInterval(0).(option)},
		{"WithMaxScalingDelta", WithMaxScalingDelta(0).(option)},
		{"WithMinWorkers", WithMinWorkers(0).(option)},
		{"WithSamplerTimeout", WithSamplerTimeout(0).(option)},
		{"WithStartupSampling", WithStartupSampling(5).(option)},
		{"WithMinimumStartSpacing", WithMinimumStartSpacing(0).(option)},
		{"WithQuota", WithQuota(Quota{}).(option)},
		{"WithQuota", WithQuota(ManualQuota(-1)).(option)},
		{"WithQuota", WithQuota(RefillQuota(0, 1, time.Second)).(option)},
		{"WithQuota", WithQuota(RefillQuota(1, 0, time.Second)).(option)},
		{"WithQuota", WithQuota(ResetQuota(1, 0)).(option)},
		{"WithGlobalConcurrency", WithGlobalConcurrency(0).(option)},
		{"WithDefaultGroup", WithDefaultGroup("").(option)},
		{"WithMaxConcurrentBatches", WithMaxConcurrentBatches(0).(option)},
		{"WithItemExecutionTimeout", WithItemExecutionTimeout(0).(option)},
		{"WithBatchExecutionTimeout", WithBatchExecutionTimeout(0).(option)},
		{"WithController", WithController(nil).(option)},
		{"WithMaxBatchSize", WithMaxBatchSize(0).(option)},
		{"WithAttempts", WithAttempts(0).(option)},
		{"WithDelay", WithDelay(-1).(option)},
		{"WithBackoff", WithBackoff(nil).(option)},
		{"WithShouldRetry", WithShouldRetry(nil).(option)},
		{"WithOnAttempt", WithOnAttempt(nil).(option)},
		{"WithRetryPriority", WithRetryPriority(RetryPriorityProbabilistic(1.5)).(option)},
		{"WithRandom", WithRandom(nil).(option)},
		{"WithFreshFor", WithFreshFor(0).(option)},
		{"WithRefreshTimeout", WithRefreshTimeout(0).(option)},
		{"WithHistoryCapacity", WithHistoryCapacity(0).(option)},
		{"WithScheduler", WithScheduler(nil).(option)},
		{"WithMaxConcurrentRefreshes", WithMaxConcurrentRefreshes(0).(option)},
	} {
		_, err := resolve([]option{test.option}, func(o option) option { return o })
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), test.name+": ") {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

func TestEveryInvalidOptionIsReportedAtOnce(t *testing.T) {
	_, err := rate(WithMaxQueued(0), nil, WithQueueWaitTimeout(0))
	for _, want := range []string{"WithMaxQueued", "option 2 is nil", "WithQueueWaitTimeout"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q is missing from %v", want, err)
		}
	}
}

// received returns the next buffered event, or false if the stream is closed. It
// fails the test instead of waiting for an event that does not come.
func received(t *testing.T, sub *Subscription) (e Event, open bool) {
	t.Helper()
	select {
	case e, open = <-sub.Events:
		return e, open
	default:
		t.Fatal("the stream is open and empty")
		return Event{}, false
	}
}

func TestSubscriptionDropsWhenFullAndCounts(t *testing.T) {
	hub := newEventHub("rate-1", systemClock{}, nil)
	sub := hub.subscribe(1)
	hub.emit(Event{Kind: Sample, Size: 1})
	hub.emit(Event{Kind: Sample, Size: 2})
	if e, _ := received(t, sub); e.Size != 1 || e.ControllerID != "rate-1" || e.OccurredAt.IsZero() {
		t.Errorf("unexpected event %+v", e)
	}
	if n := sub.Dropped(); n != 1 {
		t.Errorf("dropped %d, want 1", n)
	}
	sub.Stop()
	sub.Stop()
	hub.emit(Event{Kind: Sample})
	if _, open := received(t, sub); open {
		t.Error("events after Stop")
	}
}

func TestClosedHubHandsOutClosedStreams(t *testing.T) {
	hub := newEventHub("rate-1", systemClock{}, nil)
	before := hub.subscribe(-1)
	hub.close()
	hub.close()
	for _, sub := range []*Subscription{before, hub.subscribe(4)} {
		if _, open := received(t, sub); open {
			t.Error("stream is open after close")
		}
		sub.Stop()
	}
}

func TestObserverPanicIsContainedAndReported(t *testing.T) {
	hub := newEventHub("rate-1", systemClock{}, func(Event) { panic("boom") })
	sub := hub.subscribe(4)
	hub.emit(Event{Kind: ItemComplete})
	if e, _ := received(t, sub); e.Kind != ItemComplete {
		t.Errorf("first event is %v", e.Kind)
	}
	e, _ := received(t, sub)
	failure, ok := errors.AsType[*PanicError](e.Err)
	if e.Kind != Failed || !ok || failure.Value != "boom" || len(failure.Stack) == 0 {
		t.Errorf("unexpected report %+v", e)
	}
}

func TestStopDuringEmitIsSafe(_ *testing.T) {
	hub := newEventHub("rate-1", systemClock{}, nil)
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			for range 200 {
				sub := hub.subscribe(1)
				hub.emit(Event{Kind: Sample})
				sub.Stop()
			}
		})
	}
	group.Wait()
}
