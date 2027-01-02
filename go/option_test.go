package limitful

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type stubController struct{}

func (stubController) Do(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

type stubScheduler struct{}

func (stubScheduler) probeScheduler() *probeScheduler { return nil }

type stubScope struct{ SynchronizationScope }

// Every valid option must reach its own field of config, and only that one.
func TestEachOptionSetsItsOwnField(t *testing.T) {
	const d = 7 * time.Second
	const n = 7
	any := func(o option) option { return o }
	defaults, err := resolve([]option{}, any)
	if err != nil {
		t.Fatal(err)
	}
	for field, o := range map[string]option{
		"maxQueued":            WithMaxQueued(n).(option),
		"overflow":             WithOverflow(Wait).(option),
		"maxWaiting":           WithMaxWaiting(n).(option),
		"preAdmissionTimeout":  WithPreAdmissionTimeout(d).(option),
		"queueWaitTimeout":     WithQueueWaitTimeout(d).(option),
		"executionTimeout":     WithExecutionTimeout(d).(option),
		"gracefulShutdown":     WithGracefulShutdownPeriod(d).(option),
		"clock":                WithClock(struct{ Clock }{}).(option),
		"observer":             WithObserver(func(Event) {}).(option),
		"scope":                WithSynchronization(stubScope{}).(option),
		"adaptive":             WithAdaptive(AdaptiveCapacityFunc(func(Observation) CapacityProposal { return CapacityProposal{} })).(option),
		"classify":             WithClassify(func(error) OutcomeClass { return Ignore }).(option),
		"safety":               WithSafety(func() (bool, bool) { return true, true }).(option),
		"sample":               WithSample(func(context.Context, WorkerSnapshot) (int, error) { return 1, nil }).(option),
		"sampleInterval":       WithSampleInterval(d).(option),
		"samplerTimeout":       WithSamplerTimeout(d).(option),
		"startupSampling":      WithStartupSampling(SamplingDeferred).(option),
		"maxScalingDelta":      WithMaxScalingDelta(n).(option),
		"minWorkers":           WithMinWorkers(n).(option),
		"smooth":               WithSmooth(true).(option),
		"minimumStartSpacing":  WithMinimumStartSpacing(d).(option),
		"quota":                WithQuota(RefillQuota(n, 1, d)).(option),
		"globalConcurrency":    WithGlobalConcurrency(n).(option),
		"defaultGroup":         WithDefaultGroup("other").(option),
		"maxConcurrentBatches": WithMaxConcurrentBatches(n).(option),
		"itemTimeout":          WithItemExecutionTimeout(d).(option),
		"batchTimeout":         WithBatchExecutionTimeout(d).(option),
		"lenient":              WithLenient(true).(option),
		"controller":           WithController(stubController{}).(option),
		"maxBatchSize":         WithMaxBatchSize(n).(option),
		"attempts":             WithAttempts(n).(option),
		"delay":                WithDelay(d).(option),
		"backoff":              WithBackoff(func(Attempt) time.Duration { return d }).(option),
		"shouldRetry":          WithShouldRetry(func(error) bool { return true }).(option),
		"onAttempt":            WithOnAttempt(func(Attempt) {}).(option),
		"retryPriority":        WithRetryPriority(RetryPriorityFull).(option),
		"random":               WithRandom(func() float64 { return 0 }).(option),
		"freshFor":             WithFreshFor(d).(option),
		"refreshTimeout":       WithRefreshTimeout(d).(option),
		"historyCapacity":      WithHistoryCapacity(n).(option),
		"scheduler":            WithScheduler(stubScheduler{}).(option),
		"maxRefreshes":         WithMaxConcurrentRefreshes(n).(option),
	} {
		c, err := resolve([]option{o}, any)
		if err != nil {
			t.Errorf("%s: %v", o.name, err)
			continue
		}
		if !c.has(o.name) {
			t.Errorf("%s does not count as given", o.name)
		}
		if changed := changedFields(defaults, c); !slices.Equal(changed, []string{field}) {
			t.Errorf("%s changed %v, want only %s", o.name, changed, field)
		}
	}
}

// changedFields compares two configs field by field. A function counts as
// changed when it became non-nil.
func changedFields(before, after *config) []string {
	var changed []string
	a, b := reflect.ValueOf(*before), reflect.ValueOf(*after)
	for i := range a.NumField() {
		name := a.Type().Field(i).Name
		if name == "given" {
			continue
		}
		if a.Field(i).Kind() == reflect.Func {
			if a.Field(i).IsNil() != b.Field(i).IsNil() {
				changed = append(changed, name)
			}
		} else if !a.Field(i).Equal(b.Field(i)) {
			changed = append(changed, name)
		}
	}
	return changed
}

func TestInvalidSettingNamesItAndMatchesTheCategory(t *testing.T) {
	err := invalid("concurrency", "must be positive, got %d", -1)
	if !errors.Is(err, ErrInvalidConfig) || !strings.HasSuffix(err.Error(), "concurrency: must be positive, got -1") {
		t.Errorf("unexpected error %v", err)
	}
}

func TestGeneratedIDsAreUnique(t *testing.T) {
	const workers, each = 8, 100
	ids := make(chan string, workers*each)
	var group sync.WaitGroup
	for range workers {
		group.Go(func() {
			for range each {
				ids <- nextID("job")
			}
		})
	}
	group.Wait()
	close(ids)
	seen := map[string]bool{}
	for id := range ids {
		if seen[id] || !strings.HasPrefix(id, "job-") {
			t.Fatalf("duplicate or malformed ID %q", id)
		}
		seen[id] = true
	}
}

// fixedClock always reads the same time.
type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time                            { return c.now }
func (fixedClock) AfterFunc(time.Duration, func()) func() bool { return func() bool { return false } }

func TestEventKeepsTheIdentityItAlreadyHas(t *testing.T) {
	at, now := time.Unix(5, 0), time.Unix(9, 0)
	var got []Event
	hub := newEventHub("group-owner", fixedClock{now}, func(e Event) { got = append(got, e) })
	hub.emit(Event{Kind: Sample, ControllerID: "child", OccurredAt: at})
	hub.emit(Event{Kind: Sample})
	if got[0].ControllerID != "child" || !got[0].OccurredAt.Equal(at) {
		t.Errorf("identity was replaced: %+v", got[0])
	}
	if got[1].ControllerID != "group-owner" || !got[1].OccurredAt.Equal(now) {
		t.Errorf("identity is missing: %+v", got[1])
	}
}

func TestAdaptiveCapacityFuncProposesAndHasNoWarnings(t *testing.T) {
	policy := AdaptiveCapacityFunc(func(o Observation) CapacityProposal {
		return CapacityProposal{Target: o.Nominal / 2, Reason: "halved"}
	})
	if got := policy.Propose(Observation{Nominal: 8}); got.Target != 4 || got.Reason != "halved" {
		t.Errorf("proposal %+v", got)
	}
	if warnings := policy.Check(8); warnings != nil {
		t.Errorf("warnings %v", warnings)
	}
}

func TestSystemClockStopPreventsTheCall(t *testing.T) {
	clock := systemClock{}
	stop := clock.AfterFunc(time.Hour, func() { t.Error("stopped function ran") })
	if !stop() || stop() {
		t.Error("stop must report true once")
	}
}
