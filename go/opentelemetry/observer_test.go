package opentelemetry_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfotel "github.com/MatanelGordon/Limitful/go/opentelemetry"
)

func refusal(kind error, stage limitful.Stage) *limitful.Error {
	return &limitful.Error{Kind: kind, Stage: stage, JobID: "job-1", Cause: errDisk}
}

func TestEveryOutcomeIsCounted(t *testing.T) {
	// What a function returns is its job's own failure, also the refusal of
	// another controller that it used.
	nested := &limitful.TaskError{Err: refusal(limitful.ErrQueueFull, "")}
	for name, tt := range map[string]struct {
		err    error
		metric string
		label  string
		ran    bool
	}{
		"success":             {nil, "finished", "outcome=succeeded", true},
		"failure":             {&limitful.TaskError{Err: errDisk}, "finished", "outcome=failed", true},
		"nested refusal":      {nested, "finished", "outcome=failed", true},
		"panic":               {&limitful.TaskError{Err: &limitful.PanicError{Value: 1}}, "finished", "outcome=panicked", true},
		"nested cancellation": {&limitful.TaskError{Err: refusal(limitful.ErrCancelled, limitful.Executing)}, "finished", "outcome=failed", true},
		"nested wait":         {&limitful.TaskError{Err: refusal(limitful.ErrTimedOut, limitful.QueueWait)}, "finished", "outcome=failed", true},
		"foreign error":       {errDisk, "finished", "outcome=failed", false},
		"contract violation":  {refusal(limitful.ErrContractViolation, ""), "finished", "outcome=failed", false},
		"no category":         {&limitful.Error{}, "finished", "outcome=failed", false},
		"cancelled outside":   {refusal(limitful.ErrCancelled, limitful.PreAdmission), "finished", "outcome=cancelled", false},
		"cancelled in queue":  {refusal(limitful.ErrCancelled, limitful.Queued), "finished", "outcome=cancelled", false},
		"cancelled at work":   {refusal(limitful.ErrCancelled, limitful.Executing), "finished", "outcome=cancelled", true},
		"timed out in queue":  {refusal(limitful.ErrTimedOut, limitful.QueueWait), "finished", "outcome=timed_out", false},
		"timed out at work":   {refusal(limitful.ErrTimedOut, limitful.Execution), "finished", "outcome=timed_out", true},
		"queue full":          {refusal(limitful.ErrQueueFull, ""), "rejected", "reason=queue_full", false},
		"waiting room full":   {refusal(limitful.ErrWaitingRoomFull, ""), "rejected", "reason=waiting_room_full", false},
		"deadline":            {refusal(limitful.ErrDeadlineUnreachable, ""), "rejected", "reason=deadline_unreachable", false},
		"duplicate":           {refusal(limitful.ErrAlreadyQueued, ""), "rejected", "reason=already_queued", false},
		"invalid job options": {refusal(limitful.ErrInvalidJobOptions, ""), "rejected", "reason=invalid_job_options", false},
		"closed":              {refusal(limitful.ErrClosed, ""), "rejected", "reason=closed", false},
		"invalid config":      {refusal(limitful.ErrInvalidConfig, ""), "rejected", "reason=invalid_config", false},
		"unmatched group":     {refusal(limitful.ErrUnmatchedGroup, ""), "rejected", "reason=unmatched_group", false},
		"group matcher":       {refusal(limitful.ErrGroupMatcherFailed, ""), "rejected", "reason=group_matcher_failed", false},
		"group capacity":      {refusal(limitful.ErrGroupCapacityReached, ""), "rejected", "reason=group_capacity_reached", false},
		"group resolution":    {refusal(limitful.ErrGroupResolutionFailed, ""), "rejected", "reason=group_resolution_failed", false},
		"invalid weight":      {refusal(limitful.ErrInvalidWeight, ""), "rejected", "reason=invalid_weight", false},
	} {
		t.Run(name, func(t *testing.T) {
			sdk := newTelemetry(t)
			sdk.observer("checkout").Observe(limitful.Event{
				Kind: limitful.ItemComplete, Duration: 1500 * time.Millisecond, Err: tt.err,
			})
			want := map[string]map[string]int{"finished": {}, "rejected": {}}
			want[tt.metric]["component=checkout,"+tt.label] = 1
			for metric, series := range want {
				if got := sdk.counts("limitful.jobs." + metric); !maps.Equal(got, series) {
					t.Errorf("%s: got %v, want %v", metric, got, series)
				}
			}
			times := map[string]float64{}
			if tt.ran {
				times["component=checkout"] = 1.5
			}
			if got := sdk.seconds("limitful.job"); !maps.Equal(got, times) {
				t.Errorf("running time: got %v, want %v", got, times)
			}
		})
	}
}

// A job ID, a key or an error text as an attribute would create a series each.
func TestAttributesStayBounded(t *testing.T) {
	sdk := newTelemetry(t)
	o := sdk.observer("checkout")
	for _, id := range []string{"a", "b", "c"} {
		o.Observe(limitful.Event{
			Kind: limitful.ItemComplete, ControllerID: "rate-" + id, JobID: "job-" + id, Group: "tenant-" + id,
			WorkerID: id, BatchID: id, Reason: id, TaskName: "refund", Err: &limitful.TaskError{Err: errors.New(id)},
		})
	}
	want := map[string]int{"component=checkout,outcome=failed,task_name=refund": 3}
	if got := sdk.counts("limitful.jobs.finished"); !maps.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if got := sdk.counts("limitful.job"); !maps.Equal(got, map[string]int{"component=checkout,task_name=refund": 3}) {
		t.Errorf("got %v", got)
	}
}

// Attribute sets are kept for a bounded number of names. Names beyond it are
// still recorded correctly.
func TestManyTaskNames(t *testing.T) {
	sdk := newTelemetry(t)
	o := sdk.observer("checkout")
	const names = 1500 // more than are kept, and below the SDK's own limit
	for range 2 {
		for i := range names {
			o.Observe(limitful.Event{Kind: limitful.ItemComplete, TaskName: fmt.Sprint("task-", i)})
		}
	}
	got := sdk.counts("limitful.jobs.finished")
	if len(got) != names {
		t.Errorf("%d series for %d names", len(got), names)
	}
	for series, n := range got {
		if n != 2 {
			t.Errorf("%s: %d", series, n)
		}
	}
}

// An accumulator's item fails with the refusal of its batch as if the batch had
// run. Only the stage of the event says that it never started.
func TestBatchThatNeverStartedHasNoRunningTime(t *testing.T) {
	for _, stage := range []limitful.Stage{limitful.PreAdmission, limitful.QueueWait, limitful.Queued} {
		sdk := newTelemetry(t)
		sdk.observer("batches").Observe(limitful.Event{
			Kind: limitful.ItemComplete, Duration: time.Second, Stage: stage,
			Err: &limitful.TaskError{Err: refusal(limitful.ErrQueueFull, "")},
		})
		if got := sdk.counts("limitful.jobs.finished"); !maps.Equal(got, map[string]int{"component=batches,outcome=failed": 1}) {
			t.Errorf("%s: got %v", stage, got)
		}
		if got := sdk.seconds("limitful.job"); len(got) != 0 {
			t.Errorf("%s: running time %v", stage, got)
		}
	}
}

func TestOtherEventsAreIgnored(t *testing.T) {
	sdk := newTelemetry(t)
	o := sdk.observer("checkout")
	for kind := limitful.Failed; kind <= limitful.Recovered; kind++ {
		o.Observe(limitful.Event{Kind: kind, Err: errDisk, Size: 3, Duration: time.Second})
	}
	if got := sdk.collect(); len(got) != 0 {
		t.Errorf("got %v", got)
	}
}

func TestInstrumentsAreDescribed(t *testing.T) {
	sdk := newTelemetry(t)
	o := sdk.observer("checkout")
	o.Observe(limitful.Event{Kind: limitful.ItemComplete})
	o.Observe(limitful.Event{Kind: limitful.ItemComplete, Err: refusal(limitful.ErrQueueFull, "")})
	if err := o.Do(t.Context(), open, nothing); err != nil {
		t.Fatal(err)
	}
	units := map[string]string{
		"limitful.jobs.finished": "{job}",
		"limitful.jobs.rejected": "{job}",
		"limitful.job":           "s",
		"limitful.queue_wait":    "s",
	}
	all := sdk.collect()
	if len(all) != len(units) {
		t.Errorf("%d metrics, want %d", len(all), len(units))
	}
	for name, unit := range units {
		m := all[name]
		if m.Unit != unit || m.Description == "" {
			t.Errorf("%s: unit %q, description %q", name, m.Unit, m.Description)
		}
		// The SDK's default buckets are meant for milliseconds: in seconds nearly
		// every job would fall into the first one.
		if data, ok := m.Data.(metricdata.Histogram[float64]); ok && data.DataPoints[0].Bounds[0] != 0.005 {
			t.Errorf("%s: buckets %v", name, data.DataPoints[0].Bounds)
		}
	}
}

// Two owners are two series. Owners that share a name, or one observer, are one
// series that holds both, and nothing is registered twice.
func TestSeveralControllers(t *testing.T) {
	sdk := newTelemetry(t)
	checkout, again, search := sdk.observer("checkout"), sdk.observer("checkout"), sdk.observer("search")
	for _, o := range []*lfotel.Observer{checkout, again, search} {
		c := newRate(t, 1, limitful.WithObserver(o.Observe))
		if err := c.Do(t.Context(), nothing); err != nil {
			t.Error(err)
		}
		c.Close(limitful.Drain)
	}
	want := map[string]int{"component=checkout,outcome=succeeded": 2, "component=search,outcome=succeeded": 1}
	if got := sdk.counts("limitful.jobs.finished"); !maps.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestInvalidArgumentsAreRefused(t *testing.T) {
	sdk := newTelemetry(t)
	for what, try := range map[string]func() (*lfotel.Observer, error){
		"meters: must not be nil":   func() (*lfotel.Observer, error) { return lfotel.NewObserver(nil, sdk.traces, "a") },
		"traces: must not be nil":   func() (*lfotel.Observer, error) { return lfotel.NewObserver(sdk.meters, nil, "a") },
		"name: must not be empty":   func() (*lfotel.Observer, error) { return lfotel.NewObserver(sdk.meters, sdk.traces, "") },
		"name: must be valid UTF-8": func() (*lfotel.Observer, error) { return lfotel.NewObserver(sdk.meters, sdk.traces, "\xff") },
	} {
		o, err := try()
		if o != nil || !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), what) {
			t.Errorf("%s: got %v, %v", what, o, err)
		}
	}
}

// brokenMeters is a provider whose histograms cannot be created.
type brokenMeters struct{ metricnoop.MeterProvider }

func (brokenMeters) Meter(string, ...metric.MeterOption) metric.Meter { return brokenMeter{} }

type brokenMeter struct{ metricnoop.Meter }

func (brokenMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return nil, errDisk
}

func TestInstrumentErrorsAreReturned(t *testing.T) {
	o, err := lfotel.NewObserver(brokenMeters{}, tracenoop.NewTracerProvider(), "checkout")
	if o != nil || !errors.Is(err, errDisk) {
		t.Errorf("got %v, %v", o, err)
	}
}

// What was counted stays counted after Close, and later events change nothing.
func TestCloseKeepsTheCounts(t *testing.T) {
	sdk := newTelemetry(t)
	o := sdk.observer("checkout")
	c := newRate(t, 1, limitful.WithObserver(o.Observe))
	defer c.Close(limitful.Drain)
	for range 2 {
		if err := o.Do(t.Context(), c, nothing); err != nil {
			t.Error(err)
		}
		if err := o.Close(); err != nil {
			t.Error(err)
		}
	}
	if got := sdk.counts("limitful.jobs.finished"); !maps.Equal(got, map[string]int{"component=checkout,outcome=succeeded": 1}) {
		t.Errorf("got %v", got)
	}
	if spans := sdk.spans.Started(); len(spans) != 1 {
		t.Errorf("%d spans", len(spans))
	}
}

// flusher is what the providers of the OpenTelemetry SDK can do.
type flusher struct{ flushes int }

func (f *flusher) ForceFlush(context.Context) error { f.flushes++; return nil }

// The providers serve the whole application, and a flush waits for a collector
// that may be down. Closing one observer must not do that to all of them.
func TestCloseLeavesTheProvidersAlone(t *testing.T) {
	var f flusher
	o, err := lfotel.NewObserver(struct {
		metric.MeterProvider
		*flusher
	}{metricnoop.NewMeterProvider(), &f}, struct {
		trace.TracerProvider
		*flusher
	}{tracenoop.NewTracerProvider(), &f}, "checkout")
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Close(); err != nil || f.flushes != 0 {
		t.Errorf("%d flushes, error %v", f.flushes, err)
	}
}

// Jobs, collections and both Close calls overlap. The race detector is the
// judge.
func TestCollectionDuringClose(t *testing.T) {
	sdk := newTelemetry(t)
	o := sdk.observer("checkout")
	c := newRate(t, 2, limitful.WithMaxQueued(100), limitful.WithObserver(o.Observe))
	var all sync.WaitGroup
	for range 4 {
		all.Go(func() {
			for range 50 {
				_ = o.Do(t.Context(), c, nothing)
			}
		})
		all.Go(func() {
			previous := 0
			for range 50 {
				now := sdk.counts("limitful.jobs.finished")["component=checkout,outcome=succeeded"]
				if now < previous {
					t.Errorf("the counter went from %d to %d", previous, now)
				}
				previous = now
			}
		})
	}
	all.Go(func() { c.Close(limitful.CancelPending) })
	all.Go(func() {
		if err := o.Close(); err != nil {
			t.Error(err)
		}
	})
	all.Wait()
	if started, ended := len(sdk.spans.Started()), len(sdk.spans.Ended()); started != ended {
		t.Errorf("%d spans started, %d ended", started, ended)
	}
}

func BenchmarkObserve(b *testing.B) {
	sdk := newTelemetry(b)
	o := sdk.observer("checkout")
	for _, task := range []string{"", "refund"} {
		b.Run("task="+task, func(b *testing.B) {
			e := limitful.Event{Kind: limitful.ItemComplete, Duration: time.Millisecond, TaskName: task}
			b.ReportAllocs()
			for b.Loop() {
				o.Observe(e)
			}
		})
	}
}
