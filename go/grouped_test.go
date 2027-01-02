package limitful_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// input returns a match function for one routing value.
func input(want string) func(string) bool { return func(got string) bool { return got == want } }

// newGrouped returns a controller, failing the test when it is refused.
func newGrouped(t testing.TB, groups []limitful.Group[string], options ...limitful.GroupedOption) *limitful.GroupedRateController[string] {
	t.Helper()
	c, err := limitful.NewGroupedRateController(groups, options...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// cardAndBank returns groups "card" and "bank" with these limits.
func cardAndBank(card, bank int, options ...limitful.GroupOption) []limitful.Group[string] {
	return []limitful.Group[string]{
		limitful.NewGroup("card", card, input("card"), options...),
		limitful.NewGroup("bank", bank, input("bank"), options...),
	}
}

// elapse lets virtual time pass. Use it only inside a synctest bubble.
func elapse(d time.Duration) { <-time.After(d) }

// startLog records which jobs ran, in the order they started.
type startLog chan string

// job returns a job that records name when it starts.
func (o startLog) job(name string) func(context.Context) error {
	return func(context.Context) error { o <- name; return nil }
}

// want checks and forgets what has been recorded.
func (o startLog) want(t *testing.T, want ...string) {
	t.Helper()
	var got []string
	for len(o) > 0 {
		got = append(got, <-o)
	}
	if !slices.Equal(got, want) {
		t.Errorf("started %v, want %v", got, want)
	}
}

// GRC-001: each group stays at its own limit.
// GRC-003: without a global ceiling the groups reach the sum of their limits.
// GRC-009: a group alone with all the work does not exceed its limit either.
func TestGroupLimitsAddUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(3, 2))
		release := make(chan struct{})
		var card, bank, all meter
		work := func(group *meter) func(context.Context) error {
			return func(context.Context) error {
				all.during(func() { group.during(func() { <-release }) })
				return nil
			}
		}
		for range 10 {
			submit(t.Context(), c.For("card"), work(&card))
		}
		synctest.Wait()
		if running, _, _ := all.read(); running != 3 {
			t.Errorf("%d running in one group of 3", running)
		}
		for range 10 {
			submit(t.Context(), c.For("bank"), work(&bank))
		}
		synctest.Wait()
		if running, _, _ := all.read(); running != 5 {
			t.Errorf("%d running, want the sum 5", running)
		}
		close(release)
		c.Close(limitful.Drain)
		if _, peak, runs := card.read(); peak != 3 || runs != 10 {
			t.Errorf("card: peak %d, %d runs", peak, runs)
		}
		if _, peak, runs := bank.read(); peak != 2 || runs != 10 {
			t.Errorf("bank: peak %d, %d runs", peak, runs)
		}
	})
}

// GRC-002: the global ceiling holds although every group has room.
func TestGlobalCeilingHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(3, 3), limitful.WithGlobalConcurrency(4))
		release := make(chan struct{})
		var all meter
		for range 10 {
			for _, group := range []string{"card", "bank"} {
				submit(t.Context(), c.For(group), func(context.Context) error {
					all.during(func() { <-release })
					return nil
				})
			}
		}
		synctest.Wait()
		if running, _, _ := all.read(); running != 4 {
			t.Errorf("%d running, want 4", running)
		}
		close(release)
		c.Close(limitful.Drain)
		if _, peak, runs := all.read(); peak != 4 || runs != 20 {
			t.Errorf("peak %d, %d runs", peak, runs)
		}
	})
}

// GRC-004: an input goes to the group whose function accepts it, and to the
// first one in the given order when several do.
// GRC-005: an input that matches nothing goes to the default group.
func TestRouting(t *testing.T) {
	seen := &recorder{}
	c := newGrouped(t, []limitful.Group[string]{
		limitful.NewGroup("upper", 1, func(s string) bool { return strings.ToUpper(s) == s }),
		limitful.NewGroup("short", 1, func(s string) bool { return len(s) < 3 }),
		limitful.NewGroup("rest", 1, func(string) bool { return false }),
	}, limitful.WithDefaultGroup("rest"), limitful.WithObserver(seen.observe))
	for _, text := range []string{"AB", "ab", "ABC", "abc"} {
		wantNil(t, c.For(text).Do(t.Context(), nothing))
	}
	c.Close(limitful.Drain)
	var groups []string
	for _, e := range seen.of(limitful.ItemComplete) {
		groups = append(groups, e.Group)
	}
	if want := []string{"upper", "short", "upper", "rest"}; !slices.Equal(groups, want) {
		t.Errorf("went to %v, want %v", groups, want)
	}
}

// GRC-006: without a default group an input that matches nothing is refused.
// OB-008: that refusal is announced, and so is a match function that panics. It
// fails its own job and no other.
func TestInputWithoutGroup(t *testing.T) {
	seen := &recorder{}
	c := newGrouped(t, []limitful.Group[string]{
		limitful.NewGroup("card", 1, input("card")),
		limitful.NewGroup("broken", 1, func(s string) bool {
			if s == "boom" {
				panic("boom")
			}
			return false
		}),
	}, limitful.WithObserver(seen.observe))
	defer c.Close(limitful.Drain)

	job := limitful.JobOptions{ID: "job-a"}
	err := limitful.Named(c.For("cash"), "pay").DoWith(t.Context(), job, mustNotRun(t))
	wantRefusal(t, err, limitful.ErrUnmatchedGroup, "")
	if id := refusalOf(t, err).JobID; id != "job-a" {
		t.Errorf("job ID %q", id)
	}
	err = c.For("boom").Do(t.Context(), mustNotRun(t))
	wantRefusal(t, err, limitful.ErrGroupMatcherFailed, "")
	if value, ok := errors.AsType[*limitful.PanicError](err); !ok || value.Value != "boom" || !strings.Contains(err.Error(), `"broken"`) {
		t.Errorf("unexpected cause: %v", err)
	}
	wantNil(t, c.For("card").Do(t.Context(), nothing))

	events := seen.of(limitful.ItemComplete)
	if len(events) != 3 {
		t.Fatalf("%d outcomes announced, want 3", len(events))
	}
	if e := events[0]; e.JobID != "job-a" || e.TaskName != "pay" || !errors.Is(e.Err, limitful.ErrUnmatchedGroup) {
		t.Errorf("unexpected event %+v", e)
	}
	if e := events[1]; e.JobID == "" || !errors.Is(e.Err, limitful.ErrGroupMatcherFailed) {
		t.Errorf("unexpected event %+v", e)
	}
}

// A match function is caller code: it may use the controller.
func TestMatchRunsWithoutTheLock(t *testing.T) {
	var c *limitful.GroupedRateController[string]
	c = newGrouped(t, []limitful.Group[string]{
		limitful.NewGroup("all", 1, func(string) bool { return c.Snapshot().InFlight == 0 }),
	})
	defer c.Close(limitful.Drain)
	wantNil(t, c.For("x").Do(t.Context(), nothing))
}

// GRC-007: free room under the ceiling goes to the job that was queued first,
// whatever its group.
func TestLongestWaitingJobGoesFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(5, 5), limitful.WithGlobalConcurrency(1))
		running := hold(t.Context(), c.For("card"))
		started := make(startLog, 10)
		jobs := []string{"bank 1", "card 1", "card 2", "bank 2", "card 3"}
		for _, job := range jobs {
			submit(t.Context(), c.For(job[:4]), started.job(job))
			synctest.Wait()
		}
		running.finish(nil)
		c.Close(limitful.Drain)
		started.want(t, jobs...)
	})
}

// GRC-008: a full group is passed over while others proceed, and gets its turn
// as soon as it has room again.
func TestFullGroupHoldsNobodyBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(1, 2), limitful.WithGlobalConcurrency(2))
		card, bank := hold(t.Context(), c.For("card")), hold(t.Context(), c.For("bank"))
		started := make(startLog, 10)
		for _, job := range []string{"card 1", "bank 1", "bank 2"} {
			submit(t.Context(), c.For(job[:4]), started.job(job))
			synctest.Wait()
		}
		bank.finish(nil)
		synctest.Wait()
		started.want(t, "bank 1", "bank 2")
		card.finish(nil)
		synctest.Wait()
		started.want(t, "card 1")
		c.Close(limitful.Drain)
	})
}

// A job that leaves the queue or expires takes its claim on the ceiling with
// it, and the next one in line gets the room.
func TestClaimEndsWithItsJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(5, 5), limitful.WithGlobalConcurrency(1))
		running := hold(t.Context(), c.For("card"))
		ctx, cancel := context.WithCancel(t.Context())
		cancelled := submit(ctx, c.For("bank"), mustNotRun(t))
		synctest.Wait()
		late := limitful.JobOptions{Deadline: time.Now().Add(time.Second)}
		expired := submitWith(t.Context(), c.For("card"), late, mustNotRun(t))
		synctest.Wait()
		ran := submit(t.Context(), c.For("bank"), nothing)
		synctest.Wait()
		cancel()
		wantRefusal(t, <-cancelled, limitful.ErrCancelled, limitful.Queued)
		wantRefusal(t, <-expired, limitful.ErrTimedOut, limitful.QueueWait)
		running.finish(nil)
		wantNil(t, <-ran)
		c.Close(limitful.Drain)
	})
}

// GRC-007: a group whose oldest job leaves queues up again with its next one,
// behind the older jobs of other groups.
func TestClaimMovesBackWithItsNextJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(5, 5), limitful.WithGlobalConcurrency(1))
		running := hold(t.Context(), c.For("card"))
		ctx, cancel := context.WithCancel(t.Context())
		cancelled := submit(ctx, c.For("card"), mustNotRun(t))
		synctest.Wait()
		started := make(startLog, 10)
		for _, job := range []string{"bank 1", "card 2", "bank 3"} {
			submit(t.Context(), c.For(job[:4]), started.job(job))
			synctest.Wait()
		}
		cancel()
		wantRefusal(t, <-cancelled, limitful.ErrCancelled, limitful.Queued)
		running.finish(nil)
		c.Close(limitful.Drain)
		started.want(t, "bank 1", "card 2", "bank 3")
	})
}

// QA-004: a caller waiting outside one group's full queue is let in as soon as
// the queue has room, although the global ceiling is reached.
func TestWaitingCallerEntersUnderAFullCeiling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(5, 5, limitful.MaxQueued(1),
			limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1)), limitful.WithGlobalConcurrency(1))
		running := hold(t.Context(), c.For("card"))
		ctx, cancel := context.WithCancel(t.Context())
		submit(ctx, c.For("bank"), mustNotRun(t))
		synctest.Wait()
		outside := submit(t.Context(), c.For("bank"), nothing)
		synctest.Wait()
		if s := c.Snapshot(); s.Queued != 1 || s.Waiting != 1 {
			t.Fatalf("unexpected state %+v", s.QueueSnapshot)
		}
		cancel()
		synctest.Wait()
		if s := c.Snapshot(); s.Queued != 1 || s.Waiting != 0 {
			t.Errorf("the caller was not let in: %+v", s.QueueSnapshot)
		}
		running.finish(nil)
		wantNil(t, <-outside)
		c.Close(limitful.Drain)
	})
}

// JO-011: a stream of urgent jobs in a busy group starves neither another group
// nor the other jobs of its own.
func TestBusyGroupStarvesNobody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(2, 1), limitful.WithGlobalConcurrency(1))
		running := hold(t.Context(), c.For("card"))
		urgent := 0
		overtaken := map[string]int{}
		for _, group := range []string{"bank", "card"} {
			submitWith(t.Context(), c.For(group), limitful.JobOptions{Priority: -5}, func(context.Context) error {
				overtaken[group] = urgent
				return nil
			})
			synctest.Wait()
		}
		var next func()
		next = func() {
			submitWith(t.Context(), c.For("card"), limitful.JobOptions{Priority: 5}, func(context.Context) error {
				if urgent++; urgent < 50 {
					next()
				}
				elapse(time.Second)
				return nil
			})
		}
		next()
		next()
		synctest.Wait()
		running.finish(nil)
		elapse(time.Hour)
		if len(overtaken) != 2 || overtaken["bank"] > 0 || overtaken["card"] > 8 {
			t.Errorf("overtaken by %v urgent jobs", overtaken)
		}
		c.Close(limitful.Drain)
	})
}

// GRC-010: snapshots and events name the group.
// OB-004, OB-005: a snapshot is right when taken and does not change afterwards.
func TestGroupedSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(1, 2))
		sub := c.Subscribe(10)
		card, bank := hold(t.Context(), c.For("card")), hold(t.Context(), c.For("bank"))
		submit(t.Context(), c.For("card"), nothing)
		synctest.Wait()
		s := c.Snapshot()
		want := map[string]limitful.GroupSnapshot{
			"card": {QueueSnapshot: limitful.QueueSnapshot{InFlight: 1, Queued: 1, QueuedCost: 1}, Allocation: 1},
			"bank": {QueueSnapshot: limitful.QueueSnapshot{InFlight: 1}, Allocation: 2},
		}
		card.finish(nil)
		bank.finish(errors.New("declined"))
		c.Close(limitful.Drain)
		if s.InFlight != 2 || s.Queued != 1 || s.QueuedCost != 1 || len(s.Groups) != 2 {
			t.Errorf("unexpected totals %+v", s)
		}
		for name, group := range want {
			if s.Groups[name] != group {
				t.Errorf("%s: %+v, want %+v", name, s.Groups[name], group)
			}
		}
		if s := c.Snapshot(); s.QueueSnapshot != (limitful.QueueSnapshot{}) {
			t.Errorf("after Close: %+v", s)
		}
		failed := map[string]int{}
		for e := range sub.Events {
			if e.Kind == limitful.ItemComplete && e.Err != nil {
				failed[e.Group]++
			}
		}
		if len(failed) != 1 || failed["bank"] != 1 {
			t.Errorf("failures by group: %v", failed)
		}
	})
}

// GRC-011: shutdown drains or cancels the queues of all groups together.
// LC-004: new jobs are refused, also those that match no group.
func TestGroupedClose(t *testing.T) {
	for _, mode := range []limitful.ShutdownMode{limitful.Drain, limitful.CancelPending} {
		t.Run(mode.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newGrouped(t, cardAndBank(1, 1))
				card, bank := hold(t.Context(), c.For("card")), hold(t.Context(), c.For("bank"))
				queued := []<-chan error{
					submit(t.Context(), c.For("card"), nothing),
					submit(t.Context(), c.For("bank"), nothing),
				}
				synctest.Wait()
				go c.Close(mode)
				synctest.Wait()
				wantRefusal(t, c.For("card").Do(t.Context(), mustNotRun(t)), limitful.ErrClosed, "")
				wantRefusal(t, c.For("cash").Do(t.Context(), mustNotRun(t)), limitful.ErrClosed, "")
				select {
				case <-c.Done():
					t.Error("closed while functions run")
				default:
				}
				for _, running := range []*heldJob{card, bank} {
					if stopped := running.work.Err() != nil; stopped != (mode == limitful.CancelPending) {
						t.Errorf("running work stopped: %v", stopped)
					}
					running.finish(nil)
				}
				<-c.Done()
				for _, outcome := range queued {
					if mode == limitful.Drain {
						wantNil(t, <-outcome)
					} else {
						wantRefusal(t, <-outcome, limitful.ErrCancelled, limitful.Queued)
					}
				}
			})
		})
	}
}

// One graceful period, counted from the first Close, covers all groups.
func TestGroupedGracefulPeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(1, 1), limitful.WithGracefulShutdownPeriod(time.Minute))
		card, bank := hold(t.Context(), c.For("card")), hold(t.Context(), c.For("bank"))
		queued := submit(t.Context(), c.For("card"), mustNotRun(t))
		synctest.Wait()
		start := time.Now()
		go c.Close(limitful.Drain)
		for _, running := range []*heldJob{card, bank} {
			wantRefusal(t, <-running.outcome, limitful.ErrCancelled, limitful.Executing)
		}
		wantRefusal(t, <-queued, limitful.ErrCancelled, limitful.Queued)
		if waited := time.Since(start); waited != time.Minute {
			t.Errorf("stopped after %v", waited)
		}
		card.finish(nil)
		bank.finish(nil)
		<-c.Done()
	})
}

// A sampler moves one group's limit, its events name the group, and raising the
// limit starts jobs at once.
func TestSampledGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := &recorder{}
		var want atomic.Int64
		want.Store(1)
		c := newGrouped(t, []limitful.Group[string]{
			limitful.NewGroup("card", 3, input("card"), limitful.WithMaxScalingDelta(3),
				limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) { return int(want.Load()), nil })),
			limitful.NewGroup("bank", 1, input("bank")),
		}, limitful.WithObserver(seen.observe))
		first := hold(t.Context(), c.For("card"))
		synctest.Wait()
		second := submit(t.Context(), c.For("card"), nothing)
		synctest.Wait()
		if s := c.Snapshot().Groups["card"]; s.Allocation != 1 || s.Queued != 1 {
			t.Errorf("after the first sample: %+v", s)
		}
		want.Store(2)
		wantNil(t, <-second)
		first.finish(nil)
		c.Close(limitful.Drain)
		changes := seen.of(limitful.WorkerAmountChange)
		if len(changes) != 2 || changes[0].Group != "card" || changes[1].Current != 2 {
			t.Errorf("unexpected changes %+v", changes)
		}
	})
}

// GRC-012: groups are fixed at construction, whatever becomes of the slice.
func TestGroupsAreFixed(t *testing.T) {
	groups := cardAndBank(1, 1)
	c := newGrouped(t, groups)
	defer c.Close(limitful.Drain)
	groups[0] = limitful.NewGroup("cash", 1, input("cash"))
	wantNil(t, c.For("card").Do(t.Context(), nothing))
	wantRefusal(t, c.For("cash").Do(t.Context(), mustNotRun(t)), limitful.ErrUnmatchedGroup, "")
}

func TestGroupedConfiguration(t *testing.T) {
	good := limitful.NewGroup("good", 1, input("good"))
	one := func(concurrency int, match func(string) bool, options ...limitful.GroupOption) []limitful.Group[string] {
		return []limitful.Group[string]{good, limitful.NewGroup("a", concurrency, match, options...)}
	}
	for name, test := range map[string]struct {
		groups  []limitful.Group[string]
		options []limitful.GroupedOption
		want    string
	}{
		"no groups":            {nil, nil, "groups"},
		"zero group":           {[]limitful.Group[string]{good, {}}, nil, "group 2 has no name"},
		"empty name":           {[]limitful.Group[string]{limitful.NewGroup("", 1, input(""))}, nil, "group 1 has no name"},
		"duplicate name":       {[]limitful.Group[string]{good, good}, nil, `"good" is defined twice`},
		"no concurrency":       {one(0, input("a")), nil, "concurrency"},
		"no match":             {one(1, nil), nil, "match"},
		"zero bound":           {one(1, input("a"), limitful.QueueBound{}), nil, `group "a": MaxQueued`},
		"nil option":           {one(1, input("a"), nil), nil, "option 1"},
		"wait without bound":   {one(1, input("a"), limitful.WithOverflow(limitful.Wait)), nil, "WithMaxWaiting"},
		"interval, no sampler": {one(1, input("a"), limitful.WithSampleInterval(1)), nil, "WithSample"},
		"unknown default":      {one(1, input("a")), []limitful.GroupedOption{limitful.WithDefaultGroup("bad")}, `no group "bad"`},
		"no global slots":      {one(1, input("a")), []limitful.GroupedOption{limitful.WithGlobalConcurrency(0)}, "WithGlobalConcurrency"},
	} {
		c, err := limitful.NewGroupedRateController(test.groups, test.options...)
		if c != nil || !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: got %v, want mention of %q", name, err, test.want)
		}
	}
}

// An option that a grouping controller cannot honour is refused by name, with
// what to use instead.
func TestGroupsRefuseWhatTheyCannotHonour(t *testing.T) {
	provider, err := limitful.NewInMemorySynchronization()
	if err != nil {
		t.Fatal(err)
	}
	share := limitful.WithSynchronization(provider.Scope("a"))
	policy := limitful.DefaultOverclockPolicy(1)
	rate := func(options ...limitful.ThroughputOption) limitful.GroupConfig {
		return limitful.ThroughputGroup(1, 1, limitful.FixedWindow(), limitful.MaxQueued(1), options...)
	}
	for name, test := range map[string]struct {
		group   limitful.GroupConfig
		options []limitful.DynamicOption
		want    []string
	}{
		"shared owner":  {slotsFor(1), []limitful.DynamicOption{share}, []string{"WithSynchronization", "divide"}},
		"shared slots":  {slotsFor(1, share), nil, []string{"WithSynchronization", "divide"}},
		"shared rate":   {rate(share), nil, []string{"WithSynchronization", "divide"}},
		"adapted slots": {slotsFor(1, limitful.WithAdaptive(policy)), nil, []string{"WithAdaptive", "RateController"}},
		"adapted rate":  {rate(limitful.WithAdaptive(policy)), nil, []string{"WithAdaptive", "ThroughputController"}},
		"classified":    {slotsFor(1, limitful.WithClassify(func(error) limitful.OutcomeClass { return 0 })), nil, []string{"WithClassify", "RateController"}},
		"with safety":   {slotsFor(1, limitful.WithSafety(func() (bool, bool) { return true, true })), nil, []string{"WithSafety", "RateController"}},
	} {
		_, err := limitful.NewDynamicGroupController(sameKey, test.group, 1, 1, test.options...)
		wantMentions(t, name, err, test.want)
	}
	_, err = limitful.NewGroupedRateController(cardAndBank(1, 1), share)
	wantMentions(t, "static", err, []string{"WithSynchronization", "divide"})
}

func wantMentions(t *testing.T, name string, err error, words []string) {
	t.Helper()
	if !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("%s: got %v, want a refusal", name, err)
		return
	}
	for _, word := range words {
		if !strings.Contains(err.Error(), word) {
			t.Errorf("%s: %q does not mention %q", name, err, word)
		}
	}
}

// Programmer errors are refused before the input is routed.
func TestGroupGateChecksItsArguments(t *testing.T) {
	c := newGrouped(t, []limitful.Group[string]{limitful.NewGroup("a", 1, func(string) bool {
		t.Error("routed")
		return true
	})})
	defer c.Close(limitful.Drain)
	wantRefusal(t, c.For("a").Do(t.Context(), nil), limitful.ErrInvalidConfig, "")
	wantRefusal(t, c.For("a").Do(nil, nothing), limitful.ErrInvalidConfig, "") //nolint:staticcheck // the mistake under test
}

// A limit that the global ceiling makes unreachable is a warning, not an error.
func TestLimitAboveTheCeilingIsAWarning(t *testing.T) {
	c := newGrouped(t, cardAndBank(5, 2), limitful.WithGlobalConcurrency(3))
	defer c.Close(limitful.Drain)
	if w := c.Warnings(); len(w) != 1 || w[0].Setting != "WithGlobalConcurrency" || !strings.Contains(w[0].Message, `"card"`) {
		t.Errorf("unexpected warnings %v", w)
	}
	tenants := newTenants(t, slotsFor(5), time.Minute, 1, limitful.WithGlobalConcurrency(3))
	defer tenants.Close(limitful.Drain)
	if w := tenants.Warnings(); len(w) != 1 {
		t.Errorf("unexpected warnings %v", w)
	}
	plain := newTenants(t, slotsFor(5), time.Minute, 1)
	defer plain.Close(limitful.Drain)
	if w := plain.Warnings(); len(w) != 0 {
		t.Errorf("unexpected warnings %v", w)
	}
}
