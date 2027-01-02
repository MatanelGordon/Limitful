package limitful

import (
	"errors"
	"math"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"
)

var epoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

// setup is the configuration of one gate under test.
type setup struct {
	limit    int
	per      time.Duration
	strategy ThroughputStrategy
	smooth   bool
	spacing  time.Duration
	quota    Quota
}

// gate returns the gate, created at epoch.
func (s setup) gate(t testing.TB) *credits {
	t.Helper()
	gate, err := newThroughputGate(s.limit, s.per, s.strategy,
		&config{smooth: s.smooth, minimumStartSpacing: s.spacing, quota: s.quota}, epoch)
	if err != nil {
		t.Fatal(err)
	}
	return gate
}

// oracle decides by brute force whether a job may start. It remembers every
// start and looks at one nanosecond after the other.
type oracle struct {
	setup
	starts []spent
	now    int // nanoseconds since creation
	tokens int // in 1/per credits
	stored int // quota balance
	paced  int // first nanosecond that the pace allows
}

type spent struct{ at, cost int }

func newOracle(s setup) *oracle {
	o := &oracle{setup: s, stored: s.quota.capacity}
	o.tokens = o.fullBucket()
	return o
}

func (o *oracle) fullBucket() int { return o.strategy.capacity * int(o.per) }

// to lets time pass until now.
func (o *oracle) to(now int) {
	for o.now < now {
		o.now++
		o.tokens = min(o.tokens+o.limit, o.fullBucket())
		if o.quota.every == 0 || o.now%int(o.quota.every) != 0 {
			continue
		}
		if o.quota.kind == quotaRefill {
			o.stored = min(o.stored+o.quota.amount, o.quota.capacity)
		} else {
			o.stored = o.quota.capacity
		}
	}
}

// used returns the credits that count against a window.
func (o *oracle) used() int {
	used, per := 0, int(o.per)
	for _, s := range o.starts {
		if o.strategy.kind == FixedWindowKind && s.at/per == o.now/per ||
			o.strategy.kind == SlidingWindowKind && s.at > o.now-per {
			used += s.cost
		}
	}
	return used
}

func (o *oracle) spaced() bool {
	return (!o.smooth || o.now >= o.paced) &&
		(len(o.starts) == 0 || o.now >= o.starts[len(o.starts)-1].at+int(o.spacing))
}

func (o *oracle) allows(cost int) bool {
	// A cost above a lowered limit takes a window of its own.
	fits := o.used()+min(cost, o.limit) <= o.limit
	if o.strategy.kind == TokenBucketKind {
		fits = cost*int(o.per) <= o.tokens
	}
	return fits && o.spaced() && (o.quota.kind == 0 || cost <= o.stored)
}

// left returns the credits that the strategy and the quota hold now.
func (o *oracle) left() int {
	left := max(0, o.limit-o.used())
	if o.strategy.kind == TokenBucketKind {
		left = o.tokens / int(o.per)
	}
	if o.quota.kind != 0 {
		left = min(left, o.stored)
	}
	return left
}

// restored says whether nothing is left of earlier starts.
func (o *oracle) restored() bool {
	return o.used() == 0 && o.tokens == o.fullBucket() && o.stored == o.quota.capacity && o.spaced()
}

func (o *oracle) start(cost int) {
	if o.strategy.kind == TokenBucketKind {
		o.tokens -= cost * int(o.per)
	}
	if o.quota.kind != 0 {
		o.stored -= cost
	}
	// Counted from the real start and rounded up to a whole nanosecond.
	o.paced = o.now + (cost*int(o.per)+o.limit-1)/o.limit
	o.starts = append(o.starts, spent{o.now, cost})
}

// first returns the first time from now on at which is holds.
func (o *oracle) first(is func(*oracle) bool) (time.Time, bool) {
	later := *o
	for horizon := o.now + 3000; later.now < horizon; later.to(later.now + 1) {
		if is(&later) {
			return epoch.Add(time.Duration(later.now)), true
		}
	}
	return time.Time{}, false
}

// compare plays script on a gate and on its oracle, which must agree on every
// decision and on every time the gate names.
func compare(t *testing.T, script []byte) {
	next := func(below int) int {
		if len(script) == 0 {
			return 0
		}
		b := script[0]
		script = script[1:]
		return int(b) % below
	}
	s := setup{limit: 1 + next(9), per: time.Duration(1 + next(23))}
	switch next(3) {
	case 0:
		s.strategy = FixedWindow()
	case 1:
		s.strategy = SlidingWindow()
	case 2:
		s.strategy = TokenBucket(1 + next(9))
	}
	s.smooth = next(3) == 0
	s.spacing = time.Duration(max(0, next(20)-10))
	switch next(5) {
	case 0:
		s.quota = ManualQuota(next(12))
	case 1:
		s.quota = RefillQuota(1+next(9), 1+next(4), time.Duration(1+next(30)))
	case 2:
		s.quota = ResetQuota(1+next(9), time.Duration(1+next(30)))
	}
	gate, want := s.gate(t), newOracle(s)
	for step := 0; len(script) > 0 && step < 64; step++ {
		cost := 1 + next(gate.most)
		want.to(want.now + next(12))
		now := epoch.Add(time.Duration(want.now))
		if next(6) == 0 {
			limit := 1 + next(s.limit)
			gate.resize(now, limit)
			want.limit = limit
		}
		if want.restored() != isRestored(gate, now) {
			t.Fatalf("%+v\nstep %d at %d: restored is %v", s, step, want.now, !want.restored())
		}
		if at, known := want.first((*oracle).restored); !want.restored() {
			if got, ok := gate.restoredAt(now); ok != known || known && !got.Equal(at) {
				t.Fatalf("%+v\nstep %d at %d: restored at %v (%v), want %v (%v)", s, step, want.now, got, ok, at, known)
			}
		}
		if got := gate.left(now); got != want.left() {
			t.Fatalf("%+v\nstep %d at %d: %d credits left, want %d", s, step, want.now, got, want.left())
		}
		got := gate.check(now, cost)
		at, known := want.first(func(o *oracle) bool { return o.allows(cost) })
		ready := known && at.Equal(now)
		if got.ready != ready || !ready && !got.at.Equal(at) {
			t.Fatalf("%+v\nstep %d at %d, cost %d: %+v, want a start at %v (%v)", s, step, want.now, cost, got, at, known)
		}
		// Nobody may prove that a job is late if a raise could still save it.
		raised := *want
		raised.limit = s.limit
		if first, known := raised.first(func(o *oracle) bool { return o.allows(cost) }); known && first.Before(at) {
			at = first
		}
		if bound := gate.earliest(now, cost); known && bound.After(at) {
			t.Fatalf("%+v\nstep %d, cost %d: claims no start before %v, but %v is possible", s, step, cost, bound, at)
		}
		if ready {
			gate.take(now, cost)
			want.start(cost)
		}
	}
}

func isRestored(gate *credits, now time.Time) bool {
	at, ok := gate.restoredAt(now)
	return ok && !at.After(now)
}

// TC-001, TC-002, TC-003, TC-011, TC-012, TC-013: each strategy, the spacing
// and each quota admit exactly what their definition allows, at the first
// possible nanosecond.
func FuzzGateAgreesWithItsDefinition(f *testing.F) {
	for seed := range uint64(30) {
		f.Add(noise(seed))
	}
	f.Fuzz(compare)
}

// The same comparison on many scripts in an ordinary test run.
func TestGateAgreesWithItsDefinition(t *testing.T) {
	for seed := range uint64(1000) {
		compare(t, noise(seed))
	}
}

// noise returns reproducible bytes (SplitMix64).
func noise(seed uint64) []byte {
	script := make([]byte, 0, 96)
	for len(script) < 96 {
		seed += 0x9e3779b97f4a7c15
		z := (seed ^ seed>>30) * 0xbf58476d1ce4e5b9
		z = (z ^ z>>27) * 0x94d049bb133111eb
		z ^= z >> 31
		for range 8 {
			script, z = append(script, byte(z)), z>>8
		}
	}
	return script
}

func times(a, b int64) *big.Int { return new(big.Int).Mul(big.NewInt(a), big.NewInt(b)) }

// A token bucket is exact for every limit, period and capacity an int can
// hold: nothing overflows and no rounding adds up.
func FuzzBucketIsExactAtEverySize(f *testing.F) {
	f.Add(int64(math.MaxInt64), int64(math.MaxInt64), int64(math.MaxInt64), int64(1), int64(math.MaxInt64), int64(7))
	f.Add(int64(1), int64(math.MaxInt64), int64(1), int64(1), int64(5), int64(9))
	f.Add(int64(math.MaxInt64), int64(1), int64(3), int64(2), int64(5), int64(9))
	f.Add(int64(3), int64(time.Second), int64(2), int64(2), int64(333_333_333), int64(333_333_334))
	f.Fuzz(func(t *testing.T, limit, per, capacity, cost, first, second int64) {
		positive := func(n int64) int64 { return max(1, n&math.MaxInt64) }
		limit, per, capacity = positive(limit), positive(per), positive(capacity)
		cost = min(positive(cost), capacity)
		gate := setup{limit: int(limit), per: time.Duration(per), strategy: TokenBucket(int(capacity))}.gate(t)

		// The level in 1/per credits.
		full, need := times(capacity, per), times(cost, per)
		grow := func(level *big.Int, dt time.Duration) *big.Int {
			level = new(big.Int).Add(level, times(int64(dt), limit))
			if level.Cmp(full) > 0 {
				return full
			}
			return level
		}
		level, now := full, epoch
		for _, dt := range []time.Duration{0, 0, time.Duration(positive(first) / 2), time.Duration(positive(second) / 2), 1} {
			now, level = now.Add(dt), grow(level, dt)
			got := gate.check(now, int(cost))
			if ready := level.Cmp(need) >= 0; got.ready != ready {
				t.Fatalf("limit %d per %d, capacity %d, cost %d after %v: ready %v", limit, per, capacity, cost, now.Sub(epoch), got.ready)
			}
			if got.ready {
				gate.take(now, int(cost))
				level = new(big.Int).Sub(level, need)
				continue
			}
			wait := got.at.Sub(now)
			if wait == math.MaxInt64 {
				continue // centuries: saturated
			}
			if grow(level, wait).Cmp(need) < 0 || grow(level, wait-1).Cmp(need) >= 0 {
				t.Fatalf("limit %d per %d, capacity %d, cost %d: %v is not the first possible wait", limit, per, capacity, cost, wait)
			}
		}
	})
}

// backlog starts cost-1 jobs as early as the gate lets it and returns when
// each one started, counted from the gate's creation.
func backlog(gate *credits, jobs int) []time.Duration {
	starts := make([]time.Duration, 0, jobs)
	for now := epoch; len(starts) < jobs; {
		if answer := gate.check(now, 1); !answer.ready {
			now = answer.at
			continue
		}
		gate.take(now, 1)
		starts = append(starts, now.Sub(epoch))
	}
	return starts
}

// A third of a second is no whole number of nanoseconds. Each start of a bucket
// is rounded up by itself, also the last of many.
func TestRoundingDoesNotAddUpInABucket(t *testing.T) {
	gate := setup{limit: 3, per: time.Second, strategy: TokenBucket(2)}.gate(t)
	for i, got := range backlog(gate, 300_000) {
		waits := int64(max(0, i-1)) // the first two do not wait
		if want := (waits*int64(time.Second) + 2) / 3; int64(got) != want {
			t.Fatalf("start %d after %d ns, want %d", i, got, want)
		}
	}
}

// A smooth pace counts from the real start of the job before, in whole
// nanoseconds and never early.
func TestSmoothPaceCountsFromTheRealStart(t *testing.T) {
	for _, test := range []struct {
		limit int
		want  []time.Duration
	}{
		{3, []time.Duration{0, 333_333_334, 666_666_668, 1_000_000_002}},
		{3_000_000_000, []time.Duration{0, 1, 2, 3}},
	} {
		gate := setup{limit: test.limit, per: time.Second, strategy: FixedWindow(), smooth: true}.gate(t)
		if got := backlog(gate, len(test.want)); !slices.Equal(got, test.want) {
			t.Errorf("%d a second: started at %d, want %d", test.limit, got, test.want)
		}
	}
}

// A new limit counts from the next start on. The distance that the last start
// has earned already stays.
func TestSmoothPaceUnderANewLimit(t *testing.T) {
	gate := setup{limit: 10, per: time.Second, strategy: TokenBucket(9), smooth: true}.gate(t)
	gate.take(epoch, 1)
	gate.resize(epoch, 5)
	first := epoch.Add(100 * time.Millisecond)
	if got := gate.check(epoch, 1); !got.at.Equal(first) {
		t.Errorf("%+v right after the change, want %v", got, first)
	}
	gate.take(first, 1)
	if got, want := gate.check(first, 1), first.Add(200*time.Millisecond); !got.at.Equal(want) {
		t.Errorf("%+v after a start at the new limit, want %v", got, want)
	}
}

// A late start moves the schedule. The starts missed meanwhile are not made up
// for.
func TestSmoothPaceNeverCatchesUp(t *testing.T) {
	gate := setup{limit: 10, per: time.Second, strategy: SlidingWindow(), smooth: true}.gate(t)
	gate.take(epoch, 2)
	late := epoch.Add(time.Minute)
	if !gate.check(late, 1).ready {
		t.Fatal("not ready after a minute")
	}
	gate.take(late, 1)
	if got := gate.check(late, 1); got.ready || !got.at.Equal(late.Add(100*time.Millisecond)) {
		t.Errorf("after a late start: %+v, want the next one 100ms later", got)
	}
}

func TestLimitsHoldExactlyAtTheWindowBoundary(t *testing.T) {
	const per = time.Second
	for _, strategy := range []ThroughputStrategy{FixedWindow(), SlidingWindow()} {
		gate := setup{limit: 2, per: per, strategy: strategy}.gate(t)
		gate.take(epoch, 2)
		if got := gate.check(epoch.Add(per-1), 1); got.ready || !got.at.Equal(epoch.Add(per)) {
			t.Errorf("%v: a nanosecond before the boundary: %+v", strategy.kind, got)
		}
		if got := gate.check(epoch.Add(per), 2); !got.ready {
			t.Errorf("%v: at the boundary: %+v", strategy.kind, got)
		}
	}
}

// A clock must not go backwards. One that does neither grants credits twice nor
// stops the controller until it has caught up.
func TestClockThatStepsBackwards(t *testing.T) {
	for _, strategy := range []ThroughputStrategy{FixedWindow(), SlidingWindow(), TokenBucket(2)} {
		gate := setup{limit: 2, per: time.Second, strategy: strategy, smooth: true, quota: RefillQuota(2, 2, time.Second)}.gate(t)
		gate.take(epoch.Add(time.Hour), 2)
		got := gate.check(epoch, 2)
		if got.ready || !got.at.Equal(epoch.Add(time.Second)) {
			t.Fatalf("%v: %+v an hour back, want a start in a second", strategy.kind, got)
		}
		if !gate.check(got.at, 2).ready {
			t.Errorf("%v: not ready at the promised time", strategy.kind)
		}
	}
}

// A test clock may start at the zero time and jump to the present, which is
// more than a time.Duration can hold.
func TestClockThatLeapsOverCenturies(t *testing.T) {
	for _, strategy := range []ThroughputStrategy{FixedWindow(), SlidingWindow(), TokenBucket(2)} {
		gate, err := newThroughputGate(2, time.Second, strategy, &config{quota: ResetQuota(2, time.Second)}, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		gate.take(time.Time{}, 2)
		if !gate.check(epoch, 2).ready {
			t.Fatalf("%v: the credits are not back", strategy.kind)
		}
		gate.take(epoch, 2)
		if got := gate.check(epoch, 2); got.ready || !got.at.After(epoch) || got.at.Sub(epoch) > time.Second {
			t.Errorf("%v: %+v after spending everything", strategy.kind, got)
		}
	}
}

func TestExtremeLimitsAndPeriods(t *testing.T) {
	for _, strategy := range []ThroughputStrategy{FixedWindow(), SlidingWindow(), TokenBucket(math.MaxInt)} {
		for _, limit := range []int{1, math.MaxInt} {
			for _, per := range []time.Duration{1, math.MaxInt64} {
				s := setup{
					limit: limit, per: per, strategy: strategy, smooth: true, spacing: per,
					quota: RefillQuota(math.MaxInt, math.MaxInt, per),
				}
				gate := s.gate(t)
				if !gate.check(epoch, gate.most).ready {
					t.Fatalf("%+v: cost %d does not fit an untouched gate", s, gate.most)
				}
				gate.take(epoch, gate.most)
				if got := gate.check(epoch, gate.most); got.ready || !got.at.After(epoch) {
					t.Errorf("%+v: %+v right after spending everything", s, got)
				}
			}
		}
	}
}

// The log of a busy sliding window stays small. What it forgets makes a later
// start at most 1/1024 of the period late, and never early.
func TestSlidingWindowRemembersABoundedNumberOfStarts(t *testing.T) {
	const limit, per = 100_000, time.Second
	gate := setup{limit: limit, per: per, strategy: SlidingWindow()}.gate(t)
	window := gate.meter.(*slidingWindow) //nolint:forcetypeassert // it was just configured
	starts := make([]time.Time, 0, 3*limit)
	longest := 0
	for now := epoch; len(starts) < cap(starts); {
		if answer := gate.check(now, 1); !answer.ready {
			exact := starts[len(starts)-limit].Add(per)
			if late := answer.at.Sub(exact); late < 0 || late > per/1024 {
				t.Fatalf("start %d is %v later than the exact rule", len(starts), late)
			}
			now = answer.at
			continue
		}
		gate.take(now, 1)
		starts = append(starts, now)
		longest = max(longest, len(window.log))
		now = now.Add(7 * time.Microsecond)
	}
	if longest > 2*1024+2 {
		t.Errorf("the log grew to %d entries", longest)
	}
	for i := limit; i < len(starts); i++ {
		if starts[i].Sub(starts[i-limit]) < per {
			t.Fatalf("more than %d starts within %v", limit, per)
		}
	}
}

func TestACloneIsIndependent(t *testing.T) {
	for _, strategy := range []ThroughputStrategy{FixedWindow(), SlidingWindow(), TokenBucket(3)} {
		for _, quota := range []Quota{{}, ManualQuota(3)} {
			gate := setup{limit: 3, per: time.Second, strategy: strategy, quota: quota}.gate(t)
			gate.take(epoch, 1)
			clone := gate.clone()
			clone.take(epoch, 2)
			if gate.left(epoch) != 2 || clone.left(epoch) != 0 {
				t.Errorf("%v: %d and %d credits left, want 2 and 0", strategy.kind, gate.left(epoch), clone.left(epoch))
			}
			// The same instant must not change the original's log either.
			gate.take(epoch, 1)
			if got := gate.check(epoch, 1); !got.ready {
				t.Errorf("%v: %+v with a credit left", strategy.kind, got)
			}
		}
	}
}

// A manual quota has no rhythm, so what was taken from it never comes back.
func TestRestoredAtWithAManualQuota(t *testing.T) {
	gate := setup{limit: 3, per: time.Second, strategy: FixedWindow(), quota: ManualQuota(5)}.gate(t)
	if !isRestored(gate, epoch) {
		t.Error("an untouched gate is not restored")
	}
	gate.take(epoch, 1)
	if at, ok := gate.restoredAt(epoch.Add(time.Hour)); ok {
		t.Errorf("restored at %v, want never", at)
	}
}

// TC-004: a gate names the setting it refuses, and a missing strategy is one.
func TestGateRefusesInvalidRates(t *testing.T) {
	for _, test := range []struct {
		setting string
		setup
	}{
		{"limit", setup{limit: 0, per: 1, strategy: FixedWindow()}},
		{"limit", setup{limit: -1, per: 1, strategy: FixedWindow()}},
		{"per", setup{limit: 1, per: 0, strategy: FixedWindow()}},
		{"per", setup{limit: 1, per: -1, strategy: FixedWindow()}},
		{"strategy", setup{limit: 1, per: 1}},
		{"strategy", setup{limit: 1, per: 1, strategy: TokenBucket(0)}},
	} {
		_, err := newThroughputGate(test.limit, test.per, test.strategy, &config{}, epoch)
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), test.setting+": ") {
			t.Errorf("%+v: got %v, want a refusal of %s", test.setup, err, test.setting)
		}
	}
}

// AC-017, AC-026: a new limit changes what is earned from now on. A bucket
// keeps its tokens and its capacity, and a quota keeps its balance.
func TestResizeMintsNothing(t *testing.T) {
	gate := setup{limit: 10, per: time.Second, strategy: TokenBucket(5), quota: ManualQuota(7)}.gate(t)
	gate.resize(epoch, 2)
	gate.take(epoch, 5)
	later := epoch.Add(time.Second)
	gate.resize(later, 10)
	if got := gate.left(later); got != 2 {
		t.Errorf("%d credits after a second at the lower limit, want 2", got)
	}
	if got := gate.left(later.Add(time.Hour)); got != 2 || gate.quota.stored != 2 {
		t.Errorf("%d credits after an hour, with a quota balance of 2", got)
	}
}

// What a policy hears about the use of a rate.
func TestInUse(t *testing.T) {
	for name, test := range map[string]struct {
		setup
		spend int
		at    time.Duration
		front int // cost of the first queued job, or zero
		want  int
	}{
		"unused":                        {setup{limit: 10, per: time.Second, strategy: SlidingWindow()}, 0, 0, 0, 0},
		"partly used":                   {setup{limit: 10, per: time.Second, strategy: SlidingWindow()}, 4, 0, 0, 4},
		"too little left for the next":  {setup{limit: 10, per: time.Second, strategy: SlidingWindow()}, 7, 0, 4, 10},
		"enough left for the next":      {setup{limit: 10, per: time.Second, strategy: SlidingWindow()}, 7, 0, 3, 7},
		"the pace holds the next back":  {setup{limit: 10, per: time.Second, strategy: TokenBucket(9), smooth: true}, 1, 0, 1, 10},
		"a distance is not the rate":    {setup{limit: 10, per: time.Second, strategy: SlidingWindow(), spacing: time.Hour}, 1, 0, 1, 1},
		"an empty quota is not either":  {setup{limit: 10, per: time.Second, strategy: SlidingWindow(), quota: ManualQuota(1)}, 1, 0, 1, 1},
		"fixed window, as it goes on":   {setup{limit: 10, per: time.Second, strategy: FixedWindow()}, 6, 0, 0, 6},
		"fixed window, in the next one": {setup{limit: 10, per: time.Second, strategy: FixedWindow()}, 6, time.Second, 0, 6},
		"fixed window, after an idle one": {
			setup{limit: 10, per: time.Second, strategy: FixedWindow()}, 6, 2 * time.Second, 0, 0,
		},
		"half a bucket": {setup{limit: 10, per: time.Second, strategy: TokenBucket(4)}, 2, 0, 0, 5},
	} {
		gate := test.gate(t)
		if test.spend > 0 {
			gate.take(epoch, test.spend)
		}
		if got := gate.inUse(epoch.Add(test.at), test.front); got != test.want {
			t.Errorf("%s: %d in use, want %d", name, got, test.want)
		}
	}
}
