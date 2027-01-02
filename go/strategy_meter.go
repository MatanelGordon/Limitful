package limitful

import (
	"math"
	"math/bits"
	"slices"
	"time"
)

// meter counts spent credits under one [ThroughputStrategy]. All its numbers
// are integers, so it is exact to the nanosecond at every limit and period. It
// never sees time go backwards.
type meter interface {
	// most returns the highest cost that can ever fit.
	most() int
	// fits returns when a job of this cost fits if nothing else starts. Any
	// time that is not after now means that it fits now.
	fits(now time.Time, cost int) time.Time
	// spend counts a job that fits, or that a scope has allowed.
	spend(now time.Time, cost int)
	// left returns the highest cost that fits now.
	left(now time.Time) int
	// use returns how much of the limit is in use, as a number of credits.
	use(now time.Time) int
	// resize changes the limit from now on. What is spent stays spent.
	resize(now time.Time, limit int)
	clone() meter
}

// meter returns a fresh meter for a valid strategy.
func (s ThroughputStrategy) meter(limit int, per time.Duration, now time.Time) meter {
	switch s.kind {
	case FixedWindowKind:
		return &fixedWindow{limit: limit, per: per, start: now}
	case SlidingWindowKind:
		return &slidingWindow{limit: limit, per: per}
	default:
		return &tokenBucket{limit: limit, per: per, capacity: s.capacity, tokens: s.capacity, at: now}
	}
}

type fixedWindow struct {
	limit int
	per   time.Duration
	start time.Time // of the current window
	used  int       // in the current window
	last  int       // used in the window before
}

func (w *fixedWindow) most() int    { return w.limit }
func (w *fixedWindow) clone() meter { c := *w; return &c }

// roll moves to the window that contains now.
func (w *fixedWindow) roll(now time.Time) {
	// Sub stops at 292 years, so a greater leap takes more than one round.
	for past := now.Sub(w.start); past >= w.per; past = now.Sub(w.start) {
		w.last = 0
		if past-w.per < w.per {
			w.last = w.used
		}
		w.start = w.start.Add(past - past%w.per)
		w.used = 0
	}
}

// A cost above a limit that was lowered needs a window that is still empty.
func (w *fixedWindow) fits(now time.Time, cost int) time.Time {
	if w.roll(now); min(cost, w.limit) <= w.limit-w.used {
		return time.Time{}
	}
	return w.start.Add(w.per)
}

func (w *fixedWindow) spend(now time.Time, cost int) {
	w.roll(now)
	w.used += cost
}

func (w *fixedWindow) left(now time.Time) int {
	w.roll(now)
	return max(w.limit-w.used, 0)
}

// A new window starts at zero, which says nothing about the demand.
func (w *fixedWindow) use(now time.Time) int {
	w.roll(now)
	return max(w.used, w.last)
}

func (w *fixedWindow) resize(now time.Time, limit int) {
	w.roll(now)
	w.limit = limit
}

// slidingPrecision is the number of start times that a sliding window keeps
// exactly, and the number of steps a busier period is divided into.
const slidingPrecision = 1024

// slidingWindow logs every start of the last period. Starts at one instant
// share an entry. Once the log is long, so do starts within one step of the
// period: they count as if all had come at its end, which can only delay later
// jobs.
type slidingWindow struct {
	limit int
	per   time.Duration
	log   []logged // oldest first
	used  int      // sum of the log
}

type logged struct {
	at   time.Time
	cost int
}

func (w *slidingWindow) most() int { return w.limit }

func (w *slidingWindow) clone() meter {
	c := *w
	c.log = slices.Clone(w.log)
	return &c
}

// expire forgets the starts that are a whole period old.
func (w *slidingWindow) expire(now time.Time) {
	for len(w.log) > 0 && now.Sub(w.log[0].at) >= w.per {
		w.used -= w.log[0].cost
		w.log = w.log[1:]
	}
}

// A cost above a limit that was lowered needs an empty window.
func (w *slidingWindow) fits(now time.Time, cost int) time.Time {
	w.expire(now)
	cost = min(cost, w.limit)
	if last := len(w.log) - 1; cost == w.limit && last >= 0 {
		// It needs an empty window. Every group that goes idle asks for this.
		return w.log[last].at.Add(w.per)
	}
	free, freed := w.limit-w.used, 0 // entries that have to expire
	for ; cost > free && freed < len(w.log); freed++ {
		free += w.log[freed].cost
	}
	if freed == 0 {
		return time.Time{}
	}
	return w.log[freed-1].at.Add(w.per)
}

func (w *slidingWindow) spend(now time.Time, cost int) {
	w.expire(now)
	w.used += cost
	if len(w.log) == 0 {
		w.log = append(w.log, logged{now, cost})
		return
	}
	last := &w.log[len(w.log)-1]
	after := now.Sub(last.at) // negative while the last step goes on
	if after <= 0 {
		last.cost += cost
		return
	}
	if step := w.per / slidingPrecision; len(w.log) >= slidingPrecision && step > 0 {
		now = now.Add(step - 1 - (after-1)%step)
	}
	w.log = append(w.log, logged{now, cost})
}

func (w *slidingWindow) left(now time.Time) int {
	w.expire(now)
	return max(w.limit-w.used, 0)
}

func (w *slidingWindow) use(now time.Time) int {
	w.expire(now)
	return w.used
}

func (w *slidingWindow) resize(_ time.Time, limit int) { w.limit = limit }

// tokenBucket holds whole tokens and the part of the next one that has already
// been refilled, in units of 1/per.
type tokenBucket struct {
	limit    int
	per      time.Duration
	capacity int
	tokens   int
	part     uint64
	at       time.Time // of the last refill
}

func (b *tokenBucket) most() int    { return b.capacity }
func (b *tokenBucket) clone() meter { c := *b; return &c }

func (b *tokenBucket) refill(now time.Time) {
	past := now.Sub(b.at)
	if past <= 0 {
		return
	}
	b.at = now
	hi, lo := bits.Mul64(uint64(past), uint64(b.limit))
	lo, carry := bits.Add64(lo, b.part, 0)
	hi += carry
	missing, whole := uint64(b.capacity-b.tokens), uint64(math.MaxUint64)
	if per := uint64(b.per); hi < per {
		whole, b.part = bits.Div64(hi, lo, per)
	}
	if whole >= missing {
		b.tokens, b.part = b.capacity, 0
		return
	}
	b.tokens += int(whole)
}

func (b *tokenBucket) fits(now time.Time, cost int) time.Time {
	b.refill(now)
	if cost <= b.tokens {
		return time.Time{}
	}
	return now.Add(divideUp(cost-b.tokens, b.per, b.part, b.limit))
}

// A start that a scope has allowed may cost more than this bucket holds. It is
// never in debt, or an outage would stop the work.
func (b *tokenBucket) spend(now time.Time, cost int) {
	b.refill(now)
	b.tokens = max(b.tokens-cost, 0)
}

func (b *tokenBucket) left(now time.Time) int {
	b.refill(now)
	return b.tokens
}

// An empty bucket means that the whole rate is in use, and a full one that
// nothing is.
func (b *tokenBucket) use(now time.Time) int {
	b.refill(now)
	return int(float64(b.capacity-b.tokens) / float64(b.capacity) * float64(b.limit))
}

func (b *tokenBucket) resize(now time.Time, limit int) {
	b.refill(now)
	b.limit = limit
}

// divideUp returns (cost*per - less) / limit, rounded up to a whole nanosecond.
// less must not exceed the product. More than a Duration holds becomes its
// maximum.
func divideUp(cost int, per time.Duration, less uint64, limit int) time.Duration {
	hi, lo := bits.Mul64(uint64(cost), uint64(per))
	lo, borrow := bits.Sub64(lo, less, 0)
	hi -= borrow
	by := uint64(limit)
	if hi >= by {
		return math.MaxInt64
	}
	whole, rest := bits.Div64(hi, lo, by)
	if whole >= math.MaxInt64 {
		return math.MaxInt64
	}
	if rest > 0 {
		whole++
	}
	return time.Duration(whole)
}
