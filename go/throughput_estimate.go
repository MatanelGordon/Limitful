package limitful

import "time"

// maxForecast bounds the queued jobs that an answer plays through, because it
// holds the engine's lock meanwhile.
const maxForecast = 512

// CanStartNow reports whether a job with these options would start at once. It
// reserves nothing: the answer may be stale when it arrives, and two callers
// may both hear yes. With [WithSynchronization] it knows only this controller's
// side, and the scope may still deny the job.
func (c *ThroughputController) CanStartNow(job JobOptions) bool {
	if c.shared != nil {
		_, ok := c.engine.canStart(job)
		return ok
	}
	_, ok := c.forecast(job, true)
	return ok
}

// EstimatedStartAt returns when a job with these options would start if it were
// submitted now and nothing else changed: no job is submitted or cancelled, no
// quota adjusted, and the limit does not move. The estimate is computed from the
// rate and the jobs ahead, leaving out those that time out first. It reserves
// nothing. It ignores what could end the wait of the job itself, its Deadline
// and [WithQueueWaitTimeout], so that the caller can compare.
//
// It reports false when that time is unknown: a [ManualQuota] is used up, the
// queue is full, more than 512 jobs are ahead, the Cost is invalid, or the
// controller is closing. It always reports false with [WithSynchronization],
// because others spend from the same rate.
//
// A call plays through the start of every job ahead, and the controller neither
// takes in nor starts a job meanwhile. Behind hundreds of jobs that takes about
// 0.1 ms, many times as long as a submission, so do not ask for every request
// that is rejected under load.
func (c *ThroughputController) EstimatedStartAt(job JobOptions) (StartEstimate, bool) {
	if c.shared != nil {
		return StartEstimate{}, false
	}
	at, ok := c.forecast(job, false)
	if !ok {
		return StartEstimate{}, false
	}
	return StartEstimate{At: at, Kind: EstimateComputed}, true
}

// forecast returns when job would start if it were submitted now. With atOnce
// it reports false as soon as that is not now.
func (c *ThroughputController) forecast(job JobOptions, atOnce bool) (time.Time, bool) {
	cost, err := c.credits.price(job.Cost)
	if err != nil {
		return time.Time{}, false
	}
	e := c.engine
	e.Lock()
	defer e.Unlock()
	now := e.clock.Now()
	if e.closing || e.queue.len >= e.config.maxQueued ||
		atOnce && !job.Deadline.IsZero() && now.After(job.Deadline) {
		return time.Time{}, false
	}
	gate, at := c.credits, now
	if e.queue.len > 0 && !atOnce {
		gate = gate.clone()
	}
	line := newQueueWalk(&e.queue, bandOf(job.Priority))
	for range maxForecast + 1 {
		ahead := line.next()
		if ahead == nil {
			start, ok := startOf(gate, at, cost)
			return start, ok && (!atOnce || !start.After(now))
		}
		if atOnce {
			// The one that is ahead would have started if it could.
			return time.Time{}, false
		}
		start, ok := startOf(gate, at, ahead.cost)
		if expires := ahead.expires; !expires.IsZero() && (!ok || start.After(expires)) {
			// It holds the queue up until it times out. Counted from now, because
			// a caller's Deadline may have no monotonic reading.
			at = later(at, now.Add(expires.Sub(now)))
			continue
		}
		if !ok {
			return time.Time{}, false
		}
		at = start
		gate.take(at, ahead.cost)
		line.countStart()
	}
	return time.Time{}, false
}

// startOf returns when a job at the front may start, from now on.
func startOf(gate *credits, now time.Time, cost int) (time.Time, bool) {
	answer := gate.check(now, cost)
	if answer.ready {
		return now, true
	}
	return answer.at, !answer.at.IsZero()
}

// queueWalk visits queued jobs in the order in which they will start, without
// changing the queue, until a new job of some band would have its turn.
type queueWalk struct {
	heads  [frontBand + 1]*job
	band   int // of the new job
	starts int
}

func newQueueWalk(queue *jobQueue, band int) *queueWalk {
	w := &queueWalk{band: band, starts: queue.starts}
	if queue.len == 0 {
		return w
	}
	for i := range queue.bands {
		w.heads[i] = queue.bands[i].first
	}
	return w
}

// countStart records that the job next returned has started.
func (w *queueWalk) countStart() { w.starts = (w.starts + 1) % fairStartInterval }

// next returns the next queued job, or nil when it is the new job's turn.
func (w *queueWalk) next() *job {
	var chosen *job
	if w.starts == fairStartInterval-1 {
		for _, j := range w.heads {
			if j != nil && (chosen == nil || j.place < chosen.place) {
				chosen = j
			}
		}
	} else {
		for band := len(w.heads) - 1; band >= w.band && chosen == nil; band-- {
			chosen = w.heads[band]
		}
	}
	if chosen != nil {
		w.heads[chosen.band] = chosen.next
	}
	return chosen
}
