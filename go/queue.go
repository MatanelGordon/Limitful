package limitful

// jobList is a first-in first-out list of jobs. A job is in at most one list,
// so adding and removing it costs no allocation and no search.
type jobList struct {
	first, last *job
	len         int
}

// insert puts j at the place it had among the jobs of the list, which are in
// order of their places.
func (l *jobList) insert(j *job) {
	next := l.first
	for next != nil && next.place < j.place {
		next = next.next
	}
	if next == nil {
		l.add(j)
		return
	}
	j.prev, j.next = next.prev, next
	if next.prev == nil {
		l.first = j
	} else {
		next.prev.next = j
	}
	next.prev = j
	l.len++
}

func (l *jobList) add(j *job) {
	j.prev, j.next = l.last, nil
	if l.last == nil {
		l.first = j
	} else {
		l.last.next = j
	}
	l.last = j
	l.len++
}

// remove takes j, which must be in the list, out of it.
func (l *jobList) remove(j *job) {
	if j.prev == nil {
		l.first = j.next
	} else {
		j.prev.next = j.next
	}
	if j.next == nil {
		l.last = j.prev
	} else {
		j.next.prev = j.prev
	}
	j.prev, j.next = nil, nil
	l.len--
}

const (
	minPriority = -5
	maxPriority = 5
	// frontBand is above every priority. It holds retries that go ahead of new
	// work; see goesFirst.
	frontBand = maxPriority - minPriority + 1
	// fairStartInterval makes every eighth start the oldest queued job's.
	fairStartInterval = 8
)

// bandOf returns the band of a priority. Values outside the range count as the
// nearest bound.
func bandOf(priority int) int {
	return min(max(priority, minPriority), maxPriority) - minPriority
}

// jobQueue decides which admitted job starts next: the first of the highest
// band, and every eighth time the oldest of all.
type jobQueue struct {
	// bands is made for the first job: most groups of many never queue one.
	bands    *[frontBand + 1]jobList
	claiming jobList // jobs that a scope is asked about, which next skips
	len      int     // of all lists
	cost     int
	// starts counts jobs started from the queue since the last one that was
	// chosen for its age.
	starts int
}

func (q *jobQueue) add(j *job) {
	if q.bands == nil {
		q.bands = new([frontBand + 1]jobList)
	}
	q.bands[j.band].add(j)
	q.len++
	q.cost += j.cost
}

func (q *jobQueue) remove(j *job) {
	if j.state == jobClaiming {
		q.claiming.remove(j)
	} else {
		q.bands[j.band].remove(j)
	}
	q.len--
	q.cost -= j.cost
}

// setAside takes j out of its band until putBack or remove. It keeps its room.
func (q *jobQueue) setAside(j *job) {
	q.bands[j.band].remove(j)
	q.claiming.add(j)
}

// putBack returns a job that was set aside to its place.
func (q *jobQueue) putBack(j *job) {
	q.claiming.remove(j)
	q.bands[j.band].insert(j)
}

// next returns the job that starts next, or nil. It stays queued: until
// countStart is called the answer changes only with the content of the queue.
func (q *jobQueue) next() *job {
	if q.len == 0 {
		return nil
	}
	if q.starts == fairStartInterval-1 {
		return q.oldest()
	}
	for band := len(q.bands) - 1; band >= 0; band-- {
		if j := q.bands[band].first; j != nil {
			return j
		}
	}
	return nil
}

// countStart records that the job next returned has started.
func (q *jobQueue) countStart() { q.starts = (q.starts + 1) % fairStartInterval }

// uncountStart takes one countStart back, because the job did not start.
func (q *jobQueue) uncountStart() {
	q.starts = (q.starts + fairStartInterval - 1) % fairStartInterval
}

func (q *jobQueue) oldest() *job {
	if q.len == 0 {
		return nil
	}
	var oldest *job
	for i := range q.bands {
		if j := q.bands[i].first; j != nil && (oldest == nil || j.place < oldest.place) {
			oldest = j
		}
	}
	return oldest
}
