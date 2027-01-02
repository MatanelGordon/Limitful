package limitful_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// groupModel submits to random groups of a controller, cancels, lets time pass
// and closes in the order that a script says, and checks every limit from
// inside the running functions.
type groupModel struct {
	t      *testing.T
	gate   func(key string) *limitful.GroupGate
	close  func(limitful.ShutdownMode)
	check  func(quiet bool) // of the snapshot; quiet means that nothing can move
	limits map[string]int   // of each key
	global int              // or zero
	rated  string           // the key of a throughput group, or empty

	groups map[string]*meter
	all    meter
	mu     sync.Mutex
	trials map[string]*trial
	keys   map[string]string // of each trial
	starts []time.Time       // of rated
}

// A rated group starts two jobs in every ratedPeriod, which is longer than most
// times to live.
const ratedPeriod = 10 * time.Millisecond

func newGroupModel(t *testing.T, limits map[string]int, global int) *groupModel {
	m := &groupModel{t: t, limits: limits, global: global, groups: map[string]*meter{}, trials: map[string]*trial{}, keys: map[string]string{}}
	for key := range limits {
		m.groups[key] = &meter{}
	}
	return m
}

func (m *groupModel) observe(e limitful.Event) {
	if e.Kind != limitful.ItemComplete {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	job := m.trials[e.JobID]
	if job.returned.Load() != 0 {
		m.t.Errorf("%s: announced after its caller was released", e.JobID)
	}
	job.announced.Add(1)
}

// run submits one job and returns when its caller is released.
func (m *groupModel) run(ctx context.Context, cancel context.CancelFunc, key string, job limitful.JobOptions, work func(context.Context)) *trial {
	tr := &trial{cancel: cancel}
	m.mu.Lock()
	job.ID = strconv.Itoa(len(m.trials))
	m.trials[job.ID], m.keys[job.ID] = tr, key
	m.mu.Unlock()
	go func() {
		tr.err = m.gate(key).DoWith(ctx, job, func(ctx context.Context) error {
			tr.ran.Add(1)
			if key == m.rated {
				m.mu.Lock()
				m.starts = append(m.starts, time.Now())
				m.mu.Unlock()
			}
			m.all.during(func() { m.groups[key].during(func() { work(ctx) }) })
			return nil
		})
		tr.returned.Add(1)
	}()
	return tr
}

// finish checks every trial after the shutdown.
func (m *groupModel) finish() {
	if running, peak, _ := m.all.read(); running != 0 || m.global > 0 && peak > m.global {
		m.t.Errorf("%d still running, peak %d of %d", running, peak, m.global)
	}
	for key, group := range m.groups {
		if running, peak, _ := group.read(); running != 0 || key != m.rated && peak > m.limits[key] {
			m.t.Errorf("group %s: %d still running, peak %d of %d", key, running, peak, m.limits[key])
		}
	}
	for i := 2; i < len(m.starts); i++ {
		if distance := m.starts[i].Sub(m.starts[i-2]); distance < ratedPeriod {
			m.t.Errorf("group %s: a third start %v after the first", m.rated, distance)
		}
	}
	for id, tr := range m.trials {
		tr.cancel()
		if tr.returned.Load() != 1 || tr.announced.Load() != 1 {
			m.t.Errorf("%s: %d outcomes, %d announcements", id, tr.returned.Load(), tr.announced.Load())
			continue
		}
		if ran := tr.ran.Load(); ran != callsFor(tr.err) {
			m.t.Errorf("%s: ran %d times, outcome %v", id, ran, tr.err)
		}
	}
}

// static makes m a model of a GroupedRateController.
func (m *groupModel) static(groupOptions []limitful.GroupOption, options []limitful.GlobalOption) {
	var groups []limitful.Group[string]
	for key, limit := range m.limits {
		groups = append(groups, limitful.NewGroup(key, limit, input(key), groupOptions...))
	}
	grouped := []limitful.GroupedOption{limitful.WithObserver(m.observe)}
	for _, o := range options {
		grouped = append(grouped, o)
	}
	c := newGrouped(m.t, groups, grouped...)
	m.gate, m.close = c.For, c.Close
	m.check = func(quiet bool) {
		s := c.Snapshot()
		var sum limitful.QueueSnapshot
		full := m.global > 0 && s.InFlight >= m.global
		for key, group := range s.Groups {
			sum.InFlight += group.InFlight
			sum.Queued += group.Queued
			sum.Waiting += group.Waiting
			sum.QueuedCost += group.QueuedCost
			if group.InFlight > m.limits[key] {
				m.t.Errorf("group %s: %d in flight", key, group.InFlight)
			}
			if quiet && group.Queued > 0 && group.InFlight < m.limits[key] && !full {
				m.t.Errorf("group %s sleeps although it could run: %+v", key, s)
			}
		}
		if sum != s.QueueSnapshot || m.global > 0 && s.InFlight > m.global {
			m.t.Errorf("unexpected totals: %+v", s)
		}
	}
}

// dynamic makes m a model of a DynamicGroupController with room for maxGroups.
func (m *groupModel) dynamic(groupOptions []limitful.RateOption, options []limitful.GlobalOption, queued int, timeToLive time.Duration, maxGroups int) {
	all := []limitful.DynamicOption{limitful.WithObserver(m.observe)}
	for _, o := range options {
		all = append(all, o)
	}
	c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(key string) limitful.GroupConfig {
		if key == m.rated {
			return limitful.ThroughputGroup(2, ratedPeriod, limitful.SlidingWindow(), limitful.MaxQueued(queued))
		}
		return limitful.ConcurrencyGroup(m.limits[key], limitful.MaxQueued(queued), groupOptions...)
	}, timeToLive, maxGroups, all...)
	if err != nil {
		m.t.Fatal(err)
	}
	m.gate, m.close = c.For, c.Close
	m.check = func(quiet bool) {
		s := c.Snapshot()
		if s.ActiveGroups > maxGroups || m.global > 0 && s.InFlight > m.global {
			m.t.Errorf("out of bounds: %+v", s)
		}
		if quiet && (m.global == 0 || s.InFlight < m.global) {
			m.checkAwake()
		}
	}
}

// checkAwake looks for jobs that wait although their group has a free slot. The
// ceiling has room and nothing can move.
func (m *groupModel) checkAwake() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, tr := range m.trials {
		key := m.keys[id]
		if key == m.rated || tr.ran.Load() > 0 || tr.returned.Load() > 0 {
			continue
		}
		if running, _, _ := m.groups[key].read(); running < m.limits[key] {
			m.t.Errorf("%s: group %s sleeps although it could run", id, key)
		}
	}
}

// playGroups interprets script in virtual time.
func playGroups(t *testing.T, script []byte) {
	synctest.Test(t, func(t *testing.T) {
		next := func() int {
			if len(script) == 0 {
				return 0
			}
			b := script[0]
			script = script[1:]
			return int(b)
		}
		limits := map[string]int{}
		keys := []string{"a", "b", "c", "d", "e"}[:2+next()%4]
		for _, key := range keys {
			limits[key] = 1 + next()%3
		}
		setup, queued := next(), 1+next()%5
		var common []limitful.ExecutionOption
		if setup&1 != 0 {
			common = append(common, limitful.WithExecutionTimeout(time.Duration(1+next()%20)*time.Millisecond))
		}
		var queue []limitful.QueueOption
		if setup&2 != 0 {
			queue = append(queue, limitful.WithQueueWaitTimeout(time.Duration(1+next()%20)*time.Millisecond))
		}
		if setup&4 != 0 {
			queue = append(queue, limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1+next()%3))
		}
		var owner []limitful.GlobalOption
		global := 0
		if setup&24 != 0 { // mostly
			global = 1 + next()%4
			owner = append(owner, limitful.WithGlobalConcurrency(global))
		}
		if setup&32 != 0 {
			owner = append(owner, limitful.WithGracefulShutdownPeriod(time.Duration(1+next()%20)*time.Millisecond))
		}
		m := newGroupModel(t, limits, global)
		if setup&64 != 0 {
			options := []limitful.GroupOption{limitful.MaxQueued(queued)}
			for _, o := range common {
				options = append(options, o)
			}
			for _, o := range queue {
				options = append(options, o)
			}
			m.static(options, owner)
		} else {
			var options []limitful.RateOption
			for _, o := range common {
				options = append(options, o)
			}
			for _, o := range queue {
				options = append(options, o)
			}
			if setup&128 != 0 {
				m.rated = keys[0]
			}
			m.dynamic(options, owner, queued, time.Duration(1+next()%10)*time.Millisecond, 1+next()%len(keys))
		}

		var trials []*trial
		mode := limitful.Drain
		for steps := 0; len(script) > 0 && steps < 500; steps++ {
			switch op := next(); op % 8 {
			case 0, 1, 2, 3: // submit
				arg := next()
				job := limitful.JobOptions{Priority: op/8%11 - 5}
				if arg&1 != 0 {
					job.Deadline = time.Now().Add(time.Duration(arg/8) * time.Millisecond)
				}
				spend := time.Duration(arg%16) * time.Millisecond
				ctx, cancel := context.WithCancel(context.Background())
				trials = append(trials, m.run(ctx, cancel, keys[next()%len(keys)], job, func(ctx context.Context) {
					select {
					case <-time.After(spend):
					case <-ctx.Done():
						if arg&2 != 0 { // stubborn
							elapse(spend)
						}
					}
				}))
			case 4, 5: // cancel
				if len(trials) > 0 {
					trials[next()%len(trials)].cancel()
				}
			case 6: // let time pass
				elapse(time.Duration(next()%10) * time.Millisecond)
			case 7: // rarely, begin to close
				if op > 224 {
					mode = limitful.ShutdownMode(next() % 2)
					go m.close(mode)
				}
			}
			quiet := next()%2 == 0
			if quiet {
				synctest.Wait()
			}
			m.check(quiet)
		}
		m.close(mode)
		synctest.Wait()
		m.finish()
	})
}

// FuzzGroups is the model test of both grouping controllers. `go test` runs the
// seeds; `go test -fuzz FuzzGroups` searches for more.
//
// GRC-001, GRC-002, DGC-011, DGC-017, DGC-018, INV-2: whatever happens in
// whatever order, no group and not all groups together run more jobs than they
// may, no key starts faster than its rate, also when its group was evicted in
// between, no group sleeps while it could run, and every job has one outcome
// that says truly whether it ran.
func FuzzGroups(f *testing.F) {
	random := rand.New(rand.NewPCG(3, 4))
	for range 400 {
		script := make([]byte, 40+random.IntN(400))
		for i := range script {
			script[i] = byte(random.Uint32())
		}
		f.Add(script)
	}
	f.Fuzz(playGroups)
}

// The same limits with real goroutines racing each other on real time, and a
// time to live so short that groups come and go all the time.
func TestGroupsUnderContention(t *testing.T) {
	m := newGroupModel(t, map[string]int{"a": 1, "b": 2, "c": 1, "d": 2, "e": 1}, 3)
	keys := []string{"a", "b", "c", "d", "e"}
	m.dynamic(nil, []limitful.GlobalOption{limitful.WithGlobalConcurrency(3)}, 8, time.Nanosecond, 3)
	var callers sync.WaitGroup
	var launched, refused atomic.Int64
	for caller := range 16 {
		callers.Go(func() {
			random := rand.New(rand.NewPCG(5, uint64(caller)))
			for range 500 {
				ctx, cancel := context.WithCancel(t.Context())
				if random.IntN(4) == 0 {
					time.AfterFunc(time.Duration(random.IntN(50))*time.Microsecond, cancel)
				}
				key := keys[random.IntN(len(keys))]
				id := strconv.Itoa(caller) + "/" + strconv.Itoa(random.Int())
				m.mu.Lock()
				m.trials[id] = &trial{cancel: cancel}
				m.mu.Unlock()
				err := m.gate(key).DoWith(ctx, limitful.JobOptions{ID: id}, func(context.Context) error {
					m.all.during(func() { m.groups[key].during(func() {}) })
					return nil
				})
				cancel()
				launched.Add(int64(callsFor(err)))
				if errors.Is(err, limitful.ErrGroupCapacityReached) {
					refused.Add(1)
				}
			}
		})
	}
	callers.Wait()
	m.check(false)
	m.close(limitful.Drain)
	if _, peak, runs := m.all.read(); peak > 3 || runs == 0 || int64(runs) != launched.Load() {
		t.Errorf("peak %d, %d runs for %d launched jobs, %d refused", peak, runs, launched.Load(), refused.Load())
	}
	for key, group := range m.groups {
		if _, peak, _ := group.read(); peak > m.limits[key] {
			t.Errorf("group %s: peak %d of %d", key, peak, m.limits[key])
		}
	}
	for id, tr := range m.trials {
		if tr.announced.Load() != 1 {
			t.Errorf("%s: announced %d times", id, tr.announced.Load())
		}
	}
}
