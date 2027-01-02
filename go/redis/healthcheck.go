package redis

import (
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	goredis "github.com/redis/go-redis/v9"
)

// reconnectEvery is how soon a lost Redis is tried again, unless heartbeats
// are more frequent.
const reconnectEvery = time.Second

// health is what this process knows about Redis.
type health int

const (
	// joining lasts until the first heartbeat has been answered or given up.
	joining health = iota
	healthy
	// degraded: Redis is unreachable and limits are local.
	degraded
	// reconciling: Redis answers again, but other instances may not have told
	// it yet what they run. Limits are still local.
	reconciling
)

// RedisHealthcheck is this process's membership among its peers: its own
// heartbeat, the number of live instances and the health of Redis. Use one for
// each process and share it between synchronizers.
//
// It borrows the client. Close the controllers first, then the synchronizers,
// then the healthcheck and the client last.
type RedisHealthcheck struct { //nolint:revive // the name is the same in every language
	backend        *backend
	keys           keyspace
	domain         string
	instance       string
	heartbeatEvery time.Duration
	staleAfter     time.Duration
	startupShare   int
	clock          limitful.Clock
	events         *limitful.EventSource

	wake chan struct{} // the health changed, so the next heartbeat moves
	stop chan struct{} // closed by Close
	idle chan struct{} // closed when the heartbeat loop has ended
	done chan struct{}
	once sync.Once

	mu           sync.Mutex
	health       health
	generation   uint64 // rises with every change of health
	instances    int    // last known number of live instances, or zero
	settled      chan struct{}
	participants map[participant]struct{}
}

// participant is a synchronizer that shares the healthcheck.
type participant interface {
	// reconcile brings Redis in line with what this instance holds. It runs
	// after every heartbeat, and the health recovers only if it succeeds.
	reconcile() error
	// notify hears about every change of health, and about every heartbeat with
	// a zero event. No lock is held.
	notify(e limitful.Event)
}

// NewRedisHealthcheck joins domain, the group of processes that divide limits
// among themselves during an outage. All processes that share a limit belong
// in one domain. The first heartbeat is sent in the background: an unreachable
// Redis is a degradation and not an error.
//
// The error is an [limitful.ErrInvalidConfig]. A [goredis.Ring] is refused,
// because its clients can disagree about where a key lives, and then no limit
// holds.
func NewRedisHealthcheck(client goredis.UniversalClient, domain string, options ...HealthcheckOption) (*RedisHealthcheck, error) {
	c, err := resolve(options, HealthcheckOption.healthcheckOption)
	if err != nil {
		return nil, err
	}
	if isNil(client) {
		return nil, invalid("client", "must not be nil")
	}
	if _, ring := client.(*goredis.Ring); ring {
		return nil, invalid("client", "a Ring cannot keep a shared limit, use a Client or a ClusterClient")
	}
	if domain == "" {
		return nil, invalid("domain", "must not be empty")
	}
	if least := 2*c.heartbeatEvery + c.backendTimeout; c.staleAfter <= least {
		return nil, invalid("WithStaleAfter", "must exceed two heartbeats and a timeout (%v), got %v", least, c.staleAfter)
	}
	instance := rand.Text()
	if c.instanceID != "" {
		instance = c.instanceID + "-" + instance
	}
	h := &RedisHealthcheck{
		backend:        newBackend(client, c.backendTimeout, c.clock),
		keys:           keyspace{c.keyPrefix},
		domain:         domain,
		instance:       instance,
		heartbeatEvery: c.heartbeatEvery,
		staleAfter:     c.staleAfter,
		startupShare:   c.startupShare,
		clock:          c.clock,
		events:         limitful.NewEventSource(domain, c.clock),
		wake:           make(chan struct{}, 1),
		stop:           make(chan struct{}),
		idle:           make(chan struct{}),
		done:           make(chan struct{}),
		settled:        make(chan struct{}),
		participants:   make(map[participant]struct{}),
	}
	go h.run()
	return h, nil
}

// Snapshot returns the last known membership and the health of Redis.
// LimitDivisor is the number by which a loose or degraded limit is divided.
func (h *RedisHealthcheck) Snapshot() limitful.ProviderSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	return limitful.ProviderSnapshot{
		LiveInstances: h.instances,
		LimitDivisor:  max(h.instances, 1),
		Degraded:      h.health == degraded || h.health == reconciling,
		Reconciling:   h.health == reconciling,
	}
}

// Subscribe returns a stream of Degraded, Reconciling and Recovered events,
// and of a Failed event if Close cannot remove this instance from Redis.
func (h *RedisHealthcheck) Subscribe(buffer int) *limitful.Subscription {
	return h.events.Subscribe(buffer)
}

// Close stops the heartbeat and removes this instance from Redis. It waits
// until the client has returned from every call, which takes longer than the
// backend timeout if a cluster client is configured with longer ones. The
// client stays open.
func (h *RedisHealthcheck) Close() {
	h.once.Do(func() {
		defer close(h.done)
		close(h.stop)
		<-h.idle
		// A heartbeat that arrived after the farewell would join again.
		h.backend.wait()
		if _, err := h.backend.run(removeScript, []string{h.keys.members(h.domain)}, h.instance); err != nil {
			h.events.Emit(limitful.Event{Kind: limitful.Failed, Reason: "close", Err: err})
		}
		h.backend.wait()
		h.events.Close()
	})
	<-h.done
}

// Done is closed when Close has finished.
func (h *RedisHealthcheck) Done() <-chan struct{} { return h.done }

// run sends heartbeats until Close.
func (h *RedisHealthcheck) run() {
	defer close(h.idle)
	h.beat()
	for {
		due := make(chan struct{})
		cancel := h.clock.AfterFunc(h.untilNextBeat(), func() { close(due) })
		select {
		case <-due:
			h.beat()
		case <-h.wake:
			cancel()
		case <-h.stop:
			cancel()
			h.abandon()
			return
		}
	}
}

func (h *RedisHealthcheck) untilNextBeat() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	retry := min(h.heartbeatEvery, reconnectEvery)
	switch h.health {
	case degraded:
		return retry
	case reconciling:
		// Every other instance that lost Redis tries again within this time and
		// records what it runs, so nobody takes capacity that is in use.
		return retry + h.backend.timeout
	default:
		return h.heartbeatEvery
	}
}

// beat sends one heartbeat and then lets every participant reconcile.
//
// Recovery takes two of them. The first only records what runs, and the second
// one, a little later, also lifts the local limits.
func (h *RedisHealthcheck) beat() {
	before, generation, _ := h.state()
	reply, err := h.backend.run(heartbeatScript, []string{h.keys.members(h.domain)}, h.instance, h.staleAfter.Microseconds())
	live, ok := reply.(int64)
	if err == nil && !ok {
		err = &backendError{reason: fmt.Sprintf("unexpected reply of type %T", reply)}
	}
	if err != nil {
		h.lost(err, generation)
		return
	}
	h.count(int(live))
	switch before {
	case degraded:
		if generation, ok = h.change(generation, reconciling, limitful.Event{Kind: limitful.Reconciling}); !ok {
			return
		}
	case reconciling:
		// Nothing may start between recording what runs and the recovery.
		if !h.hold(generation) {
			return
		}
	}
	for _, p := range h.members() {
		if err := p.reconcile(); err != nil {
			h.lost(err, generation)
			return
		}
	}
	switch before {
	case joining:
		h.change(generation, healthy, limitful.Event{})
	case reconciling:
		h.change(generation, healthy, limitful.Event{Kind: limitful.Recovered, Current: int(live)})
	default:
		h.publish(limitful.Event{})
	}
}

// state returns the health, its generation, and a channel that is open while
// claims must wait for the health to settle.
func (h *RedisHealthcheck) state() (health, uint64, <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.health, h.generation, h.settled
}

// count takes over the number of live instances. While limits are local it may
// only shrink this instance's share.
func (h *RedisHealthcheck) count(live int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.health == degraded || h.health == reconciling {
		live = max(live, h.instances)
	}
	h.instances = live
}

// lost reports a call that failed. A failure from before the last change of
// health says nothing new.
func (h *RedisHealthcheck) lost(err error, generation uint64) {
	h.mu.Lock()
	if h.generation != generation || h.health == degraded {
		h.mu.Unlock()
		return
	}
	h.become(degraded)
	divisor := max(h.instances, 1)
	h.mu.Unlock()
	reason := "redis unavailable"
	var failure *backendError
	if errors.As(err, &failure) {
		reason = failure.reason
	}
	h.publish(limitful.Event{Kind: limitful.Degraded, Reason: reason, Current: divisor})
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

// change moves from generation to next, unless the health changed in the
// meantime. It returns the new generation.
func (h *RedisHealthcheck) change(generation uint64, next health, e limitful.Event) (uint64, bool) {
	h.mu.Lock()
	if h.generation != generation {
		h.mu.Unlock()
		return 0, false
	}
	h.become(next)
	if e.Kind == limitful.Recovered {
		h.instances = e.Current
	}
	generation = h.generation
	h.mu.Unlock()
	h.publish(e)
	return generation, true
}

// become changes the health and lets waiting claims go on. h.mu is held.
func (h *RedisHealthcheck) become(next health) {
	h.health = next
	h.generation++
	select {
	case <-h.settled:
	default:
		close(h.settled)
	}
}

// hold makes claims wait for the next change of health, unless it has changed
// since generation.
func (h *RedisHealthcheck) hold(generation uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.generation != generation {
		return false
	}
	h.settled = make(chan struct{})
	return true
}

// abandon lets claims go on locally after Close.
func (h *RedisHealthcheck) abandon() {
	h.mu.Lock()
	h.become(degraded)
	divisor := max(h.instances, 1)
	h.mu.Unlock()
	for _, p := range h.members() {
		p.notify(limitful.Event{Kind: limitful.Degraded, Reason: "the healthcheck is closed", Current: divisor})
	}
}

// publish delivers e to the participants and, unless it only marks a
// heartbeat, to the subscriptions.
func (h *RedisHealthcheck) publish(e limitful.Event) {
	if e.Kind != 0 {
		h.events.Emit(e)
	}
	for _, p := range h.members() {
		p.notify(e)
	}
}

// members copies the participants, so that none is called under the lock.
func (h *RedisHealthcheck) members() []participant {
	h.mu.Lock()
	defer h.mu.Unlock()
	members := make([]participant, 0, len(h.participants))
	for p := range h.participants {
		members = append(members, p)
	}
	return members
}

func (h *RedisHealthcheck) join(p participant) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.participants[p] = struct{}{}
}

func (h *RedisHealthcheck) leave(p participant) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.participants, p)
}

// divisor returns what to divide a claim's limits by when instances were last
// known. Before any were known, [WithStartupLocalShare] caps the limits.
func (h *RedisHealthcheck) divisor(claim limitful.SynchronizationClaim, instances int) int {
	if instances > 0 {
		return instances
	}
	if h.startupShare == 0 {
		return 1
	}
	most := max(claim.Limit, claim.GlobalConcurrency)
	return most/(h.startupShare+1) + 1 // the smallest whose part is no more than the share
}
