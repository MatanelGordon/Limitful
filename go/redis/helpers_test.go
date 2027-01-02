package redis_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	goredis "github.com/redis/go-redis/v9"
)

// fakeRedis runs the real scripts in memory. Inside a synctest bubble its
// server time is the bubble's time.
type fakeRedis struct {
	t *testing.T
	*miniredis.Miniredis

	mu       sync.Mutex
	links    []*link
	isDown   bool          // for new clients
	hanging  chan struct{} // commands wait for it to close, if not nil
	commands []string
	calls    [][]string                    // script calls with their arguments
	wrong    map[string]func(*server.Peer) // replies to calls with this text
	late     string                        // calls with this text wait for arrive
	arrive   chan struct{}
}

func startRedis(t *testing.T) *fakeRedis {
	r := &fakeRedis{t: t, Miniredis: miniredis.NewMiniRedis()}
	r.ClockTTL(true)
	conn, err := r.Dial() // starts it without a listener
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	r.Server().SetPreHook(r.observe)
	t.Cleanup(func() {
		r.resume()
		r.Close()
	})
	return r
}

func (r *fakeRedis) observe(peer *server.Peer, command string, args ...string) bool {
	isScript := strings.HasPrefix(command, "EVAL")
	call := append([]string{command}, args...)
	if command == "EVAL" {
		call[1] = "script" // whose text mentions every operation
	}
	text := strings.Join(call, " ")
	r.mu.Lock()
	r.commands = append(r.commands, text)
	if command == "EVALSHA" {
		r.calls = append(r.calls, call)
	}
	hanging := r.hanging
	if r.late != "" && strings.Contains(text, r.late) {
		hanging = r.arrive
	}
	var wrong func(*server.Peer)
	for part, reply := range r.wrong {
		if isScript && strings.Contains(text, part) {
			wrong = reply
		}
	}
	r.mu.Unlock()
	if hanging != nil && isScript {
		<-hanging
	}
	if wrong != nil {
		wrong(peer)
	}
	return wrong != nil
}

// link is the connection of one client to the server.
type link struct {
	*goredis.Client
	server *fakeRedis

	mu     sync.Mutex
	isDown bool
	conns  map[net.Conn]struct{}
}

func (r *fakeRedis) client() *link {
	l := &link{server: r, conns: make(map[net.Conn]struct{})}
	l.Client = goredis.NewClient(&goredis.Options{
		Addr:            "127.0.0.1:6379", // never dialed
		DialerRetries:   1,
		DisableIdentity: true,
		Dialer:          func(context.Context, string, string) (net.Conn, error) { return l.dial() },
	})
	r.mu.Lock()
	r.links = append(r.links, l)
	l.isDown = r.isDown
	r.mu.Unlock()
	r.t.Cleanup(func() {
		if err := l.Ping(context.Background()).Err(); errors.Is(err, goredis.ErrClosed) {
			r.t.Error("the library closed the application's client")
		}
		if err := l.Close(); err != nil {
			r.t.Error(err)
		}
	})
	return l
}

func (l *link) dial() (net.Conn, error) {
	l.mu.Lock()
	isDown := l.isDown
	l.mu.Unlock()
	if isDown {
		return nil, errors.New("dial: connection refused for user:secret@fake")
	}
	conn, err := l.server.Dial()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.conns[conn] = struct{}{}
	return conn, nil
}

// setDown cuts the connections and refuses new ones, or allows them again.
func (l *link) setDown(down bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.isDown = down
	if down {
		for conn := range l.conns {
			_ = conn.Close()
		}
		clear(l.conns)
	}
}

// goDown cuts every client off.
func (r *fakeRedis) goDown() { r.setDown(true) }

func (r *fakeRedis) comeBack() { r.setDown(false) }

func (r *fakeRedis) setDown(down bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.isDown = down
	for _, l := range r.links {
		l.setDown(down)
	}
}

// hang lets commands arrive and then leaves them unanswered until resume.
func (r *fakeRedis) hang() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hanging = make(chan struct{})
}

func (r *fakeRedis) resume() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hanging != nil {
		close(r.hanging)
		r.hanging = nil
	}
}

// delay holds script calls that contain text, as a lossy network would, until
// arrive is called. Later calls with that text pass.
func (r *fakeRedis) delay(text string) (arrive func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	arrived := make(chan struct{})
	r.late, r.arrive = text, arrived
	return sync.OnceFunc(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.late = ""
		close(arrived)
	})
}

// deliverAgain runs the latest script call that contains text once more, as
// when a client repeats a request whose answer got lost.
func (r *fakeRedis) deliverAgain(text string) {
	r.t.Helper()
	r.mu.Lock()
	var request []any
	for _, call := range r.calls {
		if strings.Contains(strings.Join(call, " "), text) {
			request = nil
			for _, argument := range call {
				request = append(request, argument)
			}
		}
	}
	r.mu.Unlock()
	if request == nil {
		r.t.Fatalf("no call with %q", text)
	}
	if err := r.client().Do(context.Background(), request...).Err(); err != nil {
		r.t.Fatal(err)
	}
}

// answer makes every script call that contains text get this reply.
func (r *fakeRedis) answer(text string, reply func(*server.Peer)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.wrong = map[string]func(*server.Peer){text: reply}
}

// heard returns the commands received so far, those inside scripts included,
// and forgets them.
func (r *fakeRedis) heard() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	commands := r.commands
	r.commands = nil
	return commands
}

// members returns the members of a sorted set, or nothing without the key.
func (r *fakeRedis) members(key string) []string {
	if !r.Exists(key) {
		return nil
	}
	members, err := r.ZMembers(key)
	if err != nil {
		r.t.Fatal(err)
	}
	return members
}

// key returns the one key with this suffix, or "" without one.
func (r *fakeRedis) key(suffix string) string {
	for _, key := range r.Keys() {
		if strings.HasSuffix(key, suffix) {
			return key
		}
	}
	return ""
}

func (r *fakeRedis) healthcheck(options ...lfredis.HealthcheckOption) *lfredis.RedisHealthcheck {
	h, err := lfredis.NewRedisHealthcheck(r.client().Client, "orders", options...)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(h.Close)
	return h
}

func (r *fakeRedis) accurate(options ...lfredis.HealthcheckOption) *lfredis.RedisSynchronization {
	p, err := lfredis.NewRedisSynchronization(r.healthcheck(options...))
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(p.Close)
	return p
}

func (r *fakeRedis) loose(options ...lfredis.LooseOption) *lfredis.LooseRedisSynchronization {
	p, err := lfredis.NewLooseRedisSynchronization(r.healthcheck(), options...)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(p.Close)
	return p
}

// recovery is longer than a recovery takes with the default heartbeat.
const recovery = 15 * time.Second

// inBubble runs test with virtual time, a fake Redis, and a check that no
// goroutine is left.
func inBubble(t *testing.T, test func(t *testing.T, r *fakeRedis)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		test(t, startRedis(t))
	})
}

// pass lets virtual time pass and everything it wakes finish.
func pass(d time.Duration) {
	<-time.After(d)
	synctest.Wait()
}

var nextClaim struct {
	sync.Mutex
	number int
}

func slot(limit int) limitful.SynchronizationClaim {
	nextClaim.Lock()
	defer nextClaim.Unlock()
	nextClaim.number++
	return limitful.SynchronizationClaim{ID: fmt.Sprint("job-", nextClaim.number), Limit: limit, Cost: 1}
}

func rate(limit int, per time.Duration, strategy limitful.ThroughputStrategy) limitful.SynchronizationClaim {
	claim := slot(limit)
	claim.Per, claim.Strategy = per, strategy
	return claim
}

func decide(t *testing.T, scope limitful.SynchronizationScope, claim limitful.SynchronizationClaim) limitful.ClaimDecision {
	t.Helper()
	decision, err := scope.Claim(t.Context(), claim)
	if err != nil {
		t.Fatalf("claim %s: %v", claim.ID, err)
	}
	return decision
}

// take claims until one is denied, or most are granted, and returns the grants.
func take(t *testing.T, scope limitful.SynchronizationScope, most int, next func() limitful.SynchronizationClaim) []limitful.GrantedClaim {
	t.Helper()
	var grants []limitful.GrantedClaim
	for len(grants) < most {
		decision := decide(t, scope, next())
		if decision.Granted == nil {
			break
		}
		grants = append(grants, *decision.Granted)
	}
	return grants
}

func slots(limit int) func() limitful.SynchronizationClaim {
	return func() limitful.SynchronizationClaim { return slot(limit) }
}

func release(t *testing.T, scope limitful.SynchronizationScope, grants ...limitful.GrantedClaim) {
	t.Helper()
	for _, grant := range grants {
		if err := scope.Release(t.Context(), grant); err != nil {
			t.Fatal(err)
		}
	}
}

// received returns the kinds of the events waiting in a subscription.
func received(s *limitful.Subscription) []limitful.EventKind {
	var kinds []limitful.EventKind
	for {
		select {
		case e, open := <-s.Events:
			if !open {
				return kinds
			}
			kinds = append(kinds, e.Kind)
		default:
			return kinds
		}
	}
}

func wantEvents(t *testing.T, s *limitful.Subscription, want ...limitful.EventKind) {
	t.Helper()
	if got := received(s); !slices.Equal(got, want) {
		t.Errorf("events: got %v, want %v", got, want)
	}
}

// wantInvalid checks for an ErrInvalidConfig that names the setting.
func wantInvalid(t *testing.T, name string, err error, setting string) {
	t.Helper()
	if !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), setting) {
		t.Errorf("%s: got %v, want an invalid config that names %s", name, err, setting)
	}
}
