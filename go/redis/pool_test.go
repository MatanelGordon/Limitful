package redis_test

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/alicebob/miniredis/v2/server"
)

// SP-015, D-198: the calls of a heartbeat leave room in the connection pool, even
// the small one of a single CPU, so a Redis that answers well inside the timeout
// is never taken for lost.
func TestHeartbeatDoesNotExhaustThePool(t *testing.T) {
	// The client sizes its pool by this when it is made.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		const scopes, groups, roundTrip = 8, 16, 50 * time.Millisecond
		a := r.accurate()
		events := a.Subscribe(100)
		for s := range scopes {
			scope := a.Scope(fmt.Sprint("api-", s))
			for i := range groups {
				claim := slot(1)
				claim.Group = fmt.Sprint("user-", i)
				if decide(t, scope, claim).Granted == nil {
					t.Fatal("denied")
				}
			}
		}
		r.Server().SetPreHook(func(peer *server.Peer, command string, args ...string) bool {
			if strings.HasPrefix(command, "EVAL") {
				time.Sleep(roundTrip)
			}
			return r.observe(peer, command, args...)
		})
		degraded := 0
		for range 600 {
			pass(100 * time.Millisecond)
			for _, kind := range received(events) {
				if kind == limitful.Degraded {
					degraded++
				}
			}
		}
		if degraded > 0 {
			t.Errorf("GOMAXPROCS=%d: degraded %d times in 60s with a healthy Redis; now %+v",
				runtime.GOMAXPROCS(0), degraded, a.Snapshot())
		}
		r.Server().SetPreHook(r.observe)
		pass(2 * time.Minute)
	})
}
