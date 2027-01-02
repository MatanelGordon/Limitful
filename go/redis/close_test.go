package redis_test

import (
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alicebob/miniredis/v2/server"
)

// SP-011: Close waits for the one touch on its way, not for those in line behind
// it, however many scopes there are.
func TestCloseDoesNotWaitForEveryQueuedTouch(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		const scopes = 40
		a := r.accurate()
		for s := range scopes {
			if decide(t, a.Scope(fmt.Sprint("api-", s)), slot(1)).Granted == nil {
				t.Fatal("denied")
			}
		}
		r.Server().SetPreHook(func(peer *server.Peer, command string, args ...string) bool {
			if command == "EVALSHA" && strings.Contains(strings.Join(args, " "), " touch ") {
				time.Sleep(time.Second) // longer than the 500 ms timeout
			}
			return r.observe(peer, command, args...)
		})
		<-time.After(10*time.Second + 100*time.Millisecond) // the next heartbeat starts the touches
		synctest.Wait()
		start := time.Now()
		a.Close()
		if took := time.Since(start); took > 2*time.Second {
			t.Errorf("Close took %v with %d scopes", took, scopes)
		}
		r.Server().SetPreHook(r.observe)
		pass(2 * time.Minute)
	})
}
