package redis_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"
)

// SP-015, D-198: like TestManyGroupsDoNotOutlastTheLease, but every group has a
// running job, so the renewals themselves are one call for each group.
func TestManyRunningGroupsKeepTheirLeases(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		const groups, roundTrip = 500, 100 * time.Millisecond // together more than a lease
		a, b := r.accurate(), r.accurate()
		scopeA, scopeB := a.Scope("payments"), b.Scope("payments")
		for i := range groups {
			claim := slot(1)
			claim.Group = fmt.Sprint("user-", i)
			if decide(t, scopeA, claim).Granted == nil {
				t.Fatal("denied")
			}
		}
		r.Server().SetPreHook(func(peer *server.Peer, command string, args ...string) bool {
			if command == "EVALSHA" && strings.Contains(strings.Join(args, " "), " hold ") {
				time.Sleep(roundTrip)
			}
			return r.observe(peer, command, args...)
		})
		granted := map[string]int{}
		for second := range 80 {
			pass(time.Second)
			if len(granted) > 0 {
				break
			}
			for i := range 5 {
				claim := slot(1)
				claim.Group = fmt.Sprint("user-", i*100)
				if decide(t, scopeB, claim).Granted != nil {
					granted[claim.Group]++
					t.Logf("after %ds a second job of %s runs, limit 1; A: %+v", second+1, claim.Group, a.Snapshot())
				}
			}
		}
		if len(granted) > 0 {
			t.Errorf("%d of 5 groups probed ran a second job, limit 1", len(granted))
		}
		r.Server().SetPreHook(r.observe)
		pass(2 * time.Minute)
	})
}
