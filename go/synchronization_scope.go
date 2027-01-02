package limitful

import (
	"math"
	"slices"
	"sync/atomic"
	"time"
)

// claimKey is the identity of a claim among all instances. Claim IDs are unique
// only within one instance.
type claimKey struct {
	owner *InMemorySynchronization
	id    string
}

// sharedScope is the state of one named budget. Slots are counted as sets of
// claims, never as a number, so that repeating an operation changes nothing.
// The store's lock guards it.
type sharedScope struct {
	held     map[claimKey]SynchronizationClaim // every claim that holds a slot
	groups   map[string]*sharedGroup
	sweepAt  int
	spends   spendLog
	watchers []*watcher
	awaited  bool // a claim was denied since the last signal
}

// sharedGroup is the budget of one group, or of an ungrouped controller.
type sharedGroup struct {
	held map[claimKey]struct{}
	rate *sharedRate // nil until the first rate claim
	// rule is the newest configuration seen: the limits of the claim with the
	// highest epoch.
	rule SynchronizationClaim
}

// watcher is one registration with Notify.
type watcher struct {
	changed func()
	stopped atomic.Bool
}

func newSharedScope() *sharedScope {
	return &sharedScope{
		held:    make(map[claimKey]SynchronizationClaim),
		groups:  make(map[string]*sharedGroup),
		sweepAt: firstSweep,
	}
}

// holdsSlot says whether the claim counts until it is given back. Only a rate
// without a ceiling leaves nothing behind but spent credits.
func (c SynchronizationClaim) holdsSlot() bool { return c.Per == 0 || c.GlobalConcurrency > 0 }

// part returns what one of divisor instances may hold of a concurrency limit. It
// is never zero, or some instance could start nothing at all.
func part(limit, divisor int) int { return max(1, limit/divisor) }

// charge returns what a claim takes of a rate that divisor instances share: its
// cost that many times, or as much as an int holds.
func charge(cost, divisor int) int {
	if cost > math.MaxInt/divisor {
		return math.MaxInt
	}
	return cost * divisor
}

// known reports whether the claim has been granted already. A slot that was
// given back is not known any more.
func (s *sharedScope) known(key claimKey, claim SynchronizationClaim) bool {
	if claim.holdsSlot() {
		_, held := s.held[key]
		return held
	}
	_, spent := s.spends.get(key)
	return spent
}

// claim decides, and returns the watchers to tell. A newer configuration may let
// in a claim that was denied before.
func (s *sharedScope) claim(key claimKey, claim SynchronizationClaim, divisor int, now time.Time) (ClaimDecision, []*watcher) {
	if s.known(key, claim) {
		return ClaimDecision{Granted: &GrantedClaim{Claim: claim}}, nil
	}
	group := s.group(claim.Group, now)
	rule, newer := group.follow(claim, now)
	var changed []*watcher
	if newer && s.awaited {
		changed = s.signal()
	}
	ceiling := claim.GlobalConcurrency
	if ceiling > 0 && rule.GlobalConcurrency > 0 {
		ceiling = rule.GlobalConcurrency
	}
	if claim.Per == 0 && len(group.held) >= part(rule.Limit, divisor) ||
		ceiling > 0 && len(s.held) >= part(ceiling, divisor) {
		return s.deny(0), changed
	}
	if claim.Per > 0 {
		if wait := group.rate.wait(charge(claim.Cost, divisor), now); wait > 0 {
			return s.deny(wait), changed
		}
	}
	s.grant(key, claim, divisor, group, now)
	return ClaimDecision{Granted: &GrantedClaim{Claim: claim}}, changed
}

func (s *sharedScope) grant(key claimKey, claim SynchronizationClaim, divisor int, group *sharedGroup, now time.Time) {
	if claim.holdsSlot() {
		s.held[key] = claim
		group.held[key] = struct{}{}
	}
	if claim.Per > 0 {
		s.spends.add(key, group, group.rate.spend(charge(claim.Cost, divisor), now))
	}
}

func (s *sharedScope) deny(wait time.Duration) ClaimDecision {
	s.awaited = true
	return ClaimDecision{RetryAfter: wait}
}

// adopt records a grant that was decided elsewhere, and returns the watchers to
// tell, like claim.
func (s *sharedScope) adopt(key claimKey, claim SynchronizationClaim, divisor int, now time.Time) []*watcher {
	if s.known(key, claim) {
		return nil
	}
	group := s.group(claim.Group, now)
	_, newer := group.follow(claim, now)
	s.grant(key, claim, divisor, group, now)
	if newer && s.awaited {
		return s.signal()
	}
	return nil
}

// giveBack removes exactly this claim, and its credits too if its job never
// started. It returns the watchers to tell if that leaves room for others.
func (s *sharedScope) giveBack(key claimKey, unused bool, now time.Time) []*watcher {
	claim, freed := s.held[key]
	if freed {
		delete(s.held, key)
		delete(s.groups[claim.Group].held, key)
	}
	if unused {
		if spent, ok := s.spends.get(key); ok {
			spent.group.rate.refund(spent.rateSpend, now)
			s.spends.remove(key)
			freed = true
		}
	}
	if !freed || !s.awaited {
		return nil
	}
	return s.signal()
}

// evict removes the claims of one instance.
func (s *sharedScope) evict(owner *InMemorySynchronization) {
	for key, claim := range s.held {
		if key.owner == owner {
			delete(s.held, key)
			delete(s.groups[claim.Group].held, key)
		}
	}
}

// signal returns every watcher, for the caller to tell without the lock.
func (s *sharedScope) signal() []*watcher {
	s.awaited = false
	return slices.Clone(s.watchers)
}

func (s *sharedScope) unwatch(w *watcher) {
	s.watchers = slices.DeleteFunc(s.watchers, func(other *watcher) bool { return other == w })
}

// group returns the budget of a group, creating it if needed.
func (s *sharedScope) group(name string, now time.Time) *sharedGroup {
	if group := s.groups[name]; group != nil {
		return group
	}
	if len(s.groups) >= s.sweepAt {
		for other, group := range s.groups {
			if group.idle(now) {
				delete(s.groups, other)
			}
		}
		s.sweepAt = max(firstSweep, 2*len(s.groups))
	}
	group := &sharedGroup{held: make(map[claimKey]struct{})}
	s.groups[name] = group
	return group
}

// idle reports whether forgetting the scope would change no later decision of
// a controller that is connected now.
func (s *sharedScope) idle(now time.Time) bool {
	if len(s.held) > 0 || len(s.watchers) > 0 {
		return false
	}
	for _, group := range s.groups {
		if !group.idle(now) {
			return false
		}
	}
	return true
}

// idle reports whether the group holds and has spent nothing. Only as long as it
// does not, it has to know the newest configuration.
func (g *sharedGroup) idle(now time.Time) bool {
	return len(g.held) == 0 && (g.rate == nil || g.rate.idle(now))
}

// follow takes over the configuration of a claim unless a newer one is known.
// It returns the configuration in force and whether that is newer than before.
func (g *sharedGroup) follow(claim SynchronizationClaim, now time.Time) (rule SynchronizationClaim, newer bool) {
	known := g.rule.Limit > 0
	// A claim of the other kind has no configuration in common with the rule.
	if known && claim.Epoch < g.rule.Epoch && (claim.Per > 0) == (g.rule.Per > 0) {
		return g.rule, false
	}
	newer = known && claim.Epoch > g.rule.Epoch
	g.rule = claim
	if claim.Per > 0 {
		if g.rate == nil {
			g.rate = newSharedRate(claim, now)
		} else {
			g.rate.follow(claim, newer, now)
		}
	}
	return g.rule, newer
}

// rememberedSpends bounds the granted rate claims that can still be withdrawn.
const rememberedSpends = 1024

// spentClaim is what a granted rate claim took, and from which group.
type spentClaim struct {
	rateSpend
	group  *sharedGroup
	number uint64
}

// spendLog keeps the latest granted rate claims. Its zero value is empty.
type spendLog struct {
	byKey map[claimKey]spentClaim
	ring  []claimKey // the key of claim n is at n modulo its size
	next  uint64
}

func (l *spendLog) get(key claimKey) (spentClaim, bool) {
	spent, ok := l.byKey[key]
	return spent, ok
}

func (l *spendLog) add(key claimKey, group *sharedGroup, spent rateSpend) {
	if l.byKey == nil {
		l.byKey = make(map[claimKey]spentClaim)
	}
	n := l.next
	l.next++
	if len(l.ring) < rememberedSpends {
		l.ring = append(l.ring, key)
	} else {
		place := &l.ring[n%rememberedSpends]
		// The key may have been removed and added again since.
		if old, ok := l.byKey[*place]; ok && old.number == n-rememberedSpends {
			delete(l.byKey, *place)
		}
		*place = key
	}
	l.byKey[key] = spentClaim{rateSpend: spent, group: group, number: n}
}

func (l *spendLog) remove(key claimKey) { delete(l.byKey, key) }
