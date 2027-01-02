package limitful

import "time"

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
	answers  answerLog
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

type watcher struct{ changed func() }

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

// part returns what one of divisor instances may hold of a concurrency limit.
func part(limit, divisor int) int { return max(1, limit/divisor) }

func (s *sharedScope) claim(key claimKey, claim SynchronizationClaim, divisor int, now time.Time) ClaimDecision {
	if held, ok := s.held[key]; ok {
		return ClaimDecision{Granted: &GrantedClaim{Claim: held}}
	}
	if known, ok := s.answers.get(key); ok {
		return known.decision
	}
	group := s.group(claim.Group, now)
	rule := group.follow(claim, now)
	ceiling := claim.GlobalConcurrency
	if ceiling > 0 && rule.GlobalConcurrency > 0 {
		ceiling = rule.GlobalConcurrency
	}
	if claim.Per == 0 && len(group.held) >= part(rule.Limit, divisor) ||
		ceiling > 0 && len(s.held) >= part(ceiling, divisor) {
		return s.deny(key, 0)
	}
	if claim.Per > 0 {
		if wait := group.rate.wait(claim.Cost*divisor, now); wait > 0 {
			return s.deny(key, wait)
		}
	}
	return s.grant(key, claim, divisor, group, now)
}

func (s *sharedScope) grant(key claimKey, claim SynchronizationClaim, divisor int, group *sharedGroup, now time.Time) ClaimDecision {
	decision := ClaimDecision{Granted: &GrantedClaim{Claim: claim}}
	if claim.holdsSlot() {
		s.held[key] = claim
		group.held[key] = struct{}{}
	}
	if claim.Per > 0 {
		spent := group.rate.spend(claim.Cost*divisor, now)
		s.answers.add(key, claimAnswer{decision: decision, group: group, spent: spent})
	}
	return decision
}

func (s *sharedScope) deny(key claimKey, wait time.Duration) ClaimDecision {
	s.awaited = true
	decision := ClaimDecision{RetryAfter: wait}
	s.answers.add(key, claimAnswer{decision: decision})
	return decision
}

// adopt records a grant that was decided elsewhere.
func (s *sharedScope) adopt(key claimKey, claim SynchronizationClaim, divisor int, now time.Time) {
	if _, ok := s.held[key]; ok {
		return
	}
	if known, ok := s.answers.get(key); ok && known.decision.Granted != nil {
		return
	}
	group := s.group(claim.Group, now)
	group.follow(claim, now)
	s.grant(key, claim, divisor, group, now)
}

// giveBack removes exactly this claim, and its credits too if its job never
// started. It returns the functions to call if that leaves room for others.
func (s *sharedScope) giveBack(key claimKey, unused bool, now time.Time) []func() {
	claim, freed := s.held[key]
	if freed {
		delete(s.held, key)
		delete(s.groups[claim.Group].held, key)
	}
	if unused {
		if known, ok := s.answers.get(key); ok && known.decision.Granted != nil {
			known.group.rate.refund(known.spent, now)
			s.answers.remove(key)
			freed = true
		}
	}
	if !freed || !s.awaited {
		return nil
	}
	return s.signal()
}

// evict removes the claims of one instance and returns them.
func (s *sharedScope) evict(owner *InMemorySynchronization) []SynchronizationClaim {
	var evicted []SynchronizationClaim
	for key, claim := range s.held {
		if key.owner == owner {
			delete(s.held, key)
			delete(s.groups[claim.Group].held, key)
			evicted = append(evicted, claim)
		}
	}
	return evicted
}

// signal returns every registered function. They take turns at being the
// first, because the first one called has the best chance of the free slot.
func (s *sharedScope) signal() []func() {
	s.awaited = false
	if len(s.watchers) == 0 {
		return nil
	}
	changed := make([]func(), len(s.watchers))
	for i, w := range s.watchers {
		changed[i] = w.changed
	}
	first := s.watchers[0]
	copy(s.watchers, s.watchers[1:])
	s.watchers[len(s.watchers)-1] = first
	return changed
}

func (s *sharedScope) unwatch(w *watcher) {
	for i, other := range s.watchers {
		if other == w {
			s.watchers = append(s.watchers[:i], s.watchers[i+1:]...)
			return
		}
	}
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

// idle reports whether a new group would decide like this one. A group with an
// epoch has to remember it.
func (g *sharedGroup) idle(now time.Time) bool {
	return len(g.held) == 0 && g.rule.Epoch == 0 && (g.rate == nil || g.rate.idle(now))
}

// follow takes over the configuration of a claim unless a newer one is known,
// and returns the configuration in force.
func (g *sharedGroup) follow(claim SynchronizationClaim, now time.Time) SynchronizationClaim {
	known := g.rule.Limit > 0
	// A claim of the other kind has no configuration in common with the rule.
	if known && claim.Epoch < g.rule.Epoch && (claim.Per > 0) == (g.rule.Per > 0) {
		return g.rule
	}
	newer := known && claim.Epoch > g.rule.Epoch
	g.rule = claim
	if claim.Per > 0 {
		if g.rate == nil {
			g.rate = newSharedRate(claim, now)
		} else {
			g.rate.follow(claim, newer, now)
		}
	}
	return g.rule
}

// rememberedAnswers bounds the decisions kept for a repeated claim.
const rememberedAnswers = 1024

// claimAnswer is a decision that leaves no held claim behind.
type claimAnswer struct {
	decision ClaimDecision
	group    *sharedGroup // of a granted rate claim
	spent    rateSpend
	number   uint64
}

// answerLog keeps the latest answers. Its zero value is empty.
type answerLog struct {
	byKey map[claimKey]claimAnswer
	ring  []claimKey // the key of answer n is at n modulo its size
	next  uint64
}

func (l *answerLog) get(key claimKey) (claimAnswer, bool) {
	known, ok := l.byKey[key]
	return known, ok
}

func (l *answerLog) add(key claimKey, a claimAnswer) {
	if l.byKey == nil {
		l.byKey = make(map[claimKey]claimAnswer)
	}
	a.number = l.next
	l.next++
	if len(l.ring) < rememberedAnswers {
		l.ring = append(l.ring, key)
	} else {
		place := &l.ring[a.number%rememberedAnswers]
		// The key may have been removed and added again since.
		if old, ok := l.byKey[*place]; ok && old.number == a.number-rememberedAnswers {
			delete(l.byKey, *place)
		}
		*place = key
	}
	l.byKey[key] = a
}

func (l *answerLog) remove(key claimKey) { delete(l.byKey, key) }
