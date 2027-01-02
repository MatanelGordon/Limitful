package redis

import (
	"context"
	"sync"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

const (
	// recheckEvery is when a claim denied for want of a slot asks again. Nobody
	// tells this process that another one has freed a slot.
	recheckEvery = 100 * time.Millisecond
	// sweepStartsAt is how many starts may be remembered before those that no
	// longer matter are looked for.
	sweepStartsAt = 256
	// sweepRulesAt is how many groups may have a configuration before those not
	// used lately are forgotten.
	sweepRulesAt = 256
)

// accurateBudget is what this instance knows about one scope.
//
// Every change is recorded here before Redis is told, so that a heartbeat can
// always bring Redis in line, whatever became of a single call.
type accurateBudget struct {
	provider  *RedisSynchronization
	name      string
	local     *limitful.InMemoryScope
	stopLocal func()
	watchers  watchers
	pins      int // operations in progress, guarded by the provider

	mu           sync.Mutex
	starts       map[string]*start   // by member
	removed      map[string]*removal // by member: what Redis may still hold
	denials      denialLog
	rules        map[string]rule // the newest configuration used, by group
	sweepAt      int
	sweepRulesAt int
	awaited      bool // a claim was denied since the last signal
}

// start is a granted claim that still matters.
type start struct {
	claim limitful.SynchronizationClaim
	at    time.Time
	// slot: it holds a slot until it is given back.
	slot bool
	// uncounted: it was granted locally, so Redis has to count its credits.
	uncounted bool
	// known: Redis may have heard of it, so its end has to be told too.
	known bool
	// doubtUntil is set if Redis never answered its claim. Until then a late
	// copy of the request may still arrive there.
	doubtUntil time.Time
}

// removal is a claim that Redis has to forget.
type removal struct {
	claim  limitful.SynchronizationClaim
	refund bool // its job never started, so its credits come back too
	// doubtUntil makes every heartbeat repeat the removal until then, because a
	// late copy of the claim would take the slot again.
	doubtUntil time.Time
}

type rule struct {
	claim  limitful.SynchronizationClaim
	usedAt time.Time
}

func newAccurateBudget(p *RedisSynchronization, name string) *accurateBudget {
	b := &accurateBudget{
		provider:     p,
		name:         name,
		local:        localScope(p.local, name),
		starts:       make(map[string]*start),
		removed:      make(map[string]*removal),
		rules:        make(map[string]rule),
		sweepAt:      sweepStartsAt,
		sweepRulesAt: sweepRulesAt,
	}
	b.stopLocal = b.local.Notify(b.watchers.signal)
	return b
}

// member names a claim in Redis. Claim IDs are unique only within a process.
func (b *accurateBudget) member(claim limitful.SynchronizationClaim) string {
	return b.provider.healthcheck.instance + "|" + claim.ID
}

func holdsSlot(claim limitful.SynchronizationClaim) bool {
	return claim.Per == 0 || claim.GlobalConcurrency > 0
}

// decide asks Redis, or decides locally while Redis is away.
func (b *accurateBudget) decide(ctx context.Context, claim limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	h := b.provider.healthcheck
	var doubtUntil time.Time // set once a claim has been sent in vain
	for {
		state, generation, settled := h.state()
		if !isClosed(settled) {
			if err := b.wait(ctx, settled); err != nil {
				if !doubtUntil.IsZero() {
					b.undo(claim, doubtUntil) //nolint:contextcheck // ctx has ended
				}
				return limitful.ClaimDecision{}, err
			}
			continue
		}
		if known, ok := b.recall(claim); ok {
			return known, nil
		}
		if state != healthy {
			if decision, decided, err := b.decideLocally(claim, doubtUntil); decided { //nolint:contextcheck // never blocks
				return decision, err
			}
			continue
		}
		granted, retryAfter, err := b.ask(claim) //nolint:contextcheck // Redis may act although ctx ends, so the answer is needed
		if err != nil {
			// Redis may have granted it. The same identity is used from here on, so
			// nothing can be taken twice.
			doubtUntil = h.clock.Now().Add(h.staleAfter)
			h.lost(err, generation)
			continue
		}
		if !granted {
			return b.deny(claim, retryAfter), nil
		}
		return b.accept(claim), nil
	}
}

// wait blocks while the health settles.
func (b *accurateBudget) wait(ctx context.Context, settled <-chan struct{}) error {
	select {
	case <-settled:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-b.provider.closing:
		return errClosed
	}
}

// recall returns the decision on a claim that is being repeated.
func (b *accurateBudget) recall(claim limitful.SynchronizationClaim) (limitful.ClaimDecision, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	member := b.member(claim)
	if s := b.starts[member]; s != nil {
		return limitful.ClaimDecision{Granted: &limitful.GrantedClaim{Claim: s.claim}}, true
	}
	retryAfter, denied := b.denials.get(member)
	return limitful.ClaimDecision{RetryAfter: retryAfter}, denied
}

func (b *accurateBudget) accept(claim limitful.SynchronizationClaim) limitful.ClaimDecision {
	h := b.provider.healthcheck
	if holdsSlot(claim) {
		b.mu.Lock()
		b.starts[b.member(claim)] = &start{claim: claim, at: h.clock.Now(), slot: true, known: true}
		b.mu.Unlock()
	}
	// If Redis is lost, this instance's part has to include what it runs.
	counted := claim
	counted.Divisor = h.Snapshot().LimitDivisor
	_ = b.local.Adopt(counted) // fails only for claims refused before
	return limitful.ClaimDecision{Granted: &limitful.GrantedClaim{Claim: claim}}
}

func (b *accurateBudget) deny(claim limitful.SynchronizationClaim, retryAfter time.Duration) limitful.ClaimDecision {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.awaited = true
	b.denials.add(b.member(claim), retryAfter)
	return limitful.ClaimDecision{RetryAfter: retryAfter}
}

// decideLocally grants out of this instance's part of the limit. It does not
// decide if the health has changed or is settling.
func (b *accurateBudget) decideLocally(claim limitful.SynchronizationClaim, doubtUntil time.Time) (decision limitful.ClaimDecision, decided bool, err error) {
	h := b.provider.healthcheck
	member := b.member(claim)
	b.mu.Lock()
	// Checked under the lock that a reconciliation takes: either it sees the
	// start below, or this sees that the recovery has begun.
	state, _, settled := h.state()
	if state == healthy || !isClosed(settled) || b.starts[member] != nil {
		b.mu.Unlock()
		return decision, false, nil
	}
	b.sweep()
	s := &start{claim: claim, at: h.clock.Now(), slot: holdsSlot(claim), uncounted: claim.Per > 0, known: !doubtUntil.IsZero(), doubtUntil: doubtUntil}
	b.starts[member] = s
	b.use(claim)
	b.mu.Unlock()

	decision, err = claimLocally(context.Background(), b.local, claim, h.divisor(claim, h.Snapshot().LiveInstances))
	if decision.Granted != nil {
		return decision, true, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.starts, member)
	if s.known {
		b.remove(member, removal{claim: claim, refund: true, doubtUntil: doubtUntil})
	}
	return decision, true, err
}

// giveBack ends a claim: its slot is free, and if its job never started its
// credits are too. It returns when Redis knows, or has been lost.
func (b *accurateBudget) giveBack(claim limitful.SynchronizationClaim, unused bool) {
	member := b.member(claim)
	refund := unused && claim.Per > 0
	b.mu.Lock()
	s := b.starts[member]
	// Redis alone remembers a rate claim that holds no slot.
	tell := s == nil && refund
	var doubtUntil time.Time
	if s != nil {
		doubtUntil = s.doubtUntil
		tell = s.known && (s.slot || refund)
		s.slot = false
		if refund {
			s.uncounted = false
		}
		if !s.uncounted {
			delete(b.starts, member)
		}
	}
	if tell {
		b.remove(member, removal{claim: claim, refund: refund, doubtUntil: doubtUntil})
	}
	b.mu.Unlock()

	grant := limitful.GrantedClaim{Claim: claim}
	if unused {
		_ = b.local.Withdraw(context.Background(), grant) // never fails
	} else {
		_ = b.local.Release(context.Background(), grant) // never fails
	}
	if tell {
		b.tell(member)
	}
}

// undo takes back a claim that Redis may have granted although its caller
// heard of no decision.
func (b *accurateBudget) undo(claim limitful.SynchronizationClaim, doubtUntil time.Time) {
	member := b.member(claim)
	b.mu.Lock()
	b.remove(member, removal{claim: claim, refund: true, doubtUntil: doubtUntil})
	b.mu.Unlock()
	b.tell(member)
}

// remove notes that Redis has to forget a member, without weakening a removal
// that is already due. b.mu is held.
func (b *accurateBudget) remove(member string, r removal) {
	if due := b.removed[member]; due != nil {
		if due.refund && !r.refund {
			r.claim, r.refund = due.claim, true
		}
		if due.doubtUntil.After(r.doubtUntil) {
			r.doubtUntil = due.doubtUntil
		}
	}
	b.removed[member] = &r
}

// tell removes one claim from Redis now. If that is not possible, the next
// reconciliation does it.
func (b *accurateBudget) tell(member string) {
	h := b.provider.healthcheck
	state, generation, _ := h.state()
	if state != healthy {
		return
	}
	if err := b.sendRemovals([]string{member}); err != nil {
		h.lost(err, generation)
		return
	}
	b.signalAwaited()
}

// signalAwaited lets denied claims ask again.
func (b *accurateBudget) signalAwaited() {
	b.mu.Lock()
	awaited := b.awaited
	b.awaited = false
	b.mu.Unlock()
	if awaited {
		b.watchers.signal()
	}
}

// disconnected forgets the configurations when no controller is left to use
// them, because the next one may count its epochs from the start.
func (b *accurateBudget) disconnected() {
	if !b.watchers.empty() {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	clear(b.rules)
}

// use notes the configuration of a claim. Heartbeats keep the newest one in
// force. b.mu is held.
func (b *accurateBudget) use(claim limitful.SynchronizationClaim) {
	if newest, ok := b.rules[claim.Group]; ok && claim.Epoch < newest.claim.Epoch {
		return
	}
	now := b.provider.healthcheck.clock.Now()
	if _, known := b.rules[claim.Group]; !known && len(b.rules) >= b.sweepRulesAt {
		for group, r := range b.rules {
			if now.Sub(r.usedAt) > b.provider.healthcheck.staleAfter {
				delete(b.rules, group)
			}
		}
		b.sweepRulesAt = max(sweepRulesAt, 2*len(b.rules))
	}
	b.rules[claim.Group] = rule{claim: claim, usedAt: now}
}

// sweep forgets locally granted starts that no window counts any more. b.mu is
// held.
func (b *accurateBudget) sweep() {
	if len(b.starts) < b.sweepAt {
		return
	}
	now := b.provider.healthcheck.clock.Now()
	for member, s := range b.starts {
		b.forget(member, s, now)
	}
	b.sweepAt = max(sweepStartsAt, 2*len(b.starts))
}

// forget drops the credits of a start once they have come back by themselves.
// b.mu is held.
func (b *accurateBudget) forget(member string, s *start, now time.Time) {
	if !s.uncounted || now.Sub(s.at) <= memoryOf(s.claim) {
		return
	}
	s.uncounted = false
	if !s.slot {
		delete(b.starts, member)
	}
}

// memoryOf is how long a start can make a difference to a rate.
func memoryOf(claim limitful.SynchronizationClaim) time.Duration {
	if claim.Strategy.Kind() != limitful.TokenBucketKind {
		return claim.Per
	}
	periods := float64(claim.Strategy.Capacity()) / float64(claim.Limit)
	return time.Duration(periods * float64(claim.Per))
}

// idle reports whether nobody would notice if the budget were created anew.
func (b *accurateBudget) idle() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.provider.healthcheck.clock.Now()
	for _, r := range b.rules {
		if now.Sub(r.usedAt) <= b.provider.healthcheck.staleAfter {
			return false
		}
	}
	return len(b.starts) == 0 && len(b.removed) == 0 && b.watchers.empty()
}

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// denialLog keeps the latest denials for a repeated claim. Its zero value is
// empty.
type denialLog struct {
	after map[string]time.Duration
	ring  []string
	next  int
}

const rememberedDenials = 1024

func (l *denialLog) get(member string) (time.Duration, bool) {
	after, ok := l.after[member]
	return after, ok
}

func (l *denialLog) add(member string, after time.Duration) {
	if l.after == nil {
		l.after = make(map[string]time.Duration)
	}
	if _, repeated := l.after[member]; !repeated {
		if len(l.ring) < rememberedDenials {
			l.ring = append(l.ring, member)
		} else {
			delete(l.after, l.ring[l.next])
			l.ring[l.next] = member
			l.next = (l.next + 1) % rememberedDenials
		}
	}
	l.after[member] = after
}
