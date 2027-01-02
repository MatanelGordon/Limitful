package redis

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// membersPerCall keeps each script short, because Redis does nothing else
// while one runs.
const membersPerCall = 500

// ask sends one claim to Redis.
func (b *accurateBudget) ask(claim limitful.SynchronizationClaim) (granted bool, retryAfter time.Duration, err error) {
	b.mu.Lock()
	b.use(claim)
	b.mu.Unlock()
	member := b.member(claim)
	if claim.Per == 0 {
		reply, err := b.call(claim, "claim", member)
		if err != nil {
			return false, 0, err
		}
		switch reply {
		case int64(1):
			return true, 0, nil
		case int64(0):
			return false, recheckEvery, nil
		}
		return false, 0, unexpected(reply)
	}
	reply, err := b.call(claim, "claim", member, claim.Cost)
	if err != nil {
		return false, 0, err
	}
	values, ok := reply.([]any)
	if !ok || len(values) != 2 {
		return false, 0, unexpected(reply)
	}
	answer, answered := values[0].(int64)
	wait, timed := values[1].(int64)
	switch {
	case !answered || !timed:
		return false, 0, unexpected(reply)
	case answer == 1:
		return true, 0, nil
	case wait < 0: // the credits are there, but no slot
		return false, recheckEvery, nil
	default:
		return false, max(time.Duration(wait), 1) * time.Microsecond, nil
	}
}

// reconcile brings Redis in line with this instance: it removes what is over,
// extends what runs, counts what was started without Redis and keeps the
// configuration in force.
func (b *accurateBudget) reconcile() error {
	if err := b.sendRemovals(nil); err != nil {
		return err
	}
	if err := b.extend(); err != nil {
		return err
	}
	if err := b.count(); err != nil {
		return err
	}
	for _, claim := range b.rulesInUse() {
		if _, err := b.call(claim, "touch"); err != nil {
			return err
		}
	}
	// What ended while it was being extended or counted.
	return b.sendRemovals(nil)
}

// extend renews the lease of every slot that this instance holds.
func (b *accurateBudget) extend() error {
	held := make(batches)
	b.mu.Lock()
	for member, s := range b.starts {
		if s.slot {
			s.known = true
			held.add(s.claim, member)
		}
	}
	b.mu.Unlock()
	return held.send(func(claim limitful.SynchronizationClaim, members []string) error {
		if _, err := b.call(claim, "hold", operands(members)...); err != nil {
			return err
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		for _, member := range members {
			if s := b.starts[member]; s == nil || !s.slot {
				b.forgetLater(member, &removal{claim: claim})
			}
		}
		return nil
	})
}

// forgetLater notes a removal without weakening one that is already due. b.mu
// is held.
func (b *accurateBudget) forgetLater(member string, r *removal) {
	if due := b.removed[member]; due != nil && due.refund {
		r = &removal{claim: due.claim, refund: true}
	}
	b.removed[member] = r
}

// count records the credits of starts that were granted without Redis.
func (b *accurateBudget) count() error {
	now := b.provider.healthcheck.clock.Now()
	uncounted := make(batches)
	claims := make(map[string]limitful.SynchronizationClaim)
	ages := make(map[string]time.Duration)
	var members []string
	b.mu.Lock()
	for member, s := range b.starts {
		b.forget(member, s, now)
		if s.uncounted {
			s.known = true
			claims[member], ages[member] = s.claim, max(now.Sub(s.at), 0)
			members = append(members, member)
		}
	}
	b.mu.Unlock()
	// Oldest first, because a bucket refills between two starts.
	slices.SortFunc(members, func(a, b string) int { return cmp.Compare(ages[b], ages[a]) })
	for _, member := range members {
		uncounted.add(claims[member], member)
	}
	return uncounted.send(func(claim limitful.SynchronizationClaim, members []string) error {
		args := make([]any, 0, 3*len(members))
		for _, member := range members {
			args = append(args, member, claims[member].Cost, ages[member].Microseconds())
		}
		if _, err := b.call(claim, "record", args...); err != nil {
			return err
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		for _, member := range members {
			s := b.starts[member]
			if s == nil || !s.uncounted { // withdrawn in the meantime
				b.removed[member] = &removal{claim: claims[member], refund: true}
				continue
			}
			s.uncounted = false
			if !s.slot {
				delete(b.starts, member)
			}
		}
		return nil
	})
}

// sendRemovals removes the given members, or all that are due, from Redis. One
// is forgotten only when Redis has confirmed it.
func (b *accurateBudget) sendRemovals(only []string) error {
	due := make(map[string]*removal)
	b.mu.Lock()
	if only == nil {
		for member, r := range b.removed {
			due[member] = r
		}
	}
	for _, member := range only {
		if r := b.removed[member]; r != nil {
			due[member] = r
		}
	}
	b.mu.Unlock()
	refunds, releases := make(batches), make(batches)
	for member, r := range due {
		if r.refund && r.claim.Per > 0 {
			refunds.add(r.claim, member)
		} else {
			releases.add(r.claim, member)
		}
	}
	confirm := func(members []string) {
		b.mu.Lock()
		defer b.mu.Unlock()
		for _, member := range members {
			// It may have been extended and ended once more since.
			if b.removed[member] == due[member] {
				delete(b.removed, member)
			}
		}
	}
	err := refunds.send(func(claim limitful.SynchronizationClaim, members []string) error {
		args := make([]any, 0, 2*len(members))
		for _, member := range members {
			args = append(args, member, due[member].claim.Cost)
		}
		if _, err := b.call(claim, "refund", args...); err != nil {
			return err
		}
		confirm(members)
		return nil
	})
	if err != nil {
		return err
	}
	return releases.send(func(claim limitful.SynchronizationClaim, members []string) error {
		if _, err := b.provider.backend.run(removeScript, b.slotKeys(claim), operands(members)...); err != nil {
			return err
		}
		confirm(members)
		return nil
	})
}

// clear gives back every slot for good.
func (b *accurateBudget) clear() error {
	b.stopLocal()
	b.mu.Lock()
	for member, s := range b.starts {
		if s.slot && s.known {
			b.forgetLater(member, &removal{claim: s.claim})
		}
	}
	clear(b.starts)
	b.mu.Unlock()
	return b.sendRemovals(nil)
}

// rulesInUse returns the configurations that heartbeats keep in force.
func (b *accurateBudget) rulesInUse() []limitful.SynchronizationClaim {
	b.mu.Lock()
	defer b.mu.Unlock()
	claims := make([]limitful.SynchronizationClaim, 0, len(b.rules))
	for _, r := range b.rules {
		claims = append(claims, r.claim)
	}
	return claims
}

// call runs one operation on the keys and with the limits of claim.
func (b *accurateBudget) call(claim limitful.SynchronizationClaim, operation string, operands ...any) (any, error) {
	h := b.provider.healthcheck
	ceiling := claim.GlobalConcurrency
	if ceiling == 0 {
		ceiling = -1
	}
	lease := h.staleAfter.Microseconds()
	if claim.Per == 0 {
		keys := append([]string{h.keys.config(b.name, claim.Group)}, b.slotKeys(claim)...)
		args := append([]any{operation, lease, claim.Epoch, claim.Limit, ceiling}, operands...)
		return b.provider.backend.run(claimsScript, keys, args...)
	}
	keys := h.keys.rate(b.name, claim.Group)
	if claim.GlobalConcurrency > 0 {
		keys = append(keys, b.slotKeys(claim)...)
	}
	kind, capacity := "", 0
	switch claim.Strategy.Kind() {
	case limitful.FixedWindowKind:
		kind = "fixed"
	case limitful.SlidingWindowKind:
		kind = "sliding"
	case limitful.TokenBucketKind:
		kind, capacity = "bucket", claim.Strategy.Capacity()
	}
	per := max(claim.Per.Microseconds(), 1)
	args := append([]any{operation, lease, claim.Epoch, kind, claim.Limit, per, capacity, ceiling}, operands...)
	return b.provider.backend.run(rateScript, keys, args...)
}

// slotKeys returns the sets that the slot of a claim is a member of.
func (b *accurateBudget) slotKeys(claim limitful.SynchronizationClaim) []string {
	keys := b.provider.healthcheck.keys
	switch {
	case claim.Per > 0:
		return []string{keys.allClaims(b.name)}
	case claim.Group == "" && claim.GlobalConcurrency == 0:
		return []string{keys.claims(b.name, "")}
	default:
		return []string{keys.claims(b.name, claim.Group), keys.allClaims(b.name)}
	}
}

// batches are members by what they have in common: everything that decides
// about the keys and limits of a call.
type batches map[limitful.SynchronizationClaim][]string

func (m batches) add(claim limitful.SynchronizationClaim, member string) {
	claim.ID, claim.Cost, claim.Divisor = "", 0, 0
	m[claim] = append(m[claim], member)
}

func (m batches) send(call func(limitful.SynchronizationClaim, []string) error) error {
	for claim, members := range m {
		for len(members) > 0 {
			size := min(len(members), membersPerCall)
			if err := call(claim, members[:size]); err != nil {
				return err
			}
			members = members[size:]
		}
	}
	return nil
}

func operands(members []string) []any {
	args := make([]any, len(members))
	for i, member := range members {
		args[i] = member
	}
	return args
}

func unexpected(reply any) error {
	return &backendError{reason: fmt.Sprintf("unexpected reply of type %T", reply)}
}
