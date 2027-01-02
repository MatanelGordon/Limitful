package limitful

import "fmt"

// violation is a reply of a batch function, or a behaviour of a controller,
// that breaks its contract.
type violation struct{ reason string }

func (v *violation) Error() string { return v.reason }

// Is reports whether target is [ErrContractViolation].
func (v *violation) Is(target error) bool { return target == ErrContractViolation }

func violated(format string, args ...any) error { return &violation{fmt.Sprintf(format, args...)} }

// correlate returns one outcome for each item, in the items' order, or why the
// outcomes do not match the items.
func (b *batcher[I, O]) correlate(items []*batchItem[I, O], outcomes []Outcome[O]) ([]Outcome[O], error) {
	if b.functions.InputKey != nil {
		return correlateByKey(items, outcomes)
	}
	if len(outcomes) > len(items) || len(outcomes) < len(items) && !b.config.lenient {
		return nil, violated("the batch function returned %d outcomes for %d items", len(outcomes), len(items))
	}
	matched := make([]Outcome[O], len(items))
	for i := copy(matched, outcomes); i < len(matched); i++ {
		matched[i].Err = violated("the batch function returned outcomes for only the first %d of %d items", len(outcomes), len(items))
	}
	return matched, nil
}

// correlateByKey leaves the keys out of its errors: they may be personal data.
func correlateByKey[I, O any](items []*batchItem[I, O], outcomes []Outcome[O]) ([]Outcome[O], error) {
	wanted := make(map[string]int, len(items))
	for _, it := range items {
		wanted[it.key]++
	}
	byKey := make(map[string][]Outcome[O], len(items))
	for i, o := range outcomes {
		if wanted[o.Key] == 0 {
			return nil, violated("outcome %d of %d has a key that no item has", i+1, len(outcomes))
		}
		byKey[o.Key] = append(byKey[o.Key], o)
	}
	used := make(map[string]int, len(wanted))
	matched := make([]Outcome[O], len(items))
	for i, it := range items {
		switch found := byKey[it.key]; len(found) {
		case 0:
			return nil, violated("no outcome has the key of item %d of %d", i+1, len(items))
		case 1:
			matched[i] = found[0]
		case wanted[it.key]:
			matched[i] = found[used[it.key]]
			used[it.key]++
		default:
			return nil, violated("%d outcomes share the key of %d items", len(found), wanted[it.key])
		}
	}
	return matched, nil
}
