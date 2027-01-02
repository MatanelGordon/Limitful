package limitful_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

type parcel struct{ number, weight int }

// bounds is what no batch may break.
type bounds struct {
	weight, size, queued int // size is zero without a bound
	overMax              limitful.OverMaxPolicy
}

// refuses says whether an item of this weight can never be batched.
func (b bounds) refuses(weight int) bool {
	return weight < 1 || weight > b.weight && b.overMax == limitful.OverMaxReject
}

func (b bounds) check(t *testing.T, batch []parcel) {
	t.Helper()
	if len(batch) == 0 || len(batch) > b.queued || b.size > 0 && len(batch) > b.size {
		t.Errorf("%+v: a batch of %d items", b, len(batch))
	}
	left := b.weight
	for _, p := range batch {
		if p.weight > left && (len(batch) > 1 || b.overMax != limitful.OverMaxRunAlone) {
			t.Errorf("%+v: a batch over its weight: %v", b, batch)
			return
		}
		left -= min(p.weight, left)
	}
}

// weightFrom is mostly small, so that batches have several items, and sometimes
// at an edge, where a sum can overflow.
func weightFrom(s *tape, limit int) int {
	switch s.next(8) {
	case 0:
		return int(s.number())
	case 1:
		return limit - s.next(3) + 1
	}
	return 1 + s.next(6)
}

// WAA-002, WAA-004, WAA-005, WAA-010, AA-003: for any weights and bounds, no
// batch is over them, except one item that runs alone, and every admitted item
// is in exactly one batch, in the order of submission.
func FuzzBatchBounds(f *testing.F) {
	seed(f, 500, 100)
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) {
			s := tape(data)
			limits := bounds{weight: 1 + s.next(20), queued: 1 + s.next(12), overMax: limitful.OverMaxPolicy(s.next(2))}
			if s.next(6) == 0 {
				limits.weight = math.MaxInt - s.next(3)
			}
			options := []limitful.WeightedOption{limitful.WithMaxQueued(limits.queued)}
			if s.next(2) == 1 {
				limits.size = 1 + s.next(5)
				options = append(options, limitful.WithMaxBatchSize(limits.size))
			}
			var ran []int // one batch runs at a time
			batch := func(_ context.Context, items []parcel) ([]limitful.Outcome[int], error) {
				limits.check(t, items)
				results := make([]limitful.Outcome[int], len(items))
				for i, p := range items {
					ran = append(ran, p.number)
					results[i].Value = p.number
				}
				return results, nil
			}
			a, err := limitful.NewWeightedAsyncAccumulator(batch, limits.weight,
				func(p parcel) int { return p.weight }, time.Hour, limits.overMax, options...)
			if err != nil {
				t.Fatal(err)
			}
			var admitted []int
			receipts := map[int]*limitful.Receipt[int]{}
			for number := 0; len(s) > 0 && number < 40; number++ {
				p := parcel{number, weightFrom(&s, limits.weight)}
				receipt, err := a.Enqueue(t.Context(), p)
				synctest.Wait()
				if err == nil {
					admitted = append(admitted, number)
					receipts[number] = receipt
				}
				// A full queue starts a batch, so only a weight can be refused.
				if refused := limits.refuses(p.weight); refused != (err != nil) ||
					refused && !errors.Is(err, limitful.ErrInvalidWeight) {
					t.Errorf("%+v: weight %d: %v", limits, p.weight, err)
				}
			}
			wantNil(t, a.Flush(t.Context()))
			for number, receipt := range receipts {
				if value, err := receipt.Result(); value != number || err != nil {
					t.Errorf("item %d: got %d, %v", number, value, err)
				}
			}
			if !slices.Equal(ran, admitted) {
				t.Errorf("%+v: ran %v, admitted %v", limits, ran, admitted)
			}
			a.Close(limitful.Drain)
		})
	})
}
