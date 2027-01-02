package limitful

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// slowGate takes its time over the price of a job, which comes before the
// engine admits it.
type slowGate struct {
	gate
	delay time.Duration
}

func (g slowGate) price(requested *int) (int, error) {
	time.Sleep(g.delay)
	return g.gate.price(requested)
}

// The evaluations start again together with the admission of a job. One that
// falls between the call and the admission finds no work and rests, and must
// not leave the job unobserved.
func TestEvaluationJustBeforeAnAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := NewRateController(12, WithClassify(classifyForTest),
			WithAdaptive(AdaptiveCapacityFunc(func(o Observation) CapacityProposal {
				if o.Throttled > 0 {
					return CapacityProposal{Target: o.Minimum, Reason: "pressure"}
				}
				return CapacityProposal{Target: o.Nominal, Reason: "normal"}
			})))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(Drain)
		if err := c.Do(t.Context(), func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
		c.engine.Lock() // an evaluation reads the gate
		c.engine.gate = slowGate{c.engine.gate, evaluateEvery}
		c.engine.Unlock()
		time.Sleep(evaluateEvery / 2)
		_ = c.Do(t.Context(), func(context.Context) error { // the evaluation comes while this is priced
			time.Sleep(evaluateEvery * 5 / 4)
			return errQuota
		})
		time.Sleep(evaluateEvery)
		synctest.Wait()
		if got := c.Snapshot().Effective; got != 1 {
			t.Errorf("the limit is %d, want 1: the refusal was not seen", got)
		}
	})
}
