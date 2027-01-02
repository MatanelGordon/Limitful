package limitful

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// AC-014, AC-018: an overclock needs demand in every one of several samples.
func TestOverclockNeedsSustainedDemand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPlant(t, 120, WithAdaptive(DefaultOverclockPolicy(100)))
		defer p.adaptation.stop()
		p.wantLimit(t, 100)
		p.load(100, 5)
		p.adaptation.begin()
		p.evaluations(raiseAfter-1, true)
		p.wantLimit(t, 100)
		p.wantEvents(t, slices.Repeat([]string{"120!=100 not-sustained"}, raiseAfter-1)...)

		p.load(50, 0) // one quiet sample starts the count again
		p.evaluations(1, true)
		p.load(100, 5)
		p.evaluations(raiseAfter-1, true)
		p.wantLimit(t, 100)
		p.take()
		p.evaluations(1, true)
		p.wantLimit(t, 120)
		p.wantEvents(t, "100->120 sustained-demand")
		want := CapacitySnapshot{Nominal: 100, Effective: 120, Minimum: 1, Maximum: 120, Reason: "sustained-demand"}
		if got := p.snapshot(); got != want {
			t.Errorf("got %+v, want %+v", got, want)
		}
	})
}

// AC-006: full slots from which nothing useful comes back, for example because
// the dependency hangs, are not a reason to send it more.
func TestOverclockNeedsASuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPlant(t, 120, WithAdaptive(DefaultOverclockPolicy(100)), WithClassify(classifyForTest))
		defer p.adaptation.stop()
		p.load(100, 5)
		p.adaptation.begin()
		p.evaluations(raiseAfter, false)
		p.adaptation.finished(time.Now(), errOther)
		p.adaptation.finished(time.Now(), errBadInput)
		p.adaptation.finished(time.Now(), errBlip)
		p.take()
		p.evaluations(1, false)
		p.wantLimit(t, 100)
		p.wantEvents(t, "120!=100 no-success")
		p.evaluations(1, true)
		p.wantLimit(t, 120)
	})
}

// AC-015, AC-017: an overclock ends by itself, and a cooldown follows.
func TestOverclockExpiresAndCoolsDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPlant(t, 120, WithAdaptive(DefaultOverclockPolicy(100)))
		defer p.adaptation.stop()
		p.overclock(t)
		const overclocked = int(overclockFor / evaluateEvery)
		p.evaluations(overclocked-1, true)
		p.wantLimit(t, 120)
		p.evaluations(1, true)
		p.wantLimit(t, 100)
		// The evaluation of this instant may come after the end, and then asks
		// for more.
		if got := p.take(); !slices.Contains(got, "120->100 expired") {
			t.Errorf("got events %q", got)
		}

		p.load(100, 5)
		const cooling = int(cooldownFor / evaluateEvery)
		p.evaluations(cooling-1, true)
		p.wantEvents(t, slices.Repeat([]string{"120!=100 cooling-down"}, cooling-1)...)
		p.evaluations(raiseAfter-1, true)
		p.wantLimit(t, 100)
		p.evaluations(1, true)
		p.wantLimit(t, 120)
	})
}

// AC-015: an overclock ends in time even if no evaluation does, and what the
// late evaluation says cannot bring it back.
func TestOverclockExpiresWhileAFunctionBlocks(t *testing.T) {
	for name, arrange := range map[string]func(blocked *bool, block func()) []RateOption{
		"policy": func(blocked *bool, block func()) []RateOption {
			return []RateOption{WithAdaptive(brokenOverclock{blocked, block})}
		},
		"safety": func(blocked *bool, block func()) []RateOption {
			return []RateOption{WithAdaptive(DefaultOverclockPolicy(100)), WithSafety(func() (bool, bool) {
				if *blocked {
					block()
				}
				return true, true
			})}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				blocked, release := false, make(chan struct{})
				p := newPlant(t, 120, arrange(&blocked, func() { <-release })...)
				defer p.adaptation.stop()
				p.adaptation.limit.nominal = 100 // brokenOverclock hides its nominal value
				p.adaptation.limit.effective = 100
				p.overclock(t)
				blocked = true
				p.evaluations(int(overclockFor/evaluateEvery)-1, false)
				p.wantLimit(t, 120)
				p.evaluations(1, false)
				p.wantLimit(t, 100)
				p.wantEvents(t, "120->100 expired")
				close(release)
				synctest.Wait()
				p.wantLimit(t, 100)
				p.wantEvents(t, "120!=100 cooling-down")
			})
		})
	}
}

// A controller cannot look into a policy around the shipped one and takes its
// own number as nominal. The shipped policy then keeps to its value and never
// overclocks, because nothing would end that.
func TestWrappedDefaultPolicyStaysAtItsNominal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wrapped := AdaptiveCapacityFunc(DefaultOverclockPolicy(100).Propose)
		p := newPlant(t, 120, WithAdaptive(wrapped))
		defer p.adaptation.stop()
		p.load(120, 5)
		p.adaptation.begin()
		p.evaluations(1, true)
		p.wantLimit(t, 100)
		p.wantEvents(t, "120->100 wrapped")
		p.load(100, 5)
		p.evaluations(3*raiseAfter, true)
		p.wantLimit(t, 100)
		p.wantEvents(t)
	})
}

// AC-002, AC-003, AC-004, AC-005, AC-006, AC-007, AC-008: only an outcome the
// caller called throttled or overloaded lowers the limit.
func TestOnlyExplicitPressureLowersTheLimit(t *testing.T) {
	cancelled := &Error{Kind: ErrCancelled, Stage: Executing, Cause: context.DeadlineExceeded}
	timedOut := &Error{Kind: ErrTimedOut, Stage: Execution, Cause: context.Canceled}
	overloadedOnTimeout := func(err error) OutcomeClass {
		if errors.Is(err, ErrTimedOut) {
			return Overloaded
		}
		return TransientFailure
	}
	always := func(c OutcomeClass) func(error) OutcomeClass { return func(error) OutcomeClass { return c } }
	for name, test := range map[string]struct {
		classify func(error) OutcomeClass
		err      error
		limit    int
	}{
		"throttled":                 {classifyForTest, &TaskError{Err: errQuota}, 100},
		"overloaded":                {classifyForTest, &TaskError{Err: errSaturated}, 100},
		"execution timeout":         {overloadedOnTimeout, timedOut, 100},
		"transient":                 {classifyForTest, errBlip, 120},
		"caller error":              {classifyForTest, errBadInput, 120},
		"ignored":                   {classifyForTest, errOther, 120},
		"no classifier":             {nil, errQuota, 120},
		"no classifier, panic":      {nil, &TaskError{Err: &PanicError{Value: "x"}}, 120},
		"cancelled by the caller":   {always(Throttled), cancelled, 120},
		"context error returned":    {always(Throttled), &TaskError{Err: context.Canceled}, 120},
		"success is not classified": {always(Throttled), nil, 120},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				options := []RateOption{WithAdaptive(DefaultOverclockPolicy(100))}
				if test.classify != nil {
					options = append(options, WithClassify(test.classify))
				}
				p := newPlant(t, 120, options...)
				defer p.adaptation.stop()
				p.overclock(t)
				for range 50 {
					p.adaptation.finished(time.Now(), test.err)
				}
				p.evaluations(1, false)
				p.wantLimit(t, test.limit)
			})
		})
	}
}

// AC-022: the policy sees one consistent sample of the window that just ended.
func TestObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got Observation
		policy := AdaptiveCapacityFunc(func(o Observation) CapacityProposal {
			got = o
			return CapacityProposal{Target: o.Effective}
		})
		p := newPlant(t, 8, WithAdaptive(policy), WithClassify(classifyForTest))
		defer p.adaptation.stop()
		p.load(4, 3)
		p.adaptation.begin()
		for _, err := range []error{nil, nil, errBlip, errQuota, errSaturated, errSaturated, errBadInput, errOther} {
			p.adaptation.finished(time.Now(), err)
		}
		p.evaluations(1, false)
		want := Observation{
			Nominal: 8, Effective: 8, Minimum: 1, Maximum: 8,
			Queued: 3, Throttled: 1, Overloaded: 2, Utilization: 0.5, Throughput: 6,
			Interval: evaluateEvery, Safe: true, Fresh: true,
		}
		if got != want {
			t.Errorf("got  %+v\nwant %+v", got, want)
		}
		p.load(20, 0) // more than the limit, as right after a reduction
		p.evaluations(1, false)
		if got.Throttled != 0 || got.Throughput != 0 || got.Utilization != 1 {
			t.Errorf("the second window is %+v", got)
		}
	})
}

// AC-011: a proposal is clamped, whatever number it holds.
func TestProposalsAreClamped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target := 1 << 40
		p := newPlant(t, 10, WithAdaptive(follow(&target)))
		defer p.adaptation.stop()
		p.load(10, 1)
		p.adaptation.begin()
		p.evaluations(1, true)
		p.wantLimit(t, 10)
		p.wantEvents(t, fmt.Sprintf("%d!=10 above-ceiling", target))
		target = -3
		p.evaluations(1, true)
		p.wantLimit(t, 1)
		p.wantEvents(t, "10->1 test")
		target = 0
		p.evaluations(1, true)
		p.wantLimit(t, 1)
		p.wantEvents(t, "0!=1 below-minimum")
		target = 50
		p.evaluations(raiseAfter, true)
		p.wantLimit(t, 10)
	})
}

// D-266: the ceiling holds and the setup is reported, not refused.
func TestNominalAtOrAboveTheCeiling(t *testing.T) {
	for _, nominal := range []int{10, 15} {
		synctest.Test(t, func(t *testing.T) {
			p := newPlant(t, 10, WithAdaptive(DefaultOverclockPolicy(nominal)))
			defer p.adaptation.stop()
			if got := p.adaptation.warnings(); len(got) != 1 {
				t.Errorf("got warnings %v", got)
			}
			p.load(10, 5)
			p.adaptation.begin()
			p.evaluations(2*raiseAfter, true)
			p.load(1, 0)
			p.evaluations(1, true)
			p.wantLimit(t, 10)
			p.wantEvents(t)
		})
	}
}

// AC-016: doubt about the dependency ends an overclock at once and prevents
// the next one, for a policy that ignores it too.
func TestSafetySignalCapsAtNominal(t *testing.T) {
	for name, test := range map[string]struct {
		read   func() (bool, bool)
		events []string
	}{
		"unsafe": {func() (bool, bool) { return false, true }, []string{"120->100 unsafe"}},
		"stale":  {func() (bool, bool) { return true, false }, []string{"120->100 stale"}},
		"absent": {func() (bool, bool) { return false, false }, []string{"120->100 stale"}},
		"panic":  {func() (bool, bool) { panic("no reading") }, []string{"failed safety", "120->100 safety-failed"}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				read := func() (bool, bool) { return true, true }
				p := newPlant(t, 120, WithAdaptive(DefaultOverclockPolicy(100)),
					WithSafety(func() (bool, bool) { return read() }))
				defer p.adaptation.stop()
				p.overclock(t)
				read = test.read
				p.evaluations(1, true)
				p.wantLimit(t, 100)
				p.wantEvents(t, test.events...)
				p.evaluations(3*raiseAfter, true)
				p.wantLimit(t, 100)
			})
		})
	}
}

// A bad reading changes nothing for a policy that asks for no more than nominal,
// so there is no refusal to report.
func TestDoubtWithoutARefusalIsNoEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPlant(t, 120, WithAdaptive(DefaultOverclockPolicy(100)),
			WithSafety(func() (bool, bool) { return false, true }))
		defer p.adaptation.stop()
		p.load(10, 0)
		p.adaptation.begin()
		p.evaluations(3, true)
		p.wantEvents(t)
	})
}

// A safety function that fails gives no reading: the policy sees neither a safe
// nor a fresh one.
func TestFailedSafetyIsNeitherSafeNorFresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := Observation{Safe: true, Fresh: true}
		p := newPlant(t, 10, WithSafety(func() (bool, bool) { panic("no reading") }),
			WithAdaptive(AdaptiveCapacityFunc(func(o Observation) CapacityProposal {
				got = o
				return CapacityProposal{Target: o.Nominal}
			})))
		defer p.adaptation.stop()
		p.load(1, 0)
		p.adaptation.begin()
		p.evaluations(1, false)
		if got.Safe || got.Fresh {
			t.Errorf("the policy saw %+v", got)
		}
	})
}

// A custom policy may go below nominal while the signal is bad: the signal
// limits it from above only, so it never raises a lowered limit by itself.
func TestDoubtNeverRaisesALoweredLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target, safe := 4, true
		p := newPlant(t, 10, WithAdaptive(follow(&target)),
			WithSafety(func() (bool, bool) { return safe, true }))
		defer p.adaptation.stop()
		p.load(4, 5)
		p.adaptation.begin()
		p.evaluations(1, true)
		safe = false
		p.evaluations(2*raiseAfter, true)
		p.wantLimit(t, 4)
		target = 2
		p.evaluations(1, true)
		p.wantLimit(t, 2)
	})
}

// AC-010: whatever a caller's function does, an overclock ends, nothing else
// breaks, and the failure is reported.
func TestFailingFunctionsEndAnOverclock(t *testing.T) {
	explode := func() { panic("broken") }
	for name, test := range map[string]struct {
		arrange func(broken *bool) []RateOption
		events  []string
	}{
		"policy panics": {func(broken *bool) []RateOption {
			return []RateOption{WithAdaptive(brokenOverclock{broken, explode})}
		}, []string{"failed policy", "120->100 policy-failed"}},
		"policy exits": {func(broken *bool) []RateOption {
			return []RateOption{WithAdaptive(brokenOverclock{broken, runtime.Goexit})}
		}, []string{"failed policy", "120->100 policy-failed"}},
		"safety exits": {func(broken *bool) []RateOption {
			return []RateOption{WithAdaptive(DefaultOverclockPolicy(100)), WithSafety(func() (bool, bool) {
				if *broken {
					runtime.Goexit()
				}
				return true, true
			})}
		}, []string{"failed safety", "120->100 safety-failed"}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				broken := false
				p := newPlant(t, 120, test.arrange(&broken)...)
				defer p.adaptation.stop()
				p.adaptation.limit.nominal = 100 // brokenOverclock hides its nominal value
				p.adaptation.limit.effective = 100
				p.overclock(t)
				broken = true
				p.evaluations(1, true)
				p.wantLimit(t, 100)
				p.wantEvents(t, test.events...)
				broken = false // and evaluations go on
				p.load(100, 5)
				p.evaluations(int(cooldownFor/evaluateEvery)+raiseAfter, true)
				p.wantLimit(t, 120)
			})
		})
	}
}

type brokenOverclock struct {
	broken *bool
	fail   func()
}

func (b brokenOverclock) Propose(o Observation) CapacityProposal {
	if *b.broken {
		b.fail()
	}
	return DefaultOverclockPolicy(100).Propose(o)
}

func (brokenOverclock) Check(int) []ConfigWarning { return nil }

// AC-010: a policy that breaks after it lowered the limit gives up its say, so
// the limit returns to nominal, but not with a jump.
func TestFailingPolicyRestoresALoweredLimitSlowly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broken := false
		p := newPlant(t, 10, WithAdaptive(AdaptiveCapacityFunc(func(Observation) CapacityProposal {
			if broken {
				panic("broken")
			}
			return CapacityProposal{Target: 4, Reason: "pressure"}
		})))
		defer p.adaptation.stop()
		p.load(4, 5)
		p.adaptation.begin()
		p.evaluations(1, false)
		broken = true
		p.evaluations(raiseAfter-1, false)
		p.wantLimit(t, 4)
		p.take()
		p.evaluations(1, false)
		p.wantLimit(t, 10)
		p.wantEvents(t, "failed policy", "4->10 policy-failed")
	})
}

// AC-010: a classifier that fails ends an overclock with that outcome, not
// with the next evaluation.
func TestFailingClassifierEndsAnOverclockAtOnce(t *testing.T) {
	for name, classify := range map[string]func(error) OutcomeClass{
		"panic":         func(error) OutcomeClass { panic("broken") },
		"exit":          func(error) OutcomeClass { runtime.Goexit(); return Success },
		"unknown class": func(error) OutcomeClass { return OutcomeClass(42) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newPlant(t, 120, WithAdaptive(DefaultOverclockPolicy(100)), WithClassify(classify))
				defer p.adaptation.stop()
				p.overclock(t)
				go p.adaptation.finished(time.Now(), errOther)
				synctest.Wait()
				p.wantLimit(t, 100)
				p.wantEvents(t, "failed classifier", "120->100 classifier-failed")
			})
		})
	}
}

// A classifier that fails while an overclock is being earned starts the count
// again: the window's outcomes are not all known.
func TestFailingClassifierPreventsAnOverclock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPlant(t, 120, WithAdaptive(DefaultOverclockPolicy(100)),
			WithClassify(func(error) OutcomeClass { panic("broken") }))
		defer p.adaptation.stop()
		p.load(100, 5)
		p.adaptation.begin()
		p.evaluations(raiseAfter-1, true)
		p.adaptation.finished(time.Now(), errOther)
		p.evaluations(1, true)
		p.wantLimit(t, 100)
		p.evaluations(raiseAfter-1, true)
		p.wantLimit(t, 100)
		p.evaluations(1, true)
		p.wantLimit(t, 120)
	})
}

// AC-010: a classifier that fails now and then does not hold down a limit that
// the policy wants back at nominal.
func TestFailingClassifierDoesNotPinALoweredLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target := 4
		p := newPlant(t, 10, WithAdaptive(follow(&target)), WithClassify(func(error) OutcomeClass { panic("broken") }))
		defer p.adaptation.stop()
		p.load(4, 5)
		p.adaptation.begin()
		p.evaluations(1, true)
		p.wantLimit(t, 4)
		target = 10
		for range raiseAfter {
			p.adaptation.finished(time.Now(), errOther)
			p.evaluations(1, true)
		}
		p.wantLimit(t, 10)
	})
}

// The refusal of the last job before a rest lowers the limit, but not for as
// long as the owner rests.
func TestLoweredLimitRecoversWhileIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPlant(t, 12, WithClassify(classifyForTest),
			WithAdaptive(AdaptiveCapacityFunc(func(o Observation) CapacityProposal {
				if o.Throttled > 0 {
					return CapacityProposal{Target: o.Effective / 2, Reason: "pressure"}
				}
				return CapacityProposal{Target: o.Nominal, Reason: "normal"}
			})))
		defer p.adaptation.stop()
		p.adaptation.begin()
		p.adaptation.finished(time.Now(), errQuota)
		p.evaluations(1, false)
		p.wantLimit(t, 6)
		time.Sleep(time.Hour)
		synctest.Wait()
		p.wantLimit(t, 12)
		p.wantEvents(t, slices.Concat([]string{"12->6 pressure"},
			slices.Repeat([]string{"12!=6 not-sustained"}, raiseAfter-1), []string{"6->12 normal"})...)
	})
}

// One burst of refusals lowers the limit once: jobs that started under the
// higher limit say nothing about the lower one.
func TestPressureFromBeforeAReductionDoesNotCountAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		halve := AdaptiveCapacityFunc(func(o Observation) CapacityProposal {
			if o.Throttled > 0 {
				return CapacityProposal{Target: o.Effective / 2, Reason: "pressure"}
			}
			return CapacityProposal{Target: o.Effective, Reason: "normal"}
		})
		p := newPlant(t, 16, WithAdaptive(halve), WithClassify(classifyForTest))
		defer p.adaptation.stop()
		p.load(16, 5)
		p.adaptation.begin()
		old := time.Now()
		p.adaptation.finished(old, errQuota)
		p.evaluations(1, false)
		p.wantLimit(t, 8)
		p.adaptation.finished(old, errQuota)
		p.evaluations(1, false)
		p.wantLimit(t, 8)
		p.adaptation.finished(time.Now(), errQuota)
		p.evaluations(1, false)
		p.wantLimit(t, 4)
	})
}

// AC-023: the policy may use the read-only methods of its controller.
func TestPolicyMayReadItsOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var p *plant
		var seen CapacitySnapshot
		read := func() { seen = p.snapshot() }
		p = newPlant(t, 10,
			WithAdaptive(AdaptiveCapacityFunc(func(Observation) CapacityProposal {
				read()
				return CapacityProposal{Target: 5}
			})),
			WithClassify(func(error) OutcomeClass { read(); return Success }),
			WithSafety(func() (bool, bool) { read(); return true, true }))
		defer p.adaptation.stop()
		p.load(1, 1)
		p.adaptation.begin()
		p.adaptation.finished(time.Now(), errOther)
		p.evaluations(1, false)
		if seen.Effective != 10 {
			t.Errorf("got %+v", seen)
		}
		p.wantEvents(t, "10->5 custom")
	})
}

// AC-024: evaluations follow the clock and not the jobs, and an owner without
// work has no timer.
func TestEvaluationsFollowTheClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		target := 10
		p := newPlant(t, 10, WithAdaptive(AdaptiveCapacityFunc(func(Observation) CapacityProposal {
			calls++
			return CapacityProposal{Target: target}
		})))
		defer p.adaptation.stop()
		want := func(n int) {
			t.Helper()
			if calls != n {
				t.Errorf("the policy was called %d times, want %d", calls, n)
			}
		}
		time.Sleep(time.Hour)
		want(0)
		p.load(1, 0)
		for range 100 {
			p.adaptation.begin()
			p.adaptation.finished(time.Now(), nil)
		}
		want(0)
		p.evaluations(3, false)
		want(3)
		p.load(0, 0)
		time.Sleep(time.Hour)
		synctest.Wait()
		want(4)

		// An idle owner still gets its limit back before it rests.
		p.load(1, 0)
		target = 5
		p.adaptation.begin()
		p.evaluations(1, false)
		p.wantLimit(t, 5)
		target = 10
		p.load(0, 0)
		time.Sleep(time.Hour)
		synctest.Wait()
		p.wantLimit(t, 10)
		want(5 + raiseAfter + 1) // the last one sees the limit it rests at
	})
}

// Work that arrives during the last evaluation before a rest is not missed.
func TestWorkDuringTheLastEvaluationKeepsSampling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		var p *plant
		p = newPlant(t, 10, WithAdaptive(AdaptiveCapacityFunc(func(Observation) CapacityProposal {
			if calls++; calls == 1 {
				p.load(1, 0)
				p.adaptation.begin()
			}
			return CapacityProposal{Target: 10}
		})))
		defer p.adaptation.stop()
		p.adaptation.begin()
		p.evaluations(3, false)
		if calls != 3 {
			t.Errorf("the policy was called %d times, want 3", calls)
		}
	})
}

// AC-025: shutdown ends an overclock, waits for a running evaluation, ignores
// its result and leaves nothing behind.
func TestStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPlant(t, 120, WithAdaptive(DefaultOverclockPolicy(100)),
			WithClassify(func(error) OutcomeClass { panic("called after the end") }))
		p.overclock(t)
		p.adaptation.stop()
		p.wantLimit(t, 100)
		p.wantEvents(t, "120->100 shutdown")
		p.adaptation.stop()
		p.adaptation.begin()
		p.adaptation.finished(time.Now(), errOther)
		p.wantEvents(t)
	})
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		p := newPlant(t, 10, WithAdaptive(AdaptiveCapacityFunc(func(Observation) CapacityProposal {
			<-release
			return CapacityProposal{Target: 3}
		})))
		p.load(1, 0)
		p.adaptation.begin()
		p.evaluations(1, false)
		stopped := make(chan struct{})
		go func() { p.adaptation.stop(); close(stopped) }()
		synctest.Wait()
		select {
		case <-stopped:
			t.Error("stop returned while the policy was running")
		default:
		}
		close(release)
		<-stopped
		p.wantLimit(t, 10)
		p.wantEvents(t)
	})
}

// AC-025: stop also waits until the end of an overclock has been announced, so
// no event comes after it.
func TestStopWaitsForAnExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		p := newPlant(t, 120, WithAdaptive(DefaultOverclockPolicy(100)), WithSafety(func() (bool, bool) {
			return true, true
		}))
		p.overclock(t)
		p.adaptation.hub.observer = func(e Event) {
			if e.Reason == reasonExpired {
				<-release
			}
			p.record(e)
		}
		p.evaluations(int(overclockFor/evaluateEvery)+1, false)
		stopped := make(chan struct{})
		go func() { p.adaptation.stop(); close(stopped) }()
		synctest.Wait()
		select {
		case <-stopped:
			t.Error("stop returned while the expiry was being announced")
		default:
		}
		close(release)
		<-stopped
		if got := p.take(); !slices.Contains(got, "120->100 expired") {
			t.Errorf("got events %q", got)
		}
	})
}

func TestAdaptationConfiguration(t *testing.T) {
	policy := WithAdaptive(DefaultOverclockPolicy(5))
	classify := WithClassify(classifyForTest)
	safety := WithSafety(func() (bool, bool) { return true, true })
	for name, test := range map[string]struct {
		options []RateOption
		valid   bool
	}{
		"nothing":                     {nil, true},
		"everything":                  {[]RateOption{policy, classify, safety}, true},
		"classifier without a policy": {[]RateOption{classify}, false},
		"safety without a policy":     {[]RateOption{safety}, false},
	} {
		c, err := resolve(test.options, RateOption.rateOption)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.checkAdaptive(); (err == nil) != test.valid || (err != nil && !errors.Is(err, ErrInvalidConfig)) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	for name, policy := range map[string]AdaptiveCapacityPolicy{
		"nominal of zero":   DefaultOverclockPolicy(0),
		"negative nominal":  DefaultOverclockPolicy(-5),
		"check that panics": panickingCheck{},
	} {
		_, err := newAdaptation(&config{adaptive: policy, clock: systemClock{}}, 10, nil, &plant{})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

type panickingCheck struct{ AdaptiveCapacityPolicy }

func (panickingCheck) Check(int) []ConfigWarning { panic("broken") }

// Jobs, evaluations and shutdown may meet in any order.
func TestAdaptationUnderConcurrentUse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPlant(t, 12, WithAdaptive(DefaultOverclockPolicy(10)), WithClassify(func(err error) OutcomeClass {
			if errors.Is(err, errBadInput) {
				panic("broken")
			}
			return classifyForTest(err)
		}))
		p.load(10, 5)
		outcomes := []error{nil, nil, nil, errQuota, errBlip, errBadInput}
		var jobs sync.WaitGroup
		for worker := range 8 {
			jobs.Go(func() {
				for i := range 200 {
					p.adaptation.begin()
					started := time.Now()
					time.Sleep(evaluateEvery / 4)
					var err error
					if i%50 > 45 {
						err = outcomes[(i+worker)%len(outcomes)]
					}
					p.adaptation.finished(started, err)
					if s := p.snapshot(); s.Effective < 10 || s.Effective > 12 {
						t.Errorf("out of bounds: %+v", s)
					}
				}
			})
		}
		time.Sleep(40 * evaluateEvery)
		p.adaptation.stop()
		p.wantLimit(t, 10)
		jobs.Wait()
		p.wantLimit(t, 10)
	})
}
