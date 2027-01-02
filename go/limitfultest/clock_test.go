package limitfultest_test

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

var start = time.Unix(1_000, 0)

func TestAdvanceRunsDueFunctionsInOrderAtTheirInstant(t *testing.T) {
	clock := limitfultest.NewManualClock(start)
	var ran []string
	at := func(name string, d time.Duration) {
		clock.AfterFunc(d, func() {
			ran = append(ran, name)
			if want := start.Add(d); !clock.Now().Equal(want) {
				t.Errorf("%s ran at %v, want %v", name, clock.Now(), want)
			}
		})
	}
	at("late", 3*time.Second)
	at("tie-1", time.Second)
	at("tie-2", time.Second)
	at("never", 5*time.Second)

	clock.Advance(4 * time.Second)

	if want := []string{"tie-1", "tie-2", "late"}; !slices.Equal(ran, want) {
		t.Errorf("ran %v, want %v", ran, want)
	}
	if !clock.Now().Equal(start.Add(4*time.Second)) || clock.Pending() != 1 {
		t.Errorf("now %v, pending %d", clock.Now(), clock.Pending())
	}
}

func TestFunctionsScheduledWhileSteppingRunWhenDue(t *testing.T) {
	clock := limitfultest.NewManualClock(start)
	ticks := 0
	var tick func()
	tick = func() {
		ticks++
		clock.AfterFunc(time.Second, tick)
	}
	clock.AfterFunc(time.Second, tick)
	clock.Set(start.Add(3500 * time.Millisecond))
	if ticks != 3 || clock.Pending() != 1 {
		t.Errorf("ticks %d, pending %d", ticks, clock.Pending())
	}
}

func TestStopPreventsTheCallOnce(t *testing.T) {
	clock := limitfultest.NewManualClock(start)
	stop := clock.AfterFunc(time.Second, func() { t.Error("stopped function ran") })
	if !stop() || stop() {
		t.Error("stop must report true once")
	}
	clock.Advance(time.Minute)

	stop = clock.AfterFunc(-time.Second, func() {})
	clock.Advance(0)
	if stop() {
		t.Error("stop reported true after the call")
	}
}

func TestTimeNeverMovesBackwards(t *testing.T) {
	clock := limitfultest.NewManualClock(start)
	for name, move := range map[string]func(){
		"Advance": func() { clock.Advance(-1) },
		"Set":     func() { clock.Set(start.Add(-1)) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s moved backwards without a panic", name)
				}
			}()
			move()
		}()
	}
	clock.Advance(time.Second) // still usable
}

func TestANilFunctionIsRefused(t *testing.T) {
	clock := limitfultest.NewManualClock(start)
	defer func() {
		if recover() == nil || clock.Pending() != 0 {
			t.Errorf("scheduled a nil function, pending %d", clock.Pending())
		}
	}()
	clock.AfterFunc(time.Second, nil)
}

func TestManualClockIsSafeForConcurrentUse(t *testing.T) {
	clock := limitfultest.NewManualClock(start)
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			for range 50 {
				stop := clock.AfterFunc(time.Millisecond, func() {})
				clock.Advance(time.Millisecond)
				clock.Now()
				stop()
			}
		})
	}
	group.Wait()
	if clock.Pending() != 0 || !clock.Now().Equal(start.Add(400*time.Millisecond)) {
		t.Errorf("pending %d, now %v", clock.Pending(), clock.Now())
	}
}
