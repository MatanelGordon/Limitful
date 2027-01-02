package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

func ExampleNewThroughputController() {
	// A vendor allows 60 calls in every minute, however they are spread. Up to
	// 120 more wait for their turn.
	vendor, err := limitful.NewThroughputController(60, time.Minute, limitful.SlidingWindow(),
		limitful.WithMaxQueued(120))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer vendor.Close(limitful.Drain)

	err = vendor.Do(context.Background(), func(ctx context.Context) error {
		fmt.Println("calling")
		return ctx.Err()
	})
	fmt.Println(err)
	// Output:
	// calling
	// <nil>
}

func ExampleThroughputController_DoWith() {
	c, err := limitful.NewThroughputController(10, time.Hour, limitful.FixedWindow())
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close(limitful.Drain)
	send := func(context.Context) error { return nil }

	// A large export spends eight of the ten credits.
	fmt.Println(c.DoWith(context.Background(), limitful.JobOptions{Cost: new(8)}, send))

	// Another one has to wait for the next hour. That is too late.
	late := limitful.JobOptions{Cost: new(8), Deadline: time.Now().Add(time.Second)}
	err = c.DoWith(context.Background(), late, send)
	fmt.Println(errors.Is(err, limitful.ErrDeadlineUnreachable))
	// Output:
	// <nil>
	// true
}

func ExampleThroughputController_EstimatedStartAt() {
	clock := limitfultest.NewManualClock(time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC))
	c, err := limitful.NewThroughputController(1, time.Minute, limitful.FixedWindow(), limitful.WithClock(clock))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close(limitful.Drain)
	if err := c.Do(context.Background(), func(context.Context) error { return nil }); err != nil {
		fmt.Println(err)
		return
	}

	// An HTTP handler could answer 429 with this as Retry-After.
	if next, ok := c.EstimatedStartAt(limitful.JobOptions{}); ok {
		fmt.Println(next.Kind, next.At.Sub(clock.Now()))
	}
	// Output: computed 1m0s
}

func ExampleThroughputController_AdjustQuota() {
	// A rate of 100 a minute, and 500 credits in total until somebody adds more.
	c, err := limitful.NewThroughputController(100, time.Minute, limitful.TokenBucket(100),
		limitful.WithQuota(limitful.ManualQuota(500)),
		limitful.WithObserver(func(e limitful.Event) { fmt.Println(e.Kind, e.Previous, e.Current) }))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close(limitful.Drain)

	fmt.Println(c.AdjustQuota(250))
	fmt.Println(c.AdjustQuota(-1000) != nil)
	// Output:
	// quota-adjusted 500 750
	// <nil>
	// true
}
