package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func ExampleDeferredRetryQueue() {
	retries, err := limitful.NewDeferredRetryQueue(func(e limitful.Event) {
		if e.Err != nil {
			fmt.Println("notification lost:", e.Err)
			return
		}
		fmt.Println("delivered after", e.Attempts, "attempts")
	}, limitful.WithDelay(time.Millisecond), limitful.WithMaxQueued(100))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer retries.Close(limitful.Drain) // finishes the accepted jobs

	calls := 0
	notify := func(context.Context) error {
		if calls++; calls == 1 {
			return errors.New("mail server busy")
		}
		return nil
	}
	if err := retries.Submit(context.Background(), notify); err != nil {
		fmt.Println("not accepted:", err)
	}
	// Output: delivered after 2 attempts
}

// A queue starts every job at once. A controller inside the job limits how many
// run together. It must have room for every job that the queue may hold, because
// a refusal is not retried.
func ExampleDeferredRetryQueue_concurrencyLimit() {
	const unfinished = 1000
	gate, err := limitful.NewRateController(8,
		limitful.WithMaxQueued(100),
		limitful.WithOverflow(limitful.Wait),
		limitful.WithMaxWaiting(unfinished))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer gate.Close(limitful.Drain) // after the queue that uses it

	var delivered atomic.Int32
	retries, err := limitful.NewDeferredRetryQueue(func(e limitful.Event) {
		if e.Err == nil {
			delivered.Add(1)
		}
	}, limitful.WithMaxQueued(unfinished))
	if err != nil {
		fmt.Println(err)
		return
	}

	send := func(context.Context) error { return nil }
	for range unfinished {
		err := retries.Submit(context.Background(), func(ctx context.Context) error { return gate.Do(ctx, send) })
		if err != nil {
			fmt.Println("not accepted:", err)
		}
	}
	retries.Close(limitful.Drain)
	fmt.Println(delivered.Load(), "delivered")
	// Output: 1000 delivered
}
