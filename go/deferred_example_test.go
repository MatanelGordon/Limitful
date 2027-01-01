package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func ExampleDeferredRetryQueue() {
	retries, err := limitful.NewDeferredRetryQueue(func(e limitful.Event) {
		if e.Err != nil {
			fmt.Println("notification lost:", e.Err)
			return
		}
		fmt.Println("delivered after", e.Size, "attempts")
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
