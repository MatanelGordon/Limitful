package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func ExampleRetry() {
	calls := 0
	price := func(context.Context) (int, error) {
		if calls++; calls < 3 {
			return 0, errors.New("connection reset")
		}
		return 1299, nil
	}

	cents, err := limitful.Retry(context.Background(), price, limitful.WithDelay(time.Millisecond))
	fmt.Println(cents, err, "after", calls, "attempts")
	// Output: 1299 <nil> after 3 attempts
}

func ExampleRetryDo() {
	errDeclined := errors.New("card declined")
	charge := func(context.Context) error { return errDeclined }

	err := limitful.RetryDo(context.Background(), charge,
		limitful.WithAttempts(5),
		limitful.WithBackoff(limitful.ExponentialBackoff(time.Millisecond, 10*time.Millisecond)),
		limitful.WithShouldRetry(func(err error) bool { return !errors.Is(err, errDeclined) }),
		limitful.WithOnAttempt(func(a limitful.Attempt) { fmt.Printf("attempt %d: %v\n", a.Number, a.Err) }))
	fmt.Println(err)
	// Output:
	// attempt 1: card declined
	// card declined
}
