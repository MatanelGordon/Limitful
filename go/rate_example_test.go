package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"strings"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func ExampleNewRateController() {
	// At most eight queries at once, and up to 100 more waiting.
	queries, err := limitful.NewRateController(8, limitful.WithMaxQueued(100))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer queries.Close(limitful.Drain)

	err = queries.Do(context.Background(), func(ctx context.Context) error {
		fmt.Println("querying")
		return ctx.Err()
	})
	fmt.Println(err)
	// Output:
	// querying
	// <nil>
}

func ExampleRateController_DoWith() {
	c, err := limitful.NewRateController(1)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close(limitful.Drain)

	job := limitful.JobOptions{ID: "report-7", Cost: new(3)}
	err = c.DoWith(context.Background(), job, func(context.Context) error { return nil })
	fmt.Println(errors.Is(err, limitful.ErrInvalidJobOptions))
	// Output: true
}

func ExampleCall() {
	c, err := limitful.NewRateController(4)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close(limitful.Drain)

	total, err := limitful.Call(context.Background(), c, func(context.Context) (int, error) {
		return 42, nil
	})
	fmt.Println(total, err)
	// Output: 42 <nil>
}

func ExampleWrap() {
	c, err := limitful.NewRateController(4)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close(limitful.Drain)

	shout := limitful.Wrap(c, func(_ context.Context, s string) (string, error) {
		return strings.ToUpper(s), nil
	})
	fmt.Println(shout(context.Background(), "hello"))
	// Output: HELLO <nil>
}

func ExampleWithDeduplicateBy() {
	c, err := limitful.NewRateController(4)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close(limitful.Drain)

	// While a refund of an order is queued, another one fails with
	// ErrAlreadyQueued.
	refund := limitful.WrapDo(c, func(_ context.Context, order string) error {
		fmt.Println("refunding", order)
		return nil
	}, limitful.WithDeduplicateBy(func(order string) string { return order }))
	fmt.Println(refund(context.Background(), "A-17"))
	// Output:
	// refunding A-17
	// <nil>
}

func ExampleNamed() {
	c, err := limitful.NewRateController(4, limitful.WithObserver(func(e limitful.Event) {
		fmt.Println(e.Kind, e.TaskName)
	}))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close(limitful.Drain)

	charge := limitful.Named(c, "charge")
	_ = charge.Do(context.Background(), func(context.Context) error { return nil })
	// Output: item-complete charge
}
