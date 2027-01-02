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

	// While a refresh of a page is queued, another one would do the same work
	// and fails with ErrAlreadyQueued.
	refresh := limitful.WrapDo(c, func(_ context.Context, page string) error {
		fmt.Println("refreshing", page)
		return nil
	}, limitful.WithDeduplicateBy(func(page string) string { return page }))
	fmt.Println(refresh(context.Background(), "/pricing"))
	// Output:
	// refreshing /pricing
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
