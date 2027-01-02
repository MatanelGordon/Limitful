package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// Each worker takes one order per call. A call gives up after a short wait
// when there is none: Close and a smaller sample take effect only between
// calls.
func ExampleParallelWorkers() {
	orders := make(chan string, 3)
	shipped := make(chan string, 3)
	w, err := limitful.NewParallelWorkers(func(ctx context.Context) error {
		select {
		case id := <-orders:
			shipped <- id
		case <-time.After(20 * time.Millisecond): // no order: the next call waits again
		case <-ctx.Done():
		}
		return nil
	}, 2)
	if err != nil {
		fmt.Println(err)
		return
	}

	go func() {
		for _, id := range []string{"a-1", "a-2", "a-3"} {
			orders <- id
		}
		for range 3 {
			<-shipped
		}
		w.Close() // the source is idle, and the workers still stop
	}()
	fmt.Println(w.Run(context.Background()), len(orders))
	// Output: <nil> 0
}

// A failing source is called again at once, so the function itself waits
// before it gives up a call. Failures arrive as events.
func ExampleNewParallelWorkers_failures() {
	ctx, cancel := context.WithCancel(context.Background())
	poll := func(ctx context.Context) error {
		select {
		case <-time.After(time.Millisecond): // the pace while the source is down
		case <-ctx.Done():
		}
		return errors.New("source is down")
	}
	w, err := limitful.NewParallelWorkers(poll, 1, limitful.WithObserver(func(e limitful.Event) {
		if e.Kind == limitful.Failed {
			fmt.Println(e.Err)
			cancel()
		}
	}))
	if err != nil {
		fmt.Println(err)
		return
	}
	_ = w.Run(ctx)
	// Output: limitful: task failed: source is down
}

// The sampler follows the backlog of a channel. While the channel is open and
// empty, a call gives up after a short wait, so the pool can shrink. When the
// producer closes the channel, Close lets the jobs already taken finish; cancelling Run's context
// would cut them short.
func ExampleParallelWorkers_channel() {
	jobs := make(chan int, 100)
	var total atomic.Int64

	var w *limitful.ParallelWorkers
	inputClosed := sync.OnceFunc(func() { go w.Close() })
	w, err := limitful.NewParallelWorkers(func(ctx context.Context) error {
		select {
		case job, ok := <-jobs:
			if !ok {
				inputClosed()
				return nil
			}
			total.Add(int64(job))
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
		}
		return nil
	}, 8, limitful.WithMinWorkers(2), limitful.WithSample(
		func(context.Context, limitful.WorkerSnapshot) (int, error) {
			return 2 + len(jobs)/20, nil
		}))
	if err != nil {
		fmt.Println(err)
		return
	}

	for n := range 100 {
		jobs <- n + 1
	}
	close(jobs)
	fmt.Println(w.Run(context.Background()), total.Load())
	// Output: <nil> 5050
}
