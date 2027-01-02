package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func ExampleNewAsyncAccumulator() {
	// One call for up to three names, at most 10 ms after the first one.
	lookup := func(_ context.Context, names []string) ([]limitful.Outcome[int], error) {
		fmt.Println("one call for", len(names), "names")
		out := make([]limitful.Outcome[int], len(names))
		for i, name := range names {
			out[i].Value = len(name)
		}
		return out, nil
	}
	lengths, err := limitful.NewAsyncAccumulator(lookup, 3, 10*time.Millisecond)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer lengths.Close(limitful.Drain)

	var group sync.WaitGroup
	results := make([]int, 3)
	for i, name := range []string{"Ada", "Grace", "Katherine"} {
		group.Go(func() {
			results[i], _ = lengths.Submit(context.Background(), name)
		})
	}
	group.Wait()
	fmt.Println(results)
	// Output:
	// one call for 3 names
	// [3 5 9]
}

func ExampleNewAsyncAccumulatorWith() {
	// The reply comes in any order, so its outcomes carry keys.
	stock := func(context.Context, []string) ([]limitful.Outcome[int], error) {
		return []limitful.Outcome[int]{
			{Key: "pear", Err: errors.New("not sold here")},
			{Key: "apple", Value: 12},
		}, nil
	}
	a, err := limitful.NewAsyncAccumulatorWith(stock, 2, 10*time.Millisecond, limitful.BatchOptions[string, int]{
		InputKey: func(name string) string { return name },
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer a.Close(limitful.Drain)

	apples, _ := a.Enqueue(context.Background(), "apple")
	pears, _ := a.Enqueue(context.Background(), "pear")
	fmt.Println(apples.Result())
	fmt.Println(pears.Result())
	// Output:
	// 12 <nil>
	// 0 limitful: task failed: not sold here
}

func ExampleAsyncAccumulator_Enqueue() {
	insert := func(_ context.Context, rows []string) ([]limitful.Outcome[string], error) {
		fmt.Println("insert", rows)
		out := make([]limitful.Outcome[string], len(rows))
		for i, row := range rows {
			out[i].Value = strings.ToUpper(row)
		}
		return out, nil
	}
	a, err := limitful.NewAsyncAccumulator(insert, 100, time.Hour)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer a.Close(limitful.Drain)

	// One goroutine fills the batch. It reads the receipts afterwards.
	var receipts []*limitful.Receipt[string]
	for _, row := range []string{"a", "b", "c"} {
		r, err := a.Enqueue(context.Background(), row)
		if err != nil {
			fmt.Println(err)
			return
		}
		receipts = append(receipts, r)
	}
	if err := a.Flush(context.Background()); err != nil { // no more rows are coming
		fmt.Println(err)
	}
	for _, r := range receipts {
		id, _ := r.Result()
		fmt.Print(id, " ")
	}
	// Output:
	// insert [a b c]
	// A B C
}

func ExampleNewWeightedAsyncAccumulator() {
	send := func(_ context.Context, messages []string) ([]limitful.Outcome[int], error) {
		fmt.Println("send", messages)
		return make([]limitful.Outcome[int], len(messages)), nil
	}
	size := func(message string) int { return len(message) }
	a, err := limitful.NewWeightedAsyncAccumulator(send, 10, size, time.Hour, limitful.OverMaxReject)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, message := range []string{"hello", "world", "again"} {
		_, _ = a.Enqueue(context.Background(), message)
	}
	_, err = a.Submit(context.Background(), "far too long for one batch")
	fmt.Println(errors.Is(err, limitful.ErrInvalidWeight))
	a.Close(limitful.Drain)
	// Unordered output:
	// true
	// send [hello world]
	// send [again]
}
