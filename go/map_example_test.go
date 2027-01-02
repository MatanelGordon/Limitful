package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"slices"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// Price a catalog of any length, a few items at a time, and keep the failures.
func ExampleMap() {
	pricing, err := limitful.NewRateController(4)
	if err != nil {
		panic(err)
	}
	defer pricing.Close(limitful.Drain)

	quote := func(_ context.Context, sku string) (int, error) {
		if sku == "" {
			return 0, errors.New("no SKU")
		}
		return 100 * len(sku), nil
	}
	total, failed := 0, 0
	skus := slices.Values([]string{"ab", "", "abc"})
	for r := range limitful.Map(context.Background(), pricing, 4, skus, quote) {
		if r.Err != nil {
			failed++
			continue
		}
		total += r.Value
	}
	fmt.Println(total, "cents,", failed, "failed")
	// Output: 500 cents, 1 failed
}

// Map yields results as they complete. To restore the order of the inputs,
// carry the index along.
func ExampleMap_ordered() {
	c, err := limitful.NewRateController(2)
	if err != nil {
		panic(err)
	}
	defer c.Close(limitful.Drain)

	type row struct {
		index int
		name  string
	}
	names := []string{"ada", "grace", "edsger"}
	rows := func(yield func(row) bool) {
		for i, name := range names {
			if !yield(row{i, name}) {
				return
			}
		}
	}
	measure := func(_ context.Context, r row) (int, error) { return len(r.name), nil }
	lengths := make([]int, len(names))
	for r := range limitful.Map(context.Background(), c, 2, rows, measure) {
		if r.Err != nil {
			fmt.Println(r.Input.name, r.Err)
			continue
		}
		lengths[r.Input.index] = r.Value
	}
	fmt.Println(lengths)
	// Output: [3 5 6]
}
