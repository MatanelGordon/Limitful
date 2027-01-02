package limitful_test

import (
	"context"
	"fmt"
	"sync"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// Three requests need the settings of one tenant at the same time. One query
// answers all of them.
func ExampleWithShareJobBy() {
	joined := make(chan struct{}, 2)
	db, err := limitful.NewRateController(10, limitful.WithObserver(func(e limitful.Event) {
		if e.Kind == limitful.CallCoalesced {
			joined <- struct{}{}
		}
	}))
	if err != nil {
		panic(err)
	}
	defer db.Close(limitful.Drain)

	queries := 0
	theme := limitful.Wrap(db, func(_ context.Context, _ string) (string, error) {
		queries++
		<-joined // a slow query, for the sake of the example
		<-joined
		return "dark", nil
	}, limitful.WithShareJobBy(func(tenant string) string { return tenant }))

	var requests sync.WaitGroup
	for range 3 {
		requests.Go(func() {
			if value, err := theme(context.Background(), "acme"); value != "dark" || err != nil {
				fmt.Println(value, err)
			}
		})
	}
	requests.Wait()
	fmt.Println(queries, "query")
	// Output: 1 query
}
