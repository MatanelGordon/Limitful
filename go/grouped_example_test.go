package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func ExampleNewGroupedRateController() {
	// Premium work may use ten slots and free work two, but no more than ten
	// jobs run in total. Everything else counts as free.
	plans, err := limitful.NewGroupedRateController([]limitful.Group[string]{
		limitful.NewGroup("premium", 10, func(plan string) bool { return plan == "premium" }),
		limitful.NewGroup("free", 2, func(plan string) bool { return plan == "free" }, limitful.MaxQueued(50)),
	}, limitful.WithGlobalConcurrency(10), limitful.WithDefaultGroup("free"))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer plans.Close(limitful.Drain)

	err = plans.For("trial").Do(context.Background(), func(context.Context) error {
		fmt.Println("free jobs running:", plans.Snapshot().Groups["free"].InFlight)
		return nil
	})
	fmt.Println(err)
	// Output:
	// free jobs running: 1
	// <nil>
}

func ExampleGroupedRateController_For() {
	methods, err := limitful.NewGroupedRateController([]limitful.Group[string]{
		limitful.NewGroup("card", 6, func(method string) bool { return method == "card" }),
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer methods.Close(limitful.Drain)

	charge := func(context.Context) (string, error) { return "receipt-1", nil }
	receipt, err := limitful.Call(context.Background(), methods.For("card"), charge)
	fmt.Println(receipt, err)
	_, err = limitful.Call(context.Background(), methods.For("cheque"), charge)
	fmt.Println(errors.Is(err, limitful.ErrUnmatchedGroup))
	// Output:
	// receipt-1 <nil>
	// true
}

func ExampleNewDynamicGroupController() {
	type request struct{ Tenant, Path string }

	// Every tenant may run two requests and queue twenty. At most 1000 tenants
	// are tracked, each for ten minutes after its last request, and all of them
	// together run 24 requests at most.
	tenants, err := limitful.NewDynamicGroupController(
		func(r request) string { return r.Tenant },
		limitful.ConcurrencyGroup(2, limitful.MaxQueued(20)),
		10*time.Minute, 1000,
		limitful.WithGlobalConcurrency(24),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer tenants.Close(limitful.Drain)

	for _, r := range []request{{"acme", "/a"}, {"acme", "/b"}, {"globex", "/a"}} {
		err := tenants.For(r).Do(context.Background(), func(context.Context) error { return nil })
		if err != nil {
			fmt.Println(err)
		}
	}
	fmt.Println("tenants:", tenants.Snapshot().ActiveGroups)
	// Output: tenants: 2
}

func ExampleNewDynamicGroupControllerFunc() {
	slots := map[string]int{"gold": 20, "silver": 5}
	accounts, err := limitful.NewDynamicGroupControllerFunc(
		func(account string) string { return account },
		func(account string) limitful.GroupConfig {
			return limitful.ConcurrencyGroup(slots[account], limitful.MaxQueued(100))
		},
		time.Hour, 100,
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer accounts.Close(limitful.Drain)

	for _, account := range []string{"gold", "bronze"} {
		err := accounts.For(account).Do(context.Background(), func(context.Context) error { return nil })
		fmt.Println(account, errors.Is(err, limitful.ErrGroupResolutionFailed))
	}
	// Output:
	// gold false
	// bronze true
}

func ExampleThroughputGroup() {
	// Every API key may start 100 requests a minute. All keys together run 50 at
	// most, because a rate alone does not bound the running requests.
	keys, err := limitful.NewDynamicGroupController(
		func(apiKey string) string { return apiKey },
		limitful.ThroughputGroup(100, time.Minute, limitful.SlidingWindow(), limitful.MaxQueued(20)),
		10*time.Minute, 1000,
		limitful.WithGlobalConcurrency(50),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer keys.Close(limitful.Drain)

	err = keys.For("key-1").Do(context.Background(), func(context.Context) error { return nil })
	fmt.Println(err, keys.Snapshot().ThroughputGroups)
	// Output: <nil> 1
}
