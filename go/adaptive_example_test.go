package limitful_test

import (
	"fmt"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// A normal limit of 100 under a controller limit of 100 leaves no room.
func ExampleDefaultOverclockPolicy() {
	policy := limitful.DefaultOverclockPolicy(100)
	for _, limit := range []int{120, 100} {
		fmt.Println(limit, policy.Check(limit))
	}
	// Output:
	// 120 []
	// 100 [DefaultOverclockPolicy: nominal 100 is not below the limit 100, so there is no room to overclock: the limit stays 100]
}

// A policy of your own halves the limit while the dependency refuses work.
func ExampleAdaptiveCapacityFunc() {
	protect := limitful.AdaptiveCapacityFunc(func(o limitful.Observation) limitful.CapacityProposal {
		if o.Throttled > 0 {
			return limitful.CapacityProposal{Target: o.Effective / 2, Reason: "pressure"}
		}
		return limitful.CapacityProposal{Target: o.Nominal, Reason: "normal"}
	})
	fmt.Println(protect.Propose(limitful.Observation{Nominal: 12, Effective: 12, Throttled: 3}))
	fmt.Println(protect.Propose(limitful.Observation{Nominal: 12, Effective: 6}))
	// Output:
	// {6 pressure}
	// {12 normal}
}

// Read the warnings once, after construction. The limit of 8 holds.
func ExampleRateController_Warnings() {
	c, err := limitful.NewRateController(8, limitful.WithAdaptive(limitful.DefaultOverclockPolicy(10)))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close(limitful.Drain)
	for _, w := range c.Warnings() {
		fmt.Println(w)
	}
	fmt.Println(c.Snapshot().Effective)
	// Output:
	// DefaultOverclockPolicy: nominal 10 is not below the limit 8, so there is no room to overclock: the limit stays 8
	// 8
}
