package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func ExampleNewProbe() {
	readCredits := func(context.Context) (int, error) { return 120, nil }

	credits, err := limitful.NewProbe(readCredits, 5*time.Second)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer credits.Close()

	// The first refresh began in NewProbe. Any number of readers may look at
	// the latest reading at any time; none of them waits for a refresh.
	for {
		changed := credits.Changed()
		if s := credits.Snapshot(); s.HasValue && s.IsFresh {
			fmt.Println("credits left:", s.Value)
			return
		}
		<-changed
	}
	// Output: credits left: 120
}

// Take the channel before the snapshot, so that no reading slips through
// between them.
func ExampleProbe_Changed() {
	version := 0
	readConfig := func(context.Context) (string, error) {
		version++
		switch version {
		case 1:
			return "config-1", nil
		case 2:
			return "", errors.New("unreachable")
		}
		return "config-2", nil
	}
	config, err := limitful.NewProbe(readConfig, 100*time.Millisecond)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer config.Close()

	for seen := uint64(0); seen < 2; {
		changed := config.Changed()
		if s := config.Snapshot(); s.Generation != seen {
			seen = s.Generation
			fmt.Println("apply", s.Value)
		}
		select {
		case <-changed:
		case <-config.Done():
			return
		}
	}
	// Output:
	// apply config-1
	// apply config-2
}

func ExampleProbeFactory() {
	factory, err := limitful.NewProbeFactory(limitful.WithMaxConcurrentRefreshes(4))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer factory.Close() // closes its probes too

	shared := limitful.WithScheduler(factory.Scheduler())
	quota, err := limitful.NewProbe(func(context.Context) (int, error) { return 9, nil }, time.Minute, shared)
	if err != nil {
		fmt.Println(err)
		return
	}
	healthy, err := limitful.NewProbe(func(context.Context) (bool, error) { return true, nil }, time.Second, shared)
	if err != nil {
		fmt.Println(err)
		return
	}
	for {
		quotaChanged, healthChanged := quota.Changed(), healthy.Changed()
		left, known := quota.Current()
		if up, checked := healthy.Current(); known && checked {
			fmt.Println("quota:", left, "healthy:", up)
			return
		}
		select {
		case <-quotaChanged:
		case <-healthChanged:
		}
	}
	// Output: quota: 9 healthy: true
}
