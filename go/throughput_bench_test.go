package limitful_test

import (
	"context"
	"math"
	"testing"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// BenchmarkThroughputDo is one caller that always finds a credit.
func BenchmarkThroughputDo(b *testing.B) {
	for _, strategy := range []limitful.ThroughputStrategy{
		limitful.FixedWindow(), limitful.SlidingWindow(), limitful.TokenBucket(math.MaxInt),
	} {
		b.Run(strategy.Kind().String(), func(b *testing.B) {
			c := newThroughput(b, math.MaxInt, time.Second, strategy)
			defer c.Close(limitful.Drain)
			ctx := context.Background()
			b.ReportAllocs()
			for b.Loop() {
				if err := c.Do(ctx, nothing); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
