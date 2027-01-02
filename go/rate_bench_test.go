package limitful_test

import (
	"context"
	"errors"
	"testing"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// BenchmarkDoUncontended is one caller that always finds a free slot.
func BenchmarkDoUncontended(b *testing.B) {
	c := newRate(b, 8)
	defer c.Close(limitful.Drain)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if err := c.Do(ctx, nothing); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDoCancellable adds the cancellable context every request has.
func BenchmarkDoCancellable(b *testing.B) {
	c := newRate(b, 8)
	defer c.Close(limitful.Drain)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b.ReportAllocs()
	for b.Loop() {
		if err := c.Do(ctx, nothing); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDoContended is 64 callers for each processor on four slots.
func BenchmarkDoContended(b *testing.B) {
	c := newRate(b, 4, limitful.WithMaxQueued(100_000))
	defer c.Close(limitful.Drain)
	b.SetParallelism(64)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := c.Do(context.Background(), nothing); err != nil {
				b.Error(err)
			}
		}
	})
}

// BenchmarkRejectFullQueue is the refusal an overloaded service depends on.
func BenchmarkRejectFullQueue(b *testing.B) {
	c := newRate(b, 1, limitful.WithMaxQueued(1))
	running := hold(context.Background(), c)
	queued := submit(context.Background(), c, nothing)
	for c.Snapshot().Queued == 0 {
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := c.Do(context.Background(), nothing); !errors.Is(err, limitful.ErrQueueFull) {
			b.Fatal(err)
		}
	}
	running.finish(nil)
	if err := <-queued; err != nil {
		b.Fatal(err)
	}
	c.Close(limitful.Drain)
}
