package limitful

import (
	"context"
	"iter"
)

// MapResult pairs one input with its outcome (channels.md § Fan out).
type MapResult[I, O any] struct {
	Input I
	Value O
	Err   error
}

// Map calls fn for every input under c with at most workers calls submitted
// at once and yields one MapResult per input in completion order. It panics
// if workers < 1. Stopping the loop early cancels queued calls and joins the
// running ones before the loop statement returns.
func Map[I, O any](ctx context.Context, c Controller, workers int, inputs iter.Seq[I], fn func(context.Context, I) (O, error)) iter.Seq[MapResult[I, O]] {
	panic("unimplemented")
}
