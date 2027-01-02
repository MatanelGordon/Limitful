package grpc

import (
	"context"
	"sync"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// do runs body as a job of c and returns an error that is fit for gRPC. When
// it returns, body is not running and never will be.
func do(ctx context.Context, c limitful.Controller, body func(context.Context) error) error {
	var v visit
	err := c.Do(ctx, func(work context.Context) error {
		if !v.enter() {
			return context.Canceled
		}
		defer v.running.Done()
		return body(work)
	})
	v.end()
	return toStatus(err)
}

// visit is the time in which a body may use what gRPC lent to the interceptor.
//
// A controller may return before the function it runs, or even before it calls
// that function. Nested gates hide which of these happened, so the visit
// watches the function itself and not the stage in the controller's error.
type visit struct {
	mu      sync.Mutex
	ended   bool
	running sync.WaitGroup
}

// enter reports whether a body may still start. If so, the caller owes a call
// of running.Done.
func (v *visit) enter() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.ended {
		return false
	}
	v.running.Add(1)
	return true
}

// end keeps new bodies out and waits for the one that is running.
func (v *visit) end() {
	v.mu.Lock()
	v.ended = true
	v.mu.Unlock()
	v.running.Wait()
}
