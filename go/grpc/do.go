package grpc

import (
	"cmp"
	"context"
	"sync"

	limitful "github.com/MatanelGordon/Limitful/go"
	"google.golang.org/grpc/status"
)

// do runs body as a job of c and returns an error that is fit for gRPC. When
// it returns, body is not running and never will be.
func do(ctx context.Context, c limitful.Controller, body func(context.Context) error) error {
	type nothing struct{}
	var v visit
	// Call also refuses a nil controller, and a success without a body that
	// succeeded.
	_, err := limitful.Call(ctx, c, func(work context.Context) (nothing, error) {
		if !v.enter() {
			return nothing{}, cmp.Or(context.Cause(work), context.Canceled)
		}
		defer v.running.Done()
		v.cutShort = true
		err := body(work)
		v.cutShort = false
		return nothing{}, err
	})
	v.end()
	err = toStatus(err)
	if _, ok := status.FromError(err); !ok && v.cutShort {
		return internalError(err)
	}
	return err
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
	// cutShort says that the body left through a panic or runtime.Goexit. It
	// belongs to the body until end returns.
	cutShort bool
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
