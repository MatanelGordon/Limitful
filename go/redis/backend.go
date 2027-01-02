package redis

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	goredis "github.com/redis/go-redis/v9"
)

// backend runs scripts on the application's client. Each call is given up
// after timeout, also when the client itself would wait longer.
type backend struct {
	client  goredis.UniversalClient
	timeout time.Duration
	clock   limitful.Clock
	calls   sync.WaitGroup // calls the client has not returned from
}

func newBackend(client goredis.UniversalClient, timeout time.Duration, clock limitful.Clock) *backend {
	// By default go-redis ignores a context's deadline while it waits for a
	// reply. The copy shares the connections and is not closed.
	if single, ok := client.(*goredis.Client); ok {
		client = single.WithTimeout(timeout)
	}
	return &backend{client: client, timeout: timeout, clock: clock}
}

// share returns a backend whose unfinished calls are awaited separately.
func (b *backend) share() *backend {
	return &backend{client: b.client, timeout: b.timeout, clock: b.clock}
}

// run runs one script. An error means that Redis may or may not have run it.
func (b *backend) run(script *goredis.Script, keys []string, args ...any) (any, error) {
	ctx, cancel := context.WithCancelCause(context.Background())
	stop := b.clock.AfterFunc(b.timeout, func() { cancel(context.DeadlineExceeded) })
	type reply struct {
		value any
		err   error
	}
	replies := make(chan reply, 1)
	b.calls.Go(func() {
		value, err := script.Run(ctx, b.client, keys, args...).Result()
		replies <- reply{value, err}
		stop()
		cancel(nil)
	})
	select {
	case r := <-replies:
		if r.err != nil {
			return nil, newBackendError(r.err)
		}
		return r.value, nil
	case <-ctx.Done():
	}
	select {
	case r := <-replies: // cancelled only because the call had finished
		if r.err == nil {
			return r.value, nil
		}
		return nil, newBackendError(r.err)
	default:
		return nil, &backendError{reason: "timeout", timedOut: true}
	}
}

// wait blocks until the client has returned from every call.
func (b *backend) wait() { b.calls.Wait() }

// backendError says why Redis did not answer. It never carries the client's
// own error, whose text may hold an address, a user name or a password.
type backendError struct {
	reason   string
	timedOut bool
}

func (e *backendError) Error() string { return "limitful: redis unavailable: " + e.reason }

// Is makes a timeout match [context.DeadlineExceeded].
func (e *backendError) Is(target error) bool {
	return e.timedOut && target == context.DeadlineExceeded
}

func newBackendError(err error) *backendError {
	var network net.Error
	var refusal goredis.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled),
		errors.As(err, &network) && network.Timeout():
		return &backendError{reason: "timeout", timedOut: true}
	case errors.Is(err, goredis.ErrClosed):
		return &backendError{reason: "the client is closed"}
	case errors.As(err, &refusal):
		return &backendError{reason: "refused with " + errorCode(refusal.Error())}
	default:
		return &backendError{reason: "connection failed"}
	}
}

// errorCode returns the leading code of a server error, such as NOAUTH. The
// rest of the message can name users, keys and arguments.
func errorCode(message string) string {
	code, _, _ := strings.Cut(message, " ")
	if code == "" || strings.Trim(code, "ABCDEFGHIJKLMNOPQRSTUVWXYZ_") != "" {
		return "an error"
	}
	return code
}
