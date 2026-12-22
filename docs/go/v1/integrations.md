# Plug a controller into existing Go code

Pass a shared `limitful.Controller`, not a per-request constructor. These
examples are independent adapters. The application owns the gate; stop
incoming traffic, drain it, then release downstream dependencies.

**Require an explicit execution timeout on every protocol gate below.**
The request context controls admission and outcome, not running I/O. This
gate supplies a separate two-second deadline to downstream transports.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func protocolGate() (*limitful.RateController, error) {
	return limitful.NewRateController(8, limitful.WithMaxQueued(64),
		limitful.WithQueueWaitTimeout(time.Second), limitful.WithExecutionTimeout(2*time.Second))
}
```

## HTTP client: a RoundTripper for small responses

`http.Client.Timeout` cannot stop a detached running transaction. Set
`WithExecutionTimeout` on the gate. For a JSON API capped at 1 MiB, buffer the body **inside**
the gate. Otherwise `RoundTrip` returns at headers and a released slot no
longer bounds the download. Only use this adapter for bounded, non-streaming
endpoints, never upgrades. It does not retry, follow redirects or reinterpret
status codes. A rejection before launch must close the request body too.

```go
package examples

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/MatanelGordon/Limitful/go"
)

type transport struct {
	gate limitful.Controller
	base http.RoundTripper
}

func (tr transport) RoundTrip(req *http.Request) (*http.Response, error) {
	started := false
	resp, err := limitful.Call(req.Context(), tr.gate, func(work context.Context) (*http.Response, error) {
		started = true
		r, err := tr.base.RoundTrip(req.Clone(work))
		if err != nil {
			return nil, err
		}
		const size = 1 << 20
		body, readErr := io.ReadAll(io.LimitReader(r.Body, size+1))
		if err := errors.Join(readErr, r.Body.Close()); err != nil {
			return nil, err
		}
		if len(body) > size {
			return nil, errors.New("catalog response exceeds 1 MiB")
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.Request = req
		return r, nil
	})
	if !started && req.Body != nil {
		err = errors.Join(err, req.Body.Close())
	}
	return resp, err
}

func catalog(c limitful.Controller) *http.Client {
	return &http.Client{Transport: transport{gate: c, base: http.DefaultTransport}}
}
```

The caller still closes `resp.Body`. For streaming downloads put `Do`
around the entire application read and close instead. The request's
deadline also bounds the round trip, and when it passes after launch the
caller gets `ErrCancelled` ([GO-007](decisions.md#go-007-whose-context-runs-the-work)). Set a **controller execution timeout**
as well, for requests that carry no deadline. Rebuild request bodies for
every idempotent retry.

## HTTP server: avoid writing twice

The handler no longer sees disconnect cancellation; pass a gate with
`WithExecutionTimeout` and have downstream code honor the work context.
Map pressure to 429 only before handler entry. A late cancellation cannot
undo bytes already written. This adapter uses `ErrAbortHandler` for an
unexpected panic after entry rather than writing another status. The work
context isolates the handler from caller cancellation, not from a broken
socket. Read any required input before performing irreversible work.

```go
package examples

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/MatanelGordon/Limitful/go"
)

func middleware(c limitful.Controller, log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := false
		err := c.Do(r.Context(), func(work context.Context) error {
			started = true
			next.ServeHTTP(w, r.WithContext(work))
			return nil
		})
		if err == nil {
			return
		}
		log.Warn("handler outcome", "error", err)
		if started {
			if p, ok := errors.AsType[*limitful.PanicError](err); ok {
				log.Error("handler panic", "stack", string(p.Stack))
				panic(http.ErrAbortHandler)
			}
			return
		}
		if errors.Is(err, limitful.ErrQueueFull) || errors.Is(err, limitful.ErrWaitingRoomFull) {
			http.Error(w, "busy", http.StatusTooManyRequests)
			return
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
}
```

## gRPC unary interceptors

Both interceptors require `WithExecutionTimeout`, which bounds calls that
arrive without a deadline. The deadline sent as `grpc-timeout` and
propagated by server handlers is the earlier of the incoming deadline and
that timeout ([GO-007](decisions.md#go-007-whose-context-runs-the-work)). A disconnect may still break the transport.
The optional `go/grpc` module packages the two interceptor shapes below.
Its `UnaryServerInterceptor`, `UnaryClientInterceptor` and
`StreamServerInterceptor` accept `limitful.Controller` and return the
corresponding `grpc` function types. Register them at construction:

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
	lfgrpc "github.com/MatanelGordon/Limitful/go/grpc"
	"google.golang.org/grpc"
)

func rpc(c limitful.Controller) (*grpc.Server, grpc.DialOption) {
	s := grpc.NewServer(
		grpc.UnaryInterceptor(lfgrpc.UnaryServerInterceptor(c)),
		grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(c)))
	return s, grpc.WithUnaryInterceptor(lfgrpc.UnaryClientInterceptor(c))
}
```

The application owns the server and connection. Don't nest client calls
on the same saturated gate as the server. To customize the mapping, use
the following local versions instead.

Install `grpc.UnaryInterceptor(server(c))` on the server and
`grpc.WithUnaryInterceptor(client(c))` on the dial side. A server task's
status must survive wrapping. On the client, ignore the reply on error.

```go
package examples

import (
	"context"
	"errors"

	"github.com/MatanelGordon/Limitful/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func rpcError(err error) error {
	switch e := err.(type) {
	case *limitful.TaskError:
		return e.Err
	case *limitful.Error:
		switch {
		case errors.Is(e, limitful.ErrQueueFull), errors.Is(e, limitful.ErrWaitingRoomFull):
			return status.Error(codes.ResourceExhausted, "busy")
		case errors.Is(e, limitful.ErrClosed):
			return status.Error(codes.Unavailable, "closing")
		case errors.Is(e, limitful.ErrTimedOut), errors.Is(e, limitful.ErrDeadlineUnreachable), errors.Is(e, context.DeadlineExceeded):
			return status.Error(codes.DeadlineExceeded, "expired")
		case errors.Is(e, limitful.ErrCancelled):
			return status.Error(codes.Canceled, "cancelled")
		}
	}
	return err
}

func server(c limitful.Controller) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		reply, err := limitful.Call(ctx, c, func(work context.Context) (any, error) {
			return next(work, req)
		})
		return reply, rpcError(err)
	}
}

func client(c limitful.Controller) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return rpcError(c.Do(ctx, func(work context.Context) error {
			return invoke(work, method, req, reply, cc, opts...)
		}))
	}
}
```

For a server stream, the handler lifetime is a scope. Override its context
while forwarding every other stream method. For a client stream, creation
alone does **not** cover later sends and receives. Wrap the entire client
conversation in `Do` instead of advertising a concurrency-safe dial hook.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
	"google.golang.org/grpc"
)

type stream struct {
	grpc.ServerStream
	work context.Context
}

func (s stream) Context() context.Context {
	return s.work
}

func streamServer(c limitful.Controller) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		return c.Do(ss.Context(), func(work context.Context) error {
			return next(srv, stream{ss, work})
		})
	}
}
```

## errgroup: stop independent producers on first failure

`SetLimit` bounds the goroutines this operation creates, even when the
shared controller has a larger budget. `Wait` joins all started calls.
Sibling cancellation removes waiting jobs; already running work finishes.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
	"golang.org/x/sync/errgroup"
)

func fetch(ctx context.Context, c limitful.Controller, ids []string, read func(context.Context, string) error) error {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(8)
	for _, id := range ids {
		if gctx.Err() != nil {
			break
		}
		g.Go(func() error {
			return c.Do(gctx, func(work context.Context) error { return read(work, id) })
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}
```

## conc: collect every failure

If one bad invoice must not stop the import, use a bounded error pool.
Wrap each failure with its row ID before the pool joins the errors.

```go
package examples

import (
	"context"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
	"github.com/sourcegraph/conc/pool"
)

func importIDs(ctx context.Context, c limitful.Controller, ids []string, save func(context.Context, string) error) error {
	p := pool.New().WithMaxGoroutines(8).WithErrors()
	for _, id := range ids {
		p.Go(func() error {
			err := c.Do(ctx, func(work context.Context) error { return save(work, id) })
			if err != nil {
				return fmt.Errorf("invoice %s: %w", id, err)
			}
			return nil
		})
	}
	return p.Wait()
}
```

For streaming results use [channels or iterators](channels.md). See the
complete [slog, OpenTelemetry and Prometheus adapters](observability.md)
and [go-redis wiring](redis-synchronization.md#wire-an-accurate-payment-limit).
