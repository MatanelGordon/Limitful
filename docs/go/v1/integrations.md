# Plug a controller into existing Go code

Pass a shared `limitful.Controller`, not a per-request constructor. These
examples are independent adapters. The application owns the gate; stop
incoming traffic, drain it, then release downstream dependencies.

**Two rules for every adapter below.**

- The work's context derives from the request's, so a disconnect or a
  deadline stops downstream I/O. Set `WithExecutionTimeout` as well, for
  requests that carry no deadline.
- `Do` returns as soon as its caller leaves, while your function may still run
  ([who stops what](controller.md#who-stops-what)). A protocol handler must not
  return while something still uses its `ResponseWriter`, stream or reply, so
  these adapters call [`joined`](controller.md#wait-for-the-function-when-it-uses-something-you-must-give-back)
  from the controller page: `Do` that returns only when the function has ended.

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

For a JSON API capped at 1 MiB, buffer the body **inside** the gate. Otherwise
`RoundTrip` returns at headers and a released slot no longer bounds the
download. Only use this adapter for bounded, non-streaming endpoints, never
upgrades. It does not retry, follow redirects or reinterpret status codes. The
inner transport closes the request body; a job that never ran has to close it here.

<!-- dx: test http_client -->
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
	resp, err := limitful.Call(req.Context(), tr.gate, func(work context.Context) (*http.Response, error) {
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
	if req.Body != nil && neverRan(err) {
		err = errors.Join(err, req.Body.Close())
	}
	return resp, err
}

// neverRan reports whether the gate gave up on the job before its function was
// called. A flag set inside the function would be a data race.
func neverRan(err error) bool {
	e, ok := err.(*limitful.Error)
	return ok && e.Stage != limitful.Executing && e.Stage != limitful.Execution
}

func catalog(c limitful.Controller) *http.Client {
	return &http.Client{Transport: transport{gate: c, base: http.DefaultTransport}}
}
```

The caller still closes `resp.Body`. For streaming downloads put `Do`
around the entire application read and close instead. `http.Client.Timeout`
bounds the wait and the round trip together. Rebuild request bodies for
every idempotent retry.

## HTTP server: wait for the handler, write once

`net/http` forbids using the `ResponseWriter` after the handler has returned,
and `next` may still be writing when the client disconnects, so the middleware
uses `joined`. It writes a status of its own only when `next` never ran, and
uses `ErrAbortHandler` for a panic rather than a second status.

<!-- dx: uses joined, test http_server -->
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
		err := joined(r.Context(), c, func(work context.Context) error {
			next.ServeHTTP(w, r.WithContext(work))
			return nil
		})
		if err == nil {
			return
		}
		log.Warn("handler outcome", "error", err)
		if p, ok := errors.AsType[*limitful.PanicError](err); ok {
			log.Error("handler panic", "stack", string(p.Stack))
			panic(http.ErrAbortHandler)
		}
		e, refused := err.(*limitful.Error)
		if !refused || e.Stage == limitful.Executing || e.Stage == limitful.Execution {
			return // next ran, so the response is its own
		}
		if errors.Is(err, limitful.ErrQueueFull) || errors.Is(err, limitful.ErrWaitingRoomFull) {
			http.Error(w, "busy", http.StatusTooManyRequests)
			return
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
}
```

The wait lasts as long as the handler ignores its context, as it would without
the middleware. If shutdown stops a handler that wrote nothing, the client gets
what `net/http` sends for an empty handler: **200 with no body**. The middleware
cannot know that nothing was written, so either shut the HTTP server down before
closing the gate, or let the handler answer 503 when
`context.Cause(r.Context())` is `limitful.ErrClosed`.

Work that must finish after a disconnect, such as a payment, gets
[`context.WithoutCancel(r.Context())`](controller.md#finish-work-whose-caller-leaves)
as the argument of `joined`.

## gRPC interceptors

A caller's deadline reaches the server as `grpc-timeout`. `WithExecutionTimeout`
does not: it cancels the work's context but is not a context deadline, so gRPC
sends nothing for it. To tell the server as well, call
`context.WithTimeout(work, d)` inside the function and pass that context on.

The optional `go/grpc` module packages the three interceptor shapes below.
Its `UnaryServerInterceptor`, `UnaryClientInterceptor` and
`StreamServerInterceptor` accept `limitful.Controller` and return the
corresponding `grpc` function types. Register them at construction.

The module takes no logger, because Limitful never logs on your behalf. A
handler panic reaches the controller's `WithObserver` as a `*PanicError` with
its stack, and the client sees only `codes.Internal`. So log it there:

<!-- dx: test grpc_module -->
```go
package examples

import (
	"errors"
	"log/slog"

	"github.com/MatanelGordon/Limitful/go"
	lfgrpc "github.com/MatanelGordon/Limitful/go/grpc"
	"google.golang.org/grpc"
)

func gate(log *slog.Logger) (*limitful.RateController, error) {
	return limitful.NewRateController(64, limitful.WithMaxQueued(256), limitful.WithObserver(func(e limitful.Event) {
		if p, ok := errors.AsType[*limitful.PanicError](e.Err); ok {
			log.Error("handler panic", "value", p.Value, "stack", string(p.Stack))
		}
	}))
}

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

- **Unary server.** It may return before its handler: the reply travels through
  `Call`, and the handler keeps its slot until it ends.
- **Unary client.** It must wait, because `invoke` writes into the caller's
  `reply`.
- **Server stream.** The handler's lifetime is the scope. Override its context,
  forward every other stream method, and wait: gRPC invalidates the stream when
  the interceptor returns.
- **Client stream.** Creating one does **not** cover later sends and receives.
  Wrap the entire client conversation in `Do` instead of a dial hook.
- **Errors.** The handler's own status passes through. A panic reaches the peer
  only as a fixed `Internal` text, and the observer above with its stack.

<!-- dx: uses joined, test grpc_local -->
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
	if _, ok := errors.AsType[*limitful.PanicError](err); ok {
		return status.Error(codes.Internal, "internal error")
	}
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
		return rpcError(joined(ctx, c, func(work context.Context) error {
			return invoke(work, method, req, reply, cc, opts...)
		}))
	}
}

type stream struct {
	grpc.ServerStream
	work context.Context
}

func (s stream) Context() context.Context {
	return s.work
}

func streamServer(c limitful.Controller) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		return rpcError(joined(ss.Context(), c, func(work context.Context) error {
			return next(srv, stream{ss, work})
		}))
	}
}
```

## errgroup: stop independent producers on first failure

`SetLimit` bounds the goroutines this operation creates, even when the
shared controller has a larger budget. The first failure cancels the group's
context, which removes queued jobs and cancels running ones. `Wait` joins the
calls; a function that ignores its context is joined by the gate's `Close`.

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
