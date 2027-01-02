package grpc_test

import (
	"context"
	"errors"
	"io"
	"runtime"
	"testing"
	"testing/synctest"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfgrpc "github.com/MatanelGordon/Limitful/go/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

// serverStream is a stream of which only the context is used.
type serverStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s serverStream) Context() context.Context { return s.ctx }

// intercepted runs body inside each interceptor, without a network.
var intercepted = map[string]func(ctx context.Context, c limitful.Controller, body func(context.Context) error) error{
	"unary server": func(ctx context.Context, c limitful.Controller, body func(context.Context) error) error {
		reply, err := lfgrpc.UnaryServerInterceptor(c)(ctx, "request", &grpc.UnaryServerInfo{},
			func(work context.Context, req any) (any, error) {
				if req != "request" {
					return nil, errors.New("request lost")
				}
				return "reply", body(work)
			})
		if (err == nil) != (reply == "reply") {
			return errors.New("a reply comes with success and only with it")
		}
		return err
	},
	"stream server": func(ctx context.Context, c limitful.Controller, body func(context.Context) error) error {
		return lfgrpc.StreamServerInterceptor(c)("server", serverStream{ctx: ctx}, &grpc.StreamServerInfo{},
			func(srv any, ss grpc.ServerStream) error {
				if srv != "server" {
					return errors.New("server lost")
				}
				return body(ss.Context())
			})
	},
	"unary client": func(ctx context.Context, c limitful.Controller, body func(context.Context) error) error {
		return lfgrpc.UnaryClientInterceptor(c)(ctx, "/method", "request", "reply", nil,
			func(work context.Context, method string, req, reply any, _ *grpc.ClientConn, opts ...grpc.CallOption) error {
				if method != "/method" || req != "request" || reply != "reply" || len(opts) != 1 {
					return errors.New("argument lost")
				}
				return body(work)
			}, grpc.WaitForReady(true))
	},
}

func TestTheGatesContextReachesTheBody(t *testing.T) {
	type key struct{}
	marks := gate(func(ctx context.Context, fn func(context.Context) error) error {
		return open(context.WithValue(ctx, key{}, "work"), fn)
	})
	for kind, run := range intercepted {
		t.Run(kind, func(t *testing.T) {
			err := run(t.Context(), marks, func(work context.Context) error {
				if work.Value(key{}) != "work" {
					t.Error("the body does not run with the gate's context")
				}
				return nil
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
}

func TestACancelledCallReturnsOnlyAfterItsBody(t *testing.T) {
	for kind, run := range intercepted {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				release, returned := make(chan struct{}), make(chan error, 1)
				go func() {
					returned <- run(ctx, gate(impatient), func(context.Context) error { <-release; return nil })
				}()
				synctest.Wait()
				cancel()
				synctest.Wait()
				select {
				case err := <-returned:
					t.Fatalf("returned %v while the body was running", err)
				default:
				}
				close(release)
				if err := <-returned; status.Code(err) != codes.Canceled {
					t.Errorf("got %v, want Canceled", err)
				}
			})
		})
	}
}

// Two nested gates report the inner cancellation as the outer function's
// failure, so the stage of the direct error does not say that the body runs.
func TestABodyInsideNestedGatesIsAwaitedToo(t *testing.T) {
	nested := gate(func(ctx context.Context, fn func(context.Context) error) error {
		return open(ctx, func(work context.Context) error { return impatient(work, fn) })
	})
	for kind, run := range intercepted {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				release, returned := make(chan struct{}), make(chan error, 1)
				go func() {
					returned <- run(ctx, nested, func(context.Context) error { <-release; return nil })
				}()
				synctest.Wait()
				cancel()
				synctest.Wait()
				if len(returned) != 0 {
					t.Error("returned while the body was running")
				}
				close(release)
				if err := <-returned; status.Code(err) != codes.Canceled {
					t.Errorf("got %v, want Canceled", err)
				}
			})
		})
	}
}

// A cancelled job may be reported before its function is called. By then the
// stream or the reply belongs to gRPC again.
func TestABodyNeverStartsAfterTheCallHasReturned(t *testing.T) {
	gone := errors.New("the caller left")
	ended, end := context.WithCancelCause(t.Context())
	end(gone)
	for kind, run := range intercepted {
		t.Run(kind, func(t *testing.T) {
			var launch func(context.Context) error
			late := gate(func(_ context.Context, fn func(context.Context) error) error {
				launch = fn
				return &limitful.Error{Kind: limitful.ErrCancelled, Stage: limitful.Executing, Cause: context.Canceled}
			})
			err := run(t.Context(), late, func(context.Context) error { t.Error("the body ran"); return nil }) //nolint:contextcheck // ended is for the late call only
			if status.Code(err) != codes.Canceled {
				t.Errorf("got %v, want Canceled", err)
			}
			if err := launch(ended); !errors.Is(err, gone) {
				t.Errorf("the late function returned %v, want the cause", err)
			}
			if err := launch(t.Context()); err == nil { //nolint:contextcheck // a context that still lives
				t.Error("the late function reported success")
			}
		})
	}
}

func TestABodyThatLeavesThroughGoexitIsAnInternalError(t *testing.T) {
	for kind, run := range intercepted {
		t.Run(kind, func(t *testing.T) {
			c := oneSlot(t)
			err := run(t.Context(), c, func(context.Context) error { runtime.Goexit(); return nil })
			if s := status.Convert(err); s.Code() != codes.Internal || s.Message() != "internal error" {
				t.Errorf("got %v, want Internal with the fixed text", err)
			}
			c.Close(limitful.Drain)
		})
	}
}

func TestWithoutAControllerEveryCallFails(t *testing.T) {
	var none *limitful.RateController
	for name, c := range map[string]limitful.Controller{"nil interface": nil, "nil pointer": none} {
		for kind, run := range intercepted {
			t.Run(kind+"/"+name, func(t *testing.T) {
				err := run(t.Context(), c, func(context.Context) error { t.Error("the body ran"); return nil })
				if status.Code(err) != codes.Internal || !errors.Is(err, limitful.ErrInvalidConfig) {
					t.Errorf("got %v, want Internal caused by ErrInvalidConfig", err)
				}
			})
		}
	}
}

// Without this check a client would hand out an empty reply as a success.
func TestAControllerCannotReportSuccessForTheBody(t *testing.T) {
	controllers := map[string]gate{
		"never ran":     refuse(nil),
		"failure eaten": func(ctx context.Context, fn func(context.Context) error) error { _ = fn(ctx); return nil },
	}
	for name, c := range controllers {
		for kind, run := range intercepted {
			t.Run(kind+"/"+name, func(t *testing.T) {
				err := run(t.Context(), c, func(context.Context) error { return errors.New("failed") })
				if status.Code(err) != codes.Internal || !errors.Is(err, limitful.ErrContractViolation) {
					t.Errorf("got %v, want Internal caused by ErrContractViolation", err)
				}
			})
		}
	}
}

func TestAStreamKeepsItsOtherMethods(t *testing.T) {
	echo := service{stream: func(stream pb.TestService_FullDuplexCallServer) error {
		for {
			req, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			if err := stream.Send(&pb.StreamingOutputCallResponse{Payload: req.Payload}); err != nil {
				return err
			}
		}
	}}
	client := connect(t, echo, []grpc.ServerOption{grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(gate(open)))})
	stream, err := client.FullDuplexCall(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"one", "two"} {
		if err := stream.Send(&pb.StreamingOutputCallRequest{Payload: payload(text)}); err != nil {
			t.Fatal(err)
		}
		got, err := stream.Recv()
		if err != nil || string(got.Payload.Body) != text {
			t.Fatalf("got %v, %v, want %q", got, err, text)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Errorf("got %v, want io.EOF", err)
	}
}
