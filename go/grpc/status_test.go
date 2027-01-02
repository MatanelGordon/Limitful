package grpc_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfgrpc "github.com/MatanelGordon/Limitful/go/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

// calls makes one call of each intercepted kind through c, with handler as the
// body of the server's method, and returns the error the client sees.
var calls = map[string]func(t *testing.T, c limitful.Controller, handler func() error) error{
	"unary server": func(t *testing.T, c limitful.Controller, handler func() error) error {
		client := connect(t, unaryService(handler), []grpc.ServerOption{grpc.UnaryInterceptor(lfgrpc.UnaryServerInterceptor(c))})
		_, err := client.UnaryCall(t.Context(), &pb.SimpleRequest{})
		return err
	},
	"stream server": func(t *testing.T, c limitful.Controller, handler func() error) error {
		s := service{stream: func(pb.TestService_FullDuplexCallServer) error { return handler() }}
		client := connect(t, s, []grpc.ServerOption{grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(c))})
		stream, err := client.FullDuplexCall(t.Context())
		if err != nil {
			return err
		}
		_, err = stream.Recv()
		return err
	},
	"unary client": func(t *testing.T, c limitful.Controller, handler func() error) error {
		client := connect(t, unaryService(handler), nil, grpc.WithUnaryInterceptor(lfgrpc.UnaryClientInterceptor(c)))
		_, err := client.UnaryCall(t.Context(), &pb.SimpleRequest{})
		return err
	},
}

func unaryService(handler func() error) service {
	return service{unary: func(context.Context, *pb.SimpleRequest) (*pb.SimpleResponse, error) {
		return &pb.SimpleResponse{}, handler()
	}}
}

func TestRefusalsBecomeStatusCodes(t *testing.T) {
	secret := errors.New("secret")
	refusal := func(kind error, stage limitful.Stage, cause error) error {
		return &limitful.Error{Kind: kind, Stage: stage, JobID: "secret-job", Cause: cause}
	}
	tests := []struct {
		name string
		err  error
		code codes.Code
		text string
	}{
		{"queue full", refusal(limitful.ErrQueueFull, "", nil), codes.ResourceExhausted, "busy"},
		{"waiting room full", refusal(limitful.ErrWaitingRoomFull, "", nil), codes.ResourceExhausted, "busy"},
		{"closed", refusal(limitful.ErrClosed, "", nil), codes.Unavailable, "closing"},
		{"stopped by shutdown", refusal(limitful.ErrCancelled, limitful.Queued, limitful.ErrClosed), codes.Unavailable, "closing"},
		{"queue wait over", refusal(limitful.ErrTimedOut, limitful.QueueWait, nil), codes.DeadlineExceeded, "expired"},
		{"execution over", refusal(limitful.ErrTimedOut, limitful.Execution, secret), codes.DeadlineExceeded, "expired"},
		{"execution over inside a full gate", refusal(limitful.ErrTimedOut, limitful.Execution, refusal(limitful.ErrQueueFull, "", nil)), codes.DeadlineExceeded, "expired"},
		{"deadline unreachable", refusal(limitful.ErrDeadlineUnreachable, "", nil), codes.DeadlineExceeded, "expired"},
		{"deadline passed", refusal(limitful.ErrCancelled, limitful.Queued, context.DeadlineExceeded), codes.DeadlineExceeded, "expired"},
		{"outer gate timed out", refusal(limitful.ErrCancelled, limitful.Queued, limitful.ErrTimedOut), codes.DeadlineExceeded, "expired"},
		{"cancelled", refusal(limitful.ErrCancelled, limitful.Queued, context.Canceled), codes.Canceled, "cancelled"},
		{"cancelled for the caller's reason", refusal(limitful.ErrCancelled, limitful.Queued, secret), codes.Canceled, "cancelled"},
		{"no room for another group", refusal(limitful.ErrGroupCapacityReached, "", nil), codes.ResourceExhausted, "busy"},
		{"contract violation", refusal(limitful.ErrContractViolation, "", secret), codes.Internal, "internal error"},
		{"invalid config", refusal(limitful.ErrInvalidConfig, "", secret), codes.Internal, "internal error"},
		{"group matcher failed", refusal(limitful.ErrGroupMatcherFailed, "", secret), codes.Internal, "internal error"},
		{"group resolution failed", refusal(limitful.ErrGroupResolutionFailed, "", secret), codes.Internal, "internal error"},
		{"any other refusal", refusal(limitful.ErrUnmatchedGroup, "", secret), codes.Unknown, "refused"},
		{"refused by the inner of two gates", &limitful.TaskError{Err: refusal(limitful.ErrQueueFull, "", nil)}, codes.ResourceExhausted, "busy"},
	}
	for kind, call := range calls {
		for _, test := range tests {
			t.Run(kind+"/"+test.name, func(t *testing.T) {
				err := call(t, refuse(test.err), func() error { t.Error("the handler ran"); return nil })
				if got := status.Convert(err); got.Code() != test.code || got.Message() != test.text {
					t.Errorf("got %v, want %v %q", err, test.code, test.text)
				}
			})
		}
	}
}

func TestTheClientCanTellItsOwnRefusalFromTheServers(t *testing.T) {
	local := calls["unary client"](t, refuse(&limitful.Error{Kind: limitful.ErrQueueFull}), nil)
	if !errors.Is(local, limitful.ErrQueueFull) {
		t.Errorf("%v does not match ErrQueueFull", local)
	}
	remote := calls["unary server"](t, refuse(&limitful.Error{Kind: limitful.ErrQueueFull}), nil)
	if errors.Is(remote, limitful.ErrQueueFull) || status.Code(remote) != codes.ResourceExhausted {
		t.Errorf("remote refusal: %v", remote)
	}
}

func TestAHandlersOwnErrorPassesThroughUnchanged(t *testing.T) {
	detailed, err := status.New(codes.FailedPrecondition, "no stock").WithDetails(&pb.SimpleRequest{ResponseSize: 7})
	if err != nil {
		t.Fatal(err)
	}
	for kind, call := range calls {
		t.Run(kind, func(t *testing.T) {
			got := status.Convert(call(t, gate(open), detailed.Err))
			if got.Code() != codes.FailedPrecondition || got.Message() != "no stock" || len(got.Details()) != 1 {
				t.Errorf("status changed to %v with details %v", got, got.Details())
			}
			got = status.Convert(call(t, gate(open), func() error { return errors.New("plain") }))
			if got.Code() != codes.Unknown || got.Message() != "plain" {
				t.Errorf("plain error changed to %v", got)
			}
			if err := call(t, refuse(errors.New("not a limitful error")), nil); status.Convert(err).Message() != "not a limitful error" {
				t.Errorf("another controller's error changed to %v", err)
			}
		})
	}
}

// An error that has a status is the handler's answer, whatever it wraps. The
// error of a gated client call made by the handler is one.
func TestAStatusThatWrapsAPanicPassesThrough(t *testing.T) {
	own := causedStatusError{status.New(codes.Aborted, "try again"), &limitful.PanicError{Value: "secret"}}
	for kind, call := range calls {
		t.Run(kind, func(t *testing.T) {
			got := status.Convert(call(t, gate(open), func() error { return own }))
			if got.Code() != codes.Aborted || got.Message() != "try again" {
				t.Errorf("status changed to %v", got)
			}
		})
	}
	// On the client the error itself counts, not what the network made of it.
	err := intercepted["unary client"](t.Context(), gate(open), func(context.Context) error { return own })
	if err != error(own) {
		t.Errorf("got %#v, want the same error", err)
	}
}

type causedStatusError struct {
	status *status.Status
	cause  error
}

func (e causedStatusError) Error() string              { return e.status.Message() }
func (e causedStatusError) GRPCStatus() *status.Status { return e.status }
func (e causedStatusError) Unwrap() error              { return e.cause }

func TestAHandlerPanicStaysOnTheServer(t *testing.T) {
	handlers := map[string]func() error{
		"direct": func() error { panic("secret") },
		"from a gate inside the handler": func() error {
			return fmt.Errorf("load: %w", &limitful.TaskError{Err: &limitful.PanicError{Value: "secret", Stack: []byte("handler")}})
		},
	}
	for name, handler := range handlers {
		t.Run(name, func(t *testing.T) {
			check := func(t *testing.T, seen, got error) {
				t.Helper()
				if s := status.Convert(got); s.Code() != codes.Internal || strings.Contains(s.String(), "secret") {
					t.Errorf("the client got %v", s)
				}
				if p, ok := errors.AsType[*limitful.PanicError](seen); !ok || p.Value != "secret" || len(p.Stack) == 0 {
					t.Errorf("an outer interceptor cannot see the panic in %v", seen)
				}
			}
			t.Run("unary", func(t *testing.T) {
				var seen error
				outer := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
					reply, err := next(ctx, req)
					seen = err
					return reply, fmt.Errorf("outer: %w", err)
				}
				client := connect(t, unaryService(handler), []grpc.ServerOption{
					grpc.ChainUnaryInterceptor(outer, lfgrpc.UnaryServerInterceptor(gate(open)))})
				_, err := client.UnaryCall(t.Context(), &pb.SimpleRequest{})
				check(t, seen, err)
			})
			t.Run("stream", func(t *testing.T) {
				var seen error
				outer := func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
					seen = next(srv, ss)
					return fmt.Errorf("outer: %w", seen)
				}
				s := service{stream: func(pb.TestService_FullDuplexCallServer) error { return handler() }}
				client := connect(t, s, []grpc.ServerOption{
					grpc.ChainStreamInterceptor(outer, lfgrpc.StreamServerInterceptor(gate(open)))})
				stream, err := client.FullDuplexCall(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				_, err = stream.Recv()
				check(t, seen, err)
			})
		})
	}
}
