package examples

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/MatanelGordon/Limitful/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// health answers by the name of the service it is asked about.
type health struct {
	grpc_health_v1.UnimplementedHealthServer
	entered chan struct{}
	left    chan struct{}
}

func (h health) Check(ctx context.Context, r *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	switch r.Service {
	case "panic":
		panic("secret")
	case "unknown":
		return nil, status.Error(codes.NotFound, "no such service")
	case "slow":
		h.entered <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
}

func (h health) Watch(_ *grpc_health_v1.HealthCheckRequest, s grpc.ServerStreamingServer[grpc_health_v1.HealthCheckResponse]) error {
	defer close(h.left)
	if err := s.Send(&grpc_health_v1.HealthCheckResponse{}); err != nil {
		return err
	}
	<-s.Context().Done() // the context of the gate's job
	return context.Cause(s.Context())
}

func newTestGate(t *testing.T) *limitful.RateController {
	t.Helper()
	c, err := limitful.NewRateController(1, limitful.WithMaxQueued(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(limitful.CancelPending) })
	return c
}

// connect returns a client of h whose server and own calls are gated.
func connect(t *testing.T, incoming, outgoing limitful.Controller, h health) grpc_health_v1.HealthClient {
	t.Helper()
	s := grpc.NewServer(grpc.UnaryInterceptor(server(incoming)), grpc.StreamInterceptor(streamServer(incoming)))
	grpc_health_v1.RegisterHealthServer(s, h)
	listener := bufconn.Listen(1 << 16)
	go func() { _ = s.Serve(listener) }()
	t.Cleanup(s.Stop)
	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(client(outgoing)),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return grpc_health_v1.NewHealthClient(conn)
}

func check(ctx context.Context, c grpc_health_v1.HealthClient, service string) error {
	reply, err := c.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: service})
	if err == nil && reply.Status != grpc_health_v1.HealthCheckResponse_SERVING {
		return errors.New("the reply was lost")
	}
	return err
}

func TestUnaryOutcomes(t *testing.T) {
	c := connect(t, newTestGate(t), newTestGate(t), health{})
	for service, want := range map[string]codes.Code{"": codes.OK, "unknown": codes.NotFound, "panic": codes.Internal} {
		err := check(t.Context(), c, service)
		if status.Code(err) != want || err != nil && strings.Contains(err.Error(), "secret") {
			t.Errorf("service %q: %v, want %v", service, err, want)
		}
	}
}

func TestClosedGates(t *testing.T) {
	closed := newTestGate(t)
	closed.Close(limitful.Drain)
	for name, c := range map[string]grpc_health_v1.HealthClient{
		"server": connect(t, closed, newTestGate(t), health{}),
		"client": connect(t, newTestGate(t), closed, health{}),
	} {
		if err := check(t.Context(), c, ""); status.Code(err) != codes.Unavailable {
			t.Errorf("closed %s gate: %v", name, err)
		}
	}
}

func TestClientCancellation(t *testing.T) {
	h := health{entered: make(chan struct{}, 1)}
	c := connect(t, newTestGate(t), newTestGate(t), h)
	ctx, cancel := context.WithCancel(t.Context())
	go func() { <-h.entered; cancel() }()
	if err := check(ctx, c, "slow"); status.Code(err) != codes.Canceled {
		t.Errorf("got %v", err)
	}
}

// A refusal by Limitful gets a code and a fixed text, also when it comes from a
// gate inside the handler.
func TestRefusalsHideTheirText(t *testing.T) {
	refused := func(kind, cause error) error { return &limitful.Error{Kind: kind, JobID: "job-42", Cause: cause} }
	secret := errors.New("secret")
	for _, test := range []struct {
		err  error
		want codes.Code
	}{
		{refused(limitful.ErrQueueFull, nil), codes.ResourceExhausted},
		{&limitful.TaskError{Err: refused(limitful.ErrWaitingRoomFull, nil)}, codes.ResourceExhausted},
		{refused(limitful.ErrGroupCapacityReached, nil), codes.ResourceExhausted},
		{refused(limitful.ErrClosed, nil), codes.Unavailable},
		{refused(limitful.ErrCancelled, limitful.ErrClosed), codes.Unavailable},
		{refused(limitful.ErrCancelled, context.DeadlineExceeded), codes.DeadlineExceeded},
		{refused(limitful.ErrCancelled, context.Canceled), codes.Canceled},
		// The cause is the handler's own error here, not the reason.
		{refused(limitful.ErrTimedOut, errors.Join(secret, limitful.ErrClosed)), codes.DeadlineExceeded},
		{refused(limitful.ErrContractViolation, secret), codes.Internal},
		{refused(limitful.ErrUnmatchedGroup, nil), codes.Internal},
	} {
		got := rpcError(test.err)
		if status.Code(got) != test.want || strings.Contains(got.Error(), "secret") || strings.Contains(got.Error(), "job-42") {
			t.Errorf("%v became %v, want %v", test.err, got, test.want)
		}
	}
}

func TestUnaryServerWaitsForItsHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewRateController(1)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		ctx, disconnect := context.WithCancel(t.Context())
		release, returned := make(chan struct{}), make(chan error, 1)
		go func() {
			_, err := server(c)(ctx, nil, nil, func(context.Context, any) (any, error) {
				<-release
				return nil, nil
			})
			returned <- err
		}()
		synctest.Wait()
		disconnect()
		synctest.Wait()
		if len(returned) != 0 {
			t.Error("the interceptor returned while its handler was running")
		}
		close(release)
		if err := <-returned; status.Code(err) != codes.Canceled {
			t.Errorf("got %v", err)
		}
	})
}

func TestStreamHandlerEndsWithTheGate(t *testing.T) {
	gate := newTestGate(t)
	h := health{left: make(chan struct{})}
	c := connect(t, gate, newTestGate(t), h)
	stream, err := c.Watch(t.Context(), &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	if n := gate.Snapshot().InFlight; n != 1 {
		t.Errorf("%d slots held by an open stream", n)
	}
	gate.Close(limitful.CancelPending)
	select {
	case <-h.left:
	default:
		t.Error("the gate closed before the stream handler had returned")
	}
	if _, err := stream.Recv(); err == nil || err == io.EOF {
		t.Errorf("the stream ended with %v", err)
	}
}
