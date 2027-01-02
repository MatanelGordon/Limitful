package grpc_test

import (
	"context"
	"net"
	"runtime/debug"
	"testing"

	limitful "github.com/MatanelGordon/Limitful/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/test/bufconn"
)

// gate is a Controller made from its one method.
type gate func(ctx context.Context, fn func(context.Context) error) error

func (g gate) Do(ctx context.Context, fn func(context.Context) error) error { return g(ctx, fn) }

// open admits everything and waits for the function.
func open(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = &limitful.TaskError{Err: &limitful.PanicError{Value: value, Stack: debug.Stack()}}
		}
	}()
	if err := fn(ctx); err != nil {
		return &limitful.TaskError{Err: err}
	}
	return nil
}

// refuse never runs the function.
func refuse(err error) gate {
	return func(context.Context, func(context.Context) error) error { return err }
}

// impatient admits everything and returns as soon as the caller leaves, while
// the function may still be running.
func impatient(ctx context.Context, fn func(context.Context) error) error {
	result := make(chan error, 1)
	go func() { result <- open(ctx, fn) }()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return &limitful.Error{Kind: limitful.ErrCancelled, Stage: limitful.Executing, Cause: ctx.Err()}
	}
}

// service is a test server whose two methods are the fields.
type service struct {
	pb.UnimplementedTestServiceServer
	unary  func(context.Context, *pb.SimpleRequest) (*pb.SimpleResponse, error)
	stream func(pb.TestService_FullDuplexCallServer) error
}

func (s service) UnaryCall(ctx context.Context, req *pb.SimpleRequest) (*pb.SimpleResponse, error) {
	return s.unary(ctx, req)
}

func (s service) FullDuplexCall(stream pb.TestService_FullDuplexCallServer) error {
	return s.stream(stream)
}

// connect is dial for a test. Everything ends with the test, before a synctest
// bubble checks for goroutines left behind.
func connect(t *testing.T, s service, server []grpc.ServerOption, client ...grpc.DialOption) pb.TestServiceClient {
	t.Helper()
	c, stop, err := dial(s, server, client...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	return c
}

// dial serves s in memory and returns a client of it. The returned function
// closes the connection and stops the server.
func dial(s service, server []grpc.ServerOption, client ...grpc.DialOption) (pb.TestServiceClient, func(), error) {
	listener := bufconn.Listen(1 << 16)
	conn, err := grpc.NewClient("passthrough:///memory", append(client,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))...)
	if err != nil {
		return nil, nil, err
	}
	srv := grpc.NewServer(server...)
	pb.RegisterTestServiceServer(srv, s)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(listener)
	}()
	return pb.NewTestServiceClient(conn), func() {
		_ = conn.Close()
		srv.Stop()
		<-served
	}, nil
}

// payload is a request or reply body.
func payload(text string) *pb.Payload { return &pb.Payload{Body: []byte(text)} }
