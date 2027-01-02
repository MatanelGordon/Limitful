package grpc_test

import (
	"context"
	"errors"
	"fmt"
	"io"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfgrpc "github.com/MatanelGordon/Limitful/go/grpc"
	"google.golang.org/grpc"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

// A server that runs at most eight calls at once and lets 64 more wait. What
// comes on top is told to back off.
func Example() {
	calls, err := limitful.NewRateController(8, limitful.WithMaxQueued(64))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer calls.Close(limitful.Drain)

	client, stop, err := dial(hello, []grpc.ServerOption{
		grpc.UnaryInterceptor(lfgrpc.UnaryServerInterceptor(calls)),
		grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(calls)),
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	defer stop()

	reply, err := client.UnaryCall(context.Background(), &pb.SimpleRequest{Payload: payload("gopher")})
	fmt.Println(string(reply.GetPayload().GetBody()), err)
	// Output: hello gopher <nil>
}

func ExampleUnaryClientInterceptor() {
	calls, err := limitful.NewRateController(4)
	if err != nil {
		fmt.Println(err)
		return
	}
	client, stop, err := dial(hello, nil, grpc.WithUnaryInterceptor(lfgrpc.UnaryClientInterceptor(calls)))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer stop()

	calls.Close(limitful.Drain)
	_, err = client.UnaryCall(context.Background(), &pb.SimpleRequest{Payload: payload("gopher")})
	fmt.Println(status.Code(err))
	fmt.Println("refused on this side:", errors.Is(err, limitful.ErrClosed))
	// Output:
	// Unavailable
	// refused on this side: true
}

// An outgoing stream holds its slot for the whole conversation when all of it
// runs inside the gate. Use the context that the function gets: it ends with
// the function, which frees a stream that was not read to its end.
func Example_clientStream() {
	streams, err := limitful.NewRateController(2)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer streams.Close(limitful.Drain)
	client, stop, err := dial(hello, nil)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer stop()

	greetings, err := limitful.Call(context.Background(), streams, func(work context.Context) ([]string, error) {
		stream, err := client.FullDuplexCall(work)
		if err != nil {
			return nil, err
		}
		if err := stream.Send(&pb.StreamingOutputCallRequest{Payload: payload("gopher")}); err != nil {
			return nil, err
		}
		if err := stream.CloseSend(); err != nil {
			return nil, err
		}
		var greetings []string
		for {
			reply, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return greetings, nil
			}
			if err != nil {
				return nil, err
			}
			greetings = append(greetings, string(reply.Payload.Body))
		}
	})
	fmt.Println(greetings, err)
	// Output: [hello gopher] <nil>
}

// hello greets whoever the request names.
var hello = service{
	unary: func(_ context.Context, req *pb.SimpleRequest) (*pb.SimpleResponse, error) {
		return &pb.SimpleResponse{Payload: payload("hello " + string(req.Payload.Body))}, nil
	},
	stream: func(stream pb.TestService_FullDuplexCallServer) error {
		for {
			req, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			reply := &pb.StreamingOutputCallResponse{Payload: payload("hello " + string(req.Payload.Body))}
			if err := stream.Send(reply); err != nil {
				return err
			}
		}
	},
}
