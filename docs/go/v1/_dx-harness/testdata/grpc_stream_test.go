package examples

import (
	"context"
	"net"
	"testing"

	"github.com/MatanelGordon/Limitful/go"
	lfgrpc "github.com/MatanelGordon/Limitful/go/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type chatService struct {
	pb.UnimplementedTestServiceServer
}

func (chatService) FullDuplexCall(stream pb.TestService_FullDuplexCallServer) error {
	return chat(stream, func(req *pb.StreamingOutputCallRequest) (*pb.StreamingOutputCallResponse, error) {
		return &pb.StreamingOutputCallResponse{Payload: req.Payload}, nil
	})
}

func TestSilentClientCannotHoldUpTheGate(t *testing.T) {
	gate, err := limitful.NewRateController(1)
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer(grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(gate)))
	pb.RegisterTestServiceServer(s, chatService{})
	listener := bufconn.Listen(1 << 16)
	go func() { _ = s.Serve(listener) }()
	defer s.Stop()
	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	stream, err := pb.NewTestServiceClient(conn).FullDuplexCall(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.StreamingOutputCallRequest{Payload: &pb.Payload{Body: []byte("hello")}}); err != nil {
		t.Fatal(err)
	}
	if reply, err := stream.Recv(); err != nil || string(reply.Payload.Body) != "hello" {
		t.Fatalf("got %v, %v", reply, err)
	}
	gate.Close(limitful.CancelPending) // the client is connected and silent
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Errorf("the stream ended with %v", err)
	}
}
