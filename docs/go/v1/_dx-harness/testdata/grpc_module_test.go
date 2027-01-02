package examples

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/MatanelGordon/Limitful/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type brokenHealth struct {
	grpc_health_v1.UnimplementedHealthServer
}

func (brokenHealth) Check(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	panic("secret")
}

func TestHandlerPanicIsLoggedAndHidden(t *testing.T) {
	var log bytes.Buffer
	c, err := gate(slog.New(slog.NewTextHandler(&log, nil)))
	if err != nil {
		t.Fatal(err)
	}
	outgoing, err := limitful.NewRateController(1)
	if err != nil {
		t.Fatal(err)
	}
	defer outgoing.Close(limitful.Drain)
	s, _ := rpc(c, outgoing)
	grpc_health_v1.RegisterHealthServer(s, brokenHealth{})
	listener := bufconn.Listen(1 << 16)
	go func() { _ = s.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	_, err = grpc_health_v1.NewHealthClient(conn).Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
	if status.Code(err) != codes.Internal || strings.Contains(err.Error(), "secret") {
		t.Errorf("the client got %v", err)
	}
	s.Stop()
	c.Close(limitful.Drain)
	if got := log.String(); !strings.Contains(got, "value=secret") || !strings.Contains(got, "brokenHealth") {
		t.Errorf("log without the value or the stack:\n%s", got)
	}
}
