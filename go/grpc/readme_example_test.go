package grpc_test

import (
	"fmt"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfgrpc "github.com/MatanelGordon/Limitful/go/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// One limit for the calls that a process serves, and another for those it
// makes. A handler that makes calls through its own gate could wait for itself.
func Example_wiring() {
	served, err := limitful.NewRateController(64, limitful.WithMaxQueued(256))
	if err != nil {
		fmt.Println(err)
		return
	}
	outgoing, err := limitful.NewRateController(16)
	if err != nil {
		fmt.Println(err)
		return
	}

	server := grpc.NewServer(
		grpc.UnaryInterceptor(lfgrpc.UnaryServerInterceptor(served)),
		grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(served)),
	)
	inventory, err := grpc.NewClient("dns:///inventory.example:443",
		grpc.WithTransportCredentials(credentials.NewTLS(nil)),
		grpc.WithUnaryInterceptor(lfgrpc.UnaryClientInterceptor(outgoing)),
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	// Register the services, call server.Serve, and wait for the signal to stop.

	server.GracefulStop()
	served.Close(limitful.Drain)
	outgoing.Close(limitful.Drain)
	fmt.Println(inventory.Close())
	// Output: <nil>
}
