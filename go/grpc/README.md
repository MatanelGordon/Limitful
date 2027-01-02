# Limitful for gRPC

Interceptors that run every gRPC call as one job of a
[Limitful](../README.md) controller, on the server, on the client, or on both.

No version is published yet. From the first release on:

```sh
go get github.com/MatanelGordon/Limitful/go/grpc
```

```go
server := grpc.NewServer(
	grpc.UnaryInterceptor(lfgrpc.UnaryServerInterceptor(served)),
	grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(served)),
)
inventory, err := grpc.NewClient("dns:///inventory.example:443",
	grpc.WithTransportCredentials(credentials.NewTLS(nil)),
	grpc.WithUnaryInterceptor(lfgrpc.UnaryClientInterceptor(outgoing)),
)
```

`served` and `outgoing` are two controllers, `lfgrpc` is this package and `grpc` is
gRPC's own. Use separate controllers for the two directions: a handler that calls out
through the gate whose slot it holds can wait for itself.

- A stream holds its slot until its handler returns. A handler that is blocked in `Recv`
  notices neither the execution timeout nor the shutdown of the controller, so a silent
  client can hold the slot for as long as it likes. Receive on a goroutine of its own
  and return when the stream's context ends, as the example in
  [example_test.go](example_test.go) does.
- Outgoing streams are not covered. Run the whole conversation inside the
  controller's `Do`.
- A full queue becomes `ResourceExhausted`, a shutdown `Unavailable`, a timeout
  `DeadlineExceeded` and a panic `Internal`. The handler's own errors pass through
  unchanged.
- Stop the server first, then close the controller.

The [package documentation](doc.go) has the whole list of status codes and says what
happens to deadlines. [example_test.go](example_test.go) has runnable examples.
