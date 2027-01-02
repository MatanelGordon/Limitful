package grpc_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfgrpc "github.com/MatanelGordon/Limitful/go/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// stops are the two ways in which the gate ends a running job by itself.
var stops = map[string]struct {
	stop func(*limitful.RateController)
	want codes.Code
}{
	"execution timeout": {func(*limitful.RateController) { time.Sleep(time.Minute) }, codes.DeadlineExceeded},
	"shutdown":          {func(c *limitful.RateController) { c.Close(limitful.CancelPending) }, codes.Unavailable},
}

func TestAHandlerThatWatchesItsContextEndsWithTheJob(t *testing.T) {
	for name, test := range stops {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := oneSlot(t, limitful.WithExecutionTimeout(time.Minute))
				client := connect(t, service{stream: echoUntilStopped},
					[]grpc.ServerOption{grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(c))})
				stream, err := client.FullDuplexCall(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if err := stream.Send(&pb.StreamingOutputCallRequest{Payload: payload("one")}); err != nil {
					t.Fatal(err)
				}
				if got, err := stream.Recv(); err != nil || string(got.Payload.Body) != "one" {
					t.Fatalf("got %v, %v, want an echo", got, err)
				}
				synctest.Wait()

				test.stop(c)
				if _, err := stream.Recv(); status.Code(err) != test.want {
					t.Errorf("got %v, want %v", err, test.want)
				}
				synctest.Wait()
				if n := c.Snapshot().InFlight; n != 0 {
					t.Errorf("%d streams still hold a slot", n)
				}
				c.Close(limitful.Drain)
			})
		})
	}
}

// This is the limit that the package documentation warns about.
func TestAHandlerBlockedInRecvKeepsItsSlotUntilTheClientLeaves(t *testing.T) {
	for name, test := range stops {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := oneSlot(t, limitful.WithExecutionTimeout(time.Minute))
				client := connect(t, service{stream: drainStream},
					[]grpc.ServerOption{grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(c))})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if _, err := client.FullDuplexCall(ctx); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				stopped := make(chan struct{})
				go func() { defer close(stopped); test.stop(c) }()
				time.Sleep(time.Hour)
				if n := c.Snapshot().InFlight; n != 1 {
					t.Errorf("%d streams hold a slot, want 1", n)
				}
				cancel()
				<-stopped
				synctest.Wait()
				if n := c.Snapshot().InFlight; n != 0 {
					t.Errorf("%d streams still hold a slot", n)
				}
				c.Close(limitful.Drain)
			})
		})
	}
}

func TestMetadataAndDeadlinePassThrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		incoming, outgoing := oneSlot(t), oneSlot(t)
		var seen metadata.MD
		var deadline time.Time
		s := service{
			unary: func(ctx context.Context, _ *pb.SimpleRequest) (*pb.SimpleResponse, error) {
				seen, _ = metadata.FromIncomingContext(ctx)
				deadline, _ = ctx.Deadline()
				return &pb.SimpleResponse{}, errors.Join(
					grpc.SetHeader(ctx, metadata.Pairs("h", "1")),
					grpc.SetTrailer(ctx, metadata.Pairs("t", "2")))
			},
			stream: func(stream pb.TestService_FullDuplexCallServer) error {
				seen, _ = metadata.FromIncomingContext(stream.Context())
				stream.SetTrailer(metadata.Pairs("t", "4"))
				return errors.Join(stream.SendHeader(metadata.Pairs("h", "3")), drainStream(stream))
			},
		}
		client := connect(t, s, []grpc.ServerOption{
			grpc.UnaryInterceptor(lfgrpc.UnaryServerInterceptor(incoming)),
			grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(incoming)),
		}, grpc.WithUnaryInterceptor(lfgrpc.UnaryClientInterceptor(outgoing)))

		ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(t.Context(), "k", "v"), time.Minute)
		defer cancel()
		check := func(kind string, md metadata.MD, key, want string) {
			if got := md.Get(key); len(got) != 1 || got[0] != want {
				t.Errorf("%s: %q is %v, want %q", kind, key, got, want)
			}
		}
		var header, trailer metadata.MD
		if _, err := client.UnaryCall(ctx, &pb.SimpleRequest{}, grpc.Header(&header), grpc.Trailer(&trailer)); err != nil {
			t.Fatal(err)
		}
		check("unary", seen, "k", "v")
		check("unary", header, "h", "1")
		check("unary", trailer, "t", "2")
		if want, _ := ctx.Deadline(); !deadline.Equal(want) {
			t.Errorf("deadline %v, want %v", deadline, want)
		}

		seen = nil
		stream, err := client.FullDuplexCall(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		header, err = stream.Header()
		if err != nil {
			t.Fatal(err)
		}
		check("stream", seen, "k", "v")
		check("stream", header, "h", "3")
		check("stream", stream.Trailer(), "t", "4")
		incoming.Close(limitful.Drain)
		outgoing.Close(limitful.Drain)
	})
}
