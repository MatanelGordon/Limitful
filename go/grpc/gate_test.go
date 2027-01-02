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
	"google.golang.org/grpc/status"
)

// These tests use a real controller. Each runs in a synctest bubble, which
// fails when a goroutine of the gate, the server or the client is left behind.

func oneSlot(t *testing.T, options ...limitful.RateOption) *limitful.RateController {
	t.Helper()
	c, err := limitful.NewRateController(1, options...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// untilDone is a handler that works until its context ends.
func untilDone(ctx context.Context, _ *pb.SimpleRequest) (*pb.SimpleResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// drainStream is a handler that reads until the client is done.
func drainStream(stream pb.TestService_FullDuplexCallServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func TestAServerStreamHoldsItsSlotUntilItsHandlerReturns(t *testing.T) {
	endings := map[string]struct {
		end  func(stream pb.TestService_FullDuplexCallClient, cancel context.CancelFunc) error
		want codes.Code
	}{
		"client done": {func(s pb.TestService_FullDuplexCallClient, _ context.CancelFunc) error { return s.CloseSend() }, codes.OK},
		"client gone": {func(_ pb.TestService_FullDuplexCallClient, cancel context.CancelFunc) error { cancel(); return nil }, codes.Canceled},
	}
	for name, ending := range endings {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := oneSlot(t, limitful.WithMaxQueued(1))
				client := connect(t, service{stream: drainStream},
					[]grpc.ServerOption{grpc.StreamInterceptor(lfgrpc.StreamServerInterceptor(c))})
				open := func(ctx context.Context) pb.TestService_FullDuplexCallClient {
					stream, err := client.FullDuplexCall(ctx)
					if err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					return stream
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				first, second := open(ctx), open(t.Context())
				if s := c.Snapshot(); s.InFlight != 1 || s.Queued != 1 {
					t.Fatalf("two streams on one slot: %+v", s)
				}
				if _, err := open(t.Context()).Recv(); status.Code(err) != codes.ResourceExhausted {
					t.Errorf("third stream: got %v, want ResourceExhausted", err)
				}

				if err := ending.end(first, cancel); err != nil {
					t.Fatal(err)
				}
				if _, err := first.Recv(); codeOfEnd(err) != ending.want {
					t.Errorf("first stream: got %v, want %v", err, ending.want)
				}
				synctest.Wait()
				if s := c.Snapshot(); s.InFlight != 1 || s.Queued != 0 {
					t.Errorf("the slot did not pass on: %+v", s)
				}
				if err := second.CloseSend(); err != nil {
					t.Fatal(err)
				}
				if _, err := second.Recv(); !errors.Is(err, io.EOF) {
					t.Errorf("second stream: %v", err)
				}
				c.Close(limitful.Drain)
			})
		})
	}
}

// codeOfEnd is the status of a stream that ended with err.
func codeOfEnd(err error) codes.Code {
	if errors.Is(err, io.EOF) {
		return codes.OK
	}
	return status.Code(err)
}

func TestTimeAndShutdownReachTheClientAsStatus(t *testing.T) {
	tests := map[string]struct {
		options []limitful.RateOption
		timeout time.Duration
		stop    bool
		want    codes.Code
	}{
		"execution timeout": {options: []limitful.RateOption{limitful.WithExecutionTimeout(time.Second)}, want: codes.DeadlineExceeded},
		"client deadline":   {timeout: time.Second, want: codes.DeadlineExceeded},
		"shutdown":          {stop: true, want: codes.Unavailable},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := oneSlot(t, test.options...)
				client := connect(t, service{unary: untilDone},
					[]grpc.ServerOption{grpc.UnaryInterceptor(lfgrpc.UnaryServerInterceptor(c))})
				ctx := t.Context()
				if test.timeout > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, test.timeout)
					defer cancel()
				}
				ended := make(chan error, 1)
				go func() {
					_, err := client.UnaryCall(ctx, &pb.SimpleRequest{})
					ended <- err
				}()
				synctest.Wait()
				if test.stop {
					c.Close(limitful.CancelPending)
				}
				if err := <-ended; status.Code(err) != test.want {
					t.Errorf("got %v, want %v", err, test.want)
				}
				c.Close(limitful.Drain)
				if _, err := client.UnaryCall(t.Context(), &pb.SimpleRequest{}); status.Code(err) != codes.Unavailable {
					t.Errorf("after shutdown: got %v, want Unavailable", err)
				}
			})
		})
	}
}

func TestOnlyTheCallersDeadlineIsSentToTheServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := oneSlot(t, limitful.WithExecutionTimeout(time.Second))
		var deadline time.Time
		var sent bool
		handler := func(ctx context.Context, _ *pb.SimpleRequest) (*pb.SimpleResponse, error) {
			deadline, sent = ctx.Deadline()
			return untilDone(ctx, nil)
		}
		client := connect(t, service{unary: handler}, nil, grpc.WithUnaryInterceptor(lfgrpc.UnaryClientInterceptor(c)))

		_, err := client.UnaryCall(t.Context(), &pb.SimpleRequest{})
		if status.Code(err) != codes.DeadlineExceeded || !errors.Is(err, limitful.ErrTimedOut) {
			t.Errorf("execution timeout: %v", err)
		}
		synctest.Wait()
		if sent {
			t.Errorf("the execution timeout was sent as the deadline %v", deadline)
		}

		ctx, cancel := context.WithTimeout(t.Context(), time.Second/2)
		defer cancel()
		if _, err := client.UnaryCall(ctx, &pb.SimpleRequest{}); status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("caller's deadline: %v", err)
		}
		synctest.Wait()
		if !sent {
			t.Error("the caller's deadline was not sent")
		}
		c.Close(limitful.Drain)
	})
}

// A client stream is gated by running the whole conversation in the
// controller, as the package example shows. However it ends, the slot and
// every goroutine must be free again.
func TestAClientConversationInsideTheGateLeavesNothingBehind(t *testing.T) {
	type stream = pb.TestService_FullDuplexCallClient
	conversations := map[string]struct {
		talk func(stream, context.CancelFunc) error
		want codes.Code
	}{
		"to the end": {func(s stream, _ context.CancelFunc) error {
			if err := s.CloseSend(); err != nil {
				return err
			}
			if _, err := s.Recv(); !errors.Is(err, io.EOF) {
				return err
			}
			return nil
		}, codes.OK},
		"server error": {func(s stream, _ context.CancelFunc) error {
			if err := s.Send(&pb.StreamingOutputCallRequest{Payload: payload("fail")}); err != nil {
				return err
			}
			_, err := s.Recv()
			return err
		}, codes.Aborted},
		"cancelled": {func(s stream, cancel context.CancelFunc) error {
			cancel()
			_, err := s.Recv()
			return err
		}, codes.Canceled},
		"abandoned": {func(stream, context.CancelFunc) error { return nil }, codes.OK},
	}
	failing := func(s pb.TestService_FullDuplexCallServer) error {
		req, err := s.Recv()
		switch {
		case errors.Is(err, io.EOF):
			return nil
		case err != nil:
			return err
		}
		return status.Error(codes.Aborted, string(req.Payload.Body))
	}
	for name, conversation := range conversations {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := oneSlot(t)
				client := connect(t, service{stream: failing}, nil)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				err := c.Do(ctx, func(work context.Context) error {
					stream, err := client.FullDuplexCall(work)
					if err != nil {
						return err
					}
					if s := c.Snapshot(); s.InFlight != 1 {
						t.Errorf("the conversation holds no slot: %+v", s)
					}
					return conversation.talk(stream, cancel)
				})
				got := status.Code(err)
				if errors.Is(err, limitful.ErrCancelled) {
					got = codes.Canceled // the gate answers before the stream does
				}
				if got != conversation.want {
					t.Errorf("got %v, want %v", err, conversation.want)
				}
				synctest.Wait()
				if s := c.Snapshot(); s.InFlight != 0 {
					t.Errorf("the slot is still taken: %+v", s)
				}
				c.Close(limitful.Drain)
			})
		})
	}
}

// A handler that ignores its context delays the answer but never outlives it,
// so it may use the request until the end. The race detector checks that.
func TestTheAnswerWaitsForAHandlerThatIgnoresItsContext(t *testing.T) {
	endings := map[string]struct {
		options []limitful.RateOption
		end     func(c *limitful.RateController, cancel context.CancelFunc)
		want    codes.Code
	}{
		"cancelled": {nil, func(_ *limitful.RateController, cancel context.CancelFunc) { cancel() }, codes.Canceled},
		"execution timeout": {[]limitful.RateOption{limitful.WithExecutionTimeout(time.Second)},
			func(*limitful.RateController, context.CancelFunc) { time.Sleep(time.Minute) }, codes.DeadlineExceeded},
		"shutdown": {nil,
			func(c *limitful.RateController, _ context.CancelFunc) { go c.Close(limitful.CancelPending) }, codes.Unavailable},
		"end of the graceful period": {[]limitful.RateOption{limitful.WithGracefulShutdownPeriod(time.Second)},
			func(c *limitful.RateController, _ context.CancelFunc) {
				go c.Close(limitful.Drain)
				time.Sleep(time.Minute)
			}, codes.Unavailable},
	}
	for name, ending := range endings {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := oneSlot(t, ending.options...)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				body := []byte("in")
				release, returned := make(chan struct{}), make(chan error, 1)
				go func() {
					reply, err := lfgrpc.UnaryServerInterceptor(c)(ctx, body, &grpc.UnaryServerInfo{},
						func(_ context.Context, req any) (any, error) {
							<-release
							copy(req.([]byte), "ou")
							return "late", errors.New("late failure")
						})
					if reply != nil {
						t.Errorf("a late reply got out: %v", reply)
					}
					returned <- err
				}()
				synctest.Wait()
				ending.end(c, cancel)
				synctest.Wait()
				if len(returned) != 0 {
					t.Error("returned while the handler was running")
				}
				close(release)
				if err := <-returned; status.Code(err) != ending.want {
					t.Errorf("got %v, want %v", err, ending.want)
				}
				if string(body) != "ou" {
					t.Errorf("the handler did not finish: %q", body)
				}
				c.Close(limitful.Drain)
			})
		})
	}
}
