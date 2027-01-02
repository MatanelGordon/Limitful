package grpc

import (
	"context"

	limitful "github.com/MatanelGordon/Limitful/go"
	"google.golang.org/grpc"
)

// UnaryServerInterceptor runs every unary handler as a job of c. Register it
// with [grpc.UnaryInterceptor] or [grpc.ChainUnaryInterceptor].
//
// It returns the handler's own error unchanged, or a status error as listed in
// the package documentation.
func UnaryServerInterceptor(c limitful.Controller) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		var reply any
		err := do(ctx, c, func(work context.Context) (err error) {
			reply, err = handler(work, req)
			return err
		})
		if err != nil {
			return nil, err
		}
		return reply, nil
	}
}

// StreamServerInterceptor runs every stream handler as a job of c, so that a
// stream holds its slot until its handler returns. That includes streams meant
// to stay open, such as the Watch method of the health service, and a handler
// blocked in Recv, which neither the execution timeout nor Close can end. The
// example shows a handler without that problem. Register the interceptor with
// [grpc.StreamInterceptor] or [grpc.ChainStreamInterceptor].
//
// It returns the handler's own error unchanged, or a status error as listed in
// the package documentation.
func StreamServerInterceptor(c limitful.Controller) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return do(stream.Context(), c, func(work context.Context) error {
			return handler(srv, serverStream{ServerStream: stream, work: work})
		})
	}
}

// UnaryClientInterceptor runs every outgoing unary call as a job of c.
// Register it with [grpc.WithUnaryInterceptor] or
// [grpc.WithChainUnaryInterceptor].
//
// It does not cover streams: opening one returns long before the conversation
// ends. Run the whole conversation inside the controller's Do instead, as in
// the package example.
//
// It returns the error of the call unchanged, or a status error as listed in
// the package documentation.
func UnaryClientInterceptor(c limitful.Controller) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return do(ctx, c, func(work context.Context) error {
			return invoker(work, method, req, reply, conn, opts...)
		})
	}
}

// serverStream is a stream whose handler sees the job's context.
type serverStream struct {
	grpc.ServerStream
	work context.Context
}

func (s serverStream) Context() context.Context { return s.work }
