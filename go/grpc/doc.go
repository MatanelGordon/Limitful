// Package grpc puts gRPC calls behind a Limitful controller.
//
// The interceptors accept any [limitful.Controller], and every call runs as
// one job of it. The application owns the controller, the server and the
// connection: stop the server first, then close the controller. Do not call
// out through the gate that the running handler holds a slot of, because with
// every slot taken such calls wait for each other.
//
// # Errors
//
// The error of a handler or of a remote server passes through unchanged. An
// outcome that Limitful decides becomes a status with a fixed text:
//
//	full queue or waiting room                         ResourceExhausted
//	shutdown, before or while the call ran             Unavailable
//	a timeout, a passed or an unreachable deadline     DeadlineExceeded
//	any other cancellation                             Canceled
//	a panic                                            Internal
//	any other refusal                                  Unknown
//
// Such an error also unwraps to Limitful's own error, which never crosses the
// network. On a server, an interceptor registered before this one can use
// [errors.As] to find a [*limitful.PanicError] and log its stack. On a client,
// errors.Is(err, [limitful.ErrQueueFull]) tells a local refusal from one by
// the server.
//
// # Time
//
// Handlers and outgoing calls get the context of the job, which ends with the
// caller's. Only a deadline of that context is sent to the server.
// [limitful.WithExecutionTimeout] cancels the context without giving it a
// deadline, so the server learns of it when the call is cancelled and not in
// advance.
//
// An interceptor returns only when the handler, or the outgoing call, has
// returned, because gRPC reuses what they work with. A handler that ignores
// its context delays the answer and keeps its slot, as does one that waits in
// a stream's Recv or Send: gRPC ends those with the client's call, not with
// the job's context.
package grpc
