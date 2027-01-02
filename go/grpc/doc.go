// Package grpc puts gRPC calls behind a Limitful controller.
//
// The interceptors accept any [limitful.Controller], and every call runs as
// one job of it. The application owns the controller, the server and the
// connection. Stop the server first, then close the controller.
//
// One controller must not guard both a server and the calls that the server's
// handlers make. A handler would hold a slot while its own call waits for
// another one, and once handlers hold every slot, none of them can go on. Give
// outgoing calls a controller of their own.
//
// # Errors
//
// The error of a handler or of a remote server passes through unchanged. An
// outcome that Limitful decides becomes a status with a fixed text:
//
//	full queue or waiting room, no room for a group    ResourceExhausted
//	shutdown, before or while the call ran             Unavailable
//	a timeout, a passed or an unreachable deadline     DeadlineExceeded
//	any other cancellation                             Canceled
//	a panic or runtime.Goexit                          Internal
//	a nil, misconfigured or misbehaving controller     Internal
//	any other refusal                                  Unknown
//
// Such an error also unwraps to Limitful's own error, which never crosses the
// network. On a server, an interceptor registered before this one can use
// [errors.As] to find a [*limitful.PanicError] and log its stack. On a client,
// errors.Is(err, [limitful.ErrQueueFull]) tells a local refusal from one by
// the server.
//
// A handler that uses a controller of its own may return that one's refusal as
// it is, and the table applies. Once the handler wraps the refusal, as in
// fmt.Errorf("load user: %w", err), it is the handler's own error: gRPC answers
// Unknown and sends its whole text.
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
// its context delays the answer and keeps its slot.
//
// # Streams that wait for the client
//
// A stream's Recv and Send watch the client's call and not the context of the
// job. A handler that is blocked in Recv therefore notices neither the
// execution timeout nor the shutdown of the controller. Each client that stays
// connected and silent holds a slot for as long as it likes, and Close waits
// for all of them, without a limit. Handlers of such streams should receive on
// a goroutine of their own and return when the stream's context ends, as the
// example of [StreamServerInterceptor] does.
package grpc
