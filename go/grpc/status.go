package grpc

import (
	"context"
	"errors"

	limitful "github.com/MatanelGordon/Limitful/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// statusError is an outcome decided by Limitful, as gRPC should see it.
type statusError struct {
	status *status.Status
	cause  error
}

// Error leaves out the cause: when another interceptor wraps this error, gRPC
// sends the whole text to the client.
func (e *statusError) Error() string { return e.status.Err().Error() }

// GRPCStatus is how gRPC finds the status.
func (e *statusError) GRPCStatus() *status.Status { return e.status }

// Unwrap returns Limitful's own error, for the code on this side.
func (e *statusError) Unwrap() error { return e.cause }

// toStatus turns the result of a controller into the error gRPC should get.
// The type switch is on purpose: only a direct result says what Limitful did.
func toStatus(err error) error {
	switch e := err.(type) { //nolint:errorlint // see above
	case nil:
		return nil
	case *limitful.TaskError:
		return toStatus(e.Err)
	case *limitful.Error:
		code, text := codeOf(e)
		return &statusError{status.New(code, text), e}
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if _, ok := errors.AsType[*limitful.PanicError](err); ok {
		return internalError(err)
	}
	return err
}

func internalError(cause error) error {
	return &statusError{status.New(codes.Internal, internalText), cause}
}

// internalText stands for a fault on this side that the peer cannot act on.
const internalText = "internal error"

// codeOf goes by the category. The cause may come from the handler, so it
// counts only where Limitful itself sets it, in a cancellation.
func codeOf(e *limitful.Error) (codes.Code, string) {
	switch {
	case errors.Is(e.Kind, limitful.ErrQueueFull), errors.Is(e.Kind, limitful.ErrWaitingRoomFull),
		errors.Is(e.Kind, limitful.ErrGroupCapacityReached):
		return codes.ResourceExhausted, "busy"
	case errors.Is(e.Kind, limitful.ErrClosed):
		return codes.Unavailable, "closing"
	case errors.Is(e.Kind, limitful.ErrTimedOut), errors.Is(e.Kind, limitful.ErrDeadlineUnreachable):
		return codes.DeadlineExceeded, "expired"
	case errors.Is(e.Kind, limitful.ErrCancelled):
		switch {
		case errors.Is(e.Cause, limitful.ErrClosed):
			return codes.Unavailable, "closing"
		case errors.Is(e.Cause, limitful.ErrTimedOut), errors.Is(e.Cause, context.DeadlineExceeded):
			return codes.DeadlineExceeded, "expired"
		}
		return codes.Canceled, "cancelled"
	case errors.Is(e.Kind, limitful.ErrContractViolation), errors.Is(e.Kind, limitful.ErrInvalidConfig),
		errors.Is(e.Kind, limitful.ErrGroupMatcherFailed), errors.Is(e.Kind, limitful.ErrGroupResolutionFailed):
		return codes.Internal, internalText
	}
	return codes.Unknown, "refused"
}
