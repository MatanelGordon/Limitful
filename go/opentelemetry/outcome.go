package opentelemetry

import (
	"errors"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// result is an outcome in the small, fixed vocabulary of the attributes.
type result struct {
	outcome string
	reason  string // why the job was refused at admission, or empty
	ran     bool   // whether the work started, so that it has a running time
}

// refusals are the categories that refuse a job at admission.
var refusals = [...]struct {
	kind   error
	reason string
}{
	{limitful.ErrQueueFull, "queue_full"},
	{limitful.ErrWaitingRoomFull, "waiting_room_full"},
	{limitful.ErrDeadlineUnreachable, "deadline_unreachable"},
	{limitful.ErrAlreadyQueued, "already_queued"},
	{limitful.ErrInvalidJobOptions, "invalid_job_options"},
	{limitful.ErrClosed, "closed"},
	{limitful.ErrInvalidConfig, "invalid_config"},
	{limitful.ErrUnmatchedGroup, "unmatched_group"},
	{limitful.ErrGroupMatcherFailed, "group_matcher_failed"},
	{limitful.ErrGroupCapacityReached, "group_capacity_reached"},
	{limitful.ErrGroupResolutionFailed, "group_resolution_failed"},
	{limitful.ErrInvalidWeight, "invalid_weight"},
}

// classify names the outcome of a job. It looks only at the outermost error:
// whatever a function returned, such as the refusal of another controller that
// it used, is this job's failure.
func classify(err error) result {
	switch e := err.(type) { //nolint:errorlint // the outermost error is the outcome, its causes are not
	case nil:
		return result{outcome: "succeeded", ran: true}
	case *limitful.TaskError:
		switch cause := e.Err.(type) { //nolint:errorlint // as above
		case *limitful.PanicError:
			return result{outcome: "panicked", ran: true}
		case *limitful.Error:
			// An accumulator's batch that its controller never started fails like
			// this too, and the event does not tell them apart. No running time is
			// better than one that was spent in a queue.
			return result{outcome: "failed", ran: !neverStarted(cause)}
		}
		return result{outcome: "failed", ran: true}
	case *limitful.Error:
		ran := e.Stage == limitful.Executing || e.Stage == limitful.Execution
		switch {
		case errors.Is(e.Kind, limitful.ErrCancelled):
			return result{outcome: "cancelled", ran: ran}
		case errors.Is(e.Kind, limitful.ErrTimedOut):
			return result{outcome: "timed_out", ran: ran}
		}
		if reason := reasonOf(e); reason != "" {
			return result{outcome: "rejected", reason: reason}
		}
	}
	return result{outcome: "failed"}
}

// neverStarted reports whether e ended its job before the work started.
func neverStarted(e *limitful.Error) bool {
	switch e.Stage {
	case limitful.PreAdmission, limitful.QueueWait, limitful.Queued:
		return true
	}
	return reasonOf(e) != ""
}

// reasonOf returns why e refused its job, or nothing if it did not.
func reasonOf(e *limitful.Error) string {
	for _, refusal := range refusals {
		if errors.Is(e.Kind, refusal.kind) {
			return refusal.reason
		}
	}
	return ""
}
