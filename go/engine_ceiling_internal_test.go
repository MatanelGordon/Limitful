package limitful

import (
	"context"
	"testing"
)

// A job cannot start at once under a full ceiling, although its own gate has
// room, and no answer about it may say so.
func TestNothingStartsAtOnceUnderAFullCeiling(t *testing.T) {
	e := engineFor(t, &slots{limit: 2})
	e.ceiling = &ceiling{domain: e.domain, limit: 1}
	if _, ok := e.canStart(JobOptions{}); !ok {
		t.Error("the first job could not start")
	}
	release := make(chan struct{})
	running := e.submit(t.Context(), submission{fn: func(context.Context) error { <-release; return nil }})
	if _, ok := e.canStart(JobOptions{}); ok {
		t.Error("another job could start at once")
	}
	close(release)
	<-running.done
}
