package limitful_test

import (
	"testing"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func TestOutcomeClassString(t *testing.T) {
	for class, want := range map[limitful.OutcomeClass]string{
		limitful.Success: "success", limitful.Throttled: "throttled", limitful.Overloaded: "overloaded",
		limitful.TransientFailure: "transient-failure", limitful.CallerError: "caller-error", limitful.Ignore: "ignore",
		-1: "unknown", limitful.Ignore + 1: "unknown",
	} {
		if got := class.String(); got != want {
			t.Errorf("%d: got %q, want %q", int(class), got, want)
		}
	}
}
