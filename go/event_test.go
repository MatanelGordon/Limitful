package limitful_test

import (
	"context"
	"errors"
	"os"
	"reflect"
	"regexp"
	"testing"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// OB-006: an event holds nothing that a receiver could change for the others.
// Its fields are plain values, an immutable time and an error, and the errors of
// a retry come out of theirs as a copy.
func TestEventsShareNoCollections(t *testing.T) {
	event := reflect.TypeFor[limitful.Event]()
	for field := range event.Fields() {
		switch field.Type.Kind() {
		case reflect.String, reflect.Int, reflect.Int64:
			continue
		}
		if field.Type != reflect.TypeFor[time.Time]() && field.Type != reflect.TypeFor[error]() {
			t.Errorf("%s is a %v, which receivers would share", field.Name, field.Type)
		}
	}

	offline := errors.New("offline")
	observed := make(chan limitful.Event, 1)
	q, err := limitful.NewDeferredRetryQueue(func(e limitful.Event) {
		if exhausted, ok := errors.AsType[*limitful.RetryExhaustedError](e.Err); ok {
			clear(exhausted.Unwrap())
		}
		e.JobID = "changed"
	}, limitful.WithAttempts(1), limitful.WithObserver(func(e limitful.Event) { observed <- e }))
	if err != nil {
		t.Fatal(err)
	}
	wantNil(t, q.SubmitWith(t.Context(), limitful.JobOptions{ID: "invoice-4"}, func(context.Context) error { return offline }))
	q.Close(limitful.Drain)
	if e := <-observed; e.JobID != "invoice-4" || !errors.Is(e.Err, offline) {
		t.Errorf("one receiver changed the event of another: %+v", e)
	}
}

// OB-009: the module of the core package requires no other module, so that it
// cannot import an observability library, or any other.
func TestCoreHasNoDependencies(t *testing.T) {
	text, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if found := regexp.MustCompile(`(?m)^\s*(require|replace|tool)\b.*`).Find(text); found != nil {
		t.Errorf("go.mod has the line %q", found)
	}
}
