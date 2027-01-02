package examples

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func TestReceiptNamesTheSource(t *testing.T) {
	gate, err := limitful.NewRateController(1)
	if err != nil {
		t.Fatal(err)
	}
	broken := errors.New("statement failed")
	a, err := limitful.NewAsyncAccumulator(func(context.Context, []string) ([]limitful.Outcome[int], error) {
		return nil, broken
	}, 1, time.Millisecond, limitful.WithController(gate))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(limitful.Drain)

	_, err = a.Submit(t.Context(), "row")
	if got := receipt(err); !errors.Is(got, broken) || !strings.HasPrefix(got.Error(), "row or statement failed") {
		t.Errorf("failed batch: %v", got)
	}
	gate.Close(limitful.Drain)
	_, err = a.Submit(t.Context(), "row")
	if got := receipt(err); !errors.Is(got, limitful.ErrClosed) || !strings.HasPrefix(got.Error(), "stopped by the batch's controller") {
		t.Errorf("refused batch: %v", got)
	}
}
