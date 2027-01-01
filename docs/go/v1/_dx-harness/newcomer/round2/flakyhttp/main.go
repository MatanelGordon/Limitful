// Newcomer program 1 (round 2): call a flaky HTTP API with at most eight
// requests in flight, retry transient failures, and give each request a
// deadline.
//
// Written from docs/go/v1 alone. FRICTION comments mark every guess.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

// upstreamError is the application's reading of an HTTP reply. The docs are
// explicit that Limitful never classifies status codes (D-140), so the
// callback turns a status into an error the retry predicate can recognize.
type upstreamError struct {
	Status     int
	RetryAfter time.Duration
}

func (e *upstreamError) Error() string { return "upstream status " + strconv.Itoa(e.Status) }

func (e *upstreamError) transient() bool {
	return e.Status == http.StatusTooManyRequests || e.Status >= http.StatusInternalServerError
}

// Quotes is the service type; Limitful stays an implementation detail
// (README § Two users, one surface).
type Quotes struct {
	base string
	http *http.Client
	gate *limitful.RateController
}

func NewQuotes(base string) (*Quotes, error) {
	// Sized with controller.md § Sizing the bounds: eight deep per slot. The
	// caller's deadline reaches the HTTP call through the work context
	// (README § Runtime model); the execution timeout also covers a caller
	// without one.
	gate, err := limitful.NewRateController(8,
		limitful.WithMaxQueued(64),
		limitful.WithQueueWaitTimeout(2*time.Second),
		limitful.WithExecutionTimeout(5*time.Second))
	if err != nil {
		return nil, fmt.Errorf("quotes gate: %w", err)
	}
	return &Quotes{base: base, http: &http.Client{}, gate: gate}, nil
}

// Close follows README § Lifecycle and shutdown: the creator closes.
func (q *Quotes) Close() { q.gate.Close(limitful.Drain) }

// shouldRetry narrows the default set. retry-decorator.md § What is retried:
// by default every error of the task is repeated, and no timeout or refusal.
// Here only the task's transient failures are.
func shouldRetry(err error) bool {
	task, ok := err.(*limitful.TaskError) // the direct result, per controller.md
	if !ok {
		return false
	}
	if up, ok := errors.AsType[*upstreamError](task.Err); ok {
		return up.transient()
	}
	var netErr net.Error
	return errors.As(task.Err, &netErr) && netErr.Timeout()
}

// backoff honors Retry-After, otherwise exponential with full jitter.
// FRICTION: ExponentialBackoff ships with "no implicit jitter" and WithRandom
// is documented for probabilistic priority only, so jitter is hand-written
// around the shipped helper.
func backoff(a limitful.Attempt) time.Duration {
	if task, ok := a.Err.(*limitful.TaskError); ok {
		if up, ok := errors.AsType[*upstreamError](task.Err); ok && up.RetryAfter > 0 {
			return up.RetryAfter
		}
	}
	capped := limitful.ExponentialBackoff(100*time.Millisecond, 2*time.Second)(a)
	return rand.N(capped + 1)
}

// Quote fetches one symbol. The caller's deadline is also the latest
// acceptable START (README § Cancellation and deadlines), so a request that
// cannot start in time is refused before it waits. The same deadline bounds
// the HTTP call, because the work context derives from ctx (GO-007).
func (q *Quotes) Quote(ctx context.Context, symbol string) ([]byte, error) {
	return limitful.Retry(ctx, func(attempt context.Context) ([]byte, error) {
		var job limitful.JobOptions
		if dl, ok := attempt.Deadline(); ok {
			job.Deadline = dl
		}
		return limitful.CallWith(attempt, q.gate, job, func(work context.Context) ([]byte, error) {
			return q.get(work, symbol)
		})
	}, limitful.WithAttempts(4), limitful.WithBackoff(backoff), limitful.WithShouldRetry(shouldRetry))
}

func (q *Quotes) get(ctx context.Context, symbol string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, q.base+"/quotes/"+symbol, nil)
	if err != nil {
		return nil, err
	}
	resp, err := q.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	// integrations.md § HTTP client: read the body inside the gate so a
	// released slot never leaves a download running.
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		secs, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
		return nil, &upstreamError{Status: resp.StatusCode, RetryAfter: time.Duration(secs) * time.Second}
	}
	return body, nil
}

// explain classifies the direct result, source before cause (GO-005).
func explain(err error) string {
	switch e := err.(type) {
	case *limitful.RetryExhaustedError:
		return fmt.Sprintf("gave up after %d attempts, last: %v", e.Attempts, e.Last())
	case *limitful.TaskError:
		return "upstream failed: " + e.Err.Error()
	case *limitful.Error:
		switch {
		case errors.Is(e, limitful.ErrQueueFull):
			return "local backlog full"
		case errors.Is(e, limitful.ErrDeadlineUnreachable):
			return "could not start before the deadline"
		case errors.Is(e, limitful.ErrTimedOut):
			return "timed out at stage " + e.Stage.String()
		case errors.Is(e, limitful.ErrCancelled):
			return "caller gave up at stage " + e.Stage.String()
		}
	}
	return err.Error()
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	quotes, err := NewQuotes("https://quotes.example.com")
	if err != nil {
		log.Error("startup", "error", err)
		os.Exit(1)
	}
	defer quotes.Close()

	symbols := []string{"AAPL", "MSFT", "GOOG", "AMZN", "NVDA", "META", "TSLA", "ORCL", "IBM", "SAP", "ASML", "TSM"}
	var wg sync.WaitGroup
	for _, s := range symbols {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			body, err := quotes.Quote(ctx, s)
			if err != nil {
				log.Warn("quote failed", "symbol", s, "reason", explain(err))
				return
			}
			log.Info("quote", "symbol", s, "bytes", len(body))
		})
	}
	wg.Wait()
}
