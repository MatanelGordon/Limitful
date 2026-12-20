// Newcomer program 1: call a flaky HTTP API with at most 8 requests in
// flight, retry transient failures, and honor a per-request deadline.
//
// Written from docs/go/v1 only. FRICTION comments mark every guess.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

// statusError is my own transient marker. The docs say Limitful never
// classifies HTTP status codes, so the callback has to turn them into errors.
type statusError struct {
	Code       int
	RetryAfter time.Duration
}

func (e *statusError) Error() string { return "upstream status " + strconv.Itoa(e.Code) }

type quoteAPI struct {
	base   string
	client *http.Client
	gate   *limitful.RateController
}

func newQuoteAPI(base string) (*quoteAPI, error) {
	// FRICTION: README says "Eight is the maximum number of simultaneous
	// writes", good. But the default queue size is "Undecided", so I set one
	// to be sure the backlog is bounded. Execution timeout is also
	// "Undecided": I set it because the work context drops my deadline.
	gate, err := limitful.NewRateController(8,
		limitful.WithMaxQueued(256),
		limitful.WithQueueWaitTimeout(2*time.Second),
		limitful.WithExecutionTimeout(5*time.Second))
	if err != nil {
		return nil, err
	}
	return &quoteAPI{base: base, client: &http.Client{}, gate: gate}, nil
}

// Close follows README "Lifetime": the creator closes.
func (a *quoteAPI) Close() { a.gate.Close(limitful.Drain) }

// transient decides what Retry may repeat. FRICTION: the docs never say
// whether ErrQueueFull or an execution ErrTimedOut count as "ordinary
// failures" that the default predicate retries, so I wrote it out.
func transient(err error) bool {
	if e, ok := errors.AsType[*statusError](err); ok {
		return e.Code == http.StatusTooManyRequests || e.Code >= 500
	}
	var direct *limitful.Error
	if errors.As(err, &direct) {
		return errors.Is(direct, limitful.ErrTimedOut) && direct.Stage == limitful.Execution
	}
	return false
}

// backoff is hand-written: the docs offer WithDelay or WithBackoff but no
// exponential/jitter helper (TypeScript has exponentialBackoff).
func backoff(a limitful.Attempt) time.Duration {
	if e, ok := errors.AsType[*statusError](a.Err); ok && e.RetryAfter > 0 {
		return e.RetryAfter
	}
	base := 100 * time.Millisecond << (a.Number - 1)
	return base/2 + rand.N(base/2+1)
}

func (a *quoteAPI) Quote(ctx context.Context, symbol string) ([]byte, error) {
	return limitful.Retry(ctx, func(attempt context.Context) ([]byte, error) {
		job := limitful.JobOptions{}
		if dl, ok := attempt.Deadline(); ok {
			job.Deadline = dl
		}
		return limitful.CallWith(attempt, a.gate, job, func(work context.Context) ([]byte, error) {
			req, err := http.NewRequestWithContext(work, http.MethodGet, a.base+"/quotes/"+symbol, nil)
			if err != nil {
				return nil, err
			}
			resp, err := a.client.Do(req)
			if err != nil {
				return nil, err
			}
			defer resp.Body.Close()
			// integrations.md: buffer the body inside the gate.
			body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			if err != nil {
				return nil, err
			}
			if resp.StatusCode != http.StatusOK {
				secs, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
				return nil, &statusError{Code: resp.StatusCode, RetryAfter: time.Duration(secs) * time.Second}
			}
			return body, nil
		})
	}, limitful.WithAttempts(4), limitful.WithBackoff(backoff), limitful.WithShouldRetry(transient))
}

func describe(err error) string {
	if e, ok := errors.AsType[*limitful.RetryExhaustedError](err); ok {
		return fmt.Sprintf("gave up after %d attempts: %v", e.Attempts, e.Last())
	}
	switch {
	case errors.Is(err, limitful.ErrQueueFull), errors.Is(err, limitful.ErrWaitingRoomFull):
		return "local backlog full"
	case errors.Is(err, context.DeadlineExceeded):
		return "caller deadline"
	}
	return err.Error()
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	api, err := newQuoteAPI("https://quotes.example.com")
	if err != nil {
		log.Error("config", "error", err)
		os.Exit(1)
	}
	defer api.Close()

	symbols := []string{"AAPL", "MSFT", "GOOG", "AMZN", "NVDA", "META", "TSLA", "ORCL", "IBM", "SAP"}
	var wg sync.WaitGroup
	for _, s := range symbols {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			body, err := api.Quote(ctx, s)
			if err != nil {
				log.Warn("quote failed", "symbol", s, "reason", describe(err))
				return
			}
			log.Info("quote", "symbol", s, "bytes", len(body))
		})
	}
	wg.Wait()
}
