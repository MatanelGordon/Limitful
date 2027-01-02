package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func Example() {
	// At most two calls run at once. Up to 100 more wait for their turn.
	users, err := limitful.NewRateController(2, limitful.WithMaxQueued(100))
	if err != nil {
		log.Fatal(err)
	}
	defer users.Close(limitful.Drain)

	// loadUser takes and returns what the function in it does, within the limit.
	loadUser := limitful.Wrap(users, func(ctx context.Context, id int) (string, error) {
		return fmt.Sprint("user ", id), ctx.Err() // your request goes here, with this ctx
	})

	names := make([]string, 5)
	var requests sync.WaitGroup
	for id := range names {
		requests.Go(func() {
			name, err := loadUser(context.Background(), id)
			if errors.Is(err, limitful.ErrQueueFull) {
				name = "busy, try again later"
			} else if err != nil {
				name = err.Error()
			}
			names[id] = name
		})
	}
	requests.Wait()
	fmt.Printf("%q\n", names)
	// Output: ["user 0" "user 1" "user 2" "user 3" "user 4"]
}

// limited lets c decide when next may handle a request. A request that c
// refuses gets status 503.
func limited(c limitful.Controller, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		finished := make(chan struct{})
		err := c.Do(r.Context(), func(ctx context.Context) error {
			defer close(finished)
			next.ServeHTTP(w, r.WithContext(ctx))
			return nil
		})
		if err == nil {
			return
		}
		if _, panicked := err.(*limitful.TaskError); panicked {
			panic(http.ErrAbortHandler) // as if next had panicked right here
		}
		if stopped, ok := err.(*limitful.Error); ok && stopped.Stage == limitful.Executing {
			<-finished // the client has left, but next may still use w
			return
		}
		w.Header().Set("Retry-After", "1")
		http.Error(w, "busy", http.StatusServiceUnavailable)
	})
}

// A server that accepts at most 600 requests a minute and works on few of them
// at once. What does not fit in the queues is told to come back later.
func Example_httpMiddleware() {
	pace, err := limitful.NewThroughputController(600, time.Minute, limitful.TokenBucket(50),
		limitful.WithMaxQueued(20))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer pace.Close(limitful.Drain)
	slots, err := limitful.NewRateController(1, limitful.WithMaxQueued(1))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer slots.Close(limitful.Drain)

	working, finish := make(chan struct{}, 3), make(chan struct{})
	report := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		working <- struct{}{}
		<-finish // a slow report
		_, _ = io.WriteString(w, "report")
	})
	// The pace comes first, so that no request holds a slot while it waits.
	server := limited(pace, limited(slots, report))

	replies := make(chan int, 3)
	request := func() {
		reply := httptest.NewRecorder()
		server.ServeHTTP(reply, httptest.NewRequest(http.MethodGet, "/report", nil))
		replies <- reply.Code
	}
	go request()
	<-working // one request has the slot
	go request()
	go request()
	fmt.Println(<-replies, "for the one that finds the queue full")
	close(finish)
	fmt.Println(<-replies, <-replies, "for the others")
	// Output:
	// 503 for the one that finds the queue full
	// 200 200 for the others
}

// statusError is an answer other than 200.
type statusError int

func (e statusError) Error() string { return http.StatusText(int(e)) }

// stockClient asks a vendor that allows a number of requests per second.
type stockClient struct {
	url  string
	pace *limitful.ThroughputController
}

// Units returns the stock of one article. Every attempt waits for its turn,
// also a repeated one, because Retry is around the controller.
func (c *stockClient) Units(ctx context.Context, article string) (string, error) {
	return limitful.Retry(ctx, func(ctx context.Context) (string, error) {
		return limitful.Call(ctx, c.pace, func(ctx context.Context) (string, error) {
			return c.get(ctx, article)
		})
	},
		limitful.WithAttempts(4),
		limitful.WithBackoff(limitful.ExponentialBackoff(time.Millisecond, time.Second)),
		limitful.WithShouldRetry(func(err error) bool {
			status, ok := errors.AsType[statusError](err)
			return ok && (status == http.StatusTooManyRequests || status >= 500)
		}))
}

func (c *stockClient) get(ctx context.Context, article string) (string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url+"/"+article, nil)
	if err != nil {
		return "", err
	}
	reply, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", err
	}
	defer func() { _ = reply.Body.Close() }()
	if reply.StatusCode != http.StatusOK {
		return "", statusError(reply.StatusCode)
	}
	body, err := io.ReadAll(reply.Body)
	return string(body), err
}

// A client that keeps to a vendor's rate and repeats what failed for a moment,
// but not what will fail again.
func Example_retryingClient() {
	var requests atomic.Int32
	vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		switch {
		case r.URL.Path != "/lamp":
			http.NotFound(w, r)
		case n < 3:
			http.Error(w, "overloaded", http.StatusServiceUnavailable)
		default:
			_, _ = io.WriteString(w, "12")
		}
	}))
	defer vendor.Close()

	pace, err := limitful.NewThroughputController(100, time.Second, limitful.SlidingWindow())
	if err != nil {
		fmt.Println(err)
		return
	}
	defer pace.Close(limitful.Drain)
	client := &stockClient{url: vendor.URL, pace: pace}

	units, err := client.Units(context.Background(), "lamp")
	fmt.Println(units, err, "after", requests.Swap(0), "requests")
	_, err = client.Units(context.Background(), "chair")
	fmt.Println(err, "after", requests.Load(), "request")
	// Output:
	// 12 <nil> after 3 requests
	// limitful: task failed: Not Found after 1 request
}

// A writer that stores single rows in batches, through a limit that it shares
// with the rest of the program. A signal ends the program without losing a row
// that was accepted.
func Example_batchWriter() {
	// Two statements at once, whoever sends them.
	database, err := limitful.NewRateController(2)
	if err != nil {
		fmt.Println(err)
		return
	}
	stored := 0
	insert := func(_ context.Context, rows []string) ([]limitful.Outcome[struct{}], error) {
		stored += len(rows) // one INSERT with many rows
		return make([]limitful.Outcome[struct{}], len(rows)), nil
	}
	writer, err := limitful.NewAsyncAccumulator(insert, 100, time.Hour, limitful.WithController(database))
	if err != nil {
		fmt.Println(err)
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var receipts []*limitful.Receipt[struct{}]
	for row := range 250 {
		receipt, err := writer.Enqueue(context.Background(), fmt.Sprint("row ", row))
		if err != nil {
			fmt.Println("not accepted:", err)
			continue
		}
		receipts = append(receipts, receipt)
	}
	stop() // stands for the signal in this example

	<-ctx.Done()                   // SIGTERM or Ctrl+C
	writer.Close(limitful.Drain)   // writes every row that it has accepted
	database.Close(limitful.Drain) // the writer needed it until now

	lost := 0
	for _, receipt := range receipts {
		if _, err := receipt.Result(); err != nil {
			lost++
		}
	}
	fmt.Println(stored, "rows stored,", lost, "lost")
	// Output: 250 rows stored, 0 lost
}

// explain says in one line what an error of a controller means.
func explain(err error) string {
	if task, ok := errors.AsType[*limitful.TaskError](err); ok {
		return "your function failed: " + task.Err.Error()
	}
	switch {
	case errors.Is(err, limitful.ErrQueueFull):
		return "too busy, try again later"
	case errors.Is(err, limitful.ErrClosed):
		return "shutting down"
	}
	return fmt.Sprint(err)
}

// Test for the failure of your own function first: it may wrap any error, also
// one that looks like a refusal.
func Example_errors() {
	c, err := limitful.NewRateController(1, limitful.WithExecutionTimeout(time.Millisecond))
	if err != nil {
		fmt.Println(err)
		return
	}
	ctx := context.Background()

	fmt.Println(explain(c.Do(ctx, func(context.Context) error { return errors.New("no such table") })))
	err = c.DoWith(ctx, limitful.JobOptions{ID: "slow-query"}, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	fmt.Println(explain(err))
	c.Close(limitful.Drain)
	fmt.Println(explain(c.Do(ctx, func(context.Context) error { return nil })))
	// Output:
	// your function failed: no such table
	// limitful: timed out at execution (slow-query): context canceled
	// shutting down
}
