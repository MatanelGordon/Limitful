// Newcomer program 2 (round 2): batch database inserts from many concurrent
// producers behind a bounded queue, and shut down without losing an
// accepted row.
//
// Written from docs/go/v1 alone. FRICTION comments mark every guess.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

type pageView struct {
	Tenant string
	Path   string
	At     time.Time
}

// insertBatch writes one multi-row INSERT ... RETURNING id. Results are
// positional (async-accumulator.md § Options and defaults: InputKey is
// optional), so the statement must return ids in VALUES order. FRICTION: the
// page leaves that guarantee to me, and rows without a natural string key
// have no keyed alternative, so positional it is.
func insertBatch(db *sql.DB) func(context.Context, []pageView) ([]limitful.Outcome[int64], error) {
	return func(ctx context.Context, rows []pageView) ([]limitful.Outcome[int64], error) {
		var q strings.Builder
		q.WriteString("INSERT INTO page_views(tenant, path, at) VALUES ")
		args := make([]any, 0, 3*len(rows))
		for i, r := range rows {
			if i > 0 {
				q.WriteString(", ")
			}
			fmt.Fprintf(&q, "($%d, $%d, $%d)", 3*i+1, 3*i+2, 3*i+3)
			args = append(args, r.Tenant, r.Path, r.At)
		}
		q.WriteString(" RETURNING id")
		res, err := db.QueryContext(ctx, q.String(), args...)
		if err != nil {
			return nil, err // a statement error fails the whole batch (documented)
		}
		defer res.Close()
		out := make([]limitful.Outcome[int64], 0, len(rows))
		for res.Next() {
			var id int64
			if err := res.Scan(&id); err != nil {
				return nil, err
			}
			out = append(out, limitful.Outcome[int64]{Value: id})
		}
		return out, res.Err()
	}
}

// newStore configures the accumulator. Only batch size and interval are
// required (GO-004); everything below them overrides a default.
func newStore(db *sql.DB, log *slog.Logger) (*limitful.AsyncAccumulator[pageView, int64], error) {
	return limitful.NewAsyncAccumulator(insertBatch(db), 500, 50*time.Millisecond,
		limitful.WithMaxQueued(4000),
		limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(512),
		limitful.WithPreAdmissionTimeout(500*time.Millisecond),
		limitful.WithMaxConcurrentBatches(2),
		limitful.WithBatchExecutionTimeout(10*time.Second),
		limitful.WithGracefulShutdownPeriod(20*time.Second), // the host kills after 30 s
		limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.ItemComplete && e.Err != nil {
				log.Debug("row not inserted", "stage", e.Stage, "error", e.Err)
			}
		}))
}

// produce stands in for one HTTP handler or consumer goroutine. It stops
// taking new rows when stop fires, but each Submit uses a context detached
// from the stop signal: async-accumulator.md § Drain a single input stream
// says not to cancel accepted submissions while draining, otherwise the
// queued row is removed ("Before start, remove the item").
func produce(stop context.Context, store *limitful.AsyncAccumulator[pageView, int64], tenant string, rows int, log *slog.Logger) {
	accepted := context.WithoutCancel(stop)
	for i := 0; i < rows && stop.Err() == nil; i++ {
		view := pageView{Tenant: tenant, Path: fmt.Sprintf("/p/%d", i), At: time.Now()}
		id, err := store.Submit(accepted, view)
		switch {
		case err == nil:
			_ = id // the generated id, correlated positionally
		case errors.Is(err, limitful.ErrClosed):
			return
		case errors.Is(err, limitful.ErrWaitingRoomFull), errors.Is(err, limitful.ErrQueueFull):
			log.Warn("shedding", "tenant", tenant) // bounded by design, never silently dropped
		case errors.Is(err, limitful.ErrTimedOut):
			log.Warn("waited too long outside the queue", "tenant", tenant)
		default:
			if task, ok := errors.AsType[*limitful.TaskError](err); ok {
				log.Error("insert failed", "tenant", tenant, "cause", task.Err)
				continue
			}
			log.Error("not inserted", "tenant", tenant, "error", err)
		}
	}
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	// A real program imports its driver, for example github.com/jackc/pgx/v5/stdlib.
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Error("open database", "error", err)
		os.Exit(1)
	}
	defer db.Close() // last: dependencies are released after the accumulator joins

	store, err := newStore(db, log)
	if err != nil {
		log.Error("configure store", "error", err)
		os.Exit(1)
	}
	// README § Lifecycle and shutdown: stop producers first, close the
	// accumulator next, release the database last. Drain flushes the partial
	// batch; Done() after Close would be redundant (controller.md).
	defer store.Close(limitful.Drain)

	// channels.md § Shut down on a process signal: the first signal drains, a
	// second Ctrl+C cancels what is left.
	stop, cancel := context.WithCancel(context.Background())
	defer cancel()
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-signals
		cancel()
		for s := range signals {
			if s == os.Interrupt {
				signal.Stop(signals) // a third press ends the process
				store.Close(limitful.CancelPending)
				return
			}
		}
	}()

	var producers sync.WaitGroup
	for t := range 64 {
		producers.Go(func() { produce(stop, store, fmt.Sprintf("tenant-%02d", t), 10_000, log) })
	}
	producers.Wait()
	log.Info("producers stopped; draining accepted rows", "queued", store.Snapshot().Queued)
}
