// Newcomer program 2: batch database inserts from many concurrent producers
// with a bounded queue and correct shutdown.
//
// Written from docs/go/v1 only. FRICTION comments mark every guess.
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

type event struct {
	Tenant string
	Kind   string
	At     time.Time
}

// insertBatch writes one multi-row INSERT and returns the generated IDs in
// input order (positional correlation, async-accumulator.md § Quick start).
func insertBatch(db *sql.DB) func(context.Context, []event) ([]limitful.Outcome[int64], error) {
	return func(ctx context.Context, rows []event) ([]limitful.Outcome[int64], error) {
		var q strings.Builder
		q.WriteString("INSERT INTO events(tenant, kind, at) VALUES ")
		args := make([]any, 0, 3*len(rows))
		for i, r := range rows {
			if i > 0 {
				q.WriteString(", ")
			}
			fmt.Fprintf(&q, "($%d, $%d, $%d)", 3*i+1, 3*i+2, 3*i+3)
			args = append(args, r.Tenant, r.Kind, r.At)
		}
		q.WriteString(" RETURNING id")
		res, err := db.QueryContext(ctx, q.String(), args...)
		if err != nil {
			return nil, err
		}
		defer res.Close()
		// FRICTION: does PostgreSQL guarantee RETURNING order matches VALUES
		// order? Not a Limitful question, but positional mode makes it mine.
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

func newEventStore(db *sql.DB, log *slog.Logger) (*limitful.AsyncAccumulator[event, int64], error) {
	// FRICTION (round 1): every count default was "Undecided", so all of them were set.
	settings := []limitful.AccumulatorOption{
		limitful.WithMaxQueued(5000),
		limitful.WithMaxConcurrentBatches(2),
		limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(256),
		limitful.WithPreAdmissionTimeout(time.Second),
		limitful.WithBatchExecutionTimeout(10 * time.Second),
		limitful.WithGracefulShutdownPeriod(20 * time.Second), // the host kills after 30 s
		limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.MaxBatch {
				log.Debug("full batch", "size", e.Size)
			}
		}),
	}
	return limitful.NewAsyncAccumulator(insertBatch(db), 500, 25*time.Millisecond, settings...)
}

// produce simulates one HTTP handler or consumer goroutine.
func produce(ctx context.Context, store *limitful.AsyncAccumulator[event, int64], tenant string, n int, log *slog.Logger) {
	for i := range n {
		if ctx.Err() != nil {
			return
		}
		id, err := store.Submit(context.WithoutCancel(ctx), event{Tenant: tenant, Kind: fmt.Sprintf("click-%d", i), At: time.Now()})
		switch {
		case err == nil:
			_ = id
		case errors.Is(err, limitful.ErrClosed):
			return
		case errors.Is(err, limitful.ErrQueueFull), errors.Is(err, limitful.ErrWaitingRoomFull):
			log.Warn("shed", "tenant", tenant)
		default:
			var task *limitful.TaskError
			if errors.As(err, &task) {
				log.Error("insert failed", "tenant", tenant, "cause", task.Err)
				continue
			}
			log.Error("not inserted", "tenant", tenant, "error", err)
		}
	}
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	// A real program also imports its driver, e.g. github.com/jackc/pgx/v5/stdlib.
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Error("open", "error", err)
		os.Exit(1)
	}
	defer db.Close() // closes last: providers after dependents (README § Lifetime).

	store, err := newEventStore(db, log)
	if err != nil {
		log.Error("config", "error", err)
		os.Exit(1)
	}

	// channels.md § Shut down on a process signal: the first signal drains, a
	// second Ctrl+C cancels what is left.
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-signals
		stop()
		for s := range signals {
			if s == os.Interrupt {
				signal.Stop(signals) // a third press ends the process
				store.Close(limitful.CancelPending)
				return
			}
		}
	}()

	// Many producers, each blocked in Submit while its row is batched.
	var producers sync.WaitGroup
	for t := range 64 {
		producers.Go(func() { produce(ctx, store, fmt.Sprintf("tenant-%d", t), 1000, log) })
	}

	// Shutdown order from README: stop producers first, then close the
	// accumulator with Drain (flushes partial batches), then the database.
	producers.Wait()
	store.Close(limitful.Drain)
}
