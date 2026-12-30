package pipeline

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/backoff"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
)

// Runner is the worker pool: it pulls files from the spool dispatcher and runs
// them through a Processor, rescheduling the ones that must be retried.
type Runner struct {
	Spool   *spool.Spool
	Proc    *Processor
	Workers int

	// MaxFileAttempts moves a file to failed/ after that many consecutive
	// delivery stalls on the same line. Operational failures (open, read,
	// checkpoint, dead letters, cleanup, sink internals) use a separate
	// backoff and never consume this counter. 0 (default) never quarantines.
	MaxFileAttempts int
	RetryBase       time.Duration // first delay before a postponed file is retried
	RetryMax        time.Duration // cap of that delay

	// DrainTimeout is how long the deliveries in flight may still take once the
	// context of Run is cancelled; the ones left are then aborted. An aborted
	// delivery may have reached the destination, so the next start repeats it.
	// 0 aborts them at once.
	DrainTimeout time.Duration

	Logger  *slog.Logger
	Metrics *metrics.Metrics

	mu           sync.Mutex
	attempts     map[string]int
	operational  map[string]int
	cleanups     map[string]int    // rounds spent only retrying the removal of a file
	stalledAt    map[string]uint64 // line each file was last stuck on
	quarantining map[string]bool   // the file's transition to failed/ is in progress
}

// Run starts the workers and blocks until ctx is cancelled and every worker has
// finished the deliveries it had in flight (see DrainTimeout) and checkpointed.
func (r *Runner) Run(ctx context.Context) {
	if r.Workers <= 0 {
		r.Workers = 1
	}
	if r.RetryBase <= 0 {
		r.RetryBase = time.Second
	}
	if r.RetryMax <= 0 {
		r.RetryMax = time.Minute
	}
	if r.Logger == nil {
		r.Logger = slog.Default()
	}
	if r.Metrics == nil {
		r.Metrics = metrics.New()
	}
	r.attempts = map[string]int{}
	r.operational = map[string]int{}
	r.cleanups = map[string]int{}
	r.stalledAt = map[string]uint64{}
	r.quarantining = map[string]bool{}

	deliveries := ctx
	if r.DrainTimeout > 0 {
		var abort context.CancelFunc
		deliveries, abort = context.WithCancel(context.WithoutCancel(ctx))
		defer abort()
		defer context.AfterFunc(ctx, func() { time.AfterFunc(r.DrainTimeout, abort) })()
	}

	var wg sync.WaitGroup
	for i := 0; i < r.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.worker(ctx, deliveries)
		}()
	}
	wg.Wait()
}

// worker processes files until ctx is cancelled. The deliveries it starts are
// only aborted by the second context.
func (r *Runner) worker(ctx, deliveries context.Context) {
	for {
		path, ok := r.Spool.Disp.Next(ctx)
		if !ok {
			return
		}
		if r.isQuarantining(path) {
			r.retryQuarantine(path)
			continue
		}
		err := r.Proc.process(ctx, deliveries, path)
		switch {
		case err == nil:
			r.Spool.Disp.Done(path)
			r.forget(path)
		case ctx.Err() != nil || errors.Is(err, context.Canceled):
			// Shutting down: the file stays in processing/ with its checkpoint.
			return
		case errors.Is(err, ErrCleanupPending):
			// Everything was delivered; only the removal is left. It is retried
			// without counting as a failed attempt: a delivered file must never
			// end up quarantined in failed/.
			delay := backoff.Delay(r.bumpCleanup(path), r.RetryBase, r.RetryMax)
			r.Logger.Warn("processed file not removed yet", "file", filepath.Base(path), "retry_in", delay, "err", err)
			r.Spool.Disp.Requeue(path, delay)
		default:
			var se *StallError
			if errors.As(err, &se) {
				r.Metrics.FilesPostponed.Add(1)
				n := r.bumpDelivery(path, se)
				if r.MaxFileAttempts > 0 && n >= r.MaxFileAttempts {
					r.Logger.Error("giving up on file; moving it to failed/", "file", filepath.Base(path), "attempts", n, "err", err)
					r.markQuarantining(path)
					r.retryQuarantine(path)
					continue
				}
				delay := backoff.Delay(n, r.RetryBase, r.RetryMax)
				r.Logger.Warn("file postponed on a delivery stall", "file", filepath.Base(path), "attempt", n, "retry_in", delay, "err", err)
				r.Spool.Disp.Requeue(path, delay)
				continue
			}
			// Operational failure: a different backoff, no delivery counter.
			n := r.bumpOperational(path)
			delay := backoff.Delay(n, r.RetryBase, r.RetryMax)
			r.Logger.Warn("file postponed by an operational failure", "file", filepath.Base(path), "attempt", n, "retry_in", delay, "err", err)
			r.Spool.Disp.Requeue(path, delay)
		}
	}
}

func (r *Runner) isQuarantining(path string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.quarantining[path]
}

func (r *Runner) markQuarantining(path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.quarantining[path] = true
}

// retryQuarantine resumes a transition to failed/ without delivering the file
// again. It keeps retrying from the names that exist; only a complete
// transition forgets the file.
func (r *Runner) retryQuarantine(path string) {
	n := r.bumpOperational(path)
	if err := r.Spool.Quarantine(path); err != nil {
		delay := backoff.Delay(n, r.RetryBase, r.RetryMax)
		r.Logger.Error("cannot quarantine file; preserving it and retrying", "file", filepath.Base(path), "retry_in", delay, "err", err)
		r.Spool.Disp.Requeue(path, delay)
		return
	}
	r.Logger.Error("file moved to failed/", "file", filepath.Base(path))
	r.forget(path)
	r.Proc.Forget(path)
}

// bumpDelivery counts one more consecutive delivery stall. A file stuck on a
// different line has advanced in between, so its counter starts over.
func (r *Runner) bumpDelivery(path string, se *StallError) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if last, ok := r.stalledAt[path]; ok && last != se.Line {
		r.attempts[path] = 0
	}
	r.stalledAt[path] = se.Line
	r.attempts[path]++
	return r.attempts[path]
}

// bumpOperational counts an operational retry and interrupts any delivery
// stall sequence: the failure was not evidence about the destination.
func (r *Runner) bumpOperational(path string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.attempts, path)
	delete(r.stalledAt, path)
	r.operational[path]++
	return r.operational[path]
}

func (r *Runner) bumpCleanup(path string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.attempts, path)
	delete(r.stalledAt, path)
	r.cleanups[path]++
	return r.cleanups[path]
}

func (r *Runner) forget(path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.attempts, path)
	delete(r.operational, path)
	delete(r.cleanups, path)
	delete(r.stalledAt, path)
	delete(r.quarantining, path)
}
