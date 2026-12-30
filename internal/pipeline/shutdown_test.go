package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
)

// runnerEnv is a spool with one file of n messages waiting for the workers.
func runnerEnv(t *testing.T, n int) (*spool.Spool, string) {
	t.Helper()
	sp, err := spool.Open(t.TempDir(), quiet, spool.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sp.Close() })
	path := filepath.Join(sp.Dirs.Processing, "a.list")
	if err := os.WriteFile(path, []byte(numbered(n)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := sp.Recover(); err != nil {
		t.Fatal(err)
	}
	return sp, path
}

func waitTrue(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// heldSink answers the first two messages at once; the rest wait for release,
// or for their request to be aborted.
type heldSink struct {
	release chan struct{}
	started atomic.Int32

	mu   sync.Mutex
	sent map[string]int
}

func (s *heldSink) Deliver(ctx context.Context, _ string, line []byte) error {
	s.mu.Lock()
	if s.sent == nil {
		s.sent = map[string]int{}
	}
	s.sent[string(line)]++
	s.mu.Unlock()
	s.started.Add(1)
	if l := string(line); l == msg(1) || l == msg(2) {
		return nil
	}
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// A restart used to abort every delivery in flight, although the destination
// had them already and the shutdown budget was untouched: the next start sent
// WORKERS x SINK_CONCURRENCY messages again.
func TestRunner_ShutdownLetsDeliveriesInFlightFinish(t *testing.T) {
	sp, path := runnerEnv(t, 20)
	s := &heldSink{release: make(chan struct{})}
	o := Options{
		Sink: s, FailedDir: sp.Dirs.Failed, Logger: quiet, Concurrency: 8, CheckpointInterval: 50,
		Retry: RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
	}
	r := &Runner{Spool: sp, Proc: NewProcessor(o), Workers: 1, Logger: quiet, DrainTimeout: time.Minute}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	waitTrue(t, "a full window in flight", func() bool { return s.started.Load() == 10 })
	cancel()

	// The supervisor may not wait for the slow ones: what is known is on disk
	// already.
	waitTrue(t, "an early checkpoint", func() bool { return checkpointOf(t, path) == 2 })
	select {
	case <-done:
		t.Fatal("the runner did not wait for the deliveries in flight")
	default:
	}
	close(s.release)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the runner did not stop")
	}
	if n := checkpointOf(t, path); n != 10 {
		t.Fatalf("checkpoint = %d, want the 10 messages that were delivered", n)
	}

	// The next start has none of the memory of this one.
	if err := NewProcessor(o).ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 20; i++ {
		if n := s.sent[msg(i)]; n != 1 {
			t.Errorf("line %d was sent %d times, want exactly 1", i, n)
		}
	}
}

// The same while the last lines of a file are in flight: there is no next line
// to read, only answers to wait for. Those may still finish the file.
func TestRunner_ShutdownWhileWaitingForTheLastLines(t *testing.T) {
	sp, path := runnerEnv(t, 5)
	s := &heldSink{release: make(chan struct{})}
	met := metrics.New()
	r := &Runner{
		Spool: sp, Workers: 1, Logger: quiet, DrainTimeout: time.Minute,
		Proc: NewProcessor(Options{Sink: s, FailedDir: sp.Dirs.Failed, Logger: quiet, Concurrency: 8, CheckpointInterval: 50, Metrics: met}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	waitTrue(t, "every line in flight", func() bool { return s.started.Load() == 5 })
	// The early checkpoint has what is known when the stop arrives: the two
	// answers have to be in by then.
	waitTrue(t, "the first two answers", func() bool { return met.Delivered.Value() == 2 })
	cancel()
	waitTrue(t, "an early checkpoint", func() bool { return checkpointOf(t, path) == 2 })
	close(s.release)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the runner did not stop")
	}
	if exists(path) || exists(path+spool.CheckpointExt) || sp.BacklogStats().Files != 0 {
		t.Fatal("every message was delivered: the file is finished")
	}
}

// ctxSink hangs until its request is aborted, like a destination that accepts
// the connection and never answers.
type ctxSink struct{ started, aborted atomic.Int32 }

func (s *ctxSink) Deliver(ctx context.Context, _ string, _ []byte) error {
	s.started.Add(1)
	<-ctx.Done()
	s.aborted.Add(1)
	return ctx.Err()
}

func TestRunner_DrainTimeoutAbortsWhatHangs(t *testing.T) {
	sp, path := runnerEnv(t, 5)
	s := &ctxSink{}
	r := &Runner{
		Spool: sp, Workers: 1, Logger: quiet, DrainTimeout: 50 * time.Millisecond,
		Proc: NewProcessor(Options{Sink: s, FailedDir: sp.Dirs.Failed, Logger: quiet, Concurrency: 2}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	waitTrue(t, "deliveries in flight", func() bool { return s.started.Load() == 2 })
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("a destination that never answers must not hold the shutdown")
	}
	if s.aborted.Load() != 2 || s.started.Load() != 2 {
		t.Fatalf("started %d, aborted %d; want 2 and 2 (no retry after the stop)", s.started.Load(), s.aborted.Load())
	}
	if !exists(path) || checkpointOf(t, path) != 0 {
		t.Fatal("nothing was delivered: the file must be kept whole")
	}
}

// A message waiting for its next attempt has nothing in flight: the shutdown
// must not wait for its backoff, nor count the interruption as a failure.
func TestRunner_ShutdownDoesNotWaitForABackoff(t *testing.T) {
	sp, path := runnerEnv(t, 1)
	failed := make(chan struct{})
	var once sync.Once
	s := &slowSink{failFn: func(string) error {
		once.Do(func() { close(failed) })
		return errors.New("503")
	}}
	proc := NewProcessor(Options{
		Sink: s, FailedDir: sp.Dirs.Failed, Logger: quiet,
		Retry: RetryPolicy{MaxAttempts: 5, BaseDelay: time.Hour, MaxDelay: time.Hour},
	})
	r := &Runner{Spool: sp, Proc: proc, Workers: 1, Logger: quiet, DrainTimeout: time.Hour}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	<-failed
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the shutdown waited for a backoff")
	}
	if !exists(path) {
		t.Fatal("the file must be kept")
	}
	if len(proc.stalls) != 0 {
		t.Fatalf("the interruption was counted as a stall: %v", proc.stalls)
	}
}
