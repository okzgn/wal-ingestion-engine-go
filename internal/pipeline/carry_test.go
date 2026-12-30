package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/sink"
)

// A message rejected for good behind one that stalls the file is dead-lettered
// once. The attempt that stops early syncs the record together with the
// checkpoint of the prefix, but it used to remember the record as it was before
// that save, "not durable", so the next attempt appended it again. The metric
// counted it once per attempt, for as long as the outage lasted.
func TestProcessor_PostponedFileDeadLettersOnce(t *testing.T) {
	var (
		mu       sync.Mutex
		down     = true
		rejected = make(chan struct{})
		once     sync.Once
	)
	s := &slowSink{
		gate: func(l string) {
			switch l {
			case msg(2): // fails only after line 3 is in flight behind it
				<-rejected
			case msg(3):
				once.Do(func() { close(rejected) })
			}
		},
		failFn: func(l string) error {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case l == msg(3):
				return &sink.PermanentError{Err: errors.New("422")}
			case l == msg(2) && down:
				return errors.New("503")
			}
			return nil
		},
	}
	met := metrics.New()
	e := concurrentEnv(t, s, 4, func(o *Options) { o.Metrics = met })
	path := e.writeFile(t, "once.list", numbered(3))

	for round := 1; round <= 3; round++ {
		if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrRetryLater) {
			t.Fatalf("round %d: want ErrRetryLater, got %v", round, err)
		}
	}
	mu.Lock()
	down = false
	mu.Unlock()
	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}

	bad, err := os.ReadFile(filepath.Join(e.failed, "once.list.bad"))
	if err != nil {
		t.Fatal(err)
	}
	if want := "3\tpermanent: 422\t" + msg(3) + "\n"; string(bad) != want {
		t.Errorf("dead letters = %q, want exactly one record %q", bad, want)
	}
	if n := met.DeadLettered.Value(); n != 1 {
		t.Errorf("dead_lettered = %d, want 1", n)
	}
	if c := s.counts(); c[msg(1)] != 1 || c[msg(2)] != 1 {
		t.Errorf("deliveries = %v, want lines 1 and 2 once each", c)
	}
}
