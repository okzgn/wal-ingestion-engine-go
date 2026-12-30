package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/sink"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
)

// noSpace is what a write returns on a full disk.
func noSpace(what string) error {
	return fmt.Errorf("%s: %w", what, &os.PathError{Op: "write", Path: "x", Err: syscall.ENOSPC})
}

// With the disk full the 24 bytes of a checkpoint cannot be written either. The
// file used to be postponed for that, so no file was ever removed, no room was
// ever made, and every webhook got a 503 until somebody intervened.
func TestProcessor_FullDiskStillFinishesAndRemovesFiles(t *testing.T) {
	const lines = 40
	for _, tc := range []struct {
		name  string
		setup func(p *Processor)
	}{
		{"checkpoint cannot be saved", func(p *Processor) {
			p.saveCheckpoint = func(*Checkpoint, uint64) error { return noSpace("write checkpoint") }
		}},
		{"checkpoint cannot be created", func(p *Processor) {
			p.openCheckpoint = func(string) (*Checkpoint, uint64, error) { return nil, 0, noSpace("open checkpoint") }
		}},
		{"nor can the cleanup name", func(p *Processor) {
			p.saveCheckpoint = func(*Checkpoint, uint64) error { return noSpace("write checkpoint") }
			p.rename = func(string, string) error { return noSpace("rename") }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &slowSink{}
			e := concurrentEnv(t, s, 4, func(o *Options) { o.CheckpointInterval = 5 })
			tc.setup(e.proc)
			path := e.writeFile(t, "full.list", numbered(lines))

			if err := e.proc.ProcessFile(context.Background(), path); err != nil {
				t.Fatalf("the file must be finished without its checkpoint, got %v", err)
			}
			for _, p := range []string{path, path + ".gc", path + spool.CheckpointExt} {
				if exists(p) {
					t.Errorf("%s must be gone, or the disk stays full", filepath.Base(p))
				}
			}
			for i := 1; i <= lines; i++ {
				if n := s.counts()[msg(i)]; n != 1 {
					t.Errorf("line %d delivered %d times, want 1", i, n)
				}
			}
			if len(e.proc.carry) != 0 || len(e.proc.unsaved) != 0 {
				t.Errorf("a finished file is still remembered: %v %v", e.proc.carry, e.proc.unsaved)
			}
		})
	}
}

// A destination that fails while the disk is full postpones the file as usual.
// What was delivered is only known in memory, and must not be sent again.
func TestProcessor_FullDiskProgressSurvivesAPostponement(t *testing.T) {
	down := true
	s := &slowSink{failFn: func(l string) error {
		if down && l == msg(23) {
			return errors.New("503")
		}
		return nil
	}}
	e := concurrentEnv(t, s, 1, func(o *Options) { o.CheckpointInterval = 5 })
	full := true
	save := e.proc.saveCheckpoint
	e.proc.saveCheckpoint = func(c *Checkpoint, n uint64) error {
		if full {
			return noSpace("write checkpoint")
		}
		return save(c, n)
	}
	path := e.writeFile(t, "stall.list", numbered(40))

	var stalled *StallError
	if err := e.proc.ProcessFile(context.Background(), path); !errors.As(err, &stalled) || stalled.Line != 23 {
		t.Fatalf("want a stall on line 23, got %v", err)
	}
	// The prefix is one number, not one entry per line: a file can hold a
	// million of them.
	if prefix, lines := e.proc.unsaved[path], e.proc.carry[path]; prefix != 22 || len(lines) != 0 {
		t.Fatalf("remembered prefix %d and %d lines, want 22 and none", prefix, len(lines))
	}

	// As soon as there is room the checkpoint is saved again.
	full = false
	if err := e.proc.ProcessFile(context.Background(), path); !errors.As(err, &stalled) {
		t.Fatalf("want a stall, got %v", err)
	}
	if n := checkpointOf(t, path); n != 22 {
		t.Fatalf("checkpoint = %d, want 22", n)
	}

	down = false
	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 40; i++ {
		if n := s.counts()[msg(i)]; n != 1 {
			t.Errorf("line %d delivered %d times, want 1", i, n)
		}
	}
}

// Only the checkpoint is optional. A dead letter that cannot be written keeps
// its file, whatever the reason: it is the only copy of the message.
func TestProcessor_FullDiskNeverDropsADeadLetter(t *testing.T) {
	offered := map[string]int{}
	s := &slowSink{failFn: func(l string) error {
		offered[l]++
		if l == msg(7) {
			return &sink.PermanentError{Err: errors.New("422")}
		}
		return nil
	}}
	e := concurrentEnv(t, s, 1, func(o *Options) { o.CheckpointInterval = 5 })
	e.proc.saveCheckpoint = func(*Checkpoint, uint64) error { return noSpace("write checkpoint") }
	path := e.writeFile(t, "bad.list", numbered(10))

	// A directory in the way of the dead-letter file makes every write fail.
	bad := filepath.Join(e.failed, "bad.list"+spool.BadExt)
	if err := os.MkdirAll(filepath.Join(bad, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrRetryLater) {
		t.Fatalf("want ErrRetryLater, got %v", err)
	}
	if !exists(path) {
		t.Fatal("the only copy of a rejected message was deleted")
	}

	if err := os.RemoveAll(bad); err != nil {
		t.Fatal(err)
	}
	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(bad)
	if err != nil || strings.Count(string(got), "\n") != 1 || !strings.Contains(string(got), msg(7)) {
		t.Fatalf("dead letters = %q, %v; want line 7 once", got, err)
	}
	for i := 1; i <= 10; i++ {
		if n := offered[msg(i)]; n != 1 {
			t.Errorf("line %d offered %d times, want 1", i, n)
		}
	}
}

// Everything was delivered but the file cannot be removed yet. Without a
// checkpoint on disk, only the processor's memory says that nothing is left.
func TestProcessor_FullDiskCleanupRetriesWithoutRedelivery(t *testing.T) {
	s := &slowSink{}
	e := concurrentEnv(t, s, 1, nil)
	e.proc.saveCheckpoint = func(*Checkpoint, uint64) error { return noSpace("write checkpoint") }
	e.proc.rename = func(string, string) error { return noSpace("rename") }
	remove := e.proc.remove
	e.proc.remove = func(string) error { return errors.New("sharing violation") }
	path := e.writeFile(t, "held.list", numbered(3))

	for round := 1; round <= 2; round++ {
		if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrCleanupPending) {
			t.Fatalf("round %d: want ErrCleanupPending, got %v", round, err)
		}
	}
	e.proc.remove = remove
	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	if got := s.got(); len(got) != 3 {
		t.Fatalf("delivered %v, want each line once", got)
	}
	if exists(path) || len(e.proc.unsaved) != 0 {
		t.Fatal("the file must be gone and forgotten")
	}
}

// Any other disk error keeps the file: the engine does not know what the disk
// holds, so it must not go on as if it did.
func TestProcessor_OtherCheckpointErrorsStillKeepTheFile(t *testing.T) {
	s := &slowSink{}
	e := concurrentEnv(t, s, 1, nil)
	e.proc.saveCheckpoint = func(*Checkpoint, uint64) error {
		return &os.PathError{Op: "write", Path: "x", Err: syscall.EIO}
	}
	path := e.writeFile(t, "eio.list", numbered(3))
	if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrFinalizePending) {
		t.Fatalf("want ErrFinalizePending, got %v", err)
	}
	if !exists(path) {
		t.Fatal("the file must be kept")
	}
}
