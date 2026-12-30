package wal

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
)

// waitDiskLow waits for the periodic measurement to notice a change.
func waitDiskLow(t *testing.T, w *Writer, want bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for w.DiskLow() != want {
		if time.Now().After(deadline) {
			t.Fatalf("DiskLow() stays %v", !want)
		}
		time.Sleep(time.Millisecond)
	}
}

// The log used to take the last byte of the disk. The workers then had no room
// for the dead letters without which they cannot remove its files, and nothing
// moved again until somebody freed space by hand.
func TestWriter_KeepsMinFreeOnTheDisk(t *testing.T) {
	const minFree = 1000
	var free atomic.Int64
	free.Store(minFree + 100)
	fs := &fakeFS{}
	met := metrics.New()
	w, _ := newTestWriter(t, fs, func(c *Config) {
		c.MinFree = minFree
		c.MaxBatchBytes = 200
		c.FreeSpace = func(string) (int64, error) { return free.Load(), nil }
		c.SpaceCheck = time.Millisecond
		c.Metrics = met
	})
	ctx := context.Background()

	if err := w.Append(ctx, []byte(`"fits"`)); err != nil {
		t.Fatalf("there is room for this one: %v", err)
	}
	// Refused before it is written, whole, and without touching the file.
	if err := w.Append(ctx, []byte(`"`+strings.Repeat("x", 150)+`"`)); !errors.Is(err, ErrDiskLow) {
		t.Fatalf("err = %v, want ErrDiskLow", err)
	}
	if got := fs.all()[0].contents(); got != "\"fits\"\n" {
		t.Fatalf("file holds %q, want only the message that fits", got)
	}
	if !w.DiskLow() || met.DiskLow.Value() != 1 {
		t.Fatal("the low state must be visible")
	}
	if !w.Healthy() {
		t.Fatal("a full disk is not a failing one: the writer must stay healthy")
	}
	// While it is low, new messages are refused at once.
	if _, err := w.Submit(ctx, []byte(`"small"`)); !errors.Is(err, ErrDiskLow) {
		t.Fatalf("err = %v, want ErrDiskLow", err)
	}

	// Room for less than one batch would only bring it back.
	free.Store(minFree + 199)
	time.Sleep(20 * time.Millisecond)
	if !w.DiskLow() {
		t.Fatal("the state must not end before there is room for a whole batch")
	}
	free.Store(minFree + 200)
	waitDiskLow(t, w, false)
	if err := w.Append(ctx, []byte(`"after"`)); err != nil {
		t.Fatalf("with room again messages must be accepted: %v", err)
	}
	if met.DiskLow.Value() != 0 || met.DiskFreeBytes.Value() != minFree+200 {
		t.Fatalf("disk_low = %d, disk_free_bytes = %d", met.DiskLow.Value(), met.DiskFreeBytes.Value())
	}
	if n := w.inflight.Load(); n != 0 {
		t.Fatalf("%d bytes still charged after every message was answered", n)
	}
}

// Asking the filesystem costs as much as a fast fsync on some platforms. The log
// knows what it writes, so it only has to ask now and then, and before it
// refuses anything.
func TestWriter_CountsWhatItWritesBetweenMeasurements(t *testing.T) {
	const minFree = 1000
	var free, asked atomic.Int64
	free.Store(minFree + 100)
	w, _ := newTestWriter(t, &fakeFS{}, func(c *Config) {
		c.MinFree = minFree
		c.FreeSpace = func(string) (int64, error) { asked.Add(1); return free.Load(), nil }
		c.SpaceCheck = time.Hour
	})
	ctx := context.Background()
	ten := []byte(`"1234567"`) // with its LF
	for i := range 10 {
		if err := w.Append(ctx, ten); err != nil {
			t.Fatalf("message %d fits: %v", i, err)
		}
	}
	if n := asked.Load(); n != 1 {
		t.Fatalf("the filesystem was measured %d times for 10 messages, want once, at the start", n)
	}
	// By its own account the reserve starts here, but a file was removed.
	free.Store(minFree + 10)
	if err := w.Append(ctx, ten); err != nil {
		t.Fatalf("it must measure again before refusing: %v", err)
	}
	free.Store(minFree)
	if err := w.Append(ctx, ten); !errors.Is(err, ErrDiskLow) {
		t.Fatalf("err = %v, want ErrDiskLow: the messages took the room there was", err)
	}
	if n := asked.Load(); n != 3 {
		t.Fatalf("measured %d times, want 3", n)
	}
}

// Readiness and admission must know before the first message arrives.
func TestWriter_DiskLowIsKnownFromTheStart(t *testing.T) {
	w, _ := newTestWriter(t, &fakeFS{}, func(c *Config) {
		c.MinFree = 1000
		c.FreeSpace = func(string) (int64, error) { return 10, nil }
		c.SpaceCheck = time.Hour
	})
	if !w.DiskLow() {
		t.Fatal("the disk is low since before the start")
	}
}

func TestWriter_UnknownFreeSpaceDoesNotStopIt(t *testing.T) {
	met := metrics.New()
	w, _ := newTestWriter(t, &fakeFS{}, func(c *Config) {
		c.MinFree = 1000
		c.FreeSpace = func(string) (int64, error) { return 0, errors.ErrUnsupported }
		c.Metrics = met
	})
	if err := w.Append(context.Background(), []byte(`1`)); err != nil {
		t.Fatalf("a filesystem that cannot be measured must still be used: %v", err)
	}
	if w.DiskLow() || met.DiskFreeBytes.Value() != -1 {
		t.Fatalf("DiskLow() = %v, disk_free_bytes = %d, want false and -1", w.DiskLow(), met.DiskFreeBytes.Value())
	}
}

func TestWriter_MinFreeZeroHasNoLimit(t *testing.T) {
	met := metrics.New()
	w, _ := newTestWriter(t, &fakeFS{}, func(c *Config) {
		c.FreeSpace = func(string) (int64, error) { return 1, nil }
		c.Metrics = met
	})
	if err := w.Append(context.Background(), []byte(`"longer than one byte"`)); err != nil {
		t.Fatal(err)
	}
	if met.DiskFreeBytes.Value() != 1 {
		t.Fatalf("disk_free_bytes = %d, want it measured even without a limit", met.DiskFreeBytes.Value())
	}
}
