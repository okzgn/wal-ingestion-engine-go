package wal

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/walfile"
)

// gatedFile holds every sync back until gate is closed.
type gatedFile struct {
	*fakeFile
	gate chan struct{}
}

func (f gatedFile) Sync() error {
	<-f.gate
	return f.fakeFile.Sync()
}

// Every message admitted before Close is committed, also the ones that do not
// fit in one batch: each of them waits for the next batch, and there is no next
// round of the main loop any more.
func TestWriter_CloseCommitsWhatNeedsSeveralBatches(t *testing.T) {
	for range 10 { // whether Close is noticed before the queue is up to the runtime
		gate := make(chan struct{})
		file := &fakeFile{}
		w, rec := newTestWriter(t, &fakeFS{}, func(c *Config) {
			c.Open = func(string) (File, error) { return gatedFile{file, gate}, nil }
			c.MaxBatchBytes = 20
		})
		var receipts []*Receipt
		var want strings.Builder
		for i := range 5 {
			line := fmt.Sprintf(`"message %d"`, i) // 11 bytes: one per batch
			r, err := w.Submit(context.Background(), []byte(line))
			if err != nil {
				t.Fatal(err)
			}
			receipts = append(receipts, r)
			want.WriteString(line + "\n")
		}
		closed := make(chan error, 1)
		go func() { closed <- w.Close(context.Background()) }()
		for w.Healthy() { // until Close has been noticed
			time.Sleep(time.Millisecond)
		}
		close(gate)
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		for i, r := range receipts {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			if err := r.Wait(ctx); err != nil {
				t.Errorf("message %d: %v", i, err)
			}
			cancel()
		}
		if got := file.contents(); got != want.String() {
			t.Fatalf("file holds %q, want %q", got, want.String())
		}
		if n := rec.count(); n != 1 {
			t.Fatalf("%d files handed over, want 1", n)
		}
		if used := w.inflight.Load(); used != 0 {
			t.Fatalf("%d bytes still reserved after close", used)
		}
	}
}

// tornFile writes only half of what it is given while tear is set, as a disk
// that has just filled up does.
type tornFile struct {
	*os.File
	tear *atomic.Bool
	err  error // nil is a short write that is not reported as such
}

func (f tornFile) Write(p []byte) (int, error) {
	if !f.tear.Load() {
		return f.File.Write(p)
	}
	n, err := f.File.Write(p[:len(p)/2])
	return n, errors.Join(err, f.err)
}

// A commit that fails half way leaves part of a batch behind an acknowledged
// one. Its senders were told that it was not stored, so it is cut off: it would
// be delivered, and its last line would end in failed/ as a torn one.
func TestWriter_CutsOffAFailedCommit(t *testing.T) {
	for name, cause := range map[string]error{
		"write error":         errors.New("no space left on device"),
		"unreported shortage": nil,
	} {
		t.Run(name, func(t *testing.T) {
			var tear atomic.Bool
			w, rec := newTestWriter(t, &fakeFS{}, func(c *Config) {
				c.Open = func(path string) (File, error) {
					f, err := openOS(path)
					if err != nil {
						return nil, err
					}
					return tornFile{f.(*os.File), &tear, cause}, nil
				}
			})
			ctx := context.Background()
			if err := w.Append(ctx, []byte(`"stored"`)); err != nil {
				t.Fatal(err)
			}
			tear.Store(true)
			if err := w.Append(ctx, []byte(`"refused"`)); !errors.Is(err, ErrUnavailable) {
				t.Fatalf("err = %v, want ErrUnavailable", err)
			}
			tear.Store(false)
			waitCount(t, rec, 1)
			data, err := os.ReadFile(rec.paths[0])
			if err != nil {
				t.Fatal(err)
			}
			if string(data) != "\"stored\"\n" {
				t.Fatalf("file holds %q, want only the acknowledged message", data)
			}
		})
	}
}

// A file is opened when the previous one is rotated and stays open until a
// message comes, which can take all night. The backlog must count from there.
func TestWriter_TellsWhenAFileGotItsFirstMessage(t *testing.T) {
	const opened, first, second = 1_000, 30_000, 30_005
	var now atomic.Int64
	now.Store(opened)
	w, rec := newTestWriter(t, &fakeFS{}, func(c *Config) {
		c.Now = func() time.Time { return time.Unix(now.Load(), 0) }
	})
	for _, at := range []int64{first, second} {
		now.Store(at)
		if err := w.Append(context.Background(), []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(rec.since) != 1 || !rec.since[0].Equal(time.Unix(first, 0)) {
		t.Fatalf("since = %v, want when the first message came, %v", rec.since, time.Unix(first, 0))
	}
	if name, ok := walfile.TimeOf(filepath.Base(rec.paths[0])); !ok || !name.Equal(time.Unix(opened, 0)) {
		t.Fatalf("the name says %v; it is when the file was opened, %v", name, time.Unix(opened, 0))
	}
}
