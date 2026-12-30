package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/sink"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
)

// rejectBehindAStall rejects message 3 for good while message 2 keeps failing,
// so the dead letter of 3 lies beyond the checkpoint. It answers 2 only once 3
// is on its way, whatever the scheduler does.
func rejectBehindAStall() *slowSink {
	sent := make(chan struct{})
	var once sync.Once
	return &slowSink{
		gate: func(l string) {
			switch l {
			case msg(2):
				<-sent
			case msg(3):
				once.Do(func() { close(sent) })
			}
		},
		failFn: func(l string) error {
			switch l {
			case msg(2):
				return errors.New("503")
			case msg(3):
				return &sink.PermanentError{Err: errors.New("422")}
			}
			return nil
		},
	}
}

// filesIn lists what a directory holds, with its content.
func filesIn(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out[e.Name()] = string(data)
	}
	return out
}

// When an attempt ends nothing in failed/ is half done. A dead letter behind a
// message that stalls the file from the start is not confirmed, because there is
// no progress to save. Its journal used to stay there as long as the stall did,
// through a clean stop too: archiving the .bad file, as the documentation allowed, then
// kept the engine from starting.
func TestProcessor_NoJournalOutlivesAnAttempt(t *testing.T) {
	const confirmed = "1\trejected\tpayload\n"
	for _, tc := range []struct{ name, before string }{
		{"line 1 was delivered", ""},
		{"line 1 was rejected", confirmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := rejectBehindAStall()
			e := concurrentEnv(t, s, 4, nil)
			path := e.writeFile(t, "a.list", numbered(3))
			ck, _, err := OpenCheckpoint(path + spool.CheckpointExt)
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(ck.Save(1), ck.Close()); err != nil {
				t.Fatal(err)
			}
			want := map[string]string{}
			if tc.before != "" {
				want["a.list.bad"] = tc.before
				if err := os.WriteFile(filepath.Join(e.failed, "a.list.bad"), []byte(tc.before), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			for round := 1; round <= 2; round++ {
				if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrRetryLater) {
					t.Fatalf("round %d: want ErrRetryLater, got %v", round, err)
				}
				got := filesIn(t, e.failed)
				if len(got) != len(want) || got["a.list.bad"] != want["a.list.bad"] {
					t.Fatalf("round %d: failed/ holds %q, want %q", round, got, want)
				}
			}
			if got := s.counts()[msg(3)]; got != 0 {
				t.Fatalf("message 3 was accepted %d times", got)
			}

			// Nothing was forgotten: once message 2 goes through, 3 is dead-lettered.
			s.failFn = nil
			if err := e.proc.ProcessFile(context.Background(), path); err != nil {
				t.Fatal(err)
			}
			if got, want := filesIn(t, e.failed)["a.list.bad"], tc.before+"3\tpermanent: 422\t"+msg(3)+"\n"; got != want {
				t.Fatalf("dead letters = %q, want %q", got, want)
			}
		})
	}
}

// A disk that refuses the append leaves half a record. It must not outlive the
// attempt either: the space it takes is given back, and the next attempt starts
// from a sound file.
func TestProcessor_FailedAppendIsUndone(t *testing.T) {
	e := concurrentEnv(t, &slowSink{}, 1, nil)
	path := e.writeFile(t, "a.list", msg(1)+"\nnot json\n"+msg(3)+"\n")
	b := &badWriter{path: filepath.Join(e.failed, "a.list.bad"), dir: e.failed}
	if err := b.write(2, "invalid JSON", []byte("not json")); err != nil {
		t.Fatal(err)
	}
	if err := b.f.Close(); err != nil { // every later write and sync fails
		t.Fatal(err)
	}
	if err := b.write(3, "x", []byte("y")); err == nil {
		t.Fatal("the write should have failed")
	}
	if err := b.sync(); err == nil {
		t.Fatal("a group with a failed write must not be confirmed")
	}
	_ = b.close()
	if got := filesIn(t, e.failed); len(got) != 0 {
		t.Fatalf("failed/ holds %q, want nothing", got)
	}

	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	if got, want := filesIn(t, e.failed)["a.list.bad"], "2\tinvalid JSON\tnot json\n"; got != want {
		t.Fatalf("dead letters = %q, want %q", got, want)
	}
}

// MAX_FAILED_BYTES is enforced on the size the engine keeps while it writes, not
// on a measurement per request. It has to match the directory after every kind
// of ending, or the engine would refuse webhooks for space that nobody uses.
func TestProcessor_DeadLetterSizeMatchesTheDirectory(t *testing.T) {
	sp, err := spool.Open(t.TempDir(), quiet, spool.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	if err := sp.Recover(); err != nil {
		t.Fatal(err)
	}
	s := rejectBehindAStall()
	proc := NewProcessor(Options{
		Sink: s, FailedDir: sp.Dirs.Failed, MaxLineSize: 1024, Concurrency: 4, CheckpointInterval: 2,
		Retry: RetryPolicy{MaxAttempts: 1}, Logger: quiet,
		FailedNote: sp.NoteFailedSize, FailedReserve: sp.ReserveFailedSize,
	})
	check := func(when string) (size int64) {
		t.Helper()
		for _, content := range filesIn(t, sp.Dirs.Failed) {
			size += int64(len(content))
		}
		if got := sp.FailedStats(); !got.Known || got.Bytes != size {
			t.Errorf("%s: the engine counts %d bytes (known: %v), failed/ holds %d", when, got.Bytes, got.Known, size)
		}
		return size
	}

	path := filepath.Join(sp.Dirs.Processing, "a.list")
	content := numbered(3) + "not json\n" + `"` + strings.Repeat("x", 4096) + "\"\n" + msg(6) + "\n" + "torn"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrRetryLater) {
		t.Fatalf("want ErrRetryLater, got %v", err)
	}
	check("after a postponed attempt")

	s.failFn = func(l string) error {
		if l == msg(3) {
			return &sink.PermanentError{Err: errors.New("422")}
		}
		return nil
	}
	if err := proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	if size := check("after the file was finished"); size < 4096 {
		t.Errorf("failed/ holds %d bytes, want the four rejected lines", size)
	}
}
