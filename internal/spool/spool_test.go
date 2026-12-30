package spool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/deadletter"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/fsutil"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/walfile"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func open(t *testing.T) *Spool {
	t.Helper()
	sp, err := Open(t.TempDir(), quiet, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sp.Close() })
	return sp
}

func write(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// handOver does what the log does with a file that it has closed.
func handOver(t *testing.T, sp *Spool, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	sp.Register(path, info.Size(), time.Now())
	sp.Ready(path, info.Size())
}

// next takes a file from the queue, or says that nothing came for a moment. On a
// busy machine that moment may pass before Next looks: then it tries again.
func next(d *Dispatcher) (string, bool) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		p, ok := d.Next(ctx)
		cancel()
		d.mu.Lock()
		empty := len(d.queue) == 0
		d.mu.Unlock()
		if ok || empty {
			return p, ok
		}
	}
}

func drain(d *Dispatcher) []string {
	var out []string
	for {
		p, ok := next(d)
		if !ok {
			return out
		}
		out = append(out, filepath.Base(p))
	}
}

func TestOpen_InstanceLock(t *testing.T) {
	root := t.TempDir()
	first, err := Open(root, quiet, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(root, quiet, Options{}); !errors.Is(err, ErrLocked) {
		t.Fatalf("second instance: want ErrLocked, got %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := Open(root, quiet, Options{})
	if err != nil {
		t.Fatalf("lock must be released on Close: %v", err)
	}
	second.Close()
}

// Regression A1: processPendingFiles and recoverProcessingFiles raced and could
// queue the same file twice, so two workers processed it at once.
func TestSpool_RecoverNoDuplicates(t *testing.T) {
	sp := open(t)
	// Files in both directories, plus noise that must be ignored.
	write(t, sp.Dirs.Processing, walfile.NewName(time.Unix(100, 0), 1, 1), "a\n")
	write(t, sp.Dirs.Processing, walfile.NewName(time.Unix(200, 0), 1, 1), "b\n")
	write(t, sp.Dirs.Ingestions, walfile.NewName(time.Unix(300, 0), 1, 1), "c\n")
	write(t, sp.Dirs.Ingestions, walfile.NewName(time.Unix(400, 0), 1, 1), "")         // empty: deleted
	write(t, sp.Dirs.Ingestions, "notes.txt", "ignored")                               // not a data file
	write(t, sp.Dirs.Processing, walfile.NewName(time.Unix(500, 0), 1, 1)+".ckpt", "") // orphan checkpoint

	if err := sp.Recover(); err != nil {
		t.Fatal(err)
	}
	// Recovering twice (or a concurrent Ready of the same file) must not duplicate.
	if err := sp.Recover(); err != nil {
		t.Fatal(err)
	}
	got := drain(sp.Disp)
	if len(got) != 3 {
		t.Fatalf("want 3 files queued exactly once, got %v", got)
	}
	if !sort.StringsAreSorted(got) {
		t.Fatalf("files must be queued in chronological order, got %v", got)
	}
	if entries, _ := os.ReadDir(sp.Dirs.Ingestions); len(entries) != 1 || entries[0].Name() != "notes.txt" {
		t.Fatalf("ingestions/ should only keep the unrelated file, has %v", entries)
	}
}

func TestSpool_RecoverRaceWithReady(t *testing.T) {
	sp := open(t)
	var names []string
	for i := 0; i < 20; i++ {
		n := walfile.NewName(time.Unix(int64(100+i), 0), 1, 1)
		names = append(names, n)
		write(t, sp.Dirs.Processing, n, "x\n")
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _ = sp.Recover() }()
	}
	wg.Wait()
	got := drain(sp.Disp)
	if len(got) != len(names) {
		t.Fatalf("queued %d, want %d (duplicates or losses): %v", len(got), len(names), got)
	}
}

func TestSpool_RecoveryOrder(t *testing.T) {
	sp := open(t)
	// A later pid with an earlier timestamp must still sort first.
	late := walfile.NewName(time.Unix(1000, 0), 1, 1)
	early := walfile.NewName(time.Unix(10, 0), 1, 99999)
	write(t, sp.Dirs.Processing, late, "x\n")
	write(t, sp.Dirs.Processing, early, "x\n")
	if err := sp.Recover(); err != nil {
		t.Fatal(err)
	}
	got := drain(sp.Disp)
	if len(got) != 2 || got[0] != early {
		t.Fatalf("order %v, want %s first", got, early)
	}
}

func TestRecover_OrphanCheckpoint(t *testing.T) {
	sp := open(t)
	data := walfile.NewName(time.Unix(1, 0), 1, 1)
	write(t, sp.Dirs.Processing, data, "x\n")
	write(t, sp.Dirs.Processing, data+CheckpointExt, "keep: its data file exists")
	write(t, sp.Dirs.Processing, "gone.list.ckpt", "orphan")
	write(t, sp.Dirs.Processing, "gone2.list.done", "legacy orphan")
	// Legacy marker: the old engine finished this file but crashed before cleanup.
	write(t, sp.Dirs.Processing, "old.list", "x\n")
	write(t, sp.Dirs.Processing, "old.list.delete", "")

	if err := sp.Recover(); err != nil {
		t.Fatal(err)
	}
	for _, gone := range []string{"gone.list.ckpt", "gone2.list.done", "old.list", "old.list.delete"} {
		if _, err := os.Stat(filepath.Join(sp.Dirs.Processing, gone)); !os.IsNotExist(err) {
			t.Errorf("%s should have been swept", gone)
		}
	}
	if _, err := os.Stat(filepath.Join(sp.Dirs.Processing, data+CheckpointExt)); err != nil {
		t.Errorf("a checkpoint with data must be kept: %v", err)
	}
}

func TestSpool_ReadyMovesAndQueues(t *testing.T) {
	sp := open(t)
	p := write(t, sp.Dirs.Ingestions, walfile.NewName(time.Unix(5, 0), 1, 1), "hello\n")
	handOver(t, sp, p)
	sp.Ready(p, 6) // the file is gone already; must be harmless
	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Fatal("file must leave ingestions/")
	}
	got := drain(sp.Disp)
	if len(got) != 1 {
		t.Fatalf("queued %v", got)
	}
	if sp.Disp.BacklogBytes() != 6 || sp.BacklogStats().Files != 1 {
		t.Fatalf("backlog bytes=%d files=%d", sp.Disp.BacklogBytes(), sp.BacklogStats().Files)
	}
}

func TestSpool_Quarantine(t *testing.T) {
	sp := open(t)
	name := walfile.NewName(time.Unix(5, 0), 1, 1)
	p := write(t, sp.Dirs.Processing, name, "x\n")
	write(t, sp.Dirs.Processing, name+CheckpointExt, "ck")
	sp.Disp.Add(p, 2, time.Time{})

	if err := sp.Quarantine(p); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{name, name + CheckpointExt} {
		if _, err := os.Stat(filepath.Join(sp.Dirs.Failed, f)); err != nil {
			t.Errorf("%s not in failed/: %v", f, err)
		}
	}
	if sp.BacklogStats().Files != 0 || sp.Disp.BacklogBytes() != 0 {
		t.Fatal("quarantined file must leave the backlog")
	}
}

// A quarantine can come after a group of dead letters that was never confirmed.
// Its journal used to stay in failed/: once the operator had dealt with the
// quarantined file and taken it away, the next start refused to run.
func TestSpool_QuarantineSettlesTheDeadLetterJournal(t *testing.T) {
	sp := open(t)
	name := walfile.NewName(time.Unix(5, 0), 1, 1)
	path := write(t, sp.Dirs.Processing, name, "x\ny\n")
	const confirmed = "1\trejected\tx\n"
	bad := write(t, sp.Dirs.Failed, name+BadExt, confirmed)
	if _, err := deadletter.Begin(bad); err != nil {
		t.Fatal(err)
	}
	write(t, sp.Dirs.Failed, name+BadExt, confirmed+"2\trejected\ty\n") // written, never synced
	sp.Disp.Add(path, 4, time.Time{})

	if err := sp.Quarantine(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(deadletter.TxnPath(bad)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the journal was left behind: %v", err)
	}
	if data, err := os.ReadFile(bad); err != nil || string(data) != confirmed {
		t.Fatalf("dead letters = %q, %v; want only the confirmed one (the other is still in the data file)", data, err)
	}
	if err := os.Remove(filepath.Join(sp.Dirs.Failed, name)); err != nil {
		t.Fatal(err)
	}
	if err := sp.Recover(); err != nil {
		t.Fatalf("the next start must not depend on a file the operator took away: %v", err)
	}
}

func TestSpool_QuarantineRejectsPreexistingDestinationCheckpoint(t *testing.T) {
	sp := open(t)
	const name = "quarantine-collision.list"
	path := write(t, sp.Dirs.Processing, name, "x\n")
	write(t, sp.Dirs.Failed, name+CheckpointExt, "unrelated checkpoint")
	if err := sp.Quarantine(path); err == nil {
		t.Fatal("quarantine claimed an unrelated checkpoint")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("processing file should still be in place: %v", err)
	}
	if _, err := os.Stat(path + ".quarantine"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a collision must not leave a marker that claims the destination: %v", err)
	}
}

func TestSpool_RecoveryOrdersFilesByFallbackMtime(t *testing.T) {
	sp := open(t)
	old := time.Unix(100, 0)
	recent := old.Add(time.Hour)
	for name, date := range map[string]time.Time{"z-renamed.list": old, "a-renamed.list": recent} {
		path := write(t, sp.Dirs.Processing, name, "x\n")
		if err := os.Chtimes(path, date, date); err != nil {
			t.Fatal(err)
		}
	}
	if err := sp.Recover(); err != nil {
		t.Fatal(err)
	}
	if got := drain(sp.Disp); len(got) != 2 || got[0] != "z-renamed.list" {
		t.Fatalf("want oldest mtime first, got %v", got)
	}
}

func TestSpool_HandoffRetriesDirectoryBarrierAfterRename(t *testing.T) {
	for _, phase := range []string{"processing", "ingestions"} {
		t.Run(phase, func(t *testing.T) {
			allowSync := make(chan struct{})
			var sourceSynced atomic.Bool
			sp, err := openWith(t.TempDir(), quiet, Options{}, func(s *Spool) {
				s.retryMin = time.Millisecond
				s.retryMax = 5 * time.Millisecond
				s.syncDir = func(dir string) error {
					if dir == s.Dirs.Ingestions {
						sourceSynced.Store(true)
					}
					if filepath.Base(dir) == phase {
						select {
						case <-allowSync:
						default:
							return errors.New("injected directory barrier failure")
						}
					}
					return fsutil.SyncDir(dir)
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			defer sp.Close()
			name := walfile.NewName(time.Unix(5, 0), 1, 1)
			path := write(t, sp.Dirs.Ingestions, name, "x\n")
			handOver(t, sp, path)
			dst := filepath.Join(sp.Dirs.Processing, name)
			if _, err := os.Stat(dst); err != nil {
				t.Fatalf("rename should have completed: %v", err)
			}
			if stats := sp.BacklogStats(); stats.HandoffPending != 1 || stats.Bytes != 2 {
				t.Fatalf("failed barrier must keep the file pending and counted: %+v", stats)
			}
			if phase == "processing" && sourceSynced.Load() {
				t.Fatal("source directory was synced before destination publication")
			}
			close(allowSync)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if got, ok := sp.Disp.Next(ctx); !ok || got != dst {
				t.Fatalf("handoff did not resume from the destination: %q, ok=%v", got, ok)
			}
			if stats := sp.BacklogStats(); stats.HandoffPending != 0 || stats.Bytes != 2 {
				t.Fatalf("handoff must not double count or lose the file: %+v", stats)
			}
		})
	}
}

// ---- dispatcher ----

func TestDispatcher_RejectsDuplicatesUntilDone(t *testing.T) {
	d := NewDispatcher()
	if !d.Add("a", 10, time.Time{}) || d.Add("a", 10, time.Time{}) {
		t.Fatal("duplicate Add must be rejected")
	}
	ctx := context.Background()
	p, _ := d.Next(ctx)
	if d.Add(p, 10, time.Time{}) {
		t.Fatal("an in-flight file must not be re-added")
	}
	d.Done(p)
	if !d.Add(p, 10, time.Time{}) {
		t.Fatal("after Done the path may be added again")
	}
}

func TestDispatcher_NextHonoursContext(t *testing.T) {
	d := NewDispatcher()
	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan bool)
	go func() { _, ok := d.Next(ctx); res <- ok }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case ok := <-res:
		if ok {
			t.Fatal("Next must report false once cancelled")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Next did not wake up on cancellation")
	}
}

func TestDispatcher_RequeueKeepsBacklogAndDelays(t *testing.T) {
	d := NewDispatcher()
	d.Add("a", 7, time.Time{})
	p, _ := d.Next(context.Background())
	d.Requeue(p, 200*time.Millisecond)
	if d.BacklogBytes() != 7 {
		t.Fatal("a delayed file still counts as backlog")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	if _, ok := d.Next(ctx); ok {
		t.Fatal("file came back before its delay")
	}
	cancel()
	ctx, cancel = context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if got, ok := d.Next(ctx); !ok || got != "a" {
		t.Fatalf("requeued file never returned: %q %v", got, ok)
	}
}

func TestDispatcher_ConcurrentWorkersGetEachFileOnce(t *testing.T) {
	d := NewDispatcher()
	const n = 200
	for i := 0; i < n; i++ {
		d.Add(fmt.Sprintf("f%03d", i), 1, time.Time{})
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				p, ok := next(d)
				if !ok {
					return
				}
				mu.Lock()
				seen[p]++
				mu.Unlock()
				d.Done(p)
			}
		}()
	}
	wg.Wait()
	if len(seen) != n {
		t.Fatalf("processed %d of %d files", len(seen), n)
	}
	for p, c := range seen {
		if c != 1 {
			t.Fatalf("%s handed out %d times", p, c)
		}
	}
	if d.Snapshot().Files != 0 {
		t.Fatalf("backlog not empty: %d", d.Snapshot().Files)
	}
}

// A failed move to processing/ used to leave the file in ingestions/ until the
// next restart: acknowledged messages sat undelivered and, not being in the
// backlog, were invisible to the admission limit. The move is now retried in
// the background, in rotation order, and the bytes count as backlog meanwhile.
func TestSpool_ReadyRetriesFailedHandoff(t *testing.T) {
	var mu sync.Mutex
	broken := true
	// Configured before the spool starts: its retry goroutine reads these.
	sp, err := openWith(t.TempDir(), quiet, Options{}, func(s *Spool) {
		s.retryMin, s.retryMax = 5*time.Millisecond, 10*time.Millisecond
		s.rename = func(oldPath, newPath string) error {
			mu.Lock()
			defer mu.Unlock()
			if broken {
				return errors.New("processing/ is read-only")
			}
			return os.Rename(oldPath, newPath)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sp.Close() })

	first := write(t, sp.Dirs.Ingestions, walfile.NewName(time.Unix(100, 0), 1, 1), "aaaa\n")
	second := write(t, sp.Dirs.Ingestions, walfile.NewName(time.Unix(200, 0), 2, 1), "bb\n")
	handOver(t, sp, first)
	handOver(t, sp, second)

	if got := sp.BacklogBytes(); got != 8 {
		t.Fatalf("stranded files must count as backlog: got %d bytes, want 8", got)
	}
	if got := sp.BacklogStats().Files; got != 2 {
		t.Fatalf("backlog files = %d, want 2", got)
	}
	time.Sleep(40 * time.Millisecond) // several failed retries
	if _, err := os.Stat(first); err != nil {
		t.Fatalf("a stranded file must stay in ingestions/: %v", err)
	}
	if sp.BacklogStats().Files != 2 {
		t.Fatalf("pending handoffs must be registered, got %d files", sp.BacklogStats().Files)
	}
	if st := sp.BacklogStats(); st.HandoffPending != 2 {
		t.Fatalf("handoff_pending = %d, want 2", st.HandoffPending)
	}

	mu.Lock()
	broken = false
	mu.Unlock()

	var got []string
	deadline := time.Now().Add(15 * time.Second)
	for len(got) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("stranded files were never handed over, got %v", got)
		}
		got = append(got, drain(sp.Disp)...)
	}
	if got[0] != filepath.Base(first) || got[1] != filepath.Base(second) {
		t.Fatalf("rotation order must be kept, got %v", got)
	}
	if got := sp.BacklogBytes(); got != 8 {
		t.Fatalf("the files are now queued and still backlog: got %d, want 8", got)
	}
	if st := sp.BacklogStats(); st.HandoffPending != 0 {
		t.Fatalf("handoff_pending after the move = %d, want 0", st.HandoffPending)
	}
}

// One handoff that only an operator can sort out (here a name taken in both
// directories) used to keep every later one waiting behind it: their messages
// stayed undelivered until the next start.
func TestSpool_StuckHandoffDoesNotHoldTheOthers(t *testing.T) {
	var failOnce sync.Once
	sp, err := openWith(t.TempDir(), quiet, Options{}, func(s *Spool) {
		s.retryMin, s.retryMax = 5*time.Millisecond, 10*time.Millisecond
		rename := s.rename
		s.rename = func(oldPath, newPath string) (err error) {
			failOnce.Do(func() { err = errors.New("processing/ is busy") })
			if err != nil {
				return err
			}
			return rename(oldPath, newPath)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sp.Close() })

	stuck := write(t, sp.Dirs.Ingestions, walfile.NewName(time.Unix(100, 0), 1, 1), "aaaa\n")
	other := write(t, sp.Dirs.Processing, filepath.Base(stuck), "another file\n")
	next := write(t, sp.Dirs.Ingestions, walfile.NewName(time.Unix(200, 0), 2, 1), "bb\n")
	handOver(t, sp, stuck)
	handOver(t, sp, next)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	got, ok := sp.Disp.Next(ctx)
	if !ok || filepath.Base(got) != filepath.Base(next) {
		t.Fatalf("the file behind the stuck one was not handed over (got %q)", got)
	}
	for path, want := range map[string]string{stuck: "aaaa\n", other: "another file\n"} {
		if data, err := os.ReadFile(path); err != nil || string(data) != want {
			t.Fatalf("%s must be left alone: %q, %v", path, data, err)
		}
	}
	if st := sp.BacklogStats(); st.HandoffPending != 1 {
		t.Fatalf("handoff_pending = %d, want the stuck one", st.HandoffPending)
	}
}

func TestRecover_DoneDeleteNeverRemovesTheList(t *testing.T) {
	root := t.TempDir()
	sp, err := Open(root, quiet, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	list := write(t, sp.Dirs.Processing, "legacy.list", "payload\n")
	marker := write(t, sp.Dirs.Processing, "legacy.list.done.delete", "")
	if err := sp.Recover(); err == nil {
		t.Fatal("a .done.delete marker with the list still present must abort recovery")
	}
	if _, err := os.Stat(list); err != nil {
		t.Fatalf("the list was deleted by a checkpoint marker: %v", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("the marker must be preserved for the operator")
	}
}

func TestSpool_FailedBytesDropsAnExternalDelete(t *testing.T) {
	sp := open(t)
	path := write(t, sp.Dirs.Failed, "removed.list.bad", "xxxxx")
	if err := sp.failed.scan(); err != nil {
		t.Fatal(err)
	}
	// Simulate the engine reserving a larger size, then the operator removing
	// the file before a scan sees either event.
	sp.NoteFailedSize(path, 50)
	if got := sp.FailedStats().Bytes; got != 50 {
		t.Fatalf("reserved bytes = %d, want 50", got)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := sp.failed.scan(); err != nil {
		t.Fatal(err)
	}
	if got := sp.FailedStats().Bytes; got != 0 {
		t.Fatalf("a scan after the delete still counts %d bytes", got)
	}
}

func TestSpool_ReservedFailedSizeIsPublishedImmediately(t *testing.T) {
	sp := open(t)
	if err := sp.failed.scan(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(sp.Dirs.Failed, "active.list.bad")
	release := sp.ReserveFailedSize(path, 40)
	if got := sp.FailedStats().Bytes; got != 40 {
		t.Fatalf("reservation = %d, want 40", got)
	}
	if err := os.WriteFile(path, []byte("12345"), 0o600); err != nil {
		t.Fatal(err)
	}
	release(5)
	if got := sp.FailedStats().Bytes; got != 5 {
		t.Fatalf("after release = %d, want 5", got)
	}
	if err := sp.failed.scan(); err != nil {
		t.Fatal(err)
	}
	if got := sp.FailedStats().Bytes; got != 5 {
		t.Fatalf("after scan = %d, want 5", got)
	}
}

func TestSpool_RegisterIsVisibleBeforeHandoff(t *testing.T) {
	sp := open(t)
	path := filepath.Join(sp.Dirs.Ingestions, walfile.NewName(time.Now(), 1, 1))
	if !sp.Register(path, 42, time.Time{}) {
		t.Fatal("register failed")
	}
	if got := sp.BacklogStats().Files; got != 1 {
		t.Fatalf("backlog files = %d, want 1", got)
	}
	if got := sp.BacklogBytes(); got != 42 {
		t.Fatalf("backlog bytes = %d, want 42", got)
	}
	if st := sp.BacklogStats(); st.HandoffPending != 1 || st.HandoffPendingBytes != 42 {
		t.Fatalf("pending = %+v, want one 42-byte file", st)
	}
	// A repeated registration is a no-op, not a second charge.
	if sp.Register(path, 42, time.Time{}) {
		t.Fatal("duplicate registration must be rejected")
	}
	if got := sp.BacklogBytes(); got != 42 {
		t.Fatalf("duplicate charged bytes: %d", got)
	}
}

func TestDispatcher_QueueMovesADelayedFileImmediately(t *testing.T) {
	d := NewDispatcher()
	if !d.Add("a.list", 1, time.Time{}) {
		t.Fatal("add")
	}
	d.Requeue("a.list", time.Hour)
	if !d.Queue("a.list") {
		t.Fatal("queue of a delayed file")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	got, ok := d.Next(ctx)
	if !ok || got != "a.list" {
		t.Fatalf("delayed file was lost: %q, %v", got, ok)
	}
}

// oldestAge is what /debug/vars reports as backlog_oldest_seconds.
func oldestAge(sp *Spool) time.Duration {
	return time.Duration(sp.BacklogStats().OldestSeconds * float64(time.Second))
}

// backlog_oldest_seconds is derived from the oldest file still waiting,
// whether it is queued or stranded in ingestions/.
func TestSpool_OldestAge(t *testing.T) {
	sp := open(t)
	if age := oldestAge(sp); age != 0 {
		t.Fatalf("empty backlog: age %s, want 0", age)
	}
	recent := write(t, sp.Dirs.Processing, walfile.NewName(time.Now().Add(-time.Minute), 1, 1), "a\n")
	old := write(t, sp.Dirs.Processing, walfile.NewName(time.Now().Add(-time.Hour), 2, 1), "b\n")
	sp.Disp.Add(recent, 2, time.Time{})
	sp.Disp.Add(old, 2, time.Time{})
	if age := oldestAge(sp); age < 59*time.Minute || age > 61*time.Minute {
		t.Fatalf("age %s, want about an hour", age)
	}
	sp.Disp.Done(old)
	if age := oldestAge(sp); age < 59*time.Second || age > 2*time.Minute {
		t.Fatalf("age %s, want about a minute", age)
	}
}

// The active file stays open while no message comes, so the date in its name can
// be hours older than its first message. The age used to start there, and the
// alert everybody is told to set went off with the first webhook of the morning.
func TestSpool_OldestAgeIsThatOfTheMessages(t *testing.T) {
	opened := time.Now().Add(-8 * time.Hour)
	about := func(t *testing.T, sp *Spool, want time.Duration) {
		t.Helper()
		if age := oldestAge(sp); age < want-10*time.Second || age > want+time.Minute {
			t.Errorf("age %s, want about %s", age, want)
		}
	}
	t.Run("rotated by the log", func(t *testing.T) {
		sp := open(t)
		sp.Register(filepath.Join(sp.Dirs.Ingestions, walfile.NewName(opened, 1, 1)), 2, time.Now().Add(-2*time.Minute))
		about(t, sp, 2*time.Minute)
	})
	t.Run("found at the start", func(t *testing.T) {
		sp := open(t)
		path := write(t, sp.Dirs.Processing, walfile.NewName(opened, 1, 1), "a\n")
		wrote := time.Now().Add(-5 * time.Minute)
		if err := os.Chtimes(path, wrote, wrote); err != nil {
			t.Fatal(err)
		}
		if err := sp.Recover(); err != nil {
			t.Fatal(err)
		}
		about(t, sp, 5*time.Minute)
	})
	t.Run("with a modification time that makes no sense", func(t *testing.T) {
		sp := open(t)
		path := write(t, sp.Dirs.Processing, walfile.NewName(opened, 1, 1), "a\n")
		if err := os.Chtimes(path, time.Unix(0, 0), time.Unix(0, 0)); err != nil {
			t.Fatal(err)
		}
		if err := sp.Recover(); err != nil {
			t.Fatal(err)
		}
		about(t, sp, 8*time.Hour) // the file cannot be older than its name
	})
}

// failed/ is measured, so it follows what the operator does to it by hand.
func TestSpool_FailedBytes(t *testing.T) {
	sp := open(t)
	if got := sp.FailedStats().Bytes; got != 0 {
		t.Fatalf("empty failed/: %d", got)
	}
	bad := write(t, sp.Dirs.Failed, "a.list.bad", "1\tinvalid JSON\tnope\n")
	write(t, sp.Dirs.Failed, "b.list", "0123456789")
	if err := sp.failed.scan(); err != nil {
		t.Fatal(err)
	}
	if got := sp.FailedStats().Bytes; got != 20+10 {
		t.Fatalf("failed bytes = %d, want 30", got)
	}
	if err := os.Remove(bad); err != nil {
		t.Fatal(err)
	}
	if err := sp.failed.scan(); err != nil {
		t.Fatal(err)
	}
	if got := sp.FailedStats().Bytes; got != 10 {
		t.Fatalf("after the operator removed a file: %d, want 10", got)
	}

	write(t, sp.Dirs.Failed, "c.list.bad", "xxxxx")
	if got := sp.FailedStats().Bytes; got != 10 {
		t.Fatalf("within the scan window the value must not change, got %d", got)
	}
	if err := sp.failed.scan(); err != nil {
		t.Fatal(err)
	}
	if got := sp.FailedStats().Bytes; got != 15 {
		t.Fatalf("after a rescan: %d, want 15", got)
	}
}

// A killed process leaves lines that were written but never flushed. They are
// delivered after the restart, and the checkpoint that says so is flushed: if
// the lines were not, a power cut left the checkpoint ahead of its file, which
// then stayed in the backlog for ever.
func TestSpool_RecoverFlushesAFileBeforeItsLinesAreDelivered(t *testing.T) {
	for name, fails := range map[string]error{"flushed": nil, "cannot be flushed": errors.New("bad sector")} {
		t.Run(name, func(t *testing.T) {
			var steps []string
			sp, err := openWith(t.TempDir(), quiet, Options{}, func(s *Spool) {
				rename := s.rename
				s.syncFile = func(path string) error {
					steps = append(steps, "flush "+filepath.Base(path))
					return errors.Join(fsutil.SyncFile(path), fails)
				}
				s.rename = func(oldPath, newPath string) error {
					steps = append(steps, "adopt "+filepath.Base(oldPath))
					return rename(oldPath, newPath)
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = sp.Close() })
			file := walfile.NewName(time.Unix(100, 0), 1, 1)
			write(t, sp.Dirs.Ingestions, file, "aaaa\n")
			if err := sp.Recover(); err != nil {
				t.Fatalf("this must not keep the engine from starting: %v", err)
			}
			if want := []string{"flush " + file, "adopt " + file}; !slices.Equal(steps, want) {
				t.Fatalf("steps = %q, want %q", steps, want)
			}
			if got := sp.BacklogStats().Files; got != 1 {
				t.Fatalf("backlog = %d files, want 1", got)
			}
		})
	}
}
