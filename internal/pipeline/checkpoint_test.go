package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
)

func TestCheckpoint_RoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.ckpt")
	c, v, err := OpenCheckpoint(path)
	if err != nil || v != 0 {
		t.Fatalf("fresh checkpoint: v=%d err=%v", v, err)
	}
	for _, n := range []uint64{50, 100, 150} {
		if err := c.Save(n); err != nil {
			t.Fatal(err)
		}
	}
	c.Close()

	c, v, err = OpenCheckpoint(path)
	if err != nil || v != 150 {
		t.Fatalf("reopen: v=%d err=%v", v, err)
	}
	c.Close()
}

// Regression M7: the old text checkpoint could be torn and was parsed with an
// ignored error. A damaged slot must never lose the previous value.
func TestCheckpoint_TornWriteKeepsPreviousValue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.ckpt")
	c, _, _ := OpenCheckpoint(path)
	_ = c.Save(100)
	_ = c.Save(150) // lands in the other slot
	c.Close()

	data, _ := os.ReadFile(path)
	// Corrupt the slot that holds 150 (the second one).
	data[slotSize+2] ^= 0xFF
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	c, v, err := OpenCheckpoint(path)
	if err != nil || v != 100 {
		t.Fatalf("want fallback to 100, got %d (err=%v)", v, err)
	}
	// The next save must not overwrite the surviving slot.
	_ = c.Save(200)
	c.Close()
	c, v, _ = OpenCheckpoint(path)
	c.Close()
	if v != 200 {
		t.Fatalf("want 200, got %d", v)
	}
}

func TestCheckpoint_GarbageMeansZero(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.ckpt")
	// A legacy text checkpoint ("50" padded with spaces) is not a valid slot.
	if err := os.WriteFile(path, []byte(fmt.Sprintf("%-20d", 50)), 0o644); err != nil {
		t.Fatal(err)
	}
	c, v, err := OpenCheckpoint(path)
	if err != nil || v != 0 {
		t.Fatalf("want 0, got %d (err=%v)", v, err)
	}
	c.Close()
}

func TestProcessor_CheckpointAheadDoesNotDeleteTheFile(t *testing.T) {
	s := &slowSink{}
	e := concurrentEnv(t, s, 1, nil)
	path := e.writeFile(t, "ahead.list", msg(1)+"\n")
	ck, _, err := OpenCheckpoint(path + spool.CheckpointExt)
	if err != nil {
		t.Fatal(err)
	}
	if err := ck.Save(5); err != nil {
		t.Fatal(err)
	}
	_ = ck.Close()
	err = e.proc.ProcessFile(context.Background(), path)
	if !errors.Is(err, ErrRetryLater) {
		t.Fatalf("want ErrRetryLater, got %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("a file whose checkpoint is ahead must be preserved")
	}
}

func TestProcessor_ResumesCleanupWithoutDelivering(t *testing.T) {
	s := &slowSink{}
	e := concurrentEnv(t, s, 1, nil)
	dir := filepath.Join(e.dir, "processing")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "cleanup.list")
	if err := os.WriteFile(path, []byte(msg(1)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	ck, _, err := OpenCheckpoint(path + spool.CheckpointExt)
	if err != nil {
		t.Fatal(err)
	}
	if err := ck.Save(1); err != nil {
		t.Fatal(err)
	}
	_ = ck.Close()
	gc := filepath.Join(dir, "cleanup.list.gc")
	if err := os.Rename(path, gc); err != nil {
		t.Fatal(err)
	}
	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	if len(s.got()) != 0 {
		t.Fatalf("cleanup delivered %v", s.got())
	}
	for _, p := range []string{gc, path + spool.CheckpointExt} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("%s should be gone, stat err=%v", p, err)
		}
	}
}

func TestProcessor_ImportsAValidLegacyCheckpoint(t *testing.T) {
	s := &slowSink{}
	e := concurrentEnv(t, s, 1, nil)
	path := e.writeFile(t, "legacy.list", msg(1)+"\n"+msg(2)+"\n")
	if err := os.WriteFile(path+".done", []byte(" 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	if c := s.counts(); c[msg(1)] != 0 || c[msg(2)] != 1 {
		t.Fatalf("legacy checkpoint not honored: %v", c)
	}
}

func TestProcessor_DoesNotImportALegacyCheckpointOverInvalidData(t *testing.T) {
	s := &slowSink{}
	e := concurrentEnv(t, s, 1, nil)
	path := e.writeFile(t, "legacy-bad.list", "not json\n"+msg(2)+"\n")
	if err := os.WriteFile(path+".done", []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	bad, err := os.ReadFile(filepath.Join(e.failed, "legacy-bad.list.bad"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(bad), "not json") {
		t.Fatalf("invalid historical line was skipped: %q", bad)
	}
	if c := s.counts(); c[msg(2)] != 1 {
		t.Fatalf("valid neighbour delivered %d times", c[msg(2)])
	}
}

func TestProcessor_PendingDeadLetterSurvivesEarlierCheckpointFailure(t *testing.T) {
	s := &slowSink{}
	e := concurrentEnv(t, s, 1, func(o *Options) { o.CheckpointInterval = 2 })
	path := e.writeFile(t, "carry.list", msg(1)+"\n"+msg(2)+"\nnot json\n")
	// A prior attempt delivered the prefix and decided line 3, but could
	// not append its dead letter. The next checkpoint precedes line 3.
	e.proc.carry[path] = map[uint64]carryMark{
		1: {delivered: true}, 2: {delivered: true},
		3: {dead: true, reason: "invalid JSON"},
	}
	e.proc.saveCheckpoint = func(*Checkpoint, uint64) error { return errors.New("injected checkpoint failure") }
	if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrFinalizePending) {
		t.Fatalf("want checkpoint failure, got %v", err)
	}
	e.proc.saveCheckpoint = (*Checkpoint).Save
	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	bad, err := os.ReadFile(filepath.Join(e.failed, "carry.list.bad"))
	if err != nil || string(bad) != "3\tinvalid JSON\tnot json\n" {
		t.Fatalf("pending dead letter was lost: %q, %v", bad, err)
	}
	if got := s.got(); len(got) != 0 {
		t.Fatalf("already delivered lines were sent again: %v", got)
	}
}

func TestProcessor_CleanupRetainsCheckpointAcrossDirectorySyncFailures(t *testing.T) {
	s := &slowSink{}
	e := concurrentEnv(t, s, 1, nil)
	path := e.writeFile(t, "cleanup-sync.list", msg(1)+"\n")
	ckpt := path + spool.CheckpointExt
	gc := path + ".gc"
	syncDir := e.proc.syncDir
	failure := errors.New("injected cleanup barrier failure")

	e.proc.syncDir = func(string) error { return failure }
	for range 2 {
		if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrCleanupPending) {
			t.Fatalf("want pending cleanup, got %v", err)
		}
		if _, err := os.Stat(gc); err != nil {
			t.Fatalf("cleanup data was removed before confirming the rename: %v", err)
		}
	}

	e.proc.syncDir = func(dir string) error {
		if _, err := os.Stat(gc); errors.Is(err, os.ErrNotExist) {
			return failure
		}
		return syncDir(dir)
	}
	for range 2 {
		if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrCleanupPending) {
			t.Fatalf("want pending cleanup, got %v", err)
		}
		if _, err := os.Stat(ckpt); err != nil {
			t.Fatalf("checkpoint was removed before confirming data removal: %v", err)
		}
	}
	e.proc.syncDir = syncDir
	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	if got := s.got(); len(got) != 1 {
		t.Fatalf("want one delivery after repeated cleanup attempts, got %v", got)
	}
}
