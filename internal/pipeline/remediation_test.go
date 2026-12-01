package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
)

func TestProcessor_SinkPanicIsOperationalNotEvidence(t *testing.T) {
	s := panicSink{}
	e := concurrentEnv(t, s, 1, nil)
	path := e.writeFile(t, "panic.list", msg(1)+"\n")
	err := e.proc.ProcessFile(context.Background(), path)
	if !errors.Is(err, ErrRetryLater) {
		t.Fatalf("want an operational retry, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(e.failed, "panic.list.bad")); !os.IsNotExist(err) {
		t.Fatalf("a sink panic became a dead letter: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("the file must be preserved")
	}
}

type panicSink struct{}

func (panicSink) Deliver(context.Context, string, []byte) error { panic("boom") }

func TestProcessor_InvalidUTF8IsPreservedInDeadLetter(t *testing.T) {
	s := &slowSink{}
	e := concurrentEnv(t, s, 1, nil)
	invalid := string([]byte{'{', '"', 'x', '"', ':', '"', 0xff, '"', '}'})
	path := e.writeFile(t, "utf8.list", invalid+"\n"+msg(1)+"\n")
	if err := e.proc.ProcessFile(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	bad, err := os.ReadFile(filepath.Join(e.failed, "utf8.list.bad"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(bad), invalid) || !strings.Contains(string(bad), "invalid UTF-8") {
		t.Fatalf("dead letter = %q", bad)
	}
	if c := s.counts(); c[msg(1)] != 1 {
		t.Fatalf("valid neighbour delivered %d times", c[msg(1)])
	}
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
