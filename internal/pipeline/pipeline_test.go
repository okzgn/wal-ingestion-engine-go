package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/sink"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// ---- checkpoint ----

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

// ---- line reader ----

func TestLineReader(t *testing.T) {
	big := strings.Repeat("x", 200_000)
	in := "a\n" + big + "\nb\n\ntail"
	lr := newLineReader(strings.NewReader(in), 1000)

	type rec struct {
		line       string
		tooLong    bool
		terminated bool
	}
	var got []rec
	for {
		l, tl, term, err := lr.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		s := string(l)
		if tl {
			s = "<truncated>"
		}
		got = append(got, rec{s, tl, term})
	}
	want := []rec{
		{"a", false, true},
		{"<truncated>", true, true},
		{"b", false, true},
		{"", false, true},
		{"tail", false, false},
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
}

func TestLineReader_ExactlyMaxIsAccepted(t *testing.T) {
	line := strings.Repeat("y", 100)
	lr := newLineReader(strings.NewReader(line+"\n"), 100)
	l, tooLong, term, err := lr.next()
	if err != nil || tooLong || !term || string(l) != line {
		t.Fatalf("line of exactly max bytes rejected: tooLong=%v term=%v err=%v", tooLong, term, err)
	}
}

func FuzzLineReader(f *testing.F) {
	f.Add("a\nb\n", 10)
	f.Add("no newline", 4)
	f.Add("\n\n\n", 1)
	f.Fuzz(func(t *testing.T, in string, max int) {
		if max < 1 || max > 1<<16 {
			t.Skip()
		}
		lr := newLineReader(strings.NewReader(in), max)
		total := 0
		for i := 0; i < len(in)+2; i++ {
			l, tooLong, _, err := lr.next()
			if err != nil {
				break
			}
			if !tooLong && len(l) > max {
				t.Fatalf("line of %d bytes exceeds max %d without tooLong", len(l), max)
			}
			// The reported position must hold the line: all of it, or its head
			// when it was cut for being too long.
			if lr.start < 0 || lr.start+lr.size > int64(len(in)) {
				t.Fatalf("line located at %d+%d outside the %d-byte input", lr.start, lr.size, len(in))
			}
			whole := in[lr.start : lr.start+lr.size]
			if !strings.HasPrefix(whole, string(l)) || (!tooLong && whole != string(l)) {
				t.Fatalf("offsets %d+%d do not locate the line %q", lr.start, lr.size, l)
			}
			total += len(l)
		}
		if total > len(in) {
			t.Fatal("reader produced more bytes than it was given")
		}
	})
}

// ---- processor ----

// fakeSink records deliveries and fails on demand.
type fakeSink struct {
	mu        sync.Mutex
	delivered []string
	keys      []string
	// failFn decides the result for a message; nil means success.
	failFn func(line string, call int) error
	calls  int
}

func (s *fakeSink) Deliver(ctx context.Context, key string, line []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.failFn != nil {
		if err := s.failFn(string(line), s.calls); err != nil {
			return err
		}
	}
	s.delivered = append(s.delivered, string(line))
	s.keys = append(s.keys, key)
	return nil
}

func (s *fakeSink) got() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.delivered...)
}

type env struct {
	dir    string
	proc   *Processor
	sink   *fakeSink
	failed string
}

func newEnv(t *testing.T, mutate func(*Options)) *env {
	t.Helper()
	root := t.TempDir()
	e := &env{dir: root, sink: &fakeSink{}, failed: filepath.Join(root, "failed")}
	if err := os.MkdirAll(e.failed, 0o755); err != nil {
		t.Fatal(err)
	}
	o := Options{
		Sink:               e.sink,
		FailedDir:          e.failed,
		MaxLineSize:        1024,
		CheckpointInterval: 2,
		Retry:              RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond},
		Logger:             quiet,
	}
	if mutate != nil {
		mutate(&o)
	}
	e.proc = NewProcessor(o)
	return e
}

func (e *env) writeFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(e.dir, name)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

func TestProcessor_HappyPathDeletesFileAndCheckpoint(t *testing.T) {
	e := newEnv(t, nil)
	p := e.writeFile(t, "a.list", "{\"i\":1}\n{\"i\":2}\n{\"i\":3}\n")
	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if got := e.sink.got(); len(got) != 3 {
		t.Fatalf("delivered %v", got)
	}
	if e.sink.keys[0] != "a.list:1" || e.sink.keys[2] != "a.list:3" {
		t.Fatalf("keys must be <file>:<line>, got %v", e.sink.keys)
	}
	if exists(p) || exists(p+spool.CheckpointExt) {
		t.Fatal("file or checkpoint left behind")
	}
}

// Regression C1: a sink error used to advance the checkpoint past the failed
// line, report "completed" and delete the rest of the file.
func TestWorker_SinkFailureKeepsFileAndCheckpoint(t *testing.T) {
	e := newEnv(t, nil)
	e.sink.failFn = func(line string, _ int) error {
		if strings.Contains(line, "FAILME") {
			return errors.New("backend down")
		}
		return nil
	}
	content := "{\"id\":\"A\"}\n{\"id\":\"B\"}\n{\"id\":\"FAILME\"}\n{\"id\":\"D\"}\n{\"id\":\"E\"}\n{\"id\":\"F\"}\n"
	p := e.writeFile(t, "b.list", content)

	err := e.proc.ProcessFile(context.Background(), p)
	if !errors.Is(err, ErrRetryLater) {
		t.Fatalf("want ErrRetryLater, got %v", err)
	}
	if !exists(p) {
		t.Fatal("data file was deleted although messages are undelivered")
	}
	if got := e.sink.got(); len(got) != 2 {
		t.Fatalf("before the failure only A and B are delivered, got %v", got)
	}
	ck, v, _ := OpenCheckpoint(p + spool.CheckpointExt)
	ck.Close()
	if v != 2 {
		t.Fatalf("checkpoint must stay right before the failed line (2), got %d", v)
	}

	// The backend recovers: everything from the failed line on must arrive.
	e.sink.failFn = nil
	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	got := e.sink.got()
	want := []string{`{"id":"A"}`, `{"id":"B"}`, `{"id":"FAILME"}`, `{"id":"D"}`, `{"id":"E"}`, `{"id":"F"}`}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v\nwant %v (nothing lost, nothing duplicated)", got, want)
	}
	if exists(p) || exists(p+spool.CheckpointExt) {
		t.Fatal("completed file must be cleaned up")
	}
}

func TestProcessor_RetriesTransientErrorsThenSucceeds(t *testing.T) {
	e := newEnv(t, nil)
	e.sink.failFn = func(_ string, call int) error {
		if call <= 2 {
			return errors.New("temporary")
		}
		return nil
	}
	p := e.writeFile(t, "c.list", "{\"i\":1}\n")
	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatalf("2 failures then success must complete within 3 attempts: %v", err)
	}
	if len(e.sink.got()) != 1 {
		t.Fatal("message not delivered")
	}
}

func TestProcessor_PermanentErrorGoesToDeadLetterAndContinues(t *testing.T) {
	e := newEnv(t, nil)
	e.sink.failFn = func(line string, _ int) error {
		if strings.Contains(line, "poison") {
			return &sink.PermanentError{Err: errors.New("400 bad request")}
		}
		return nil
	}
	p := e.writeFile(t, "d.list", "{\"i\":1}\n{\"poison\":true}\n{\"i\":3}\n")
	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if got := e.sink.got(); len(got) != 2 {
		t.Fatalf("delivered %v", got)
	}
	bad, err := os.ReadFile(filepath.Join(e.failed, "d.list.bad"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(bad), "2\t") || !strings.Contains(string(bad), `{"poison":true}`) {
		t.Fatalf("dead letter = %q", bad)
	}
}

// Regression C2 (defence in depth): invalid lines are kept, not silently dropped.
func TestProcessor_InvalidAndTornLinesAreDeadLettered(t *testing.T) {
	e := newEnv(t, nil)
	p := e.writeFile(t, "f.list", "{\"i\":1}\nnot json\n\n{\"i\":4}\n{\"torn\":")
	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if got := e.sink.got(); len(got) != 2 {
		t.Fatalf("delivered %v", got)
	}
	bad, _ := os.ReadFile(filepath.Join(e.failed, "f.list.bad"))
	lines := strings.Split(strings.TrimSpace(string(bad)), "\n")
	if len(lines) != 3 {
		t.Fatalf("want 3 dead letters (invalid, empty, torn), got %q", bad)
	}
	if !strings.Contains(lines[2], "torn write") {
		t.Fatalf("last dead letter should be the torn line: %q", lines[2])
	}
}

func TestProcessor_ResumesFromCheckpoint(t *testing.T) {
	e := newEnv(t, nil)
	p := e.writeFile(t, "g.list", "{\"i\":1}\n{\"i\":2}\n{\"i\":3}\n{\"i\":4}\n")
	ck, _, _ := OpenCheckpoint(p + spool.CheckpointExt)
	_ = ck.Save(2)
	ck.Close()

	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if got := e.sink.got(); fmt.Sprint(got) != `[{"i":3} {"i":4}]` {
		t.Fatalf("must resume after line 2, got %v", got)
	}
}

func TestShutdown_MidFileResumes(t *testing.T) {
	e := newEnv(t, nil)
	var b bytes.Buffer
	for i := 1; i <= 10; i++ {
		fmt.Fprintf(&b, "{\"i\":%d}\n", i)
	}
	p := e.writeFile(t, "h.list", b.String())

	ctx, cancel := context.WithCancel(context.Background())
	e.sink.failFn = func(line string, call int) error {
		if call == 5 {
			cancel() // shutdown arrives while processing the 5th message
		}
		return nil
	}
	err := e.proc.ProcessFile(ctx, p)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if !exists(p) {
		t.Fatal("file must stay for the next run")
	}

	e.sink.failFn = nil
	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, l := range e.sink.got() {
		seen[l]++
	}
	for i := 1; i <= 10; i++ {
		if seen[fmt.Sprintf(`{"i":%d}`, i)] == 0 {
			t.Fatalf("message %d lost across the restart", i)
		}
	}
	dups := 0
	for _, n := range seen {
		dups += n - 1
	}
	if dups != 0 {
		t.Fatalf("a clean shutdown checkpoints exactly, yet %d duplicates were delivered", dups)
	}
}

func TestBackoff_IsBoundedAndGrows(t *testing.T) {
	base, max := 100*time.Millisecond, time.Second
	for attempt := 1; attempt <= 12; attempt++ {
		for i := 0; i < 50; i++ {
			d := Backoff(attempt, base, max)
			if d <= 0 || d > max {
				t.Fatalf("attempt %d: delay %s outside (0,%s]", attempt, d, max)
			}
		}
	}
	if d := Backoff(1, base, max); d > base {
		t.Fatalf("first delay %s exceeds base", d)
	}
}

// ---- runner ----

func TestRunner_RetriesPostponedFilesUntilTheSinkRecovers(t *testing.T) {
	root := t.TempDir()
	sp, err := spool.Open(root, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()

	fs := &fakeSink{}
	var mu sync.Mutex
	down := true
	fs.failFn = func(string, int) error {
		mu.Lock()
		defer mu.Unlock()
		if down {
			return errors.New("down")
		}
		return nil
	}
	proc := NewProcessor(Options{
		Sink: fs, FailedDir: sp.Dirs.Failed, Logger: quiet,
		Retry: RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
	})
	r := &Runner{Spool: sp, Proc: proc, Workers: 2, RetryBase: 5 * time.Millisecond, RetryMax: 10 * time.Millisecond, Logger: quiet}

	path := filepath.Join(sp.Dirs.Processing, "x.list")
	if err := os.WriteFile(path, []byte("{\"i\":1}\n{\"i\":2}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sp.Disp.Add(path, 16)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()

	time.Sleep(60 * time.Millisecond) // several failed rounds
	if !exists(path) {
		t.Fatal("file must survive while the sink is down")
	}
	mu.Lock()
	down = false
	mu.Unlock()

	deadline := time.Now().Add(3 * time.Second)
	for exists(path) {
		if time.Now().After(deadline) {
			t.Fatal("file never processed after the sink recovered")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(fs.got()) != 2 {
		t.Fatalf("delivered %v", fs.got())
	}
	// The file leaves the backlog right after it is removed, not atomically with it.
	for sp.Disp.BacklogFiles() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("backlog must be empty")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
}

func TestRunner_GivesUpAfterMaxFileAttempts(t *testing.T) {
	root := t.TempDir()
	sp, err := spool.Open(root, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()

	fs := &fakeSink{failFn: func(string, int) error { return errors.New("down forever") }}
	proc := NewProcessor(Options{
		Sink: fs, FailedDir: sp.Dirs.Failed, Logger: quiet,
		Retry: RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
	})
	r := &Runner{Spool: sp, Proc: proc, Workers: 1, MaxFileAttempts: 3, RetryBase: time.Millisecond, RetryMax: 2 * time.Millisecond, Logger: quiet}

	path := filepath.Join(sp.Dirs.Processing, "y.list")
	if err := os.WriteFile(path, []byte("{\"i\":1}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sp.Disp.Add(path, 8)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	defer func() {
		cancel()
		<-done
	}()

	deadline := time.Now().Add(3 * time.Second)
	// The data file reaches failed/ before the checkpoint moves and the
	// marker is retired. Backlog completion marks the end of the transition.
	for sp.BacklogFiles() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("file was never quarantined")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if exists(path) {
		t.Fatal("file must have moved out of processing/")
	}
	dst := filepath.Join(sp.Dirs.Failed, "y.list")
	if !exists(dst) || !exists(dst+spool.CheckpointExt) {
		t.Fatal("quarantine must preserve both the file and checkpoint in failed/")
	}
}

// Regression C3: one oversized line used to abort the whole file (and, when the
// rename failed, truncate it to zero bytes). It is dead-lettered whole.
func TestLineReader_OversizeLineQuarantined(t *testing.T) {
	e := newEnv(t, nil) // MaxLineSize = 1024
	huge := `{"big":"` + strings.Repeat("x", 5000) + `"}`
	p := e.writeFile(t, "e.list", "{\"i\":1}\n"+huge+"\n{\"i\":3}\n")
	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if got := e.sink.got(); len(got) != 2 || got[1] != `{"i":3}` {
		t.Fatalf("neighbours of the oversized line must be delivered, got %v", got)
	}
	bad, _ := os.ReadFile(filepath.Join(e.failed, "e.list.bad"))
	rec := strings.SplitN(strings.TrimSuffix(string(bad), "\n"), "\t", 3)
	if len(rec) != 3 || rec[0] != "2" || !strings.Contains(rec[1], "maximum line size") {
		t.Fatalf("dead letter = %q", bad)
	}
	if rec[2] != huge {
		t.Fatalf("the whole line must be kept, got %d of %d bytes", len(rec[2]), len(huge))
	}
}

// Regression R9: a line longer than the reader's limit used to keep only its
// first MaxLineSize bytes in the dead letter, and the data file was then
// deleted: the rest of an acknowledged message was gone. It is now streamed
// whole, whatever its size and wherever it sits in the file.
func TestProcessor_OversizeLineIsDeadLetteredWhole(t *testing.T) {
	e := newEnv(t, nil)                                             // MaxLineSize = 1024
	first := `{"n":1,"pad":"` + strings.Repeat("a", 300_000) + `"}` // spans several read buffers
	torn := `{"n":3,"pad":"` + strings.Repeat("b", 70_000)          // oversized and unterminated
	p := e.writeFile(t, "o.list", first+"\n{\"i\":2}\n"+torn)
	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if got := e.sink.got(); len(got) != 1 || got[0] != `{"i":2}` {
		t.Fatalf("the neighbour must be delivered, got %d messages", len(got))
	}
	bad, err := os.ReadFile(filepath.Join(e.failed, "o.list.bad"))
	if err != nil {
		t.Fatal(err)
	}
	recs := strings.Split(strings.TrimSuffix(string(bad), "\n"), "\n")
	if len(recs) != 2 {
		t.Fatalf("want 2 dead letters, got %d", len(recs))
	}
	for i, want := range []struct{ line, payload, reason string }{
		{"1", first, fmt.Sprintf("line of %d bytes", len(first))},
		{"3", torn, "torn write"},
	} {
		f := strings.SplitN(recs[i], "\t", 3)
		if len(f) != 3 || f[0] != want.line || !strings.Contains(f[1], want.reason) {
			t.Fatalf("dead letter %d: line=%q reason=%q", i, f[0], f[1])
		}
		if f[2] != want.payload {
			t.Fatalf("dead letter %d holds %d of %d bytes", i, len(f[2]), len(want.payload))
		}
	}
	if exists(p) {
		t.Fatal("a fully handled file must be deleted")
	}
}

// The offsets reported by the reader must locate each line exactly: they are
// what the dead letter of an oversized line is copied from.
func TestLineReader_ReportsWhereEachLineIs(t *testing.T) {
	in := "a\n" + strings.Repeat("x", 100_000) + "\n\nlast"
	lr := newLineReader(strings.NewReader(in), 10)
	for {
		_, _, _, err := lr.next()
		if errors.Is(err, io.EOF) {
			break
		}
		got := in[lr.start : lr.start+lr.size]
		if strings.Contains(got, "\n") {
			t.Fatalf("line at %d+%d includes a terminator", lr.start, lr.size)
		}
		if end := lr.start + lr.size; end < int64(len(in)) && in[end] != '\n' {
			t.Fatalf("line at %d+%d does not end at a terminator", lr.start, lr.size)
		}
	}
	if lr.start != int64(len(in)) {
		t.Fatalf("reader stopped at %d of %d bytes", lr.start, len(in))
	}
}

// A line larger than the server's limit is still a message that was accepted:
// lowering MAX_MESSAGE_SIZE must not truncate what is already on disk.
func TestProcessor_LinesAboveMessageSizeAreStillDelivered(t *testing.T) {
	e := newEnv(t, func(o *Options) { o.MaxLineSize = 0 }) // default: 16 MiB
	long := `{"big":"` + strings.Repeat("x", 3000) + `"}`
	p := e.writeFile(t, "l.list", long+"\n")
	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if got := e.sink.got(); len(got) != 1 || got[0] != long {
		t.Fatalf("delivered %d messages", len(got))
	}
}

// A dead letter that could not be written used to be dropped: the warning was
// logged, the file deleted and the rejected line gone for good.
func TestProcessor_UnwritableDeadLetterKeepsFile(t *testing.T) {
	e := newEnv(t, nil)
	// A regular file where failed/ should be: no .bad can be created inside it.
	blocked := filepath.Join(e.dir, "blocked")
	if err := os.WriteFile(blocked, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	e.proc = NewProcessor(Options{Sink: e.sink, FailedDir: blocked, MaxLineSize: 1024, CheckpointInterval: 2, Logger: quiet})
	p := e.writeFile(t, "k.list", "{\"i\":1}\nnot json\n{\"i\":3}\n")

	err := e.proc.ProcessFile(context.Background(), p)
	if !errors.Is(err, ErrRetryLater) {
		t.Fatalf("want ErrRetryLater, got %v", err)
	}
	if !exists(p) {
		t.Fatal("the file must be kept while its dead letter is not on disk")
	}
	ck, v, _ := OpenCheckpoint(p + spool.CheckpointExt)
	ck.Close()
	if v >= 2 {
		t.Fatalf("checkpoint must stay before the rejected line, got %d", v)
	}

	// failed/ becomes writable: the line is dead-lettered and the file completes.
	e.proc = NewProcessor(Options{Sink: e.sink, FailedDir: e.failed, MaxLineSize: 1024, CheckpointInterval: 2, Logger: quiet})
	if err := e.proc.ProcessFile(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	bad, err := os.ReadFile(filepath.Join(e.failed, "k.list.bad"))
	if err != nil || !strings.HasPrefix(string(bad), "2\tinvalid JSON\tnot json\n") {
		t.Fatalf("dead letter = %q (%v)", bad, err)
	}
	if exists(p) {
		t.Fatal("completed file must be deleted")
	}
	seen := map[string]int{}
	for _, l := range e.sink.got() {
		seen[l]++
	}
	if seen[`{"i":1}`] == 0 || seen[`{"i":3}`] == 0 {
		t.Fatalf("valid neighbours must be delivered, got %v", e.sink.got())
	}
}

// A processed file that could not be removed used to leave the backlog while
// staying on disk until the next restart. Its removal is now retried, without
// redelivering anything and without counting as a failed attempt (so it can
// never be quarantined as if its messages had not been delivered).
func TestRunner_RetriesRemovalWithoutRedelivery(t *testing.T) {
	root := t.TempDir()
	sp, err := spool.Open(root, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()

	fs := &fakeSink{}
	proc := NewProcessor(Options{Sink: fs, FailedDir: sp.Dirs.Failed, Logger: quiet})
	path := filepath.Join(sp.Dirs.Processing, "r.list")
	var mu sync.Mutex
	failures := 3
	proc.remove = func(p string) error {
		mu.Lock()
		defer mu.Unlock()
		if p == path+".gc" && failures > 0 {
			failures--
			return errors.New("file is held by another process")
		}
		return os.Remove(p)
	}
	// MaxFileAttempts 1: a single counted failure would quarantine the file.
	r := &Runner{Spool: sp, Proc: proc, Workers: 1, MaxFileAttempts: 1, RetryBase: time.Millisecond, RetryMax: 2 * time.Millisecond, Logger: quiet}

	if err := os.WriteFile(path, []byte("{\"i\":1}\n{\"i\":2}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sp.Disp.Add(path, 16)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	defer func() {
		cancel()
		<-done
	}()

	deadline := time.Now().Add(15 * time.Second)
	for exists(path) || sp.Disp.BacklogFiles() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the file was never removed")
		}
		time.Sleep(2 * time.Millisecond)
	}
	cancel()
	<-done

	if failures != 0 {
		t.Fatalf("the cleanup did not exercise all injected failures: %d left", failures)
	}
	if got := fs.got(); len(got) != 2 {
		t.Fatalf("retrying the removal must not redeliver: got %v", got)
	}
	if exists(filepath.Join(sp.Dirs.Failed, "r.list")) {
		t.Fatal("a delivered file must never be quarantined")
	}
	if exists(path + spool.CheckpointExt) {
		t.Fatal("checkpoint left behind")
	}
}

func TestProcessor_UnremovableFileIsCleanupPending(t *testing.T) {
	e := newEnv(t, nil)
	p := e.writeFile(t, "u.list", "{\"i\":1}\n")
	e.proc.remove = func(string) error { return errors.New("busy") }
	err := e.proc.ProcessFile(context.Background(), p)
	if !errors.Is(err, ErrCleanupPending) || !errors.Is(err, ErrRetryLater) {
		t.Fatalf("want ErrCleanupPending (a kind of ErrRetryLater), got %v", err)
	}
	ck, v, _ := OpenCheckpoint(p + spool.CheckpointExt)
	ck.Close()
	if v != 1 {
		t.Fatalf("the checkpoint must cover the whole file, got %d", v)
	}
}
