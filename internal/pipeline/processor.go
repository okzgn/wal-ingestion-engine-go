// Package pipeline turns rotated WAL files into deliveries: it reads each file
// line by line, hands every message to the Sink with retries, and keeps a
// checkpoint so a crash resumes where it left off. It never deletes a file that
// still holds undelivered messages or dead letters that are not yet on disk.
package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/backoff"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/deadletter"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/fsutil"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/sink"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/walfile"
)

// ErrRetryLater is returned (wrapped) when a file could not be completed but is
// intact: the sink kept failing, the file could not be read, or its dead
// letters could not be made durable. The file and its checkpoint are kept and
// the runner schedules it again.
var ErrRetryLater = errors.New("file postponed, will be retried")

// ErrCleanupPending is returned (wrapped) when every line of a file was handled
// and its final checkpoint is durable, but the file itself could not be
// removed. It is a kind of ErrRetryLater: the next attempt delivers nothing
// again and only retries the removal. It is not a delivery failure and must not
// count towards giving up on the file.
var ErrCleanupPending = fmt.Errorf("%w: processed file could not be removed", ErrRetryLater)

// ErrFinalizePending is an operational failure to make the final dead letters
// or checkpoint durable. It is neither a delivery stall nor a cleanup retry:
// the next attempt resumes from the last durable checkpoint without delivering
// the prefix recorded in memory.
var ErrFinalizePending = fmt.Errorf("%w: final checkpoint or dead letters are not durable", ErrRetryLater)

// errDeadLetters marks a failure to write or sync failed/<file>.bad. The
// checkpoint must then not advance and the data file must not be deleted,
// otherwise a rejected line would vanish without a trace.
var errDeadLetters = errors.New("dead letters are not durable")

// DefaultMaxLineSize bounds the memory one line may take while it is read.
const DefaultMaxLineSize = 16 << 20

// RetryPolicy controls per-message delivery retries.
type RetryPolicy struct {
	MaxAttempts int           // total attempts per message (>= 1)
	BaseDelay   time.Duration // first backoff
	MaxDelay    time.Duration // backoff cap
}

// Options configures a Processor.
type Options struct {
	Sink      sink.Sink
	FailedDir string

	// MaxLineSize is the longest line that is still delivered; a longer one is
	// dead-lettered whole. It is deliberately not the server's MAX_MESSAGE_SIZE:
	// a file written under a larger limit must still deliver its messages after
	// the limit is lowered. MAX_MESSAGE_SIZE can never exceed it (the
	// configuration enforces that), or accepted messages could not be delivered.
	// Default 16 MiB.
	MaxLineSize int

	// Concurrency is how many messages of one file may be in delivery at the
	// same time (default 1). Deliveries then finish out of order, but progress
	// is still recorded as a contiguous prefix of the file, so nothing is ever
	// skipped. Only lines within Concurrency of that prefix are started, which
	// bounds what a crash can make redeliver to CheckpointInterval-1 plus
	// Concurrency lines per file. With 1 the file is delivered strictly in order.
	Concurrency int

	// MaxLineAttempts gives up on a message that keeps stalling its file: once
	// it has stalled the file this many times in a row, the next failure is
	// evaluated with fresh evidence (a real later delivery or an explicit
	// destination probe). 0 never gives up.
	MaxLineAttempts int

	CheckpointInterval int
	Retry              RetryPolicy
	Logger             *slog.Logger
	Metrics            *metrics.Metrics

	// FailedNote publishes the conservative size of a dead-letter file before
	// and after a write. Nil is a no-op.
	FailedNote func(path string, size int64)

	// FailedReserve marks a dead-letter mutation in progress. The returned
	// function receives the observed size, or -1 to keep the reservation.
	// Nil disables the reservation protocol (the note callback still works).
	FailedReserve func(path string, size int64) func(int64)
}

// Processor handles one file at a time. It is safe for concurrent use on
// different files.
type Processor struct {
	o        Options
	interval uint64
	window   uint64 // Options.Concurrency
	bufs     sync.Pool

	carryMu sync.Mutex
	carry   map[string]map[uint64]carryMark
	// unsaved is the prefix of a file that is dealt with but whose checkpoint
	// did not fit on the disk (see attempt.persist).
	unsaved map[string]uint64
	// cleaning marks the finished files whose removal is still pending.
	cleaning map[string]bool
	stalls   map[string]stall

	// probeSpent is set when a message is given up on the word of the probe,
	// and cleared by any real delivery. A probe that only tells that a process
	// is running succeeds all through an outage behind it: without this, every
	// message of the outage would be given up on, one after another.
	probeSpent atomic.Bool

	// remove deletes a finished file or its checkpoint; tests inject faults here.
	remove         func(path string) error
	rename         func(oldPath, newPath string) error
	syncDir        func(path string) error
	openCheckpoint func(path string) (*Checkpoint, uint64, error)
	saveCheckpoint func(*Checkpoint, uint64) error
}

// carryMark remembers a line that was dealt with beyond the durable checkpoint
// when an attempt stopped early. Delivered lines are never sent to the sink
// again; dead-letter decisions keep their reason and are rewritten from the
// data file on the next attempt.
type carryMark struct {
	delivered bool
	dead      bool
	durable   bool // the dead-letter record was synced, even if the checkpoint was not
	reason    string
}

// NewProcessor applies defaults and returns a Processor.
func NewProcessor(o Options) *Processor {
	if o.Sink == nil {
		o.Sink = sink.Noop{}
	}
	if o.MaxLineSize <= 0 {
		o.MaxLineSize = DefaultMaxLineSize
	}
	if o.CheckpointInterval <= 0 {
		o.CheckpointInterval = 50
	}
	if o.Retry.MaxAttempts <= 0 {
		o.Retry.MaxAttempts = 5
	}
	if o.Retry.BaseDelay <= 0 {
		o.Retry.BaseDelay = 200 * time.Millisecond
	}
	if o.Retry.MaxDelay <= 0 {
		o.Retry.MaxDelay = 30 * time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Metrics == nil {
		o.Metrics = metrics.New()
	}
	if o.Concurrency <= 0 {
		o.Concurrency = 1
	}
	p := &Processor{
		o:              o,
		interval:       uint64(o.CheckpointInterval), //nolint:gosec // #nosec G115 -- forced to be >= 1 just above
		window:         uint64(o.Concurrency),        //nolint:gosec // #nosec G115 -- forced to be >= 1 just above
		remove:         func(path string) error { return fsutil.RemoveWithRetry(path, 5) },
		rename:         func(oldPath, newPath string) error { return fsutil.RenameNoReplaceWithRetry(oldPath, newPath, 5) },
		syncDir:        fsutil.SyncDir,
		openCheckpoint: OpenCheckpoint,
		saveCheckpoint: (*Checkpoint).Save,
	}
	p.carry = map[string]map[uint64]carryMark{}
	p.unsaved = map[string]uint64{}
	p.cleaning = map[string]bool{}
	p.stalls = map[string]stall{}
	p.bufs.New = func() any { return new([]byte) }
	return p
}

// maxPooledLine keeps rare large messages from bloating the buffer pool.
const maxPooledLine = 256 << 10

func (p *Processor) copyLine(line []byte) *[]byte {
	bp := p.bufs.Get().(*[]byte)
	*bp = append((*bp)[:0], line...)
	return bp
}

func (p *Processor) freeLine(bp *[]byte) {
	if bp != nil && cap(*bp) <= maxPooledLine {
		p.bufs.Put(bp)
	}
}

// carryOver remembers, for one file, the lines dealt with beyond its durable
// checkpoint: the prefix that could not be saved, if any, and the lines after
// it. The memory is lost in a crash: that is the redelivery the window bounds.
func (p *Processor) carryOver(path string, settled map[uint64]bool, decisions map[uint64]string, durable map[uint64]bool, saved, prefix uint64) {
	keep := map[uint64]carryMark{}
	for n, delivered := range settled {
		if n <= prefix {
			continue
		}
		if delivered {
			keep[n] = carryMark{delivered: true}
		}
	}
	for n, reason := range decisions {
		if n <= prefix {
			continue
		}
		keep[n] = carryMark{dead: true, durable: durable[n], reason: reason}
	}
	p.carryMu.Lock()
	defer p.carryMu.Unlock()
	delete(p.carry, path)
	delete(p.unsaved, path)
	if len(keep) > 0 {
		p.carry[path] = keep
	}
	if prefix > saved {
		p.unsaved[path] = prefix
	}
}

// takeCarry returns, and forgets, what carryOver remembered.
func (p *Processor) takeCarry(path string) (lines map[uint64]carryMark, prefix uint64) {
	p.carryMu.Lock()
	defer p.carryMu.Unlock()
	lines, prefix = p.carry[path], p.unsaved[path]
	delete(p.carry, path)
	delete(p.unsaved, path)
	return lines, prefix
}

// Forget drops what the processor remembers about a file that will not be
// processed again (it was moved away).
func (p *Processor) Forget(path string) {
	p.takeCarry(path)
	p.clearStall(path)
	p.noteCleaning(path, false)
}

// noteCleaning records whether only the removal of a finished file is left.
func (p *Processor) noteCleaning(path string, pending bool) {
	p.carryMu.Lock()
	defer p.carryMu.Unlock()
	if pending {
		p.cleaning[path] = true
	} else {
		delete(p.cleaning, path)
	}
}

func (p *Processor) isCleaning(path string) bool {
	p.carryMu.Lock()
	defer p.carryMu.Unlock()
	return p.cleaning[path]
}

// StallError is returned when a file is postponed because the delivery of one
// of its lines kept failing. It is a kind of ErrRetryLater; Line lets the
// caller tell a file that is stuck on one message from one that advances
// between failures.
type StallError struct {
	Line uint64
	Err  error
}

func (e *StallError) Error() string {
	return fmt.Sprintf("%v: line %d: %v", ErrRetryLater, e.Line, e.Err)
}

// Unwrap makes errors.Is(err, ErrRetryLater) hold.
func (e *StallError) Unwrap() error { return ErrRetryLater }

// stall is how often in a row one line has stalled its file.
type stall struct {
	line   uint64
	rounds int
}

func (p *Processor) noteStall(path string, line uint64) {
	p.carryMu.Lock()
	defer p.carryMu.Unlock()
	st := p.stalls[path]
	if st.line != line {
		st = stall{line: line}
	}
	st.rounds++
	p.stalls[path] = st
	p.o.Metrics.StalledLines.Set(int64(len(p.stalls)))
}

func (p *Processor) clearStall(path string) {
	p.carryMu.Lock()
	defer p.carryMu.Unlock()
	delete(p.stalls, path)
	p.o.Metrics.StalledLines.Set(int64(len(p.stalls)))
}

func (p *Processor) suspectLine(path string, done uint64) (uint64, int) {
	if p.o.MaxLineAttempts <= 0 {
		return 0, 0
	}
	p.carryMu.Lock()
	defer p.carryMu.Unlock()
	st := p.stalls[path]
	if st.rounds < p.o.MaxLineAttempts || st.line <= done {
		return 0, 0
	}
	return st.line, st.rounds
}

// noteDelivered counts a message that the destination accepted.
func (p *Processor) noteDelivered() {
	p.o.Metrics.Delivered.Add(1)
	p.probeSpent.Store(false)
}

// outcome is the result of delivering one line.
type outcome struct {
	lineNo uint64
	err    error
	line   *[]byte
}

// process delivers every message of the file at path. It returns:
//
//   - nil when the file was fully handled and has been removed;
//   - stop.Err() when interrupted (progress is checkpointed, the file is kept);
//   - an error wrapping ErrRetryLater when the file must be tried again later
//     (ErrCleanupPending when only its removal is left).
//
// Once stop is cancelled nothing new is started, but the deliveries in flight
// may finish until ctx is cancelled too. A delivery that is aborted may have
// reached the destination, and has to be repeated.
func (p *Processor) process(stop, ctx context.Context, path string) (result error) {
	defer func() {
		var stalled *StallError
		if !errors.As(result, &stalled) {
			p.clearStall(path)
		}
		if result == nil {
			p.takeCarry(path) // the file is gone
		}
		p.noteCleaning(path, errors.Is(result, ErrCleanupPending))
	}()
	name := filepath.Base(path)
	log := p.o.Logger.With("file", name)
	gcPath := walfile.GCName(path)

	_, statErr := os.Stat(path)
	if statErr != nil {
		if !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("%w: open file: %v", ErrRetryLater, statErr)
		}
		// The file may already be in its final cleanup phase.
		if _, err := os.Stat(gcPath); err == nil {
			return p.finishCleanup(gcPath, path+spool.CheckpointExt, log)
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect cleanup phase: %v", ErrRetryLater, err)
		}
		// No data file remains: only a leftover checkpoint can be retired.
		if !p.isCleaning(path) {
			log.Error("data file vanished from processing/ before it was finished; whatever it still held is not going to be delivered")
		}
		return p.finishCleanup("", path+spool.CheckpointExt, log)
	}
	if _, err := os.Stat(gcPath); err == nil {
		return fmt.Errorf("%w: both %s and its cleanup name exist; refusing to discard either", ErrRetryLater, name)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: inspect cleanup phase: %v", ErrRetryLater, err)
	}

	a, err := p.openAttempt(stop, ctx, path, name, log)
	if err != nil {
		return err
	}
	a.scan()
	if a.decideSuspect() {
		a.scan()
	}
	return a.finish(gcPath)
}

// finishCleanup removes the reserved data name, then the checkpoint. It is
// idempotent and is also the recovery path for a file whose list name is gone.
func (p *Processor) finishCleanup(gcPath, ckptPath string, log *slog.Logger) error {
	dir := filepath.Dir(ckptPath)
	// A previous rename or removal may be visible even when its directory
	// barrier failed. Confirm the current namespace before touching the proof.
	if err := p.syncDir(dir); err != nil {
		return fmt.Errorf("%w: %v", ErrCleanupPending, err)
	}
	if gcPath != "" {
		if err := p.remove(gcPath); err != nil {
			log.Warn("cannot remove processed file data; the removal will be retried", "err", err)
			return fmt.Errorf("%w: %v", ErrCleanupPending, err)
		}
		if err := p.syncDir(dir); err != nil {
			return fmt.Errorf("%w: %v", ErrCleanupPending, err)
		}
	}
	if err := p.remove(ckptPath); err != nil {
		log.Warn("cannot remove processed checkpoint; the removal will be retried", "err", err)
		return fmt.Errorf("%w: %v", ErrCleanupPending, err)
	}
	if err := p.syncDir(dir); err != nil {
		return fmt.Errorf("%w: %v", ErrCleanupPending, err)
	}
	// v1's text checkpoint is a sidecar, not a second source of truth. Retire
	// it after the v2 checkpoint so a rollback cannot mistake it for progress.
	donePath := strings.TrimSuffix(ckptPath, spool.CheckpointExt) + ".done"
	if _, err := os.Stat(donePath); err == nil {
		if err := p.remove(donePath); err != nil {
			return fmt.Errorf("%w: %v", ErrCleanupPending, err)
		}
		if err := p.syncDir(dir); err != nil {
			return fmt.Errorf("%w: %v", ErrCleanupPending, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: %v", ErrCleanupPending, err)
	}
	return nil
}

// deliver sends one message, preparing it once and retrying transient failures
// with exponential backoff until stop is cancelled; ctx aborts a request that is
// already on its way. A panic in the sink becomes an operational error, never a
// permanent verdict or delivery evidence.
func (p *Processor) deliver(stop, ctx context.Context, key string, line []byte) error {
	r := p.o.Retry
	do := func(ctx context.Context) error { return p.o.Sink.Deliver(ctx, key, line) }
	if prep, ok := p.o.Sink.(sink.Preparer); ok {
		prepared, err := safePrepare(prep, key, line)
		if err != nil {
			return err
		}
		do = prepared
	}
	var err error
	for attempt := 1; ; attempt++ {
		err = safePrepared(do, ctx)
		if err == nil || sink.IsPermanent(err) || sink.IsInternal(err) {
			return err
		}
		if stop.Err() != nil {
			return stop.Err()
		}
		if attempt >= r.MaxAttempts {
			return fmt.Errorf("not delivered after %d attempts: %w", attempt, err)
		}
		p.o.Metrics.Retried.Add(1)
		if serr := sleep(stop, backoff.Delay(attempt, r.BaseDelay, r.MaxDelay)); serr != nil {
			return serr
		}
	}
}

func safePrepare(prep sink.Preparer, key string, line []byte) (prepared sink.Prepared, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &sink.InternalError{Err: fmt.Errorf("panic in Prepare: %v", r)}
		}
	}()
	return prep.Prepare(key, line)
}

func safePrepared(do sink.Prepared, ctx context.Context) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &sink.InternalError{Err: fmt.Errorf("panic in Deliver: %v", r)}
		}
	}()
	return do(ctx)
}

func safeProbe(prober sink.Prober, ctx context.Context) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &sink.InternalError{Err: fmt.Errorf("panic in Probe: %v", r)}
		}
	}()
	return prober.Probe(ctx)
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// legacyCheckpoint reads a v1 <file>.list.done checkpoint only when the whole
// prefix it claims is valid, terminated JSON inside the delivery limit. v1 did
// not persist invalid lines, so importing a checkpoint that covers one would
// skip data that must be dead-lettered. A malformed or unverifiable marker is
// ignored and the file is processed from the start.
func legacyCheckpoint(path string, maxLine int) (uint64, bool) {
	data, err := os.ReadFile(path + ".done") //nolint:gosec // G304: path is the spool data file
	if err != nil {
		return 0, false
	}
	text := strings.TrimSpace(string(data))
	if text == "" {
		return 0, false
	}
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil || n == 0 {
		return 0, false
	}
	f, err := os.Open(path) //nolint:gosec // G304: path is the spool data file
	if err != nil {
		return 0, false
	}
	defer func() { _ = f.Close() }()
	lr := newLineReader(f, maxLine)
	for i := uint64(0); i < n; i++ {
		line, tooLong, terminated, rerr := lr.next()
		if rerr != nil || tooLong || !terminated || !utf8.Valid(line) || !json.Valid(line) {
			return 0, false
		}
	}
	return n, true
}

// badWriter appends rejected lines to failed/<file>.bad as
// "<line number>\t<reason>\t<payload>". A versioned journal records the
// starting offset of each group so an interrupted append can be truncated
// before the next group; the checkpoint is only saved after the journal is
// retired.
type badWriter struct {
	path       string
	dir        string
	src        io.ReaderAt // the data file
	note       func(path string, size int64)
	reserve    func(path string, size int64) func(int64)
	f          *os.File
	releaseBad func(int64)
	releaseTxn func(int64)
	dirty      bool
	txnActive  bool
	needRetire bool
	offset     int64
	err        error
}

func (b *badWriter) publishNote(size int64) {
	if b.note != nil {
		b.note(b.path, size)
	}
}

func (b *badWriter) publishTxn(active bool) {
	if b.note == nil {
		return
	}
	path := deadletter.TxnPath(b.path)
	if !active {
		b.note(path, 0)
		return
	}
	if info, err := os.Stat(path); err == nil {
		b.note(path, info.Size())
	}
}

func (b *badWriter) write(lineNo uint64, reason string, payload []byte) error {
	if err := b.open(); err != nil {
		return err
	}
	rec := make([]byte, 0, len(reason)+len(payload)+32)
	rec = appendBadHeader(rec, lineNo, reason)
	rec = append(rec, payload...)
	rec = append(rec, '\n')
	b.dirty = true
	b.publishNote(b.offset + int64(len(rec)))
	if _, err := b.f.Write(rec); err != nil {
		b.err = err
		return err
	}
	b.offset += int64(len(rec))
	b.publishNote(b.offset)
	return nil
}

// writeFrom dead-letters the n bytes at offset off of the data file. The payload
// is streamed, so a record of any size is kept whole without being loaded.
func (b *badWriter) writeFrom(lineNo uint64, reason string, off, n int64) error {
	if err := b.open(); err != nil {
		return err
	}
	header := appendBadHeader(nil, lineNo, reason)
	record := int64(len(header)) + n + 1
	b.publishNote(b.offset + record)
	b.dirty = true
	if _, err := b.f.Write(header); err != nil {
		b.err = err
		return err
	}
	if err := deadletter.CopyExactly(b.f, b.src, off, n); err != nil {
		b.err = err
		return err
	}
	if _, err := b.f.Write([]byte{'\n'}); err != nil {
		b.err = err
		return err
	}
	b.offset += record
	b.publishNote(b.offset)
	return nil
}

// open gets the writer ready for a record: it starts a group unless one is
// active, and creates the dead-letter file on first use.
func (b *badWriter) open() error {
	if b.err != nil {
		return b.err
	}
	if err := b.beginGroup(); err != nil {
		return err
	}
	if b.f != nil {
		return nil
	}
	if b.reserve != nil {
		b.releaseBad = b.reserve(b.path, b.offset)
	}
	f, err := os.OpenFile(b.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		b.err = err
		return err
	}
	b.f = f
	b.publishNote(b.offset)
	if err := fsutil.SyncDir(b.dir); err != nil {
		b.err = err
		return err
	}
	return nil
}

// beginGroup publishes the journal of a new group. The previous one, if any,
// was confirmed and its journal retired.
func (b *badWriter) beginGroup() error {
	if b.txnActive {
		return nil
	}
	if b.reserve != nil && b.releaseTxn == nil {
		b.releaseTxn = b.reserve(deadletter.TxnPath(b.path), int64(deadletter.MaxJournalBytes))
	}
	offset, err := deadletter.Begin(b.path)
	if err != nil {
		b.err = err
		return err
	}
	b.publishTxn(true)
	b.offset, b.txnActive = offset, true
	return nil
}

// endGroup records that the journal is gone: the group is confirmed or undone.
func (b *badWriter) endGroup() {
	b.publishTxn(false)
	if b.releaseTxn != nil {
		b.releaseTxn(0)
		b.releaseTxn = nil
	}
	b.needRetire, b.txnActive = false, false
}

var badReasonReplacer = strings.NewReplacer("\n", " ", "\r", " ", "\t", " ")

func appendBadHeader(dst []byte, lineNo uint64, reason string) []byte {
	return fmt.Appendf(dst, "%d\t%s\t", lineNo, badReasonReplacer.Replace(reason))
}

// sync makes the dead letters durable and retires the journal. The retirement
// must be confirmed before the checkpoint is saved.
func (b *badWriter) sync() error {
	if b.err != nil {
		return b.err
	}
	if b.f == nil {
		return nil
	}
	if b.dirty {
		if err := b.f.Sync(); err != nil {
			b.err = err
			return err
		}
		b.dirty = false
		b.needRetire = true
	}
	if b.needRetire {
		if err := deadletter.Retire(b.path); err != nil {
			return err
		}
		b.endGroup()
	}
	return nil
}

// close releases the dead-letter file. A group that was not confirmed is undone
// here, not left for the next attempt: that one may be in another process, long
// after a clean stop, and meanwhile the journal would keep the operator from
// archiving the file or going back to an older version. Nothing is lost: its
// lines are still in the data file, beyond the checkpoint.
func (b *badWriter) close() error {
	var err error
	if b.f != nil {
		err = b.f.Close()
		b.f = nil
	}
	if b.txnActive && deadletter.Resolve(b.path, true) == nil {
		b.endGroup()
	}
	observed := int64(-1)
	if info, serr := os.Stat(b.path); serr == nil {
		observed = info.Size()
	} else if errors.Is(serr, os.ErrNotExist) {
		observed = 0
	}
	if b.releaseBad != nil {
		b.releaseBad(observed)
		b.releaseBad = nil
	}
	if b.releaseTxn != nil {
		b.releaseTxn(-1)
		b.releaseTxn = nil
	}
	return err
}
