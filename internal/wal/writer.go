// Package wal implements the write-ahead log: a single writer goroutine that
// groups incoming messages into batches, writes each batch with one write(2)
// and one fsync(2), and only then acknowledges every message of the batch.
//
// The guarantee is simple and honest: a receipt resolves nil if, and only if,
// the message has been written and synced to disk. Any disk error is propagated
// to every message of the affected batch and puts the writer into a degraded
// state (fast 503s) until a fresh file can be created again.
package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/backoff"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/fsutil"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/walfile"
)

var (
	// ErrUnavailable means the disk is failing: the message was not queued, or
	// the commit of its batch failed. In the second case part of it may still be
	// on the disk, and even be delivered, but it must not count as stored.
	ErrUnavailable = errors.New("wal: unavailable")
	// ErrOverloaded means the admission limits were hit; nothing was enqueued.
	ErrOverloaded = errors.New("wal: overloaded")
	// ErrClosed means the writer is shutting down.
	ErrClosed = errors.New("wal: closed")
	// ErrAckTimeout means the context ended while the message was in flight. The
	// message may still be committed; the result is indeterminate.
	ErrAckTimeout = errors.New("wal: acknowledgement timed out")
	// ErrAckNotQueued means the deadline had already expired before admission;
	// nothing was enqueued.
	ErrAckNotQueued = errors.New("wal: acknowledgement deadline expired before admission")
	// ErrNewline is returned for payloads that would break the one-line framing.
	ErrNewline = errors.New("wal: payload contains a newline")
	// ErrTooLarge is returned for a framed payload larger than MAX_BATCH_BYTES;
	// nothing was enqueued.
	ErrTooLarge = errors.New("wal: payload exceeds the batch byte limit")
	// ErrDiskLow means storing the message would leave less than MinFree on the
	// filesystem; nothing was written.
	ErrDiskLow = errors.New("wal: not enough free disk space")
)

// MaxBatchBytesLimit bounds the single batch buffer. It mirrors
// config.MaxBatchBytesLimit, which also validates it before this package sees
// a value.
const MaxBatchBytesLimit = 64 << 20

// File is the subset of *os.File the writer needs; tests inject faults here.
type File interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

// Opener creates a new, empty append-only file.
type Opener func(path string) (File, error)

// Handoff receives each closed file that holds data.
type Handoff interface {
	// Register puts the file in the backlog. The writer calls it before anything
	// else happens to the file, and waits for it: it must not touch the disk.
	// since is when the first message was written, which may be long after the
	// file was opened. It reports false if the file was registered already.
	Register(path string, size int64, since time.Time) bool
	// Ready moves the file on to the workers. It is called from a dedicated
	// goroutine, one file at a time, in rotation order.
	Ready(path string, size int64)
}

// Config tunes the writer. Zero values get sensible defaults in New.
type Config struct {
	Dir              string        // directory of the active file (ingestions/)
	MaxFileSize      int64         // rotate once the file reaches this size
	RotationInterval time.Duration // rotate a non-empty file after this long
	MaxBatchSize     int           // max messages per group commit
	MaxBatchBytes    int64         // max bytes per group commit, including LF
	QueueSize        int           // capacity of the job queue
	MaxInflightBytes int64         // admission limit for queued + committing bytes
	Linger           time.Duration // optional wait to gather a larger batch (0 = commit asap)
	RetryMin         time.Duration // degraded-mode reopen backoff, first delay
	RetryMax         time.Duration // degraded-mode reopen backoff, cap

	// MinFree is the free space the log always leaves on its filesystem (0 = no
	// limit). A log that takes the last byte leaves no room for the checkpoints
	// and dead letters without which the workers cannot remove its own files.
	MinFree int64
	// FreeSpace measures the filesystem of a directory; tests inject values.
	FreeSpace  func(dir string) (int64, error)
	SpaceCheck time.Duration // how often it is measured (default 1s)

	Open    Opener
	Handoff Handoff
	Logger  *slog.Logger
	Metrics *metrics.Metrics
	PID     int
	Now     func() time.Time
}

func (c *Config) defaults() {
	if c.MaxFileSize <= 0 {
		c.MaxFileSize = 1 << 20
	}
	if c.RotationInterval <= 0 {
		c.RotationInterval = 10 * time.Second
	}
	if c.MaxBatchSize <= 0 {
		c.MaxBatchSize = 256
	}
	if c.MaxBatchBytes <= 0 {
		c.MaxBatchBytes = (1 << 20) + 1
	}
	if c.QueueSize <= 0 {
		c.QueueSize = 4096
	}
	if c.MaxInflightBytes <= 0 {
		c.MaxInflightBytes = 64 << 20
	}
	if c.RetryMin <= 0 {
		c.RetryMin = time.Second
	}
	if c.RetryMax <= 0 {
		c.RetryMax = 30 * time.Second
	}
	if c.FreeSpace == nil {
		c.FreeSpace = fsutil.FreeSpace
	}
	if c.SpaceCheck <= 0 {
		c.SpaceCheck = time.Second
	}
	if c.Open == nil {
		c.Open = openOS
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = metrics.New()
	}
	if c.PID == 0 {
		c.PID = os.Getpid()
	}
	if c.Now == nil {
		c.Now = time.Now
	}
}

// openOS creates the file readable by the service user only and publishes its
// directory entry before returning: it holds whatever the webhooks carried.
func openOS(path string) (File, error) {
	return fsutil.CreateDurable(path)
}

// Receipt is the outcome of one admitted message. It can be resolved exactly
// once without blocking the writer when nobody is waiting, and waited on more
// than once after it has resolved.
type Receipt struct {
	done chan struct{}
	once sync.Once

	mu  sync.Mutex
	err error
}

func newReceipt() *Receipt { return &Receipt{done: make(chan struct{})} }

func (r *Receipt) resolve(err error) {
	r.once.Do(func() {
		r.mu.Lock()
		r.err = err
		r.mu.Unlock()
		close(r.done)
	})
}

// Wait returns the recorded outcome, the context error if it expires first, or
// ErrAckTimeout when the deadline wins with the outcome still unknown.
func (r *Receipt) Wait(ctx context.Context) error {
	select {
	case <-r.done:
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.err
	case <-ctx.Done():
		// Prefer a result that was published at the same instant.
		select {
		case <-r.done:
			r.mu.Lock()
			defer r.mu.Unlock()
			return r.err
		default:
		}
		return fmt.Errorf("%w: %v", ErrAckTimeout, ctx.Err())
	}
}

type job struct {
	data []byte
	size int64
	rec  *Receipt
}

type handoffFile struct {
	path string
	size int64
}

// Writer is the group-commit write-ahead log.
type Writer struct {
	cfg Config
	log *slog.Logger
	met *metrics.Metrics

	jobs     chan job
	quit     chan struct{}
	stopped  chan struct{}
	closing  atomic.Bool
	healthy  atomic.Bool
	diskLow  atomic.Bool
	inflight atomic.Int64
	closeMu  sync.Once
	admitMu  sync.Mutex // closing and publishing share this exclusion point

	// handoff carries rotated files to their own goroutine, in order, so the
	// rename and the directory fsyncs of a rotation never stall the next group
	// commit. When it is full the writer waits: that is the backpressure.
	handoff     chan handoffFile
	handoffDone chan struct{}

	// Owned by the run goroutine.
	f         File
	path      string
	fileBytes int64     // bytes written to the current file (synced after every commit)
	since     time.Time // when its first message was written
	seq       uint64
	rotTimer  *time.Timer
	batch     []byte
	acks      []job
	pending   *job
	free      int64 // last measured free space, minus what was written since
	blind     bool  // it cannot be measured
}

// New opens the first file synchronously (failing fast on a bad directory) and
// starts the writer goroutine.
func New(cfg Config) (*Writer, error) {
	if cfg.MaxBatchBytes < 0 {
		return nil, fmt.Errorf("wal: MAX_BATCH_BYTES must not be negative")
	}
	if cfg.MaxBatchBytes > MaxBatchBytesLimit {
		return nil, fmt.Errorf("wal: MAX_BATCH_BYTES %d exceeds %d", cfg.MaxBatchBytes, MaxBatchBytesLimit)
	}
	cfg.defaults()
	w := &Writer{
		cfg:         cfg,
		log:         cfg.Logger,
		met:         cfg.Metrics,
		jobs:        make(chan job, cfg.QueueSize),
		quit:        make(chan struct{}),
		stopped:     make(chan struct{}),
		handoff:     make(chan handoffFile, 64),
		handoffDone: make(chan struct{}),
	}
	w.rotTimer = time.NewTimer(time.Hour)
	w.rotTimer.Stop()
	if err := w.openFile(); err != nil {
		return nil, err
	}
	w.healthy.Store(true)
	w.met.Degraded.Set(0)
	w.checkSpace()
	go w.handoffLoop()
	go w.run()
	return w, nil
}

// Healthy reports whether the writer can currently persist data.
func (w *Writer) Healthy() bool { return w.healthy.Load() && !w.closing.Load() }

// DiskLow reports whether messages are being refused because the filesystem
// has less than MinFree available.
func (w *Writer) DiskLow() bool { return w.diskLow.Load() }

// Done is closed once the writer goroutine has committed, closed and handed
// off the active file. It may close after Close's context has expired.
func (w *Writer) Done() <-chan struct{} { return w.stopped }

// Submit copies payload, reserves its bytes and publishes it for persistence.
// It returns as soon as the message is admitted; the copy is owned by the
// writer, so the caller may reuse its buffer whatever the result. A nil error
// means the returned receipt will resolve the durability outcome.
func (w *Writer) Submit(ctx context.Context, payload []byte) (*Receipt, error) {
	if bytes.IndexByte(payload, '\n') >= 0 {
		return nil, ErrNewline
	}
	size := int64(len(payload)) + 1
	if size > w.cfg.MaxBatchBytes {
		return nil, ErrTooLarge
	}
	if ctx.Err() != nil {
		return nil, ErrAckNotQueued
	}
	if err := w.reserve(size); err != nil {
		return nil, err
	}
	data := make([]byte, len(payload))
	copy(data, payload)
	rec := newReceipt()
	j := job{data: data, size: size, rec: rec}

	w.admitMu.Lock()
	defer w.admitMu.Unlock()
	if w.closing.Load() {
		w.release(size)
		return nil, ErrClosed
	}
	if !w.healthy.Load() {
		w.release(size)
		return nil, ErrUnavailable
	}
	if w.diskLow.Load() {
		w.release(size)
		return nil, ErrDiskLow
	}
	if ctx.Err() != nil {
		w.release(size)
		return nil, ErrAckNotQueued
	}
	select {
	case w.jobs <- j:
		return rec, nil
	default:
		w.release(size)
		return nil, ErrOverloaded
	}
}

func (w *Writer) reserve(size int64) error {
	for {
		used := w.inflight.Load()
		if used > w.cfg.MaxInflightBytes || size > w.cfg.MaxInflightBytes-used {
			return ErrOverloaded
		}
		if w.inflight.CompareAndSwap(used, used+size) {
			return nil
		}
	}
}

func (w *Writer) release(size int64) { w.inflight.Add(-size) }

// Close stops accepting messages, commits everything already queued, closes the
// active file and hands it over. It waits for the writer goroutine or ctx.
func (w *Writer) Close(ctx context.Context) error {
	w.closeMu.Do(func() {
		w.admitMu.Lock()
		w.closing.Store(true)
		w.admitMu.Unlock()
		close(w.quit)
	})
	select {
	case <-w.stopped:
		return nil
	case <-ctx.Done():
		select {
		case <-w.stopped: // finished just in time
			return nil
		default:
			return ctx.Err()
		}
	}
}

func (w *Writer) run() {
	defer close(w.stopped)
	// Deliver the last file before reporting stopped (defers run in reverse).
	defer func() {
		close(w.handoff)
		<-w.handoffDone
	}()
	retry := w.cfg.RetryMin
	retryTimer := time.NewTimer(time.Hour)
	retryTimer.Stop()
	defer retryTimer.Stop()
	armed := false
	// While the disk is low nothing is committed, so only this ticker can notice
	// that there is room again. It also keeps the gauge fresh.
	space := time.NewTicker(w.cfg.SpaceCheck)
	defer space.Stop()

	for {
		if w.f == nil {
			// Degraded: refuse jobs quickly and keep trying to get a new file.
			w.dropPending(ErrUnavailable)
			if !armed {
				retryTimer.Reset(retry)
				armed = true
			}
			select {
			case j := <-w.jobs:
				w.resolve(j, ErrUnavailable)
			case <-retryTimer.C:
				armed = false
				if err := w.openFile(); err != nil {
					retry = backoff.Next(retry, w.cfg.RetryMax)
					w.log.Warn("wal still degraded", "err", err, "retry_in", retry)
					continue
				}
				w.log.Info("wal recovered")
				retry = w.cfg.RetryMin
				w.healthy.Store(true)
				w.met.Degraded.Set(0)
			case <-space.C:
				w.checkSpace()
			case <-w.quit:
				w.failQueued(ErrClosed)
				return
			}
			continue
		}

		if w.pending != nil {
			j := *w.pending
			w.pending = nil
			w.commitFrom(j)
			continue
		}

		select {
		case j := <-w.jobs:
			w.commitFrom(j)
		case <-w.rotTimer.C:
			if w.fileBytes > 0 {
				w.rotate()
			} else {
				w.rotTimer.Reset(w.cfg.RotationInterval)
			}
		case <-space.C:
			w.checkSpace()
		case <-w.quit:
			w.drain()
			w.finalize()
			return
		}
	}
}

// handoffLoop hands rotated files over one at a time, in rotation order.
func (w *Writer) handoffLoop() {
	defer close(w.handoffDone)
	for f := range w.handoff {
		if w.cfg.Handoff == nil {
			continue
		}
		w.cfg.Handoff.Ready(f.path, f.size)
	}
}

// commitFrom builds a batch starting with first, commits it and rotates if due.
func (w *Writer) commitFrom(first job) {
	w.batch = w.batch[:0]
	w.acks = w.acks[:0]
	w.add(first)

	// At most one job may wait for the next batch. Once it is set, no later
	// job can be read: doing so would either reorder the queue or, worse,
	// overwrite the pending job and leave its receipt unresolved for ever.
	if w.cfg.Linger > 0 && !w.closing.Load() {
		timer := time.NewTimer(w.cfg.Linger)
	gather:
		for len(w.acks) < w.cfg.MaxBatchSize {
			select {
			case j := <-w.jobs:
				if !w.canAdd(j) {
					w.pending = &j
					break gather
				}
				w.add(j)
			case <-timer.C:
				break gather
			case <-w.quit:
				break gather
			}
		}
		timer.Stop()
	}
	if w.pending == nil {
		for len(w.acks) < w.cfg.MaxBatchSize {
			select {
			case j := <-w.jobs:
				if !w.canAdd(j) {
					w.pending = &j
					break
				}
				w.add(j)
				continue
			default:
			}
			break
		}
	}
	w.commit()
}

func (w *Writer) canAdd(j job) bool {
	return len(w.acks) < w.cfg.MaxBatchSize &&
		j.size <= w.cfg.MaxBatchBytes-int64(len(w.batch))
}

func (w *Writer) add(j job) {
	need := len(w.batch) + len(j.data) + 1
	if cap(w.batch) < need {
		newCap := need
		if doubled := cap(w.batch) * 2; doubled > newCap {
			newCap = doubled
		}
		if int64(newCap) > w.cfg.MaxBatchBytes {
			newCap = int(w.cfg.MaxBatchBytes)
		}
		next := make([]byte, len(w.batch), newCap)
		copy(next, w.batch)
		w.batch = next
	}
	w.batch = append(w.batch, j.data...)
	w.batch = append(w.batch, '\n')
	j.data = nil // the batch owns the bytes; only the receipt and charge remain
	w.acks = append(w.acks, j)
}

// commit writes and syncs the pending batch, then acknowledges every job with
// the real outcome.
func (w *Writer) commit() {
	if !w.roomFor(int64(len(w.batch))) {
		w.resolveAll(ErrDiskLow)
		return
	}
	if w.fileBytes == 0 {
		w.since = w.cfg.Now()
	}
	start := time.Now()
	n, err := w.f.Write(w.batch)
	if err == nil && n != len(w.batch) {
		err = fmt.Errorf("short write: %d of %d bytes", n, len(w.batch))
	}
	if err == nil {
		err = w.f.Sync()
	}
	w.met.FsyncMicros.Add(time.Since(start).Microseconds())
	w.met.FsyncCount.Add(1)
	w.free -= int64(n)

	if err != nil {
		w.log.Error("wal commit failed; entering degraded mode", "err", err, "messages", len(w.acks))
		// Mark degraded before resolving the receipts: a caller that sees the
		// error must not observe Healthy()==true and race a new Submit into the
		// abandoned file.
		w.markDegraded()
		w.resolveAll(fmt.Errorf("%w: %v", ErrUnavailable, err))
		w.degrade(n)
		return
	}

	w.fileBytes += int64(n)
	w.met.BatchMessages.Add(int64(len(w.acks)))
	w.met.BatchCount.Add(1)
	w.resolveAll(nil)

	if w.fileBytes >= w.cfg.MaxFileSize {
		w.rotate()
	}
}

// measureSpace updates the free space of the filesystem of the log.
func (w *Writer) measureSpace() {
	free, err := w.cfg.FreeSpace(w.cfg.Dir)
	if err != nil {
		if !w.blind {
			w.log.Warn("cannot measure the free disk space; MIN_FREE_BYTES has no effect", "err", err)
		}
		w.blind = true
		w.free = math.MaxInt64 // not knowing is not being full: the write will tell
		w.met.DiskFreeBytes.Set(-1)
		return
	}
	w.blind = false
	w.free = free
	w.met.DiskFreeBytes.Set(free)
}

// roomFor reports whether a batch of size bytes leaves MinFree on the disk. A
// measurement for every batch would be felt (0.3 ms on Windows), so between two
// periodic ones the log only discounts what it writes, and measures again
// before it says no: delivered files may have been removed meanwhile.
func (w *Writer) roomFor(size int64) bool {
	if w.cfg.MinFree <= 0 || w.free-size >= w.cfg.MinFree {
		return true
	}
	w.measureSpace()
	if w.free-size >= w.cfg.MinFree {
		return true
	}
	w.setDiskLow(true)
	return false
}

// checkSpace is the periodic measurement, and the only one that ends the low
// state: it takes room for a whole batch, so the state does not flap with every
// message.
func (w *Writer) checkSpace() {
	w.measureSpace()
	need := w.cfg.MinFree
	if w.diskLow.Load() {
		need += w.cfg.MaxBatchBytes
	}
	w.setDiskLow(w.cfg.MinFree > 0 && w.free < need)
}

func (w *Writer) setDiskLow(low bool) {
	if w.diskLow.Swap(low) == low {
		return
	}
	if low {
		w.met.DiskLow.Set(1)
		w.log.Error("disk almost full; refusing messages until there is room", "free_bytes", w.free, "min_free_bytes", w.cfg.MinFree)
		return
	}
	w.met.DiskLow.Set(0)
	w.log.Info("disk space available again; accepting messages")
}

func (w *Writer) resolveAll(err error) {
	for i := range w.acks {
		w.resolve(w.acks[i], err)
		w.acks[i] = job{}
	}
	w.acks = w.acks[:0]
	clear(w.batch)
	w.batch = w.batch[:0]
}

func (w *Writer) resolve(j job, err error) {
	w.release(j.size)
	if err == nil {
		w.met.Accepted.Add(1)
	}
	j.rec.resolve(err)
}

func (w *Writer) dropPending(err error) {
	if w.pending == nil {
		return
	}
	j := *w.pending
	w.pending = nil
	w.resolve(j, err)
}

// markDegraded makes new messages be refused at once, until a new file opens.
func (w *Writer) markDegraded() {
	w.admitMu.Lock()
	w.healthy.Store(false)
	w.admitMu.Unlock()
	w.met.Degraded.Set(1)
}

// degrade abandons the current file after a commit that wrote some bytes and
// failed. It cuts them off when the disk lets it; whatever the file holds then is
// handed over, and the processor deals with a torn tail. The writer goes on to
// retry opening a new file with backoff.
func (w *Writer) degrade(written int) {
	w.rotTimer.Stop()
	w.failQueued(ErrUnavailable)
	recoveredSize := w.fileBytes + int64(written)
	if tr, ok := w.f.(interface{ Truncate(int64) error }); ok && written > 0 {
		if err := tr.Truncate(w.fileBytes); err != nil {
			w.log.Warn("cannot truncate WAL after failed commit", "err", err)
		} else if err := w.f.Sync(); err != nil {
			w.log.Warn("cannot confirm WAL truncation after failed commit", "err", err)
		} else {
			recoveredSize = w.fileBytes
		}
	}
	// If we could not confirm the repair, preserve the file for recovery even
	// when no prior batch in it was acknowledged. Count its possible bytes.
	w.fileBytes = recoveredSize
	w.closeCurrent()
}

// rotate closes the active file and starts a new one. Failing to open the new
// file degrades the writer instead of killing the process.
func (w *Writer) rotate() {
	w.closeCurrent()
	if err := w.openFile(); err != nil {
		w.log.Error("cannot open next wal file; entering degraded mode", "err", err)
		w.markDegraded()
		w.failQueued(ErrUnavailable)
	}
}

// closeCurrent closes the active file and queues it for the workers (or removes
// it if it is empty).
func (w *Writer) closeCurrent() {
	if w.f == nil {
		return
	}
	if err := w.f.Close(); err != nil {
		w.log.Warn("closing wal file", "file", filepath.Base(w.path), "err", err)
	}
	path, size := w.path, w.fileBytes
	w.f, w.path, w.fileBytes = nil, "", 0
	if size == 0 {
		if err := fsutil.RemoveWithRetry(path, 5); err != nil {
			w.log.Warn("removing empty wal file", "file", filepath.Base(path), "err", err)
		}
		if err := fsutil.SyncDir(w.cfg.Dir); err != nil {
			w.log.Warn("directory fsync after removing empty wal file failed", "dir", w.cfg.Dir, "err", err)
		}
		return
	}
	w.met.FilesRotated.Add(1)
	// Register before the channel send: a full/slow handoff channel must not
	// hide rotated files from backlog, readiness or MAX_BACKLOG_BYTES.
	if w.cfg.Handoff != nil {
		w.cfg.Handoff.Register(path, size, w.since)
	}
	w.handoff <- handoffFile{path: path, size: size}
}

func (w *Writer) openFile() error {
	w.seq++
	name := walfile.NewName(w.cfg.Now(), w.seq, w.cfg.PID)
	path := filepath.Join(w.cfg.Dir, name)
	f, err := w.cfg.Open(path)
	if err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	if err := fsutil.SyncDir(w.cfg.Dir); err != nil {
		_ = f.Close()
		_ = fsutil.RemoveWithRetry(path, 3)
		return fmt.Errorf("confirm %s: %w", path, err)
	}
	w.f, w.path, w.fileBytes = f, path, 0
	w.rotTimer.Reset(w.cfg.RotationInterval)
	w.log.Info("wal file created", "file", name)
	return nil
}

// drain commits everything that is still queued (shutdown path).
func (w *Writer) drain() {
	for {
		if w.pending != nil {
			w.flushPending()
			continue
		}
		select {
		case j := <-w.jobs:
			if w.f == nil {
				w.resolve(j, ErrClosed)
				continue
			}
			w.commitFrom(j)
		default:
			return
		}
	}
}

func (w *Writer) flushPending() {
	if w.pending == nil {
		return
	}
	j := *w.pending
	w.pending = nil
	if w.f == nil {
		w.resolve(j, ErrClosed)
		return
	}
	w.commitFrom(j)
}

// finalize closes the active file for good.
func (w *Writer) finalize() {
	w.rotTimer.Stop()
	w.closeCurrent()
}

// failQueued answers every queued job with err (shutdown while degraded).
func (w *Writer) failQueued(err error) {
	w.dropPending(err)
	for {
		select {
		case j := <-w.jobs:
			w.resolve(j, err)
		default:
			return
		}
	}
}
