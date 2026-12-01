package spool

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gofrs/flock"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/backoff"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/deadletter"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/fsutil"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/walfile"
)

// ErrLocked is returned when another instance already owns the data directory.
var ErrLocked = errors.New("data directory is locked by another instance")

// Options tunes the spool's measurement and observability.
type Options struct {
	// MaxFailedBytes enables the startup requirement for a reliable initial
	// failed/ measurement when positive.
	MaxFailedBytes int64
	Metrics        *metrics.Metrics
}

// Spool ties the directories, the dispatcher and the instance lock together.
type Spool struct {
	Dirs Dirs
	Disp *Dispatcher

	log  *slog.Logger
	met  *metrics.Metrics
	lock *flock.Flock

	// rename moves a file between spool directories; tests inject
	// faults here. A data file is never replaced.
	rename             func(oldPath, newPath string) error
	syncDir            func(path string) error
	retryMin, retryMax time.Duration

	// handoff is the ordered list of closed files whose transition has been
	// registered but not confirmed. It is owned by retryHandoff.
	handoffMu   sync.Mutex
	handoff     []*handoffItem
	wake        chan struct{}
	stop        chan struct{}
	done        chan struct{}
	closeOnce   sync.Once
	releaseOnce sync.Once
	releaseErr  error

	recoverMu        sync.Mutex
	quarantineRetire sync.Map // filenames whose moves are durable; only marker retirement remains

	failed         *failedTracker
	failedStop     chan struct{}
	failedDone     chan struct{}
	failedStopOnce sync.Once
	failedDoneOnce sync.Once
	failedStarted  atomic.Bool
	maxFailed      int64
}

type handoffItem struct {
	name  string
	src   string
	dst   string
	size  int64
	phase int // 0 = move, 1 = sync directories
}

// Open creates the directories and takes the exclusive instance lock. A second
// instance on the same directory would otherwise move the first one's active
// file out from under it.
func Open(root string, log *slog.Logger) (*Spool, error) {
	return OpenWithOptions(root, log, Options{})
}

// OpenWithOptions is Open with explicit measurement and metrics options.
func OpenWithOptions(root string, log *slog.Logger, o Options) (*Spool, error) {
	return openWith(root, log, o, nil)
}

// openWith is Open with a hook that adjusts the spool before its background
// goroutines start. Tests use it to inject faults and shorten delays.
func openWith(root string, log *slog.Logger, o Options, configure func(*Spool)) (*Spool, error) {
	if log == nil {
		log = slog.Default()
	}
	if o.Metrics == nil {
		o.Metrics = metrics.New()
	}
	dirs := NewDirs(root)
	if err := dirs.Create(); err != nil {
		return nil, err
	}
	lock := flock.New(filepath.Join(root, "spool.lock"))
	ok, err := lock.TryLock()
	if err != nil {
		return nil, fmt.Errorf("lock %s: %w", root, err)
	}
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrLocked, root)
	}
	s := &Spool{
		Dirs: dirs, Disp: NewDispatcherWithMetrics(o.Metrics), log: log, met: o.Metrics, lock: lock,
		rename: func(oldPath, newPath string) error {
			return fsutil.RenameNoReplaceWithRetry(oldPath, newPath, 5)
		},
		syncDir:   fsutil.SyncDir,
		retryMin:  time.Second,
		retryMax:  30 * time.Second,
		maxFailed: o.MaxFailedBytes,

		wake:       make(chan struct{}, 1),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
		failedStop: make(chan struct{}),
		failedDone: make(chan struct{}),
	}
	s.failed = newFailedTracker(dirs.Failed, o.Metrics, log)
	if configure != nil {
		configure(s)
	}
	go s.retryHandoff()
	return s, nil
}

// FailedBytes is how much failed/ holds: dead letters and quarantined files.
func (s *Spool) FailedBytes() int64 { return s.failed.Bytes() }

// FailedSizeKnown reports whether the last measurement is recent enough to be
// used for admission.
func (s *Spool) FailedSizeKnown() bool { return s.failed.Known() }

// FailedStats returns one snapshot of the measurement.
func (s *Spool) FailedStats() metrics.FailedStats { return s.failed.Stats() }

// NoteFailedSize publishes an engine write before it reaches the next scan.
func (s *Spool) NoteFailedSize(path string, size int64) { s.failed.Note(path, size) }

// ReserveFailedSize marks a mutation in progress and returns its release
// function. The caller must call it with the observed size, or 0 when nothing
// was created.
func (s *Spool) ReserveFailedSize(path string, size int64) func(int64) {
	return s.failed.Reserve(path, size)
}

// BacklogBytes is everything that is on disk and not yet delivered: pending
// handoffs, queued, delayed and in-flight files. An active, unrotated WAL file
// is not part of the backlog.
func (s *Spool) BacklogBytes() int64 { return s.Disp.BacklogBytes() }

// BacklogFiles is the number of files not yet fully processed.
func (s *Spool) BacklogFiles() int { return s.Disp.BacklogFiles() }

// BacklogStats returns one consistent backlog snapshot.
func (s *Spool) BacklogStats() metrics.BacklogStats { return s.Disp.Snapshot() }

// oldestAge is how long the oldest indexed file has been waiting.
func (s *Spool) oldestAge() time.Duration {
	if oldest, ok := s.Disp.Oldest(); ok {
		return max(time.Since(oldest), 0)
	}
	return 0
}

// RefreshFailed forces a failed/ scan. It is used by recovery and tests; the
// periodic monitor calls the same code.
func (s *Spool) RefreshFailed() error { return s.failed.scan() }

// Ready hands a closed WAL file over to the workers. The file is registered as
// pending before any filesystem operation, so its bytes count even if the move
// cannot complete yet.
func (s *Spool) Ready(path string) {
	var size int64
	if info, err := os.Stat(path); err == nil {
		size = info.Size()
	} else {
		// The writer may have completed the rename already; find the size in
		// processing/ so a retry can still finish the transition.
		if info, derr := os.Stat(filepath.Join(s.Dirs.Processing, filepath.Base(path))); derr == nil {
			size = info.Size()
		}
	}
	s.ReadySized(path, size)
}

// Register records a closed WAL file in the backlog before its handoff is
// queued. It performs no filesystem operation.
func (s *Spool) Register(path string, size int64) bool {
	return s.Disp.RegisterPending(path, size, time.Time{})
}

// ReadySized is Ready with the size the writer already knows.
func (s *Spool) ReadySized(path string, size int64) {
	name := filepath.Base(path)
	_, knownBefore := s.Disp.State(path)
	if size <= 0 {
		if info, err := os.Stat(path); err == nil {
			size = info.Size()
		} else if info, err := os.Stat(filepath.Join(s.Dirs.Processing, name)); err == nil {
			size = info.Size()
		}
	}
	var mod time.Time
	if _, known := walfile.TimeOf(name); !known {
		if info, err := os.Stat(path); err == nil {
			mod = info.ModTime()
		} else if info, err := os.Stat(filepath.Join(s.Dirs.Processing, name)); err == nil {
			mod = info.ModTime()
		}
	}
	if !knownBefore {
		src, _, serr := statOutcome(path)
		dst, _, derr := statOutcome(filepath.Join(s.Dirs.Processing, name))
		if serr != nil || derr != nil {
			s.log.Error("cannot inspect rotated file", "file", name, "src_err", serr, "dst_err", derr)
		} else if !src && !dst {
			// A direct Ready for a file that never existed is not backlog.
			// If the writer had registered it, knownBefore would be true and
			// the disappearance is kept visible and retried instead.
			s.log.Error("rotated file is gone from both directories", "file", name)
			return
		}
	}
	if !s.Disp.RegisterPending(path, size, mod) {
		state, ok := s.Disp.State(path)
		if !ok {
			return
		}
		if state != statePending {
			// Already queued or in flight: a repeated Ready is harmless.
			return
		}
	}
	item := &handoffItem{name: name, src: path, dst: filepath.Join(s.Dirs.Processing, name), size: size}
	if err := s.advanceHandoff(item); err == nil {
		s.log.Info("file ready to process", "file", item.name, "bytes", item.size)
		return
	}
	s.enqueueHandoff(item)
}

func (s *Spool) enqueueHandoff(item *handoffItem) {
	s.handoffMu.Lock()
	for _, existing := range s.handoff {
		if existing.name == item.name {
			s.handoffMu.Unlock()
			return
		}
	}
	s.handoff = append(s.handoff, item)
	s.handoffMu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// retryHandoff completes registered transitions oldest first, with backoff.
func (s *Spool) retryHandoff() {
	defer close(s.done)
	delay := s.retryMin
	for {
		s.handoffMu.Lock()
		var head *handoffItem
		if len(s.handoff) > 0 {
			head = s.handoff[0]
		}
		s.handoffMu.Unlock()

		if head == nil {
			select {
			case <-s.stop:
				return
			case <-s.wake:
			}
			continue
		}
		err := s.advanceHandoff(head)
		if err == nil {
			s.log.Info("file ready to process", "file", head.name, "bytes", head.size)
			s.removeHandoff(head.name)
			delay = s.retryMin
			continue
		}
		delay = backoff.Next(delay, s.retryMax)
		s.log.Error("cannot complete handoff; keeping the file registered", "file", head.name, "err", err, "retry_in", delay)
		timer := time.NewTimer(delay)
		select {
		case <-s.stop:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *Spool) removeHandoff(name string) {
	s.handoffMu.Lock()
	defer s.handoffMu.Unlock()
	for i, item := range s.handoff {
		if item.name == name {
			copy(s.handoff[i:], s.handoff[i+1:])
			s.handoff[len(s.handoff)-1] = nil
			s.handoff = s.handoff[:len(s.handoff)-1]
			if len(s.handoff) == 0 {
				s.handoff = nil
			}
			return
		}
	}
}

func statOutcome(path string) (exists bool, size int64, err error) {
	info, err := os.Lstat(path)
	if err == nil {
		if !info.Mode().IsRegular() {
			return false, 0, fmt.Errorf("%s is not a regular file", path)
		}
		return true, info.Size(), nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, 0, nil
	}
	return false, 0, fmt.Errorf("stat %s: %w", path, err)
}

// advanceHandoff performs one idempotent step of a registered transition.
func (s *Spool) advanceHandoff(item *handoffItem) error {
	if item.phase == 0 {
		src, _, err := statOutcome(item.src)
		if err != nil {
			return err
		}
		dst, _, err := statOutcome(item.dst)
		if err != nil {
			return err
		}
		switch {
		case src && dst:
			return fmt.Errorf("both %s and %s exist; refusing to replace either", item.src, item.dst)
		case !src && !dst:
			return fmt.Errorf("file is gone from both %s and %s", item.src, item.dst)
		case src:
			if err := s.rename(item.src, item.dst); err != nil {
				return err
			}
		}
		item.phase = 1
	}
	if err := s.syncDirs(filepath.Dir(item.dst), filepath.Dir(item.src)); err != nil {
		return err
	}
	if !s.Disp.Queue(item.dst) {
		return fmt.Errorf("handoff registry lost %s", item.name)
	}
	return nil
}

// stranding is now represented by the dispatcher's pending state: the file
// remains registered, counted and visible until its transition completes.

// Quarantine moves a file (and its checkpoint) to failed/. It first publishes a
// durable marker and resumes from whichever names exist on a retry.
func (s *Spool) Quarantine(path string) error {
	name := filepath.Base(path)
	if !strings.HasSuffix(name, FileExt) || filepath.Clean(path) != filepath.Join(s.Dirs.Processing, name) {
		return fmt.Errorf("invalid quarantine source %s", path)
	}
	marker := filepath.Join(s.Dirs.Processing, name+".quarantine")
	if _, ok := s.quarantineRetire.Load(name); ok {
		return s.retireQuarantine(name, marker)
	}
	if err := s.ensureQuarantineMarker(marker, name); err != nil {
		return err
	}
	return s.resumeQuarantine(name, marker)
}

func (s *Spool) ensureQuarantineMarker(marker, name string) error {
	data, err := readQuarantineMarker(marker)
	if err == nil {
		found, err := parseQuarantineMarker(data)
		if err != nil {
			return err
		}
		if found != name {
			return fmt.Errorf("quarantine marker %s names %s, not %s", marker, found, name)
		}
		// The marker may have been published by an attempt whose directory
		// barrier failed. Confirm it before moving any data.
		if err := fsutil.SyncDir(filepath.Dir(marker)); err != nil {
			return fmt.Errorf("confirm quarantine marker %s: %w", marker, err)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, path := range []string{
		filepath.Join(s.Dirs.Failed, name),
		filepath.Join(s.Dirs.Failed, name+CheckpointExt),
	} {
		if exists, _, err := statOutcome(path); err != nil {
			return err
		} else if exists {
			return fmt.Errorf("quarantine destination %s already exists", path)
		}
	}
	if exists, _, err := statOutcome(filepath.Join(s.Dirs.Processing, name)); err != nil {
		return err
	} else if !exists {
		return fmt.Errorf("quarantine source %s is missing", name)
	}
	body := []byte(fmt.Sprintf("%s\n%s\n%s\n", quarantineHeader, name, quarantineChecksum(name)))
	return fsutil.PublishFile(marker, body, 0o600)
}

const maxQuarantineMarkerSize = 4 << 10

func readQuarantineMarker(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("quarantine marker %s is not a regular file", path)
	}
	if info.Size() > maxQuarantineMarkerSize {
		return nil, fmt.Errorf("quarantine marker %s is too large", path)
	}
	return os.ReadFile(path) //nolint:gosec // G304: path is a quarantine marker inside the spool directory
}

const quarantineHeader = "wal-ingestion-quarantine v1"

func quarantineChecksum(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:8])
}

func parseQuarantineMarker(data []byte) (string, error) {
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	if len(lines) != 3 || lines[0] != quarantineHeader {
		return "", fmt.Errorf("quarantine marker is malformed")
	}
	if lines[2] != quarantineChecksum(lines[1]) {
		return "", fmt.Errorf("quarantine marker checksum mismatch")
	}
	return lines[1], nil
}

// resumeQuarantine advances a quarantine from the names that exist and only
// removes the marker after both directories are confirmed.
func (s *Spool) resumeQuarantine(name, marker string) error {
	srcList := filepath.Join(s.Dirs.Processing, name)
	dstList := filepath.Join(s.Dirs.Failed, name)
	srcCkpt := srcList + CheckpointExt
	dstCkpt := dstList + CheckpointExt

	src, size, err := statOutcome(srcList)
	if err != nil {
		return err
	}
	dst, _, err := statOutcome(dstList)
	if err != nil {
		return err
	}
	switch {
	case src && dst:
		return fmt.Errorf("quarantine collision: both %s and %s exist", srcList, dstList)
	case src:
		release := s.failed.Reserve(dstList, size)
		if err := s.rename(srcList, dstList); err != nil {
			release(-1) // keep the conservative reservation until a scan
			return err
		}
		release(size)
	case !dst:
		return fmt.Errorf("quarantine source %s is missing and no failed/ copy exists", srcList)
	}
	if err := s.syncDirs(s.Dirs.Failed, s.Dirs.Processing); err != nil {
		return err
	}

	csrc, csize, err := statOutcome(srcCkpt)
	if err != nil {
		return err
	}
	cdst, _, err := statOutcome(dstCkpt)
	if err != nil {
		return err
	}
	switch {
	case csrc && cdst:
		return fmt.Errorf("quarantine collision: both %s and %s exist", srcCkpt, dstCkpt)
	case csrc:
		release := s.failed.Reserve(dstCkpt, csize)
		if err := s.rename(srcCkpt, dstCkpt); err != nil {
			release(-1)
			return err
		}
		release(csize)
	}
	if err := s.syncDirs(s.Dirs.Failed, s.Dirs.Processing); err != nil {
		return err
	}
	s.quarantineRetire.Store(name, struct{}{})
	return s.retireQuarantine(name, marker)
}

func (s *Spool) retireQuarantine(name, marker string) error {
	if err := fsutil.RemoveDurable(marker); err != nil {
		return err
	}
	s.quarantineRetire.Delete(name)
	s.Disp.Done(filepath.Join(s.Dirs.Processing, name))
	return nil
}

// Close stops the background transitions and releases the instance lock. Files
// still pending stay where they are; the next Recover adopts them. It is
// idempotent and safe to call from a shutdown finalizer.
func (s *Spool) Close() error {
	s.closeOnce.Do(func() { close(s.stop) })
	<-s.done
	// The failed monitor may not have started when recovery failed early.
	s.failedStopOnce.Do(func() { close(s.failedStop) })
	if !s.failedStarted.Load() {
		s.failedDoneOnce.Do(func() { close(s.failedDone) })
	}
	<-s.failedDone
	s.Disp.Close()
	s.releaseOnce.Do(func() { s.releaseErr = s.lock.Unlock() })
	return s.releaseErr
}

// Recover brings the spool to a consistent state after a start or a crash. It
// runs sequentially and before the WAL opens its active file, so no file can be
// queued twice and no live file can be taken by mistake.
func (s *Spool) Recover() error {
	s.recoverMu.Lock()
	defer s.recoverMu.Unlock()
	// Confirm namespace changes left visible by an earlier failed barrier
	// before deleting any checkpoint or resuming a partial transition.
	if err := s.syncDirs(s.Dirs.Failed, s.Dirs.Processing, s.Dirs.Ingestions); err != nil {
		return err
	}
	if err := s.sweepQuarantines(); err != nil {
		return err
	}
	if err := s.sweepBadJournals(); err != nil {
		return err
	}
	if err := s.sweepProcessing(); err != nil {
		return err
	}
	if err := s.adoptIngestions(); err != nil {
		return err
	}
	if err := s.syncDirs(s.Dirs.Processing, s.Dirs.Ingestions); err != nil {
		return err
	}
	if err := s.enqueueProcessing(); err != nil {
		return err
	}
	if !s.failedStarted.Load() {
		if err := s.failed.initial(s.maxFailed); err != nil {
			return err
		}
		s.failedStarted.Store(true)
		go s.failed.loop(s.failedStop, s.failedDone, &s.failedDoneOnce)
	}
	return nil
}

func (s *Spool) sweepQuarantines() error {
	entries, err := os.ReadDir(s.Dirs.Processing)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".quarantine") {
			continue
		}
		path := filepath.Join(s.Dirs.Processing, e.Name())
		data, err := readQuarantineMarker(path)
		if err != nil {
			return err
		}
		name, err := parseQuarantineMarker(data)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if !strings.HasSuffix(name, FileExt) || name+".quarantine" != e.Name() {
			return fmt.Errorf("quarantine marker %s names an unexpected file %q", path, name)
		}
		if err := s.resumeQuarantine(name, path); err != nil {
			return fmt.Errorf("resume quarantine of %s: %w", name, err)
		}
	}
	return nil
}

func isTempName(name string) bool {
	isSequence := func(s string) bool {
		return s != "" && strings.Trim(s, "0123456789") == ""
	}
	for _, prefix := range []string{".tmp-", ".wal-"} {
		if suffix, ok := strings.CutPrefix(name, prefix); ok && isSequence(suffix) {
			return true
		}
	}
	const retired = ".retired-"
	i := strings.LastIndex(name, retired)
	return i > 0 && isSequence(name[i+len(retired):])
}

func (s *Spool) sweepBadJournals() error {
	entries, err := os.ReadDir(s.Dirs.Failed)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if isTempName(e.Name()) {
			if _, _, err := statOutcome(filepath.Join(s.Dirs.Failed, e.Name())); err != nil {
				return err
			}
			if err := fsutil.RemoveDurable(filepath.Join(s.Dirs.Failed, e.Name())); err != nil {
				return err
			}
			continue
		}
		if !strings.HasSuffix(e.Name(), FileExt+BadExt+deadletter.TxnExt) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s is not a regular file", filepath.Join(s.Dirs.Failed, e.Name()))
		}
		bad := filepath.Join(s.Dirs.Failed, strings.TrimSuffix(e.Name(), deadletter.TxnExt))
		name := strings.TrimSuffix(filepath.Base(bad), BadExt)
		listExists := false
		for _, dir := range []string{s.Dirs.Processing, s.Dirs.Ingestions, s.Dirs.Failed} {
			if ok, _, err := statOutcome(filepath.Join(dir, name)); err != nil {
				return err
			} else if ok {
				listExists = true
			}
		}
		if err := deadletter.Resolve(bad, listExists); err != nil {
			return fmt.Errorf("resolve dead-letter journal %s: %w", e.Name(), err)
		}
	}
	return nil
}

func (s *Spool) sweepProcessing() error {
	entries, err := os.ReadDir(s.Dirs.Processing)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() && !isTempName(e.Name()) && !strings.HasSuffix(e.Name(), FileExt) &&
			!strings.HasSuffix(e.Name(), GCExt) && !strings.HasSuffix(e.Name(), CheckpointExt) &&
			!strings.HasSuffix(e.Name(), ".done") && !strings.HasSuffix(e.Name(), ".delete") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s is not a regular file", filepath.Join(s.Dirs.Processing, e.Name()))
		}
		name := e.Name()
		path := filepath.Join(s.Dirs.Processing, name)
		if isTempName(name) {
			if err := fsutil.RemoveDurable(path); err != nil {
				return err
			}
			continue
		}
		switch {
		case strings.HasSuffix(name, ".quarantine"):
			continue // handled before anything is removed
		case strings.HasSuffix(name, ".done.delete"):
			// Previous engine version: the list was already removed and only
			// the .done checkpoint removal is pending. Never delete a .list
			// from this marker; if it is still there, preserve everything.
			ckpt := strings.TrimSuffix(name, ".delete")
			list := strings.TrimSuffix(ckpt, ".done")
			if ok, _, err := statOutcome(filepath.Join(s.Dirs.Processing, list)); err != nil {
				return err
			} else if ok {
				return fmt.Errorf("legacy checkpoint marker %s still has %s; refusing to discard either", path, list)
			}
			if err := fsutil.RemoveDurable(filepath.Join(s.Dirs.Processing, ckpt)); err != nil {
				return fmt.Errorf("remove legacy checkpoint before retiring marker: %w", err)
			}
			if err := fsutil.RemoveDurable(path); err != nil {
				return fmt.Errorf("retire legacy marker %s: %w", path, err)
			}
		case strings.HasSuffix(name, ".delete"):
			// Marker of the previous engine version: its data file was fully
			// processed. Remove the data first; the marker is the proof.
			base := strings.TrimSuffix(name, ".delete")
			if gcExists, _, err := statOutcome(filepath.Join(s.Dirs.Processing, base+".gc")); err != nil {
				return err
			} else if gcExists {
				return fmt.Errorf("legacy marker %s conflicts with a cleanup name", path)
			}
			for _, p := range []string{
				filepath.Join(s.Dirs.Processing, base),
				filepath.Join(s.Dirs.Processing, base+".done"),
				filepath.Join(s.Dirs.Processing, base+CheckpointExt),
			} {
				if _, _, err := statOutcome(p); err != nil {
					return err
				}
				if err := fsutil.RemoveDurable(p); err != nil {
					return fmt.Errorf("remove %s before retiring legacy marker: %w", p, err)
				}
			}
			if err := fsutil.RemoveDurable(path); err != nil {
				return fmt.Errorf("retire legacy marker %s: %w", path, err)
			}
		case strings.HasSuffix(name, GCExt):
			list := strings.TrimSuffix(path, GCExt) + FileExt
			if ok, _, err := statOutcome(list); err != nil {
				return err
			} else if ok {
				return fmt.Errorf("both %s and its cleanup name exist; refusing to discard either", list)
			}
			if err := fsutil.RemoveDurable(path); err != nil {
				return err
			}
			for _, p := range []string{list + CheckpointExt, list + ".done"} {
				if err := fsutil.RemoveDurable(p); err != nil {
					return err
				}
			}
		case strings.HasSuffix(name, CheckpointExt), strings.HasSuffix(name, ".done"):
			data := strings.TrimSuffix(strings.TrimSuffix(path, CheckpointExt), ".done")
			exists, _, err := statOutcome(data)
			if err != nil {
				return err
			}
			if !exists {
				if gcExists, _, err := statOutcome(data + ".gc"); err != nil {
					return err
				} else if gcExists {
					continue // the cleanup phase owns this checkpoint
				}
				s.log.Info("removing orphan checkpoint", "file", name)
				if err := fsutil.RemoveDurable(path); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s *Spool) adoptIngestions() error {
	entries, err := os.ReadDir(s.Dirs.Ingestions)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if isTempName(e.Name()) {
			if _, _, err := statOutcome(filepath.Join(s.Dirs.Ingestions, e.Name())); err != nil {
				return err
			}
			if err := fsutil.RemoveDurable(filepath.Join(s.Dirs.Ingestions, e.Name())); err != nil {
				return err
			}
			continue
		}
		if !strings.HasSuffix(e.Name(), FileExt) {
			continue
		}
		src := filepath.Join(s.Dirs.Ingestions, e.Name())
		info, err := e.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				s.log.Warn("ingestion file vanished during recovery", "file", e.Name())
				known := false
				for _, p := range []string{
					filepath.Join(s.Dirs.Processing, e.Name()),
					filepath.Join(s.Dirs.Failed, e.Name()),
					filepath.Join(s.Dirs.Processing, e.Name()+".gc"),
				} {
					if ok, _, serr := statOutcome(p); serr != nil {
						return serr
					} else if ok {
						known = true
					}
				}
				if !known {
					return fmt.Errorf("ingestion file %s vanished without a recoverable copy", e.Name())
				}
				continue
			}
			return fmt.Errorf("stat %s: %w", src, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s is not a regular file", src)
		}
		if info.Size() == 0 {
			if err := fsutil.RemoveDurable(src); err != nil {
				return err
			}
			if err := fsutil.RemoveDurable(src + CheckpointExt); err != nil {
				return err
			}
			continue
		}
		dst := filepath.Join(s.Dirs.Processing, e.Name())
		if ok, _, err := statOutcome(dst); err != nil {
			return err
		} else if ok {
			return fmt.Errorf("both %s and %s exist; refusing to replace either", src, dst)
		}
		if err := s.rename(src, dst); err != nil {
			return fmt.Errorf("adopt %s: %w", e.Name(), err)
		}
	}
	return nil
}

func (s *Spool) enqueueProcessing() error {
	entries, err := os.ReadDir(s.Dirs.Processing)
	if err != nil {
		return err
	}
	type candidate struct {
		name  string
		path  string
		size  int64
		date  time.Time
		known bool
	}
	var files []candidate
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), FileExt) {
			continue
		}
		if isTempName(e.Name()) {
			continue
		}
		path := filepath.Join(s.Dirs.Processing, e.Name())
		info, err := e.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				s.log.Warn("processing file vanished during recovery", "file", e.Name())
				known := false
				for _, p := range []string{
					filepath.Join(s.Dirs.Failed, e.Name()),
					filepath.Join(s.Dirs.Processing, e.Name()+".gc"),
				} {
					if ok, _, serr := statOutcome(p); serr != nil {
						return serr
					} else if ok {
						known = true
					}
				}
				if !known {
					return fmt.Errorf("processing file %s vanished without a recoverable copy", e.Name())
				}
				continue
			}
			return fmt.Errorf("stat %s: %w", path, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s is not a regular file", path)
		}
		if info.Size() == 0 {
			hasCheckpoint, _, err := statOutcome(path + CheckpointExt)
			if err != nil {
				return err
			}
			if !hasCheckpoint {
				if err := fsutil.RemoveDurable(path); err != nil {
					return err
				}
				if err := fsutil.RemoveDurable(path + ".done"); err != nil {
					return err
				}
				continue
			}
			// A checkpoint may claim progress beyond EOF. Let the processor
			// read it and preserve the file if the two are inconsistent.
		}
		date, known := walfile.TimeOf(e.Name())
		if !known {
			date = info.ModTime()
			known = !date.IsZero()
		}
		files = append(files, candidate{name: e.Name(), path: path, size: info.Size(), date: date, known: known})
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].known != files[j].known {
			return files[i].known
		}
		if files[i].known && !files[i].date.Equal(files[j].date) {
			return files[i].date.Before(files[j].date)
		}
		return files[i].name < files[j].name
	})
	for _, f := range files {
		if s.Disp.AddWithDate(f.path, f.size, f.date) {
			s.log.Info("recovered file", "file", f.name, "bytes", f.size)
		}
	}
	return nil
}

// syncDirs makes the entry changes of the given directories durable.
func (s *Spool) syncDirs(dirs ...string) error {
	seen := map[string]struct{}{}
	for _, dir := range dirs {
		if _, ok := seen[dir]; ok {
			continue
		}
		seen[dir] = struct{}{}
		if err := s.syncDir(dir); err != nil {
			return fmt.Errorf("sync directory %s: %w", dir, err)
		}
	}
	return nil
}
