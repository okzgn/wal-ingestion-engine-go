package spool

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
)

// failedStale is how long the dead-letter size may remain unverified while a
// limit is active before admission must report it as unknown.
const failedStale = 15 * time.Second

// failedTracker measures failed/ off the request path. Engine writes publish a
// conservative local value immediately; the periodic scan reconciles external
// additions and deletions without letting a partial scan replace a good one.
//
// Reads (admission, readiness, /debug/vars) only load an atomic snapshot.
type failedTracker struct {
	dir   string
	every time.Duration
	log   *slog.Logger
	now   func() time.Time

	scanMu    sync.Mutex
	mu        sync.Mutex
	total     int64
	scanned   map[string]int64 // per-path size from the last complete scan
	overrides map[string]int64 // current size of a path changed by the engine
	active    map[string]int   // mutations in progress
	version   map[string]uint64
	seq       uint64
	lastGood  time.Time

	snap atomic.Pointer[metrics.FailedStats]
}

func newFailedTracker(dir string, log *slog.Logger) *failedTracker {
	return &failedTracker{
		dir: dir, every: 5 * time.Second, log: log, now: time.Now,
		scanned: map[string]int64{}, overrides: map[string]int64{},
		active: map[string]int{}, version: map[string]uint64{},
	}
}

// scan measures the directory. Entries that vanish between ReadDir and Info are
// counted as absent; any other error aborts the scan and keeps the last good
// snapshot.
func (f *failedTracker) scan() error {
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.mu.Lock()
	scanSeq := f.seq
	activeAtStart := maps.Clone(f.active)
	f.mu.Unlock()

	entries, err := os.ReadDir(f.dir)
	if err != nil {
		return fmt.Errorf("read %s: %w", f.dir, err)
	}
	sizes := make(map[string]int64, len(entries))
	var total int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("stat %s: %w", filepath.Join(f.dir, e.Name()), err)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		path := filepath.Join(f.dir, e.Name())
		sizes[path] = info.Size()
		total += info.Size()
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.total = total
	f.scanned = sizes
	for path := range f.overrides {
		if activeAtStart[path] > 0 || f.version[path] > scanSeq {
			// A mutation was in progress when the scan started or changed
			// while it ran; the scan may have read a partial file. Keep the
			// engine's value until the next full scan.
			f.total += f.overrides[path] - f.scanned[path]
			continue
		}
		delete(f.overrides, path)
		delete(f.version, path)
	}
	f.lastGood = f.now()
	f.publishLocked()
	return nil
}

// initial performs the first measurement. With an active limit an unusable
// result aborts startup instead of admitting traffic against an unknown value.
func (f *failedTracker) initial(limit int64) error {
	if err := f.scan(); err != nil {
		if limit > 0 {
			return fmt.Errorf("measure failed/ before serving: %w", err)
		}
		f.log.Warn("cannot measure failed/; the limit is disabled", "err", err)
	}
	return nil
}

func (f *failedTracker) loop(stop <-chan struct{}, done chan struct{}, doneOnce *sync.Once) {
	defer doneOnce.Do(func() { close(done) })
	t := time.NewTicker(f.every)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			if err := f.scan(); err != nil {
				f.log.Warn("failed/ measurement failed; keeping the last complete value", "err", err)
			}
		}
	}
}

func (f *failedTracker) setOverrideLocked(path string, size int64) {
	if size < 0 {
		size = 0
	}
	previous, ok := f.overrides[path]
	if !ok {
		previous = f.scanned[path]
	}
	f.total += size - previous
	f.overrides[path] = size
	f.seq++
	f.version[path] = f.seq
	f.publishLocked()
}

// Reserve publishes a conservative size for a mutation in progress and returns
// its release function. The release publishes the observed size (or 0 when the
// mutation created nothing) and ends the active phase. It is idempotent even if
// the caller releases twice.
func (f *failedTracker) Reserve(path string, size int64) func(observed int64) {
	if size < 0 {
		size = 0
	}
	f.mu.Lock()
	f.active[path]++
	previous, ok := f.overrides[path]
	if !ok {
		previous = f.scanned[path]
	}
	f.setOverrideLocked(path, max(size, previous))
	f.mu.Unlock()

	var once sync.Once
	return func(observed int64) {
		once.Do(func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			if observed >= 0 {
				f.setOverrideLocked(path, observed)
			}
			if n := f.active[path]; n > 1 {
				f.active[path] = n - 1
			} else {
				delete(f.active, path)
			}
		})
	}
}

// Note publishes the size of a file as the engine writes it.
func (f *failedTracker) Note(path string, size int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setOverrideLocked(path, size)
}

// Stats returns the last snapshot. Its size is unknown until the first complete
// scan, and again once no scan has succeeded for failedStale.
func (f *failedTracker) Stats() metrics.FailedStats {
	s := f.snap.Load()
	if s == nil {
		return metrics.FailedStats{}
	}
	out := *s
	if out.At.IsZero() || f.now().Sub(out.At) > failedStale {
		out.Known = false
	}
	return out
}

// publishLocked publishes the running total. Callers hold f.mu.
func (f *failedTracker) publishLocked() {
	f.snap.Store(&metrics.FailedStats{Bytes: max(f.total, 0), Known: !f.lastGood.IsZero(), At: f.lastGood})
}
