package spool

import (
	"container/heap"
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/walfile"
)

type fileState uint8

const (
	statePending fileState = iota
	stateQueued
	stateDelayed
	stateInflight
)

// fileEntry is one closed WAL file tracked from handoff to cleanup. Its
// identity is the original base name; that never changes when the file moves.
type fileEntry struct {
	name    string
	path    string
	size    int64
	created time.Time
	hasDate bool
	state   fileState
	index   int // position in the oldest heap, -1 when absent
}

type dateHeap []*fileEntry

func (h dateHeap) Len() int { return len(h) }
func (h dateHeap) Less(i, j int) bool {
	if h[i].created.Equal(h[j].created) {
		return h[i].name < h[j].name
	}
	return h[i].created.Before(h[j].created)
}
func (h dateHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *dateHeap) Push(x any) {
	e := x.(*fileEntry)
	e.index = len(*h)
	*h = append(*h, e)
}
func (h *dateHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.index = -1
	*h = old[:n-1]
	return e
}

// Dispatcher is a FIFO of files waiting for a worker plus the single backlog
// registry of the spool. It never blocks producers, rejects duplicates and
// updates the backlog counters in O(log N) or O(1), without disk I/O.
type Dispatcher struct {
	mu     sync.Mutex
	cond   *sync.Cond
	queue  []string
	known  map[string]*fileEntry
	oldest dateHeap
	timers map[string]*time.Timer
	closed bool
	met    *metrics.Metrics

	files        atomic.Int64
	bytes        atomic.Int64
	pending      atomic.Int64
	pendingBytes atomic.Int64
	unknown      atomic.Int64
}

// NewDispatcher creates an empty dispatcher with a private metrics set.
func NewDispatcher() *Dispatcher { return NewDispatcherWithMetrics(nil) }

// NewDispatcherWithMetrics creates an empty dispatcher that publishes into met.
func NewDispatcherWithMetrics(met *metrics.Metrics) *Dispatcher {
	if met == nil {
		met = metrics.New()
	}
	d := &Dispatcher{known: map[string]*fileEntry{}, timers: map[string]*time.Timer{}, met: met}
	d.cond = sync.NewCond(&d.mu)
	heap.Init(&d.oldest)
	return d
}

// RegisterPending records a closed file before any filesystem operation. date
// is the stat mtime when the name does not encode one; a zero date leaves the
// file in the backlog but out of the oldest index.
func (d *Dispatcher) RegisterPending(path string, size int64, date time.Time) bool {
	name := filepath.Base(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return false
	}
	if _, dup := d.known[name]; dup {
		return false
	}
	e := &fileEntry{name: name, path: path, size: size, state: statePending, index: -1}
	if t, ok := walfile.TimeOf(name); ok {
		e.created, e.hasDate = t, true
	} else if !date.IsZero() {
		e.created, e.hasDate = date, true
	}
	d.known[name] = e
	d.files.Add(1)
	d.bytes.Add(size)
	d.pending.Add(1)
	d.pendingBytes.Add(size)
	if e.hasDate {
		heap.Push(&d.oldest, e)
	} else {
		d.unknown.Add(1)
	}
	d.publishLocked()
	return true
}

// Queue moves a registered pending file to the FIFO. It reports false when the
// file is unknown; queueing an already queued or in-flight file is a no-op.
func (d *Dispatcher) Queue(path string) bool {
	name := filepath.Base(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return false
	}
	e, ok := d.known[name]
	if !ok {
		return false
	}
	e.path = path
	if e.state == stateQueued || e.state == stateInflight {
		return true
	}
	if e.state == statePending {
		d.pending.Add(-1)
		d.pendingBytes.Add(-e.size)
	}
	if t := d.timers[name]; t != nil {
		t.Stop()
		delete(d.timers, name)
	}
	e.state = stateQueued
	d.queue = append(d.queue, path)
	d.cond.Signal()
	d.publishLocked()
	return true
}

// State reports the registry state of a file.
func (d *Dispatcher) State(path string) (fileState, bool) {
	name := filepath.Base(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.known[name]
	if !ok {
		return 0, false
	}
	return e.state, true
}

// Add registers and queues a file in one step. It reports false when the file
// is already known (a duplicate must not be queued twice).
func (d *Dispatcher) Add(path string, size int64) bool {
	return d.AddWithDate(path, size, time.Time{})
}

// AddWithDate is Add with an explicit fallback date for unrecognized names.
func (d *Dispatcher) AddWithDate(path string, size int64, date time.Time) bool {
	if !d.RegisterPending(path, size, date) {
		return false
	}
	return d.Queue(path)
}

// Next blocks until a file is available or ctx is cancelled / the dispatcher closed.
func (d *Dispatcher) Next(ctx context.Context) (string, bool) {
	stop := context.AfterFunc(ctx, func() {
		d.mu.Lock()
		d.cond.Broadcast()
		d.mu.Unlock()
	})
	defer stop()

	d.mu.Lock()
	defer d.mu.Unlock()
	for len(d.queue) == 0 {
		if d.closed || ctx.Err() != nil {
			return "", false
		}
		d.cond.Wait()
	}
	if ctx.Err() != nil {
		return "", false
	}
	path := d.queue[0]
	d.queue[0] = ""
	d.queue = d.queue[1:]
	if len(d.queue) == 0 {
		d.queue = nil
	}
	if e, ok := d.known[filepath.Base(path)]; ok {
		e.state = stateInflight
		e.path = path
	}
	return path, true
}

// Done removes a file once and for all: it leaves the backlog.
func (d *Dispatcher) Done(path string) {
	name := filepath.Base(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.known[name]
	if !ok {
		return
	}
	delete(d.known, name)
	d.files.Add(-1)
	d.bytes.Add(-e.size)
	if t := d.timers[name]; t != nil {
		t.Stop()
		delete(d.timers, name)
	}
	if e.state == statePending {
		d.pending.Add(-1)
		d.pendingBytes.Add(-e.size)
	}
	if e.index >= 0 {
		heap.Remove(&d.oldest, e.index)
	}
	if !e.hasDate {
		d.unknown.Add(-1)
	}
	d.publishLocked()
}

// Requeue puts an in-flight file back after delay. The file stays in the
// backlog meanwhile and keeps its original date and size.
func (d *Dispatcher) Requeue(path string, delay time.Duration) {
	name := filepath.Base(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return
	}
	e, ok := d.known[name]
	if !ok {
		return
	}
	e.state = stateDelayed
	if old := d.timers[name]; old != nil {
		old.Stop()
		delete(d.timers, name)
	}
	var t *time.Timer
	t = time.AfterFunc(delay, func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.timers[name] != t {
			return
		}
		delete(d.timers, name)
		if d.closed {
			return
		}
		cur, ok := d.known[name]
		if !ok || cur.state != stateDelayed {
			return
		}
		cur.state = stateQueued
		d.queue = append(d.queue, path)
		d.cond.Signal()
	})
	d.timers[name] = t
}

// BacklogBytes is the total size of files not yet fully processed. It is
// called on every request, so it does not take the lock.
func (d *Dispatcher) BacklogBytes() int64 { return d.bytes.Load() }

// BacklogFiles is the number of files not yet fully processed.
func (d *Dispatcher) BacklogFiles() int { return int(d.files.Load()) }

// Oldest returns the creation time of the oldest file not yet fully
// processed. Files without a verifiable date are counted but not indexed.
func (d *Dispatcher) Oldest() (time.Time, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.oldest) == 0 {
		return time.Time{}, false
	}
	return d.oldest[0].created, true
}

// Snapshot returns one consistent set of backlog values.
func (d *Dispatcher) Snapshot() metrics.BacklogStats {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := metrics.BacklogStats{
		Files:               d.files.Load(),
		Bytes:               d.bytes.Load(),
		HandoffPending:      d.pending.Load(),
		HandoffPendingBytes: d.pendingBytes.Load(),
		UnknownTimeFiles:    d.unknown.Load(),
	}
	if len(d.oldest) > 0 {
		s.OldestSeconds = max(time.Since(d.oldest[0].created).Seconds(), 0)
	}
	d.met.SetBacklog(s)
	return s
}

// Close wakes all waiters and drops pending retries. Files stay on disk in
// processing/ and are picked up again by the next Recover.
func (d *Dispatcher) Close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	for name, t := range d.timers {
		t.Stop()
		delete(d.timers, name)
	}
	d.cond.Broadcast()
}

// publishLocked mirrors the counters into the metrics. Callers hold d.mu.
func (d *Dispatcher) publishLocked() {
	s := metrics.BacklogStats{
		Files:               d.files.Load(),
		Bytes:               d.bytes.Load(),
		HandoffPending:      d.pending.Load(),
		HandoffPendingBytes: d.pendingBytes.Load(),
		UnknownTimeFiles:    d.unknown.Load(),
	}
	if len(d.oldest) > 0 {
		s.OldestSeconds = max(time.Since(d.oldest[0].created).Seconds(), 0)
	}
	d.met.SetBacklog(s)
}
