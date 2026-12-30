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
	size    int64
	since   time.Time // when it got its first message
	hasDate bool
	state   fileState
	index   int // position in the oldest heap, -1 when absent
}

type dateHeap []*fileEntry

func (h dateHeap) Len() int { return len(h) }
func (h dateHeap) Less(i, j int) bool {
	if h[i].since.Equal(h[j].since) {
		return h[i].name < h[j].name
	}
	return h[i].since.Before(h[j].since)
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
// keeps the backlog in O(log N) or O(1), without disk I/O.
type Dispatcher struct {
	mu     sync.Mutex
	cond   *sync.Cond
	queue  []string
	known  map[string]*fileEntry
	oldest dateHeap
	timers map[string]*time.Timer
	closed bool

	bytes        atomic.Int64 // of every known file; read without the lock
	pending      int64        // files whose move to processing/ is not confirmed
	pendingBytes int64
	unknown      int64 // files out of the oldest index
}

// NewDispatcher creates an empty dispatcher.
func NewDispatcher() *Dispatcher {
	d := &Dispatcher{known: map[string]*fileEntry{}, timers: map[string]*time.Timer{}}
	d.cond = sync.NewCond(&d.mu)
	return d
}

// RegisterPending records a closed file before any filesystem operation. since
// is when it got its first message. If that is not known (zero), the date in its
// name stands in for it: when the file was opened, never later. Without either
// the file is in the backlog but out of the oldest index.
func (d *Dispatcher) RegisterPending(path string, size int64, since time.Time) bool {
	name := filepath.Base(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return false
	}
	if _, dup := d.known[name]; dup {
		return false
	}
	if since.IsZero() {
		since, _ = walfile.TimeOf(name)
	}
	e := &fileEntry{name: name, size: size, since: since, hasDate: !since.IsZero(), state: statePending, index: -1}
	d.known[name] = e
	d.bytes.Add(size)
	d.pending++
	d.pendingBytes += size
	if e.hasDate {
		heap.Push(&d.oldest, e)
	} else {
		d.unknown++
	}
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
	if e.state == stateQueued || e.state == stateInflight {
		return true
	}
	if e.state == statePending {
		d.pending--
		d.pendingBytes -= e.size
	}
	if t := d.timers[name]; t != nil {
		t.Stop()
		delete(d.timers, name)
	}
	e.state = stateQueued
	d.queue = append(d.queue, path)
	d.cond.Signal()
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

// Add registers and queues, in one step, a file that got its first message at
// since. It reports false when the file is already known (a duplicate must not
// be queued twice).
func (d *Dispatcher) Add(path string, size int64, since time.Time) bool {
	if !d.RegisterPending(path, size, since) {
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
	d.bytes.Add(-e.size)
	if t := d.timers[name]; t != nil {
		t.Stop()
		delete(d.timers, name)
	}
	if e.state == statePending {
		d.pending--
		d.pendingBytes -= e.size
	}
	if e.index >= 0 {
		heap.Remove(&d.oldest, e.index)
	}
	if !e.hasDate {
		d.unknown--
	}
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

// Snapshot returns one consistent set of backlog values. Files without a
// verifiable date are counted, but the age of the oldest leaves them out.
func (d *Dispatcher) Snapshot() metrics.BacklogStats {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := metrics.BacklogStats{
		Files:               int64(len(d.known)),
		Bytes:               d.bytes.Load(),
		HandoffPending:      d.pending,
		HandoffPendingBytes: d.pendingBytes,
		UnknownTimeFiles:    d.unknown,
	}
	if len(d.oldest) > 0 {
		s.OldestSeconds = max(time.Since(d.oldest[0].since).Seconds(), 0)
	}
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
