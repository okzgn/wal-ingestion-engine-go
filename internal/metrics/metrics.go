// Package metrics holds one engine instance's counters. A Metrics is created
// per process and injected into the server, WAL, spool, pipeline and admin
// endpoints; it never registers anything in the global expvar registry, so two
// engine instances in one test process cannot overwrite each other's values.
package metrics

import (
	"expvar"
	"time"
)

// BacklogStats is one consistent snapshot of the spool backlog.
type BacklogStats struct {
	Files               int64
	Bytes               int64
	HandoffPending      int64
	HandoffPendingBytes int64
	OldestSeconds       float64
	UnknownTimeFiles    int64
}

// FailedStats is one snapshot of the failed/ measurement.
type FailedStats struct {
	Bytes int64
	Known bool
	At    time.Time
}

// Metrics is the set of engine series of one instance.
type Metrics struct {
	Accepted expvar.Int
	Rejected expvar.Map

	AckLatencyMicros expvar.Int
	AckCount         expvar.Int
	HTTPAckOK        expvar.Int

	FsyncMicros   expvar.Int
	FsyncCount    expvar.Int
	BatchMessages expvar.Int
	BatchCount    expvar.Int
	FilesRotated  expvar.Int
	Degraded      expvar.Int

	BacklogFiles            expvar.Int
	BacklogBytes            expvar.Int
	HandoffPending          expvar.Int
	HandoffPendingBytes     expvar.Int
	BacklogUnknownTimeFiles expvar.Int
	BacklogOldestSeconds    expvar.Float
	FailedBytes             expvar.Int
	FailedSizeKnown         expvar.Int

	Delivered    expvar.Int
	Retried      expvar.Int
	DeadLettered expvar.Int

	FilesPostponed expvar.Int
	StalledLines   expvar.Int
	GivenUp        expvar.Int
	// GivenUpEvidence labels the evidence that allowed a give-up: delivery
	// or probe. GiveUpWithoutEvidence counts rounds that ended with no safe
	// decision.
	GivenUpEvidence       expvar.Map
	GiveUpWithoutEvidence expvar.Int

	BodyReservedBytes expvar.Int
}

// New returns an empty set of counters.
func New() *Metrics {
	m := &Metrics{}
	m.Rejected.Init()
	m.GivenUpEvidence.Init()
	return m
}

// Reject records a rejected request.
func (m *Metrics) Reject(reason string) { m.Rejected.Add(reason, 1) }

// SetBacklog publishes one consistent backlog snapshot.
func (m *Metrics) SetBacklog(s BacklogStats) {
	m.BacklogFiles.Set(s.Files)
	m.BacklogBytes.Set(s.Bytes)
	m.HandoffPending.Set(s.HandoffPending)
	m.HandoffPendingBytes.Set(s.HandoffPendingBytes)
	m.BacklogUnknownTimeFiles.Set(s.UnknownTimeFiles)
	m.BacklogOldestSeconds.Set(s.OldestSeconds)
}

// SetFailed publishes one failed/ snapshot.
func (m *Metrics) SetFailed(s FailedStats) {
	m.FailedBytes.Set(s.Bytes)
	if s.Known {
		m.FailedSizeKnown.Set(1)
	} else {
		m.FailedSizeKnown.Set(0)
	}
}

// Snapshot returns every series of this instance in a stable order.
func (m *Metrics) Snapshot() []expvar.KeyValue {
	pairs := []struct {
		name string
		val  expvar.Var
	}{
		{"accepted", &m.Accepted},
		{"rejected", &m.Rejected},
		{"ack_latency_us_sum", &m.AckLatencyMicros},
		{"ack_count", &m.AckCount},
		{"http_ack_ok", &m.HTTPAckOK},
		{"fsync_us_sum", &m.FsyncMicros},
		{"fsync_count", &m.FsyncCount},
		{"batch_messages_sum", &m.BatchMessages},
		{"batch_count", &m.BatchCount},
		{"files_rotated", &m.FilesRotated},
		{"degraded", &m.Degraded},
		{"backlog_files", &m.BacklogFiles},
		{"backlog_bytes", &m.BacklogBytes},
		{"handoff_pending", &m.HandoffPending},
		{"handoff_pending_bytes", &m.HandoffPendingBytes},
		{"backlog_unknown_time_files", &m.BacklogUnknownTimeFiles},
		{"backlog_oldest_seconds", &m.BacklogOldestSeconds},
		{"failed_bytes", &m.FailedBytes},
		{"failed_size_known", &m.FailedSizeKnown},
		{"delivered", &m.Delivered},
		{"retried", &m.Retried},
		{"dead_lettered", &m.DeadLettered},
		{"files_postponed", &m.FilesPostponed},
		{"stalled_lines", &m.StalledLines},
		{"given_up", &m.GivenUp},
		{"given_up_evidence", &m.GivenUpEvidence},
		{"give_up_without_evidence", &m.GiveUpWithoutEvidence},
		{"body_reserved_bytes", &m.BodyReservedBytes},
	}
	out := make([]expvar.KeyValue, 0, len(pairs))
	for _, p := range pairs {
		out = append(out, expvar.KeyValue{Key: p.name, Value: p.val})
	}
	return out
}
