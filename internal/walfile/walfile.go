// Package walfile formats and parses the names of WAL data files. Both the
// writer and the spool consume it so the two never disagree about a file's
// version, timestamp or extension.
package walfile

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	// ListExt is the extension of WAL data files.
	ListExt = ".list"
	// CheckpointExt is the extension of the checkpoint stored next to a data file.
	CheckpointExt = ".ckpt"
	// BadExt is the extension of the per-file dead-letter of rejected lines.
	BadExt = ".bad"
	// GCExt marks a data file whose final checkpoint is durable and that is
	// being removed.
	GCExt = ".list.gc"
)

const prefix = "ingest_"

// NewName builds a v2 WAL file name. The zero-padded UTC timestamp comes first
// so lexical order equals chronological order, also across restarts (the pid
// only disambiguates concurrent files).
func NewName(now time.Time, seq uint64, pid int) string {
	return fmt.Sprintf("%s%020d_%06d_%d%s", prefix, now.UTC().UnixNano(), seq, pid, ListExt)
}

// TimeOf returns when the WAL file called name was created. It recognizes the
// v2 format (ingest_<ns>_<seq>_<pid>.list) and the v1 one
// (ingest_<pid>_<ns>.list), whatever the width of their fields, and reports
// false for any other name.
func TimeOf(name string) (time.Time, bool) {
	rest, isList := strings.CutSuffix(name, ListExt)
	rest, isWAL := strings.CutPrefix(rest, prefix)
	if !isList || !isWAL {
		return time.Time{}, false
	}
	fields := strings.Split(rest, "_")
	date := 0
	switch len(fields) {
	case 3: // v2
	case 2: // v1
		date = 1
	default:
		return time.Time{}, false
	}
	var ns int64
	for i, field := range fields {
		n, err := strconv.ParseUint(field, 10, 63) // digits only: ParseInt takes a sign
		if err != nil {
			return time.Time{}, false
		}
		if i == date {
			ns = int64(n) //nolint:gosec // G115: 63 bits
		}
	}
	return time.Unix(0, ns), true
}

// GCName returns the reserved cleanup name of a data file (a name or a path).
func GCName(name string) string { return strings.TrimSuffix(name, ListExt) + GCExt }
