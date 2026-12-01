// Package walfile formats and parses the names of WAL data files. Both the
// writer and the spool consume it so the two never disagree about a file's
// version, timestamp or extension.
package walfile

import (
	"fmt"
	"math"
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

// Info is what a recognized WAL file name encodes.
type Info struct {
	Version int // 1 or 2
	Time    time.Time
	Seq     uint64
	PID     int64
}

// NewName builds a v2 WAL file name. The zero-padded UTC timestamp comes first
// so lexical order equals chronological order, also across restarts (the pid
// only disambiguates concurrent files).
func NewName(now time.Time, seq uint64, pid int) string {
	return fmt.Sprintf("%s%020d_%06d_%d%s", prefix, now.UTC().UnixNano(), seq, pid, ListExt)
}

// TimeOf returns when the WAL file called name was created. It reports false
// for a name that does not follow either the v2 or the v1 format.
func TimeOf(name string) (time.Time, bool) {
	info, ok := Parse(name)
	if !ok {
		return time.Time{}, false
	}
	return info.Time, true
}

// Parse recognizes the v2 format (ingest_<ns>_<seq>_<pid>.list) and the v1
// format (ingest_<pid>_<ns>.list) without relying on fixed field widths.
func Parse(name string) (Info, bool) {
	if !strings.HasSuffix(name, ListExt) {
		return Info{}, false
	}
	rest, ok := strings.CutPrefix(strings.TrimSuffix(name, ListExt), prefix)
	if !ok || rest == "" {
		return Info{}, false
	}
	parts := strings.Split(rest, "_")
	switch len(parts) {
	case 3: // v2: ns, seq, pid
		ns, ok := parseUint(parts[0])
		if !ok {
			return Info{}, false
		}
		seq, ok := parseUint(parts[1])
		if !ok {
			return Info{}, false
		}
		pid, ok := parseInt(parts[2])
		if !ok || ns > math.MaxInt64 {
			return Info{}, false
		}
		return Info{Version: 2, Time: time.Unix(0, int64(ns)), Seq: seq, PID: pid}, true
	case 2: // v1: pid, ns
		pid, ok := parseInt(parts[0])
		if !ok {
			return Info{}, false
		}
		ns, ok := parseUint(parts[1])
		if !ok || ns > math.MaxInt64 {
			return Info{}, false
		}
		return Info{Version: 1, Time: time.Unix(0, int64(ns)), PID: pid}, true
	default:
		return Info{}, false
	}
}

// IsList reports whether name is a WAL data file that can be queued.
func IsList(name string) bool { return strings.HasSuffix(name, ListExt) }

// IsGC reports whether name is a data file in its final cleanup phase.
func IsGC(name string) bool { return strings.HasSuffix(name, GCExt) }

// GCName returns the reserved cleanup name of a data file.
func GCName(name string) string { return strings.TrimSuffix(name, ListExt) + GCExt }

func parseUint(s string) (uint64, bool) {
	if s == "" || strings.HasPrefix(s, "-") || strings.HasPrefix(s, "+") {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 10, 64)
	return v, err == nil
}

func parseInt(s string) (int64, bool) {
	if s == "" || strings.HasPrefix(s, "-") || strings.HasPrefix(s, "+") {
		return 0, false
	}
	v, err := strconv.ParseInt(s, 10, 64)
	return v, err == nil
}
