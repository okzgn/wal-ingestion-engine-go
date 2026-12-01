// Package spool manages the on-disk lifecycle of ingestion files:
//
//	ingestions/  active and just-rotated WAL files (written by internal/wal)
//	processing/  rotated files waiting for, or being processed by, a worker
//	failed/      dead letters: rejected lines (*.bad) and abandoned files
package spool

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/fsutil"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/walfile"
)

const (
	// FileExt is the extension of WAL data files.
	FileExt = walfile.ListExt
	// CheckpointExt is the extension of the checkpoint stored next to a data file.
	CheckpointExt = walfile.CheckpointExt
	// BadExt is the extension of the per-file dead-letter of rejected lines.
	BadExt = walfile.BadExt
	// GCExt is the reserved name of a data file whose final checkpoint is durable.
	GCExt = walfile.GCExt
)

// Dirs are the spool directories.
type Dirs struct {
	Root       string
	Ingestions string
	Processing string
	Failed     string
}

// NewDirs derives the spool layout from the data root.
func NewDirs(root string) Dirs {
	return Dirs{
		Root:       root,
		Ingestions: filepath.Join(root, "ingestions"),
		Processing: filepath.Join(root, "processing"),
		Failed:     filepath.Join(root, "failed"),
	}
}

// Create makes sure all directories exist and confirms their entries. They are
// private to the service user: the files inside hold whatever the webhooks
// carried.
func (d Dirs) Create() error {
	for _, dir := range []string{d.Ingestions, d.Processing, d.Failed} {
		if err := fsutil.MkdirAllDurable(dir, 0o700); err != nil {
			return fmt.Errorf("create %s: %w", dir, err)
		}
		if info, err := os.Stat(dir); err != nil {
			return fmt.Errorf("verify %s: %w", dir, err)
		} else if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", dir)
		}
	}
	return nil
}

// NewName builds a WAL file name (kept here for callers of the spool package).
func NewName(now time.Time, seq uint64, pid int) string {
	return walfile.NewName(now, seq, pid)
}

// TimeOf returns when the WAL file called name was created. It reports false
// for a name that does not follow the v1 or v2 format.
func TimeOf(name string) (time.Time, bool) {
	return walfile.TimeOf(name)
}
