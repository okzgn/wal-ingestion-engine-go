// Package spool manages the on-disk lifecycle of ingestion files:
//
//	ingestions/  active and just-rotated WAL files (written by internal/wal)
//	processing/  rotated files waiting for, or being processed by, a worker
//	failed/      dead letters: rejected lines (*.bad) and abandoned files
package spool

import (
	"fmt"
	"path/filepath"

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
	Ingestions string
	Processing string
	Failed     string
}

// NewDirs derives the spool layout from the data root.
func NewDirs(root string) Dirs {
	return Dirs{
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
	}
	return nil
}
