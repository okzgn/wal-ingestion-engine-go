package pipeline

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/fsutil"
)

const (
	slotSize = 12 // 8 bytes line number + 4 bytes CRC32 of those 8 bytes
	slots    = 2
)

// Checkpoint stores "lines 1..N of this file are fully handled" in a tiny file
// that is overwritten in place (no rewrite, no rename).
//
// It keeps two checksummed slots and always overwrites the older one, so a torn
// or interrupted write can only damage the slot being written; the previous
// value stays valid. If both slots are unreadable the value is 0, which makes
// the whole file be reprocessed: safe under at-least-once delivery.
type Checkpoint struct {
	f         *os.File
	dir       string
	dirSynced bool
	next      int // slot the next Save writes to
}

// OpenCheckpoint opens (creating if needed) the checkpoint and returns its value.
func OpenCheckpoint(path string) (*Checkpoint, uint64, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // G304: path is the checkpoint next to a spool data file
	if err != nil {
		return nil, 0, fmt.Errorf("open checkpoint: %w", err)
	}
	buf := make([]byte, slotSize*slots)
	n, err := f.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		_ = f.Close()
		return nil, 0, fmt.Errorf("read checkpoint: %w", err)
	}
	buf = buf[:n]

	var best uint64
	bestSlot := -1
	for s := 0; s < slots; s++ {
		lo, hi := s*slotSize, (s+1)*slotSize
		if hi > len(buf) {
			break
		}
		if v, ok := decodeSlot(buf[lo:hi]); ok && (bestSlot < 0 || v >= best) {
			best, bestSlot = v, s
		}
	}
	c := &Checkpoint{f: f, dir: filepath.Dir(path)}
	if bestSlot >= 0 {
		c.next = (bestSlot + 1) % slots
	}
	// A readable slot is not proof that it survived a power loss: the previous
	// Save may have failed after WriteAt or after fsync. Confirming the file and
	// its directory here makes every value this function returns durable before
	// the caller can skip the final Save and start cleanup.
	if err := c.Confirm(); err != nil {
		_ = f.Close()
		return nil, 0, err
	}
	return c, best, nil
}

// Confirm makes the checkpoint data and its directory entry durable without
// writing a new value. Save also calls it indirectly through its own barriers;
// OpenCheckpoint uses it when resuming from a slot written by a previous run.
func (c *Checkpoint) Confirm() error {
	if err := c.f.Sync(); err != nil {
		return fmt.Errorf("sync checkpoint: %w", err)
	}
	if !c.dirSynced {
		if err := fsutil.SyncDir(c.dir); err != nil {
			return fmt.Errorf("sync checkpoint directory: %w", err)
		}
		c.dirSynced = true
	}
	return nil
}

// Save durably records that the first line lines are handled. The write must be
// complete, the file must be synced, and the first publication of the checkpoint
// name must be confirmed with a directory barrier before the slot advances.
func (c *Checkpoint) Save(line uint64) error {
	var b [slotSize]byte
	binary.LittleEndian.PutUint64(b[:8], line)
	binary.LittleEndian.PutUint32(b[8:], crc32.ChecksumIEEE(b[:8]))
	n, err := c.f.WriteAt(b[:], int64(c.next*slotSize))
	if err != nil {
		return fmt.Errorf("write checkpoint: %w", err)
	}
	if n != len(b) {
		return fmt.Errorf("write checkpoint: short write %d of %d", n, len(b))
	}
	if err := c.Confirm(); err != nil {
		return err
	}
	c.next = (c.next + 1) % slots
	return nil
}

// Close releases the file handle.
func (c *Checkpoint) Close() error { return c.f.Close() }

func decodeSlot(b []byte) (uint64, bool) {
	if len(b) != slotSize {
		return 0, false
	}
	if crc32.ChecksumIEEE(b[:8]) != binary.LittleEndian.Uint32(b[8:]) {
		return 0, false
	}
	return binary.LittleEndian.Uint64(b[:8]), true
}
