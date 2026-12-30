// Package deadletter makes the appends to failed/<file>.bad durable as a group.
// A journal records the offset at which the group starts. Until the group is
// synced and the journal retired, a restart truncates the dead-letter file back
// to that offset; a checkpoint can therefore never mark a line handled while its
// dead letter is only partially appended.
package deadletter

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/fsutil"
)

// TxnExt is the suffix of the journal next to a .bad file. The canonical name
// is failed/<file>.list.bad.txn.
const TxnExt = ".txn"

const header = "wal-ingestion-bad-txn v1"

// MaxJournalBytes is the size of the largest journal: the header, an offset and
// a checksum, one per line.
const MaxJournalBytes = len(header) + 19 + 32 + 3

// Journal is a parsed journal.
type Journal struct {
	Offset int64
}

// TxnPath returns the canonical journal path of a dead-letter file.
func TxnPath(badPath string) string { return badPath + TxnExt }

func checksum(offset int64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\n%d", header, offset)))
	return hex.EncodeToString(sum[:16])
}

// Write publishes a journal for offset with its barriers.
func Write(badPath string, offset int64) error {
	body := fmt.Sprintf("%s\n%d\n%s\n", header, offset, checksum(offset))
	if err := fsutil.PublishFile(TxnPath(badPath), []byte(body), 0o600); err != nil {
		return fmt.Errorf("publish dead-letter journal: %w", err)
	}
	return nil
}

// Read parses and verifies a journal.
func Read(badPath string) (Journal, error) {
	path := TxnPath(badPath)
	info, err := os.Lstat(path)
	if err != nil {
		return Journal{}, err
	}
	if !info.Mode().IsRegular() {
		return Journal{}, fmt.Errorf("dead-letter journal %s is not a regular file", path)
	}
	if info.Size() > int64(MaxJournalBytes) {
		return Journal{}, fmt.Errorf("dead-letter journal %s is too large (%d bytes)", path, info.Size())
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: path is built from the spool's failed/ directory
	if err != nil {
		return Journal{}, err
	}
	lines := bytes.Split(bytes.TrimSuffix(data, []byte("\n")), []byte("\n"))
	if len(lines) != 3 || string(lines[0]) != header {
		return Journal{}, fmt.Errorf("dead-letter journal %s is malformed", path)
	}
	offset, err := strconv.ParseInt(string(lines[1]), 10, 64)
	if err != nil || offset < 0 {
		return Journal{}, fmt.Errorf("dead-letter journal %s has an invalid offset", path)
	}
	if string(lines[2]) != checksum(offset) {
		return Journal{}, fmt.Errorf("dead-letter journal %s checksum mismatch", path)
	}
	return Journal{Offset: offset}, nil
}

// Retire removes the journal durably. On Unix the unlink and the directory
// barrier are the confirmation; on Windows the write-through rename is.
func Retire(badPath string) error {
	if err := fsutil.RemoveDurable(TxnPath(badPath)); err != nil {
		return fmt.Errorf("retire dead-letter journal: %w", err)
	}
	return nil
}

// Resolve undoes the group of an outstanding journal: it cuts the dead-letter
// file back to the recorded offset, syncs, and only then retires the journal. A
// file that held nothing else is removed. listExists tells whether the data file
// the records came from is still there; without it they may be the only copy of
// their messages, so nothing is undone and an error says what to do.
//
// Without a dead-letter file there is nothing to undo: it was never created, or
// somebody archived it while the engine was down.
func Resolve(badPath string, listExists bool) error {
	j, err := Read(badPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	info, err := os.Lstat(badPath)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return fmt.Errorf("stat %s for journal recovery: %w", badPath, err)
	case !info.Mode().IsRegular():
		return fmt.Errorf("dead-letter file %s is not a regular file", badPath)
	case !listExists:
		return fmt.Errorf("dead-letter journal %s has no recoverable source: the data file it belongs to is gone, so %s may hold the only copy of its last records; check them, then delete the journal",
			TxnPath(badPath), badPath)
	case info.Size() < j.Offset:
		return fmt.Errorf("dead-letter file %s is shorter (%d) than its journal offset %d", badPath, info.Size(), j.Offset)
	case j.Offset == 0:
		if err := fsutil.RemoveDurable(badPath); err != nil {
			return fmt.Errorf("remove the unconfirmed %s: %w", badPath, err)
		}
	default:
		if err := cut(badPath, info.Size(), j.Offset); err != nil {
			return err
		}
	}
	return Retire(badPath)
}

// cut truncates a dead-letter file to a record boundary and confirms it.
func cut(badPath string, size, offset int64) error {
	f, err := os.OpenFile(badPath, os.O_RDWR, 0o600) //nolint:gosec // G304: badPath is derived from the spool's failed/ directory, not from a request
	if err != nil {
		return fmt.Errorf("open %s for journal recovery: %w", badPath, err)
	}
	defer func() { _ = f.Close() }()
	var last [1]byte
	if _, err := f.ReadAt(last[:], offset-1); err != nil {
		return fmt.Errorf("verify journal offset in %s: %w", badPath, err)
	}
	if last[0] != '\n' {
		return fmt.Errorf("journal offset %d in %s is not at a record boundary", offset, badPath)
	}
	if size > offset {
		if err := f.Truncate(offset); err != nil {
			return fmt.Errorf("truncate %s to journal offset: %w", badPath, err)
		}
	}
	// Sync even when the size already matches: a previous attempt may have
	// truncated the file and then failed here. This is what confirms it.
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync %s after journal truncation: %w", badPath, err)
	}
	return nil
}

// Begin resolves any old journal and publishes a new one at the current end of
// the dead-letter file. It returns that offset. The data file that the records
// come from must be there.
func Begin(badPath string) (int64, error) {
	if err := Resolve(badPath, true); err != nil {
		return 0, err
	}
	offset, err := end(badPath)
	if err != nil {
		return 0, err
	}
	if err := Write(badPath, offset); err != nil {
		return 0, err
	}
	return offset, nil
}

// end returns the size of a dead-letter file, 0 when there is none. A file that
// ends in a partial record is refused: an older version wrote it, there is no
// journal to repair it, and nothing may be appended behind it.
func end(badPath string) (int64, error) {
	info, err := os.Lstat(badPath)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return 0, nil
	case err != nil:
		return 0, fmt.Errorf("inspect dead-letter file: %w", err)
	case !info.Mode().IsRegular():
		return 0, fmt.Errorf("dead-letter file %s is not a regular file", badPath)
	case info.Size() == 0:
		return 0, nil
	}
	f, err := os.Open(badPath) //nolint:gosec // G304: badPath is a spool file name built by the engine
	if err != nil {
		return 0, fmt.Errorf("inspect dead-letter file: %w", err)
	}
	defer func() { _ = f.Close() }()
	var last [1]byte
	if _, err := f.ReadAt(last[:], info.Size()-1); err != nil {
		return 0, fmt.Errorf("inspect dead-letter file: %w", err)
	}
	if last[0] != '\n' {
		return 0, fmt.Errorf("dead-letter file %s ends in a partial record; archive it before appending", badPath)
	}
	return info.Size(), nil
}

// CopyExactly copies exactly n bytes from src at off. A short copy is an error
// even when the reader returned a nil error.
func CopyExactly(dst io.Writer, src io.ReaderAt, off, n int64) error {
	copied, err := io.Copy(dst, io.NewSectionReader(src, off, n))
	if err != nil {
		return err
	}
	if copied != n {
		return io.ErrUnexpectedEOF
	}
	return nil
}
