// Package deadletter implements the durable append transaction of a
// failed/<file>.bad journal. A journal records the whole-file offset at which
// one group of dead letters started. Until the group is synced and the journal
// is retired, a restart truncates the dead-letter file back to that offset; a
// checkpoint can therefore never mark a line handled while its dead letter is
// only partially appended.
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

// maxJournalSize bounds a metadata file that must contain only a header, an
// offset and a checksum.
const maxJournalSize = 4 << 10

const header = "wal-ingestion-bad-txn v1"

// MaxJournalBytes bounds a journal's size, including while it is a temporary.
const MaxJournalBytes = len(header) + 19 + 32 + 3

// Journal is a parsed journal.
type Journal struct {
	Offset int64
}

func txnPath(badPath string) string { return badPath + TxnExt }

// TxnPath returns the canonical journal path of a dead-letter file.
func TxnPath(badPath string) string { return txnPath(badPath) }

func checksum(offset int64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\n%d", header, offset)))
	return hex.EncodeToString(sum[:16])
}

// Write publishes a journal for offset with its barriers.
func Write(badPath string, offset int64) error {
	body := fmt.Sprintf("%s\n%d\n%s\n", header, offset, checksum(offset))
	if err := fsutil.PublishFile(txnPath(badPath), []byte(body), 0o600); err != nil {
		return fmt.Errorf("publish dead-letter journal: %w", err)
	}
	return nil
}

// Read parses and verifies a journal.
func Read(badPath string) (Journal, error) {
	path := txnPath(badPath)
	info, err := os.Lstat(path)
	if err != nil {
		return Journal{}, err
	}
	if !info.Mode().IsRegular() {
		return Journal{}, fmt.Errorf("dead-letter journal %s is not a regular file", path)
	}
	if info.Size() > maxJournalSize {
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
	if err := fsutil.RemoveDurable(txnPath(badPath)); err != nil {
		return fmt.Errorf("retire dead-letter journal: %w", err)
	}
	return nil
}

// Resolve applies an outstanding journal: it validates the recorded offset,
// truncates the dead-letter file back to it, syncs, and only then retires the
// journal. listExists tells whether the associated data file is still
// recoverable; a missing .bad is allowed only for a zero offset in that case.
func Resolve(badPath string, listExists bool) error {
	j, err := Read(badPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !listExists {
		return fmt.Errorf("dead-letter journal %s has no recoverable source", txnPath(badPath))
	}
	info, statErr := os.Lstat(badPath)
	switch {
	case statErr == nil:
		if !info.Mode().IsRegular() {
			return fmt.Errorf("dead-letter file %s is not a regular file", badPath)
		}
		if info.Size() < j.Offset {
			return fmt.Errorf("dead-letter file %s is shorter (%d) than its journal offset %d", badPath, info.Size(), j.Offset)
		}
		// Open even when the size already matches: a previous attempt may
		// have truncated the file and then failed its Sync. Syncing before
		// retiring the journal is what confirms the truncation.
		f, err := os.OpenFile(badPath, os.O_RDWR, 0o600) //nolint:gosec // G304: badPath is derived from the spool's failed/ directory, not from a request
		if err != nil {
			return fmt.Errorf("open %s for journal recovery: %w", badPath, err)
		}
		if j.Offset > 0 {
			var last [1]byte
			if _, err := f.ReadAt(last[:], j.Offset-1); err != nil {
				_ = f.Close()
				return fmt.Errorf("verify journal offset in %s: %w", badPath, err)
			}
			if last[0] != '\n' {
				_ = f.Close()
				return fmt.Errorf("journal offset %d in %s is not at a record boundary", j.Offset, badPath)
			}
		}
		if info.Size() > j.Offset {
			if err := f.Truncate(j.Offset); err != nil {
				_ = f.Close()
				return fmt.Errorf("truncate %s to journal offset: %w", badPath, err)
			}
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return fmt.Errorf("sync %s after journal truncation: %w", badPath, err)
		}
		if err := f.Close(); err != nil {
			return fmt.Errorf("close %s after journal truncation: %w", badPath, err)
		}
	case errors.Is(statErr, os.ErrNotExist):
		if j.Offset != 0 {
			return fmt.Errorf("dead-letter journal %s has non-zero offset but %s is missing", txnPath(badPath), badPath)
		}
	default:
		return fmt.Errorf("stat %s for journal recovery: %w", badPath, statErr)
	}
	return Retire(badPath)
}

// Fragment reports whether an existing dead-letter file ends in a partial
// record. A fragment written by an older version has no journal to repair it;
// the engine must preserve it and refuse to append behind it.
func Fragment(badPath string) (bool, error) {
	if info, err := os.Lstat(badPath); err == nil {
		if !info.Mode().IsRegular() {
			return false, fmt.Errorf("dead-letter file %s is not a regular file", badPath)
		}
	} else if errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else {
		return false, err
	}
	f, err := os.Open(badPath) //nolint:gosec // G304: badPath is a spool file name built by the engine
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("dead-letter file %s is not a regular file", badPath)
	}
	if info.Size() == 0 {
		return false, nil
	}
	last := make([]byte, 1)
	if _, err := f.ReadAt(last, info.Size()-1); err != nil {
		return false, err
	}
	return last[0] != '\n', nil
}

// Begin resolves any old journal, rejects a legacy fragment and publishes a new
// journal at the current end of the dead-letter file. It returns that offset.
func Begin(badPath string, listExists bool) (int64, error) {
	if err := Resolve(badPath, listExists); err != nil {
		return 0, err
	}
	frag, err := Fragment(badPath)
	if err != nil {
		return 0, fmt.Errorf("inspect dead-letter file: %w", err)
	}
	if frag {
		return 0, fmt.Errorf("dead-letter file %s ends in a partial record; archive it before appending", badPath)
	}
	var offset int64
	info, err := os.Lstat(badPath)
	switch {
	case err == nil:
		if !info.Mode().IsRegular() {
			return 0, fmt.Errorf("dead-letter file %s is not a regular file", badPath)
		}
		offset = info.Size()
	case errors.Is(err, os.ErrNotExist):
		offset = 0
	default:
		return 0, err
	}
	if err := Write(badPath, offset); err != nil {
		return 0, err
	}
	return offset, nil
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
