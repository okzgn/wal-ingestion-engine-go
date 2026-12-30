// Package fsutil holds small filesystem helpers shared by the engine packages.
//
// The helpers distinguish a completed rename from a published change: on Unix
// a rename is made durable by syncing the affected directories, on Windows the
// rename itself is issued with MOVEFILE_WRITE_THROUGH. A caller that only calls
// Rename has moved a name, not necessarily committed it to stable storage.
package fsutil

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// RemoveWithRetry removes path, retrying a few times with a short backoff.
// On Windows an antivirus or indexer may briefly hold a handle on a file that
// was just closed. A missing file counts as success.
func RemoveWithRetry(path string, attempts int) error {
	var err error
	for i := 1; i <= attempts; i++ {
		err = os.Remove(path)
		if err == nil || os.IsNotExist(err) {
			return nil
		}
		time.Sleep(time.Duration(i) * 20 * time.Millisecond)
	}
	return err
}

// RenameWithRetry renames oldPath to newPath with the same retry policy as
// RemoveWithRetry. It replaces an existing destination. On Windows the rename
// is written through to disk; on Unix the caller makes it durable with
// SyncDir.
func RenameWithRetry(oldPath, newPath string, attempts int) error {
	var err error
	for i := 1; i <= attempts; i++ {
		err = rename(oldPath, newPath)
		if err == nil {
			return nil
		}
		time.Sleep(time.Duration(i) * 20 * time.Millisecond)
	}
	return err
}

// RenameNoReplaceWithRetry moves oldPath to newPath but refuses to overwrite an
// existing destination. Data files and transitions use it so a retry can never
// replace a name that another phase already published.
func RenameNoReplaceWithRetry(oldPath, newPath string, attempts int) error {
	var err error
	for i := 1; i <= attempts; i++ {
		err = renameNoReplace(oldPath, newPath)
		if err == nil || os.IsExist(err) {
			return err
		}
		time.Sleep(time.Duration(i) * 20 * time.Millisecond)
	}
	return err
}

// PublishFile writes content to path through a temporary file in the same
// directory: create, write fully, fsync, close, rename without replacing and
// confirm the directory entry. A reader never sees a partial file.
func PublishFile(path string, content []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return fmt.Errorf("create temporary for %s: %w", path, err)
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("chmod temporary for %s: %w", path, err)
	}
	if _, err := tmp.Write(content); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("write temporary for %s: %w", path, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("sync temporary for %s: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close temporary for %s: %w", path, err)
	}
	if err := RenameNoReplaceWithRetry(tmpName, path, 5); err != nil {
		cleanup()
		return fmt.Errorf("publish %s: %w", path, err)
	}
	if err := SyncDir(dir); err != nil {
		return fmt.Errorf("sync directory of %s: %w", path, err)
	}
	return nil
}

// RemoveDurable removes path and confirms the directory entry. On Windows,
// where a directory cannot be flushed, the entry is first renamed
// write-through to an inactive name; the OS then drops it.
func RemoveDurable(path string) error {
	if err := retire(path); err != nil {
		return err
	}
	return SyncDir(filepath.Dir(path))
}

// CreateDurable creates a new empty append-only file readable by the service
// user only, and does not return before its directory entry is durable.
func CreateDurable(path string) (*os.File, error) {
	f, err := createDurable(path, 0o600)
	if err != nil {
		return nil, err
	}
	if err := SyncDir(filepath.Dir(path)); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, fmt.Errorf("sync directory after creating %s: %w", path, err)
	}
	return f, nil
}

// MkdirAllDurable creates every missing directory and confirms each new entry
// from the deepest pre-existing ancestor. It also verifies that no expected
// component is an existing non-directory. An ancestor that the process can
// neither read nor write is skipped: it cannot be synced, and its entry was
// created by somebody else.
func MkdirAllDurable(path string, perm os.FileMode) error {
	if _, err := missingDirs(path); err != nil {
		return err
	}
	if err := os.MkdirAll(path, perm); err != nil {
		return err
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	// Confirm every component, not only the ones this call created: a previous
	// run may have created them and failed before its parent directory barrier.
	// Syncing only "new" components would trust that failed publication for
	// ever.
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	for cur := abs; ; {
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		if err := SyncDir(parent); err != nil && (!os.IsPermission(err) || writable(parent)) {
			return fmt.Errorf("sync parent of %s: %w", cur, err)
		}
		cur = parent
	}
	return nil
}

// missingDirs returns the components of path that do not exist, from the
// deepest existing ancestor downwards.
func missingDirs(path string) ([]string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	var missing []string
	for cur := abs; ; cur = filepath.Dir(cur) {
		info, err := os.Stat(cur)
		if err == nil {
			if !info.IsDir() {
				return nil, fmt.Errorf("%s is not a directory", cur)
			}
			break
		}
		if !os.IsNotExist(err) {
			return nil, err
		}
		missing = append(missing, cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
	}
	return missing, nil
}

// WriteFull writes all of p, turning a short write with a nil error into an
// error. It is used by the dead-letter journal and its records.
func WriteFull(w io.Writer, p []byte) error {
	n, err := w.Write(p)
	if err != nil {
		return err
	}
	if n != len(p) {
		return io.ErrShortWrite
	}
	return nil
}
