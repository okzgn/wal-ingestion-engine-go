//go:build !windows

package fsutil

import "os"

// renameNoReplace moves oldPath to newPath but refuses to overwrite it. The
// spool has a single owner, so checking first is enough; an existing destination
// is reported as such instead of being swapped under another phase. The callers
// make the rename durable with SyncDir on both directories.
func renameNoReplace(oldPath, newPath string) error {
	if _, err := os.Lstat(newPath); err == nil {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: os.ErrExist}
	} else if !os.IsNotExist(err) {
		return err
	}
	return os.Rename(oldPath, newPath)
}

// createDurable creates a private append-only file and flushes its data.
func createDurable(path string, perm os.FileMode) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, perm) //nolint:gosec // G304: the WAL generates the filename inside the configured spool, independently of request data.
	if err != nil {
		return nil, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, err
	}
	return f, nil
}

// retire removes path. On Unix the caller syncs the directory afterwards.
func retire(path string) error {
	err := os.Remove(path)
	if err == nil || os.IsNotExist(err) {
		return nil
	}
	return err
}
