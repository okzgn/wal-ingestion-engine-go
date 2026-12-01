//go:build windows

package fsutil

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/windows"
)

// winPath makes a path acceptable to the Win32 APIs even when it is longer
// than MAX_PATH. Absolute paths are prefixed with \\?\ (or \\?\UNC\ for a UNC
// share); relative paths are made absolute first.
func winPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	if strings.HasPrefix(abs, `\\?\`) {
		return abs, nil
	}
	if strings.HasPrefix(abs, `\\`) {
		return `\\?\UNC\` + strings.TrimPrefix(abs, `\\`), nil
	}
	return `\\?\` + abs, nil
}

// moveFileEx is the only rename primitive used on Windows. There is no
// os.Rename fallback: that fallback is not written through and would silently
// weaken the durability guarantee.
func moveFileEx(oldPath, newPath string, flags uint32) error {
	from, err := winPath(oldPath)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: err}
	}
	to, err := winPath(newPath)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: err}
	}
	fromp, err := windows.UTF16PtrFromString(from)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: err}
	}
	top, err := windows.UTF16PtrFromString(to)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: err}
	}
	if err := windows.MoveFileEx(fromp, top, flags|windows.MOVEFILE_WRITE_THROUGH); err != nil {
		return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: err}
	}
	return nil
}

// rename moves oldPath to newPath, replacing an existing destination.
func rename(oldPath, newPath string) error {
	return moveFileEx(oldPath, newPath, windows.MOVEFILE_REPLACE_EXISTING)
}

// renameNoReplace moves oldPath to newPath without overwriting it.
func renameNoReplace(oldPath, newPath string) error {
	return moveFileEx(oldPath, newPath, 0)
}

// createDurable publishes the new name from a reserved temporary file in the
// same directory: create, sync, close, rename write-through without replacing,
// then reopen for append without O_CREATE.
func createDurable(path string, perm os.FileMode) (*os.File, error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".wal-*")
	if err != nil {
		return nil, err
	}
	tmpName := tmp.Name()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return nil, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return nil, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return nil, err
	}
	if err := renameNoReplace(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, perm) //nolint:gosec // G304: path is a freshly published spool file
	if err != nil {
		_ = os.Remove(path)
		return nil, err
	}
	return f, nil
}

// retire renames the entry write-through to an inactive name, which is the
// durability barrier Windows offers; the old name then no longer exists.
func retire(path string) error {
	inactive := fmt.Sprintf("%s.retired-%d", path, time.Now().UnixNano())
	if err := renameNoReplace(path, inactive); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	_ = os.Remove(inactive)
	return nil
}
