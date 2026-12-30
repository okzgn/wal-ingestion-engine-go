//go:build !windows

package fsutil

import (
	"os"

	"golang.org/x/sys/unix"
)

// syncFlag opens a file to flush it.
const syncFlag = os.O_RDONLY

// SyncDir flushes the directory entry changes (create/rename/remove) of dir
// to stable storage. Without it a file whose data was fsynced can still
// vanish after a power loss on some filesystems.
func SyncDir(dir string) error {
	d, err := os.Open(dir) //nolint:gosec // G304: callers pass configured spool directories or their parents, not request-controlled paths.
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// writable reports whether the process may create entries in dir.
func writable(dir string) bool { return unix.Access(dir, unix.W_OK) == nil }
