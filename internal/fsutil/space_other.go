//go:build !linux && !windows

package fsutil

import (
	"errors"
	"os"
	"syscall"
)

// IsNoSpace reports whether err means that something could not be written for
// lack of room.
func IsNoSpace(err error) bool { return errors.Is(err, syscall.ENOSPC) }

// FreeSpace is only implemented for the platforms the project releases for.
func FreeSpace(dir string) (int64, error) {
	return 0, &os.PathError{Op: "statfs", Path: dir, Err: errors.ErrUnsupported}
}
