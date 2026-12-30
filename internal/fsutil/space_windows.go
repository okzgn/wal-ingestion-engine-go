//go:build windows

package fsutil

import (
	"errors"
	"math"
	"os"
	"strings"
	"syscall"

	"golang.org/x/sys/windows"
)

// IsNoSpace reports whether err means that something could not be written for
// lack of room: the volume or the user's quota is exhausted.
func IsNoSpace(err error) bool {
	for _, target := range []error{
		windows.ERROR_DISK_FULL, windows.ERROR_HANDLE_DISK_FULL, windows.ERROR_DISK_QUOTA_EXCEEDED,
		syscall.ENOSPC, syscall.EDQUOT, // the portable names, which Windows itself never returns
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// FreeSpace returns how many bytes this process can still write on the volume
// that holds dir, taking the user's quota into account.
func FreeSpace(dir string) (int64, error) {
	full, err := winPath(dir)
	if err != nil {
		return 0, &os.PathError{Op: "GetDiskFreeSpaceEx", Path: dir, Err: err}
	}
	if !strings.HasSuffix(full, `\`) {
		full += `\` // required for a UNC share, accepted everywhere
	}
	path, err := windows.UTF16PtrFromString(full)
	if err != nil {
		return 0, &os.PathError{Op: "GetDiskFreeSpaceEx", Path: dir, Err: err}
	}
	var free uint64
	if err := windows.GetDiskFreeSpaceEx(path, &free, nil, nil); err != nil {
		return 0, &os.PathError{Op: "GetDiskFreeSpaceEx", Path: dir, Err: err}
	}
	if free > math.MaxInt64 {
		return math.MaxInt64, nil
	}
	return int64(free), nil
}
