//go:build linux

package fsutil

import (
	"errors"
	"math"
	"os"
	"syscall"
)

// IsNoSpace reports whether err means that something could not be written for
// lack of room: the filesystem, its inodes or the user's quota are exhausted.
func IsNoSpace(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
}

// FreeSpace returns how many bytes this process can still write on the
// filesystem that holds dir. Blocks reserved for root do not count.
func FreeSpace(dir string) (int64, error) {
	var st syscall.Statfs_t
	for {
		err := syscall.Statfs(dir, &st)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EINTR) {
			return 0, &os.PathError{Op: "statfs", Path: dir, Err: err}
		}
	}
	// Block counts are in fragments; f_bsize is only the preferred I/O size and
	// is larger than a fragment on some network and FUSE filesystems.
	unit := int64(st.Frsize) //nolint:unconvert // int32 on 32-bit platforms
	if unit <= 0 {
		unit = int64(st.Bsize) //nolint:unconvert // int32 on 32-bit platforms
	}
	if unit <= 0 {
		return 0, &os.PathError{Op: "statfs", Path: dir, Err: errors.New("the filesystem reports no block size")}
	}
	if st.Bavail > uint64(math.MaxInt64/unit) { //nolint:gosec // G115: unit is positive, so the quotient is too
		return math.MaxInt64, nil
	}
	return int64(st.Bavail) * unit, nil //nolint:gosec // G115: bounded just above
}
