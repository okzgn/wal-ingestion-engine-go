//go:build windows

package fsutil

import "os"

// syncFlag opens a file to flush it, which needs write access here.
const syncFlag = os.O_RDWR

// SyncDir is a no-op on Windows: a directory cannot be opened for flushing.
// The two things it protects on Unix are covered differently here: a new file
// becomes durable with its first fsync (FlushFileBuffers also flushes the
// file's metadata on NTFS), and every rename is written through.
func SyncDir(dir string) error { return nil }

// writable is only consulted when SyncDir fails, which it never does here.
func writable(string) bool { return true }
