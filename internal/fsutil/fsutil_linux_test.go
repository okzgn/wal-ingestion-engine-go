//go:build linux

package fsutil

import (
	"os"
	"testing"
)

// A read-only root such as squashfs has no directory fsync (EINVAL), and the
// engine used to refuse to start on it although DATA_DIR was a normal disk
// mounted below. procfs behaves the same way and needs no mount.
func TestMkdirAllDurable_AncestorWithoutDirectorySync(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may write to every directory")
	}
	t.Chdir(t.TempDir())
	if SyncDir("/proc/self") == nil {
		t.Skip("this kernel can sync a procfs directory")
	}
	if err := MkdirAllDurable("/proc/self/cwd/data/ingestions", 0o700); err != nil {
		t.Fatalf("an ancestor that nobody can sync, and that is not ours, must not fail: %v", err)
	}
	if info, err := os.Stat("data/ingestions"); err != nil || !info.IsDir() {
		t.Fatalf("not created: %v", err)
	}
}
