//go:build !windows

package fsutil

import (
	"os"
	"path/filepath"
	"testing"
)

// DATA_DIR often sits below a directory the service user can cross but not
// list (0711 homes, /var/lib/private). Such an ancestor cannot be opened to be
// synced, and it already existed, so it must not stop the engine from starting.
func TestMkdirAllDurable_UnreadableAncestor(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	closed := filepath.Join(t.TempDir(), "closed")
	data := filepath.Join(closed, "data")
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(closed, 0o700) })

	if err := os.Chmod(closed, 0o111); err != nil {
		t.Fatal(err)
	}
	if err := MkdirAllDurable(filepath.Join(data, "ingestions"), 0o700); err != nil {
		t.Fatalf("an ancestor the process can only cross must not fail: %v", err)
	}

	// With write permission the entry may be ours, and it cannot be confirmed.
	if err := os.Chmod(closed, 0o311); err != nil {
		t.Fatal(err)
	}
	if err := MkdirAllDurable(filepath.Join(closed, "new"), 0o700); err == nil {
		t.Fatal("a new entry whose parent cannot be synced must be reported")
	}
}
