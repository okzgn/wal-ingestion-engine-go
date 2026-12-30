//go:build windows

package fsutil

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/windows"
)

func TestWindowsLongPathCreateAndRename(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < 7; i++ {
		dir = filepath.Join(dir, strings.Repeat("a", 40))
	}
	if err := MkdirAllDurable(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(dir, "source.list")
	f, err := CreateDurable(src)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("payload")); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(dir, "destination.list")
	if err := RenameNoReplaceWithRetry(src, dst, 3); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(dst); err != nil || string(got) != "payload" {
		t.Fatalf("destination = %q, %v", got, err)
	}
}

// openDenyingDelete opens path like the programs that do not let others rename or
// remove what they are reading: antivirus, indexers, backups.
func openDenyingDelete(t *testing.T, path string) windows.Handle {
	t.Helper()
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := windows.CreateFile(name, windows.GENERIC_READ, windows.FILE_SHARE_READ,
		nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	return handle
}

// Removing a journal or a checkpoint gave up at once where the other operations
// wait for a program that holds the file for an instant, and the whole file was
// postponed because of it.
func TestWindowsRemoveDurableWaitsForAShortHold(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.bad.txn")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	handle := openDenyingDelete(t, path)
	closed := make(chan error, 1)
	time.AfterFunc(50*time.Millisecond, func() { closed <- windows.CloseHandle(handle) })
	if err := RemoveDurable(path); err != nil {
		t.Fatalf("a file held for 50 ms was not removed: %v", err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("the file is still there: %v", err)
	}

	// What is not there any more needs no waiting.
	start := time.Now()
	if err := RemoveDurable(path); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 150*time.Millisecond {
		t.Fatalf("removing a missing file took %s", took)
	}
}

func TestWindowsRenameRetainsSourceWhenHandleDeniesDelete(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "source.list")
	dst := filepath.Join(dir, "destination.list")
	if err := os.WriteFile(src, []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	handle := openDenyingDelete(t, src)
	renameErr := RenameNoReplaceWithRetry(src, dst, 1)
	if err := windows.CloseHandle(handle); err != nil {
		t.Fatal(err)
	}
	if renameErr == nil {
		t.Fatal("rename succeeded while the source was open without FILE_SHARE_DELETE")
	}
	if _, err := os.Stat(dst); !os.IsNotExist(err) {
		t.Fatalf("destination must not be published: %v", err)
	}
	if err := RenameNoReplaceWithRetry(src, dst, 1); err != nil {
		t.Fatalf("retry after closing the handle: %v", err)
	}
}
