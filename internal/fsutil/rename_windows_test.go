//go:build windows

package fsutil

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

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

func TestWindowsRenameRetainsSourceWhenHandleDeniesDelete(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "source.list")
	dst := filepath.Join(dir, "destination.list")
	if err := os.WriteFile(src, []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	name, err := windows.UTF16PtrFromString(src)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := windows.CreateFile(name, windows.GENERIC_READ, windows.FILE_SHARE_READ,
		nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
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
