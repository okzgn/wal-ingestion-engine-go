package fsutil

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
)

func TestIsNoSpace(t *testing.T) {
	full := &os.PathError{Op: "write", Path: "x", Err: syscall.ENOSPC}
	if !IsNoSpace(full) || !IsNoSpace(fmt.Errorf("write checkpoint: %w", full)) {
		t.Fatal("a full disk must be recognized through the wrapping errors")
	}
	for _, err := range []error{nil, errors.New("boom"), os.ErrPermission, &os.PathError{Op: "write", Path: "x", Err: syscall.EIO}} {
		if IsNoSpace(err) {
			t.Fatalf("%v is not a lack of space", err)
		}
	}
}

func TestFreeSpace(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "windows" {
		if _, err := FreeSpace(t.TempDir()); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("err = %v, want ErrUnsupported", err)
		}
		return
	}
	dir := t.TempDir()
	free, err := FreeSpace(dir)
	if err != nil {
		t.Fatal(err)
	}
	if free <= 0 {
		t.Fatalf("free = %d, want a positive number of bytes", free)
	}

	// The data directory can be deeper than the classic 260 characters of
	// Windows.
	deep := filepath.Join(dir, strings.Repeat("a", 120), strings.Repeat("b", 120))
	if err := os.MkdirAll(deep, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := FreeSpace(deep); err != nil {
		t.Fatalf("a long path must be measured too: %v", err)
	}
	if _, err := FreeSpace(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("a directory that does not exist must be reported")
	}
}
