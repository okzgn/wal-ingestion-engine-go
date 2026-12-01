package e2e

import (
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The release workflow, the Dockerfile and the Makefile stamp the version with
// -ldflags -X. The linker silently ignores a misspelt symbol path, so build
// the real binary the way they do and check what it reports.
func TestE2E_VersionIsStampedAtLinkTime(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e skipped with -short")
	}
	bin := filepath.Join(t.TempDir(), "ingestor")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	const pkg = "github.com/okzgn/wal-ingestion-engine-go/v3/internal/buildinfo"
	const rev = "0123456789abcdef0123456789abcdef01234567"
	ldflags := "-s -w -X " + pkg + ".version=v9.8.7-test -X " + pkg + ".revision=" + rev
	if out, err := exec.Command("go", "build", "-trimpath", "-ldflags", ldflags, "-o", bin, "../../cmd/ingestor").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	out, err := exec.Command(bin, "version").Output()
	if err != nil {
		t.Fatalf("version: %v", err)
	}
	if want := "ingestor v9.8.7-test (commit 0123456789ab"; !strings.HasPrefix(string(out), want) {
		t.Fatalf("version printed %q, want prefix %q", out, want)
	}
}
