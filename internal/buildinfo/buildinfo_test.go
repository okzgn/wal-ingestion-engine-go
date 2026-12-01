package buildinfo

import (
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

func TestResolve_LinkTimeValuesWin(t *testing.T) {
	bi := &debug.BuildInfo{
		Main: debug.Module{Version: "v3.0.1-0.20261201000000-abcdef123456"},
		Settings: []debug.BuildSetting{
			{Key: "vcs.revision", Value: "abcdef1234567890"},
			{Key: "vcs.time", Value: "2026-12-01T10:00:00Z"},
		},
	}
	got := resolve("v3.0.0", "0123456789abcdef0123", bi)
	if got.Version != "v3.0.0" || got.Revision != "0123456789abcdef0123" {
		t.Fatalf("link-time values must win: %+v", got)
	}
	if got.CommitTime != "" {
		t.Fatalf("the VCS commit time belongs to another commit, got %q", got.CommitTime)
	}
	// The same commit on both sides keeps its time.
	if got := resolve("v3.0.0", "abcdef1234567890", bi); got.CommitTime != "2026-12-01T10:00:00Z" {
		t.Fatalf("commit time = %q", got.CommitTime)
	}
}

func TestResolve_FallsBackToTheToolchainStamp(t *testing.T) {
	bi := &debug.BuildInfo{
		Main: debug.Module{Version: "v3.0.0"},
		Settings: []debug.BuildSetting{
			{Key: "vcs.revision", Value: "abcdef1234567890"},
			{Key: "vcs.time", Value: "2026-12-01T10:00:00Z"},
		},
	}
	got := resolve("", "", bi)
	if got.Version != "v3.0.0" || got.Revision != "abcdef1234567890" || got.CommitTime != "2026-12-01T10:00:00Z" {
		t.Fatalf("toolchain stamp ignored: %+v", got)
	}
}

func TestResolve_DevelWithoutAnyInformation(t *testing.T) {
	for _, bi := range []*debug.BuildInfo{nil, {Main: debug.Module{Version: "(devel)"}}} {
		got := resolve("", "", bi)
		if got.Version != "devel" || got.Revision != "" {
			t.Fatalf("got %+v, want devel without a revision", got)
		}
		if got.GoVersion != runtime.Version() || got.Platform != runtime.GOOS+"/"+runtime.GOARCH {
			t.Fatalf("runtime fields: %+v", got)
		}
	}
}

func TestInfo_String(t *testing.T) {
	s := Info{Version: "v3.0.0", Revision: "0123456789abcdef", CommitTime: "2026-12-01T10:00:00Z", GoVersion: "go1.26.11", Platform: "linux/amd64"}.String()
	want := "ingestor v3.0.0 (commit 0123456789ab, 2026-12-01T10:00:00Z) go1.26.11 linux/amd64"
	if s != want {
		t.Fatalf("got  %q\nwant %q", s, want)
	}
	if s := (Info{Version: "devel", GoVersion: "go1.26.11", Platform: "windows/amd64"}).String(); strings.Contains(s, "commit") {
		t.Fatalf("no revision, no commit part: %q", s)
	}
}

func TestGet_NeverEmpty(t *testing.T) {
	if Get().Version == "" {
		t.Fatal("Version must never be empty")
	}
}
