// Package buildinfo identifies the running binary. A release build sets the
// version and the revision at link time (the release workflow, the Dockerfile
// and `make build` do):
//
//	-ldflags "-X github.com/okzgn/wal-ingestion-engine-go/v3/internal/buildinfo.version=v3.0.0
//	          -X github.com/okzgn/wal-ingestion-engine-go/v3/internal/buildinfo.revision=<commit>"
//
// Without them it falls back to what the Go toolchain stamps into every
// binary: the module version (`go install ...@v3.0.0`, or the VCS tag of a
// checkout) and the commit of the checkout it was built from.
package buildinfo

import (
	"runtime"
	"runtime/debug"
	"strings"
)

// Set with -ldflags -X; empty in a plain build.
var (
	version  string
	revision string
)

// Info describes the running binary.
type Info struct {
	Version    string `json:"version"`
	Revision   string `json:"revision,omitempty"`
	CommitTime string `json:"commit_time,omitempty"`
	GoVersion  string `json:"go_version"`
	Platform   string `json:"platform"`
}

// Get returns the identity of the running binary. Version is never empty:
// "devel" means a build with no version information at all.
func Get() Info {
	bi, _ := debug.ReadBuildInfo()
	return resolve(version, revision, bi)
}

func resolve(linkVersion, linkRevision string, bi *debug.BuildInfo) Info {
	info := Info{
		Version:   linkVersion,
		Revision:  linkRevision,
		GoVersion: runtime.Version(),
		Platform:  runtime.GOOS + "/" + runtime.GOARCH,
	}
	if bi != nil {
		if info.Version == "" && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
			info.Version = bi.Main.Version
		}
		var vcsRevision, vcsTime string
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				vcsRevision = s.Value
			case "vcs.time":
				vcsTime = s.Value
			}
		}
		if info.Revision == "" {
			info.Revision = vcsRevision
		}
		// The commit time is only meaningful for the commit it belongs to.
		if vcsRevision != "" && info.Revision == vcsRevision {
			info.CommitTime = vcsTime
		}
	}
	if info.Version == "" {
		info.Version = "devel"
	}
	return info
}

// String is the line printed by `ingestor version`, for example
// "ingestor v3.0.0 (commit 4f1c2a9d0b7e, 2026-12-01T10:00:00Z) go1.26.11 linux/amd64".
func (i Info) String() string {
	var b strings.Builder
	b.WriteString("ingestor ")
	b.WriteString(i.Version)
	if i.Revision != "" {
		b.WriteString(" (commit ")
		b.WriteString(shortRevision(i.Revision))
		if i.CommitTime != "" {
			b.WriteString(", ")
			b.WriteString(i.CommitTime)
		}
		b.WriteString(")")
	}
	b.WriteString(" ")
	b.WriteString(i.GoVersion)
	b.WriteString(" ")
	b.WriteString(i.Platform)
	return b.String()
}

func shortRevision(r string) string {
	if len(r) > 12 {
		return r[:12]
	}
	return r
}
