package admin

import (
	"encoding/json"
	"testing"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/buildinfo"
)

func TestVars_ReportTheBuild(t *testing.T) {
	build := buildinfo.Info{Version: "v3.0.0", Revision: "0123456789abcdef", GoVersion: "go1.26.11", Platform: "linux/amd64"}
	_, body := get(Handler(Options{Build: build}), "/debug/vars")
	var v struct {
		Build *buildinfo.Info `json:"build"`
	}
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatalf("/debug/vars is not JSON: %v\n%s", err, body)
	}
	if v.Build == nil || *v.Build != build {
		t.Fatalf("build = %+v, want %+v", v.Build, build)
	}

	_, body = get(Handler(Options{}), "/debug/vars")
	v.Build = nil
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatal(err)
	}
	if v.Build != nil {
		t.Fatalf("no build configured, yet /debug/vars reports %+v", v.Build)
	}
}
