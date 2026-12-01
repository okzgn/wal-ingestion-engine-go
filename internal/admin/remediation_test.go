package admin

import (
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
)

func TestMetricsArePerInstance(t *testing.T) {
	a, b := metrics.New(), metrics.New()
	a.Accepted.Set(7)
	b.Accepted.Set(9)
	_, bodyA := get(Handler(Options{Metrics: a}), "/debug/vars")
	_, bodyB := get(Handler(Options{Metrics: b}), "/debug/vars")
	if !strings.Contains(bodyA, `"accepted": 7`) || !strings.Contains(bodyB, `"accepted": 9`) {
		t.Fatalf("instances are not isolated:\nA=%s\nB=%s", bodyA, bodyB)
	}
}

func TestPprof_Hardening(t *testing.T) {
	h := Handler(Options{Pprof: true})
	if code, _ := get(h, "/debug/pprof/cmdline"); code != http.StatusNotFound {
		t.Fatalf("cmdline must be absent, got %d", code)
	}
	for _, path := range []string{
		"/debug/pprof/profile?seconds=31",
		"/debug/pprof/trace?seconds=6",
		"/debug/pprof/heap?seconds=nope",
		"/debug/pprof/profile?seconds=-1",
	} {
		if code, _ := get(h, path); code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", path, code)
		}
	}
	if code, _ := get(h, "/healthz"); code != http.StatusOK {
		t.Fatalf("healthz must not depend on pprof, got %d", code)
	}
	for _, path := range []string{"/healthz?seconds=nope", "/readyz?seconds=999", "/debug/vars?seconds=nope"} {
		if code, _ := get(h, path); code != http.StatusOK {
			t.Errorf("%s: status %d, want 200 (seconds only applies to pprof)", path, code)
		}
	}
}

func TestStart_PprofRequiresLoopback(t *testing.T) {
	ln, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Skipf("wildcard listener unavailable: %v", err)
	}
	if _, err := Start(Options{Listener: ln, Pprof: true}); err == nil {
		_ = ln.Close()
		t.Fatal("pprof on a wildcard listener must be refused")
	}
}
