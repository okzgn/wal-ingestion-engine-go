package admin

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/buildinfo"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
)

func get(h http.Handler, path string) (int, string) {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	b, _ := io.ReadAll(rec.Result().Body)
	return rec.Code, string(b)
}

func TestHealthz(t *testing.T) {
	code, body := get(Handler(Options{}), "/healthz")
	if code != 200 || !strings.Contains(body, "ok") {
		t.Fatalf("%d %s", code, body)
	}
}

func TestReadyz_ReflectsEngineState(t *testing.T) {
	ready := true
	h := Handler(Options{Ready: func() (bool, string) {
		if ready {
			return true, ""
		}
		return false, "wal degraded"
	}})
	if code, _ := get(h, "/readyz"); code != 200 {
		t.Fatalf("ready: %d", code)
	}
	ready = false
	code, body := get(h, "/readyz")
	if code != 503 || !strings.Contains(body, "wal degraded") {
		t.Fatalf("not ready: %d %s", code, body)
	}
}

func TestMetricsExposeEngineCounters(t *testing.T) {
	code, body := get(Handler(Options{}), "/debug/vars")
	if code != 200 {
		t.Fatalf("status %d", code)
	}
	for _, name := range []string{"accepted", "rejected", "fsync_count", "backlog_bytes", "delivered", "degraded"} {
		if !strings.Contains(body, `"`+name+`"`) {
			t.Errorf("metric %q missing from /debug/vars", name)
		}
	}
}

// A connection that is refused is not a request, so no other counter shows it.
func TestVars_CountConnections(t *testing.T) {
	_, body := get(Handler(Options{Connections: func() (int64, int64) { return 7, 3 }}), "/debug/vars")
	var vars struct {
		Open    int64 `json:"connections_open"`
		Refused int64 `json:"connections_refused"`
	}
	if err := json.Unmarshal([]byte(body), &vars); err != nil {
		t.Fatalf("%v in %s", err, body)
	}
	if vars.Open != 7 || vars.Refused != 3 {
		t.Fatalf("got %+v, want 7 open and 3 refused", vars)
	}
}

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

func TestPprofIsOptIn(t *testing.T) {
	if code, _ := get(Handler(Options{}), "/debug/pprof/"); code != 404 {
		t.Fatalf("pprof must be off by default, got %d", code)
	}
	if code, _ := get(Handler(Options{Pprof: true}), "/debug/pprof/"); code != 200 {
		t.Fatalf("pprof enabled: got %d", code)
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

// The command line can carry SINK_URL or paths; metrics are no place for it.
func TestMetricsDoNotExposeCommandLine(t *testing.T) {
	_, body := get(Handler(Options{}), "/debug/vars")
	if strings.Contains(body, `"cmdline"`) {
		t.Fatal("/debug/vars must not expose the command line")
	}
	var v map[string]any
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatalf("not valid JSON: %v\n%s", err, body)
	}
	if _, ok := v["memstats"]; !ok {
		t.Fatal("the other expvar values must still be served")
	}
}

func TestStart_ServesProvidedListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a, err := Start(Options{Listener: ln})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(t.Context())
	if a.Addr() != ln.Addr().String() {
		t.Fatalf("addr %s, want %s", a.Addr(), ln.Addr())
	}
	resp, err := http.Get("http://" + a.Addr() + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
}
