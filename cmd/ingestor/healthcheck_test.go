package main

import (
	"bytes"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestHealthcheck_FlagPrecedenceAndErrors(t *testing.T) {
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ok.Close()
	addr := strings.TrimPrefix(ok.URL, "http://")

	// The flag beats a stale environment value.
	env := lookup(map[string]string{"ADMIN_ADDR": "127.0.0.1:1"})
	var buf bytes.Buffer
	if code := run([]string{"healthcheck", "-admin-addr", addr}, env, &buf); code != 0 {
		t.Fatalf("flag precedence: exit %d (%s)", code, buf.String())
	}
	if code := run([]string{"healthcheck", "-admin-addr", "not-an-address"}, lookup(nil), &buf); code != 2 {
		t.Fatalf("invalid address: exit %d", code)
	}
	if code := run([]string{"healthcheck", "-admin-addr", "bad host:9090"}, lookup(nil), &buf); code != 2 {
		t.Fatalf("invalid host: exit %d", code)
	}
	if code := run([]string{"healthcheck", "-admin-addr", "127.0.0.1:99999"}, lookup(nil), &buf); code != 2 {
		t.Fatalf("invalid port: exit %d", code)
	}
	if code := run([]string{"healthcheck", "-admin-addr", ""}, lookup(nil), &buf); code != 1 {
		t.Fatalf("empty flag must disable: exit %d", code)
	}
	if code := run([]string{"healthcheck", "-unknown"}, lookup(nil), &buf); code != 2 {
		t.Fatalf("unknown flag: exit %d", code)
	}
	buf.Reset()
	if code := run([]string{"healthcheck", "-h"}, lookup(nil), &buf); code != 0 || !strings.Contains(buf.String(), "-admin-addr") {
		t.Fatalf("asking for help is not an error: exit %d (%s)", code, buf.String())
	}
}

// -ready probes /readyz, which fails while the engine cannot take traffic even
// though the process is alive: that is the readiness probe of an image whose
// admin listener stays on loopback.
func TestHealthcheck_ReadyProbesReadyz(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		if r.URL.Path == "/readyz" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	var buf bytes.Buffer
	if code := run([]string{"healthcheck", "-admin-addr", addr}, lookup(nil), &buf); code != 0 {
		t.Fatalf("liveness: exit %d (%s)", code, buf.String())
	}
	if code := run([]string{"healthcheck", "-ready", "-admin-addr", addr}, lookup(nil), &buf); code != 1 {
		t.Fatalf("readiness of an engine that is not ready: exit %d, want 1", code)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(paths) != 2 || paths[0] != "/healthz" || paths[1] != "/readyz" {
		t.Fatalf("probed %v, want [/healthz /readyz]", paths)
	}
}

func TestHealthcheck_IgnoresProxyAndRedirects(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirect.Close()
	var buf bytes.Buffer
	if code := run([]string{"healthcheck", "-admin-addr", strings.TrimPrefix(target.URL, "http://")}, lookup(nil), &buf); code != 0 {
		t.Fatalf("proxy must not intercept the probe: exit %d (%s)", code, buf.String())
	}
	if code := run([]string{"healthcheck", "-admin-addr", strings.TrimPrefix(redirect.URL, "http://")}, lookup(nil), &buf); code != 1 {
		t.Fatalf("a redirect is not liveness: exit %d", code)
	}
}

func TestHealthcheck_FallsBackToIPv6ForAnOmittedHost(t *testing.T) {
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()
	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if code := run([]string{"healthcheck", "-admin-addr", ":" + port}, lookup(nil), &buf); code != 0 {
		t.Fatalf("IPv6 fallback failed: exit %d (%s)", code, buf.String())
	}
}
