package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	stdlog "log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/config"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/sink"
)

// engine is serve running in-process.
type engine struct {
	addr, admin string
	stop        context.CancelFunc
	done        chan error
}

func startServe(t *testing.T, settings map[string]string) *engine {
	t.Helper()
	return startServeLogging(t, settings, io.Discard)
}

func startServeLogging(t *testing.T, settings map[string]string, out io.Writer) *engine {
	t.Helper()
	addr, admin := freeAddrs(t)
	env := map[string]string{"LISTEN_ADDR": addr, "ADMIN_ADDR": admin, "DATA_DIR": t.TempDir()}
	for k, v := range settings {
		env[k] = v
	}
	cfg, err := config.Load(nil, lookup(env))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &engine{addr: addr, admin: admin, stop: cancel, done: make(chan error, 1)}
	go func() { e.done <- serve(ctx, cfg, slog.New(slog.NewTextHandler(out, nil))) }()
	t.Cleanup(func() { cancel(); <-e.done })
	waitCond(t, "the listeners", func() bool {
		code, _ := e.get("/healthz")
		return code == http.StatusOK && e.post("{}") > 0
	})
	return e
}

// shutdown is what SIGTERM does.
func (e *engine) shutdown(t *testing.T) {
	t.Helper()
	e.stop()
	select {
	case err := <-e.done:
		e.done <- err // for the cleanup
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func (e *engine) get(path string) (int, string) {
	resp, err := client.Get("http://" + e.admin + path)
	if err != nil {
		return 0, err.Error()
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func (e *engine) postBody(body string) (int, string) {
	resp, err := client.Post("http://"+e.addr+"/webhook", "application/json", strings.NewReader(body))
	if err != nil {
		return 0, err.Error()
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func (e *engine) post(body string) int {
	code, _ := e.postBody(body)
	return code
}

func waitCond(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// received counts what a backend was sent, by message id, as soon as it gets it.
type received struct {
	mu    sync.Mutex
	count map[string]int
}

func (r *received) handler(answer func(w http.ResponseWriter)) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		var m struct {
			ID string `json:"id"`
		}
		b, _ := io.ReadAll(req.Body)
		_ = json.Unmarshal(b, &m)
		r.mu.Lock()
		if m.ID != "" {
			r.count[m.ID]++
		}
		r.mu.Unlock()
		answer(w)
	}
}

func (r *received) distinct() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.count)
}

// Restarting the engine (a deploy, say) must not make the backend see messages
// twice: the deliveries in flight are given time to finish. They used to be
// aborted, and the next start repeated up to WORKERS x SINK_CONCURRENCY.
func TestServe_GracefulRestartRepeatsNothing(t *testing.T) {
	got := &received{count: map[string]int{}}
	// After the first ones the backend does not answer until the engine is
	// stopping, so that some are in flight and others on disk however slow or
	// fast the machine is.
	const free = 20
	stopping := make(chan struct{})
	answer := sync.OnceFunc(func() { close(stopping) })
	var requests atomic.Int32
	backend := httptest.NewServer(got.handler(func(http.ResponseWriter) {
		if requests.Add(1) > free {
			<-stopping
		}
	}))
	defer backend.Close()
	defer answer()
	settings := map[string]string{
		"DATA_DIR": t.TempDir(), "SINK_URL": backend.URL, "ROTATION_INTERVAL": "50ms", "MAX_FILE_SIZE": "1KiB",
		"SINK_TIMEOUT": "1m", // waiting for the test to post everything is not a failure
	}
	const messages = 200
	e := startServe(t, settings)
	for i := range messages {
		if code := e.post(fmt.Sprintf(`{"id":"r%d"}`, i)); code != http.StatusOK {
			t.Fatalf("message %d: %d", i, code)
		}
	}
	waitCond(t, "deliveries in progress", func() bool { return got.distinct() > free })
	time.AfterFunc(200*time.Millisecond, answer)
	e.shutdown(t)
	if got.distinct() == messages {
		t.Fatal("everything was delivered before the restart: the test proves nothing")
	}

	startServe(t, settings)
	waitCond(t, "every message", func() bool { return got.distinct() == messages })
	time.Sleep(200 * time.Millisecond) // a repeated one would arrive now
	got.mu.Lock()
	defer got.mu.Unlock()
	for id, n := range got.count {
		if n != 1 {
			t.Errorf("%s was sent %d times, want exactly 1 (nothing crashed)", id, n)
		}
	}
}

// MIN_FREE_BYTES must reach the log, the answer to the sender and readiness.
func TestServe_DiskLowRefusesMessagesAndIsNotReady(t *testing.T) {
	e := startServe(t, map[string]string{"MIN_FREE_BYTES": "4000000GiB"}) // more than any disk has
	if code, body := e.postBody(`{"id":"x"}`); code != http.StatusServiceUnavailable || !strings.Contains(body, "disk_low") {
		t.Fatalf("got %d %s, want 503 disk_low", code, body)
	}
	if code, body := e.get("/readyz"); code != http.StatusServiceUnavailable || !strings.Contains(body, "disk is almost full") {
		t.Fatalf("readyz: %d %s", code, body)
	}
	if code, _ := e.get("/healthz"); code != http.StatusOK {
		t.Fatalf("healthz: %d; restarting the process would not make room", code)
	}
	code, body := e.get("/debug/vars")
	var vars struct {
		Low  int   `json:"disk_low"`
		Free int64 `json:"disk_free_bytes"`
	}
	if err := json.Unmarshal([]byte(body), &vars); err != nil || code != http.StatusOK || vars.Low != 1 || vars.Free <= 0 {
		t.Fatalf("vars: %d, %+v, %v", code, vars, err)
	}
}

// "SINK_PERMANENT_STATUSES=" is documented as "nothing is permanent". On its way
// to the sink the empty list used to become "not configured", and a rejected
// message was dead-lettered all the same.
func TestNewSink_EmptyPermanentStatusesMeansNone(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer backend.Close()
	for name, tc := range map[string]struct {
		env       map[string]string
		permanent bool
	}{
		"default": {map[string]string{"SINK_URL": backend.URL}, true},
		"empty":   {map[string]string{"SINK_URL": backend.URL, "SINK_PERMANENT_STATUSES": ""}, false},
	} {
		cfg, err := config.Load(nil, lookup(tc.env))
		if err != nil {
			t.Fatal(err)
		}
		err = newSink(cfg).Deliver(context.Background(), "f:1", []byte(`{}`))
		if err == nil || sink.IsPermanent(err) != tc.permanent {
			t.Errorf("%s: a 400 is permanent = %v (%v), want %v", name, sink.IsPermanent(err), err, tc.permanent)
		}
	}
}

// A secret with a stray newline (echo without -n in a Kubernetes Secret) looks
// right everywhere and answers 401 to everything.
func TestServe_WarnsAboutWhiteSpaceInTheSecret(t *testing.T) {
	for secret, want := range map[string]bool{"s3cret": false, "s3cret\n": true} {
		var out lockedBuffer
		startServeLogging(t, map[string]string{"WEBHOOK_SECRET": secret}, &out)
		if got := strings.Contains(out.String(), "white space"); got != want {
			t.Errorf("secret %q: warned = %v, want %v", secret, got, want)
		}
		if strings.Contains(out.String(), "s3cret") {
			t.Errorf("the secret itself was logged: %s", out.String())
		}
	}
}

// Trusting every address is right when only the proxy can reach the port. When
// that is not so, a client chooses the address it is counted by.
func TestServe_WarnsAboutTrustingEveryAddress(t *testing.T) {
	for _, tc := range []struct {
		proxies, limit string
		want           bool
	}{
		{"10.0.0.0/8, 0.0.0.0/0", "100", true},
		{"::/0", "100", true},
		{"10.0.0.0/8", "100", false},
		{"0.0.0.0/0", "0", false}, // nobody is counted
	} {
		var out lockedBuffer
		startServeLogging(t, map[string]string{"TRUSTED_PROXIES": tc.proxies, "RATE_LIMIT_PER_MINUTE": tc.limit}, &out)
		if got := strings.Contains(out.String(), "trusts every address"); got != tc.want {
			t.Errorf("TRUSTED_PROXIES=%s RATE_LIMIT_PER_MINUTE=%s: warned = %v, want %v", tc.proxies, tc.limit, got, tc.want)
		}
	}
}

// net/http reports what a destination sends out of turn to the standard logger,
// with up to 4 KiB of it: that may be the message it was sent.
func TestRun_LibrariesDoNotLogWhatTheyQuote(t *testing.T) {
	flags := stdlog.Flags()
	t.Cleanup(func() { stdlog.SetOutput(os.Stderr); stdlog.SetFlags(flags) })
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = busy.Close() }()
	var out lockedBuffer
	env := map[string]string{"LISTEN_ADDR": busy.Addr().String(), "ADMIN_ADDR": "", "DATA_DIR": t.TempDir(), "LOG_FORMAT": "json"}
	if code := run(nil, lookup(env), &out); code != 1 {
		t.Fatalf("exit code %d, want 1 (the port is busy): %s", code, out.String())
	}
	before := len(out.String())
	stdlog.Printf("Unsolicited response received on idle HTTP channel starting with %q; err=%v", `{"card":"4242"}`, nil)
	stdlog.Printf("a second line in the same second")
	logged := out.String()[before:]
	var line struct{ Level, Msg, Text string }
	if err := json.Unmarshal([]byte(logged), &line); err != nil {
		t.Fatalf("want one line of JSON, got %v: %s", err, logged)
	}
	if line.Level != "WARN" || !strings.HasPrefix(line.Text, "Unsolicited response") || strings.Contains(logged, "4242") {
		t.Fatalf("logged %s", logged)
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// One client that stalls its upload must not turn a clean stop into exit code 1.
func TestServe_StalledUploadDoesNotFailTheStop(t *testing.T) {
	e := startServe(t, map[string]string{"SHUTDOWN_TIMEOUT": "2s"})
	c, err := net.Dial("tcp", e.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_, _ = io.WriteString(c, "POST /webhook HTTP/1.1\r\nHost: a\r\nContent-Length: 60000\r\n\r\n"+strings.Repeat(" ", 20000))
	time.Sleep(200 * time.Millisecond)
	e.shutdown(t)
}
