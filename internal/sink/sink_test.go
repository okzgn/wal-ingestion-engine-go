package sink

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func deliverTo(t *testing.T, handler http.HandlerFunc, mutate func(*HTTPConfig)) error {
	t.Helper()
	srv := httptest.NewServer(handler)
	defer srv.Close()
	cfg := HTTPConfig{URL: srv.URL, Timeout: time.Second}
	if mutate != nil {
		mutate(&cfg)
	}
	return NewHTTP(cfg).Deliver(context.Background(), "f:1", []byte(`{"a":1}`))
}

func TestHTTP_StatusClassification(t *testing.T) {
	tests := []struct {
		code      int
		wantErr   bool
		permanent bool
	}{
		{200, false, false},
		{204, false, false},
		{400, true, true},
		{413, true, true},
		{415, true, true},
		{422, true, true},
		// Misconfigurations an operator fixes: retry, never dead-letter.
		{401, true, false},
		{403, true, false},
		{404, true, false},
		{405, true, false},
		{408, true, false},
		{425, true, false},
		{429, true, false},
		{500, true, false},
		{503, true, false},
	}
	for _, tc := range tests {
		err := deliverTo(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(tc.code) }, nil)
		if (err != nil) != tc.wantErr {
			t.Errorf("%d: err=%v wantErr=%v", tc.code, err, tc.wantErr)
		}
		if err != nil && IsPermanent(err) != tc.permanent {
			t.Errorf("%d: permanent=%v want %v", tc.code, IsPermanent(err), tc.permanent)
		}
	}
}

func TestHTTP_PermanentStatusesAreConfigurable(t *testing.T) {
	custom := func(c *HTTPConfig) { c.PermanentStatuses = []int{404} }
	err := deliverTo(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(404) }, custom)
	if !IsPermanent(err) {
		t.Fatalf("404 configured as permanent, got %v", err)
	}
	err = deliverTo(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(400) }, custom)
	if err == nil || IsPermanent(err) {
		t.Fatalf("400 not in the configured list must be transient, got %v", err)
	}
}

// A redirect used to be followed: Go turns the POST into a GET without a body
// and a 200 on that GET was reported as a successful delivery.
// silentProxy forwards TCP connections to target until forget is called. From
// then on the open ones swallow everything, the way a firewall or a load
// balancer forgets a connection: no data, no reset. New ones work.
func silentProxy(t *testing.T, target string) (addr string, forget func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var (
		mu     sync.Mutex
		silent []*atomic.Bool
		conns  []net.Conn
	)
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	pipe := func(dst, src net.Conn, forgotten *atomic.Bool) {
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			if forgotten.Load() {
				if err != nil {
					return
				}
				continue
			}
			if n > 0 {
				_, _ = dst.Write(buf[:n])
			}
			if err != nil {
				_ = dst.Close()
				return
			}
		}
	}
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				_ = in.Close()
				continue
			}
			forgotten := new(atomic.Bool)
			mu.Lock()
			silent, conns = append(silent, forgotten), append(conns, in, out)
			mu.Unlock()
			go pipe(out, in, forgotten)
			go pipe(in, out, forgotten)
		}
	}()
	return ln.Addr().String(), func() {
		mu.Lock()
		defer mu.Unlock()
		for _, s := range silent {
			s.Store(true)
		}
	}
}

// Over HTTP/2 every delivery shares one connection. When it is dropped without
// a word, a request that times out does not close it, and the next ones used to
// follow it into the hole: with the defaults, over a minute without delivering
// anything although the destination was healthy.
func TestHTTP_ReplacesASilentlyDroppedHTTP2Connection(t *testing.T) {
	var proto atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		proto.Store(int32(r.ProtoMajor))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	addr, forget := silentProxy(t, srv.Listener.Addr().String())

	s := NewHTTP(HTTPConfig{URL: "https://" + addr, Timeout: 500 * time.Millisecond, MaxConns: 4})
	defer s.CloseIdleConnections()
	s.client.Transport.(*http.Transport).TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	// Even the first one may need several attempts: on a busy machine the timeout
	// is short for a TLS handshake. Twenty are still far from that minute.
	deliver := func(what string) {
		for attempt := 1; ; attempt++ {
			err := s.Deliver(context.Background(), "f:1", []byte(`{}`))
			if err == nil {
				t.Logf("%s: delivered at attempt %d", what, attempt)
				return
			}
			if attempt == 20 {
				t.Fatalf("%s: not delivered after %d attempts: %v", what, attempt, err)
			}
		}
	}
	deliver("new connection")
	if proto.Load() != 2 {
		t.Fatalf("the test needs HTTP/2, got HTTP/%d", proto.Load())
	}
	forget()
	deliver("dead connection")
}

func TestHTTP_RedirectIsNotFollowed(t *testing.T) {
	for _, code := range []int{301, 302, 303, 307, 308} {
		var reached bool
		mux := http.NewServeMux()
		mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/v2/events", code)
		})
		mux.HandleFunc("/v2/events", func(w http.ResponseWriter, _ *http.Request) {
			reached = true
			w.WriteHeader(200)
		})
		srv := httptest.NewServer(mux)
		err := NewHTTP(HTTPConfig{URL: srv.URL + "/events", Timeout: time.Second}).Deliver(context.Background(), "k", []byte(`{"a":1}`))
		srv.Close()
		if err == nil {
			t.Fatalf("%d: a redirect must not count as a delivery", code)
		}
		if IsPermanent(err) {
			t.Fatalf("%d: a redirect is a misconfiguration to retry after, got permanent %v", code, err)
		}
		if reached {
			t.Fatalf("%d: the redirect target must never be requested", code)
		}
	}
}

func TestHTTP_ReusesAConnectionAfterADrainedResponse(t *testing.T) {
	var mu sync.Mutex
	newConns := 0
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(strings.Repeat("x", 8<<10)))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			mu.Lock()
			newConns++
			mu.Unlock()
		}
	}
	srv.Start()
	defer srv.Close()
	h := NewHTTP(HTTPConfig{URL: srv.URL, Timeout: time.Second})
	for i := 0; i < 2; i++ {
		if err := h.Deliver(context.Background(), "k", []byte(`{"a":1}`)); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if newConns != 1 {
		t.Fatalf("8 KiB response opened %d connections, want reuse (1)", newConns)
	}
}

func TestHTTP_SendsBodyHeadersAndIdempotencyKey(t *testing.T) {
	var got http.Header
	var gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
	}))
	defer srv.Close()

	h := NewHTTP(HTTPConfig{
		URL:           srv.URL,
		Timeout:       time.Second,
		Authorization: "Bearer t0k3n",
		Headers:       http.Header{"X-Tenant": {"acme"}, "Idempotency-Key": {"must-not-override"}},
	})
	if err := h.Deliver(context.Background(), "ingest_1.list:7", []byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	if gotBody != `{"a":1}` {
		t.Fatalf("body %q", gotBody)
	}
	for name, want := range map[string]string{
		"Idempotency-Key": "ingest_1.list:7",
		"Content-Type":    "application/json",
		"Authorization":   "Bearer t0k3n",
		"X-Tenant":        "acme",
	} {
		if v := got.Get(name); v != want {
			t.Errorf("%s = %q, want %q", name, v, want)
		}
	}
}

func TestHTTP_NetworkErrorIsTransient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close() // nobody listens any more

	err := NewHTTP(HTTPConfig{URL: url, Timeout: 200 * time.Millisecond}).Deliver(context.Background(), "k", []byte(`{}`))
	if err == nil || IsPermanent(err) {
		t.Fatalf("connection errors must be transient, got %v", err)
	}
}

func TestIsPermanent_Wrapped(t *testing.T) {
	err := errors.Join(errors.New("ctx"), &PermanentError{Err: errors.New("boom")})
	if !IsPermanent(err) {
		t.Fatal("wrapped PermanentError not detected")
	}
	if IsPermanent(errors.New("plain")) {
		t.Fatal("plain error reported as permanent")
	}
}

func TestNoop(t *testing.T) {
	if err := (Noop{}).Deliver(context.Background(), "k", nil); err != nil {
		t.Fatal(err)
	}
}

func TestParsePointer(t *testing.T) {
	for in, want := range map[string][]string{
		"/id":             {"id"},
		"/data/object/id": {"data", "object", "id"},
		"/a~1b/c~0d":      {"a/b", "c~d"},
		"/":               {""},
		"/items/0":        {"items", "0"},
	} {
		got, err := ParsePointer(in)
		if err != nil || fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("ParsePointer(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if got, err := ParsePointer(""); got != nil || err != nil {
		t.Errorf("the empty pointer means no pointer, got %v, %v", got, err)
	}
	for _, in := range []string{"id", "/a~", "/a~2"} {
		if _, err := ParsePointer(in); err == nil {
			t.Errorf("ParsePointer(%q) should fail", in)
		}
	}
}

func TestMessageKey_LastDuplicateWins(t *testing.T) {
	ptr := func(p string) []string { tokens, _ := ParsePointer(p); return tokens }
	cases := map[string]struct {
		doc  string
		want string
		ok   bool
	}{
		"duplicate scalar":     {`{"id":"first","id":"last"}`, "last", true},
		"duplicate non-scalar": {`{"id":"first","id":{"x":1}}`, "", false},
		"duplicate null":       {`{"id":"first","id":null}`, "", false},
		"nested duplicate":     {`{"a":{"id":"1","id":"2"}}`, "2", true},
	}
	for name, tc := range cases {
		got, ok := MessageKey([]byte(tc.doc), ptr("/id"))
		if name == "nested duplicate" {
			got, ok = MessageKey([]byte(tc.doc), ptr("/a/id"))
		}
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: got %q, %v; want %q, %v", name, got, ok, tc.want, tc.ok)
		}
	}
}

func TestHTTP_ProbeUsesNoPayloadOrIdempotency(t *testing.T) {
	var method string
	var idem, delivery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method = r.Method
		idem = r.Header.Get("Idempotency-Key")
		delivery = r.Header.Get(DeliveryIDHeader)
	}))
	defer srv.Close()
	h := NewHTTP(HTTPConfig{URL: srv.URL + "/events", ProbeURL: srv.URL + "/health", Timeout: time.Second})
	if err := h.Probe(context.Background()); err != nil {
		t.Fatal(err)
	}
	if method != http.MethodGet || idem != "" || delivery != "" {
		t.Fatalf("probe method=%s idem=%q delivery=%q", method, idem, delivery)
	}
}

func TestMessageKey(t *testing.T) {
	ptr := func(p string) []string { tokens, _ := ParsePointer(p); return tokens }
	doc := `{"id":"evt_1","n":12345678901234567890,"data":{"object":{"id":"ch_9"}},"items":[{"k":"first"}],"flag":true,"empty":"","sp":"a b","nl":"a\nb"}`
	for pointer, want := range map[string]string{
		"/id":             "evt_1",
		"/n":              "12345678901234567890", // exact: not rounded through a float
		"/data/object/id": "ch_9",
		"/items/0/k":      "first",
	} {
		if got, ok := MessageKey([]byte(doc), ptr(pointer)); !ok || got != want {
			t.Errorf("%s = %q, %v; want %q", pointer, got, ok, want)
		}
	}
	// No usable value: the engine key is kept.
	for _, pointer := range []string{"/missing", "/data", "/flag", "/empty", "/sp", "/nl", "/items/1", "/items/x", "/items/00", "/id/deeper"} {
		if got, ok := MessageKey([]byte(doc), ptr(pointer)); ok {
			t.Errorf("%s resolved to %q, want no key", pointer, got)
		}
	}
	if _, ok := MessageKey([]byte(doc), nil); ok {
		t.Error("no pointer, no key")
	}
	if _, ok := MessageKey([]byte(`{"id":"`+strings.Repeat("x", 300)+`"}`), ptr("/id")); ok {
		t.Error("a key too long for a header must be refused")
	}
	if _, ok := MessageKey([]byte(`[1,2`), ptr("/0")); ok {
		t.Error("invalid JSON has no key")
	}
}

// The sender retries after a timeout and the engine stores both copies: each
// has its own engine key, so only the sender's id lets the backend see that
// they are the same message.
func TestHTTP_KeyPointerDeduplicatesSenderRetries(t *testing.T) {
	var mu sync.Mutex
	var idem, delivery []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		idem = append(idem, r.Header.Get("Idempotency-Key"))
		delivery = append(delivery, r.Header.Get(DeliveryIDHeader))
		mu.Unlock()
	}))
	defer srv.Close()

	h := NewHTTP(HTTPConfig{URL: srv.URL, KeyPointer: "/id", Headers: http.Header{"X-Delivery-Id": {"must-not-override"}}})
	ctx := context.Background()
	for _, d := range []struct{ key, line string }{
		{"ingest_1.list:7", `{"id":"evt_42","n":1}`},
		{"ingest_2.list:3", `{"id":"evt_42","n":1}`}, // the sender's retry
		{"ingest_2.list:4", `{"no_id":true}`},        // nothing to point at
	} {
		if err := h.Deliver(ctx, d.key, []byte(d.line)); err != nil {
			t.Fatal(err)
		}
	}
	if fmt.Sprint(idem) != "[evt_42 evt_42 ingest_2.list:4]" {
		t.Fatalf("Idempotency-Key = %v", idem)
	}
	if fmt.Sprint(delivery) != "[ingest_1.list:7 ingest_2.list:3 ingest_2.list:4]" {
		t.Fatalf("%s = %v; it must always be the engine key", DeliveryIDHeader, delivery)
	}
}

// net/http quotes an answer that is not HTTP: it could fill the log and the
// dead-letter file, or bring back the token of the URL.
func TestHTTP_ErrorsAreBoundedAndDoNotQuoteTheAnswer(t *testing.T) {
	var answer atomic.Value
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_, _ = c.Read(make([]byte, 4096))
			_, _ = c.Write([]byte(answer.Load().(string)))
			_ = c.Close()
		}
	}()
	s := NewHTTP(HTTPConfig{URL: "http://" + ln.Addr().String() + "/hook?token=S3CRET", Timeout: 5 * time.Second})
	defer s.CloseIdleConnections()
	for name, a := range map[string]string{
		"echo":            "POST /hook?token=S3CRET HTTP/1.1\r\n\r\n",
		"binary":          strings.Repeat("\x00", 60<<10) + "\r\n\r\n",
		"huge line":       strings.Repeat("A", 1<<20) + "\r\n\r\n",
		"huge header":     "HTTP/1.1 200 OK\r\nX: " + strings.Repeat("A", 1<<20) + "\r\n\r\n",
		"bad header line": "HTTP/1.1 200 OK\r\n" + strings.Repeat("A", 60<<10) + "\r\n\r\n",
	} {
		answer.Store(a)
		err := s.Deliver(context.Background(), "f:1", []byte(`{}`))
		if err == nil || IsPermanent(err) || len(err.Error()) > 700 || strings.Contains(err.Error(), "S3CRET") {
			t.Errorf("%s: %d bytes, permanent=%v: %.200v", name, len(fmt.Sprint(err)), IsPermanent(err), err)
		}
	}
	// The cause is still there for errors.Is.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Deliver(ctx, "f:1", []byte(`{}`)); !errors.Is(err, context.Canceled) {
		t.Errorf("lost the cause: %v", err)
	}
}

// Many destinations take their token in the path or in the query string. Delivery errors are
// logged on every retry and stored in failed/*.bad, so they must not carry it.
func TestHTTP_ErrorsDoNotLeakTheURL(t *testing.T) {
	const secret = "s3cr3t-token"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://user:"+secret+"@elsewhere.example"+r.URL.RequestURI())
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	live := srv.URL
	defer srv.Close()
	gone := httptest.NewServer(http.NotFoundHandler())
	dead := gone.URL
	gone.Close()

	for name, base := range map[string]string{"redirect": live, "network error": dead} {
		h := NewHTTP(HTTPConfig{URL: base + "/hook/" + secret + "?token=" + secret, ProbeURL: base + "/up/" + secret, Timeout: 5 * time.Second})
		for op, err := range map[string]error{
			"deliver": h.Deliver(context.Background(), "f:1", []byte(`{}`)),
			"probe":   h.Probe(context.Background()),
		} {
			if err == nil {
				t.Fatalf("%s/%s: want an error", name, op)
			}
			if strings.Contains(err.Error(), secret) {
				t.Errorf("%s/%s leaks the secret: %v", name, op, err)
			}
		}
	}
}
