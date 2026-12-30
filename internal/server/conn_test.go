package server

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func dialServer(t *testing.T, url string) net.Conn {
	t.Helper()
	addr, _, _ := strings.Cut(strings.TrimPrefix(url, "http://"), "/")
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(15 * time.Second))
	return c
}

// exchange sends raw bytes and returns everything the server answers until it
// closes the connection.
func exchange(t *testing.T, url, raw string) string {
	t.Helper()
	c := dialServer(t, url)
	_, _ = io.WriteString(c, raw)
	b, _ := io.ReadAll(c)
	return string(b)
}

// A refused body is not read, and closing a connection with unread data resets
// it. A sender that writes its whole request before it reads the answer, as most
// do, never saw the 413: only a broken connection, which it would retry.
func TestRefusals_ReachASenderThatWritesFirst(t *testing.T) {
	const size = 5 << 20
	for name, tc := range map[string]struct {
		mutate func(*Config)
		path   string
		header string
		want   int
	}{
		"too large":    {path: "/webhook", want: 413},
		"not found":    {path: "/other", want: 404},
		"encoding":     {path: "/webhook", header: "Content-Encoding: gzip\r\n", want: 415},
		"headers":      {path: "/webhook", header: "X-Big: " + strings.Repeat("a", 9000) + "\r\n", want: 431},
		"malformed":    {path: "/webhook", header: "X-Bad : 1\r\n", want: 400},
		"no memory":    {func(c *Config) { c.MaxMessageSize = 8 << 20; c.MaxBodyMemory = 1 << 20 }, "/webhook", "", 503},
		"rate limited": {func(c *Config) { c.RateLimitPerMinute = 1 }, "/webhook", "", 429},
	} {
		t.Run(name, func(t *testing.T) {
			url := serve(t, newServer(t, &fakeAppender{}, func(c *Config) {
				c.MaxMessageSize = 1024
				if tc.mutate != nil {
					tc.mutate(c)
				}
			}))
			if tc.want == 429 {
				if code, _ := do(t, url, strings.NewReader("{}")); code != 200 {
					t.Fatalf("the first request got %d", code)
				}
			}
			c := dialServer(t, url)
			fmt.Fprintf(c, "POST %s HTTP/1.1\r\nHost: x\r\n%sContent-Length: %d\r\n\r\n", tc.path, tc.header, size)
			chunk := bytes.Repeat([]byte("a"), 64<<10)
			for sent := 0; sent < size; sent += len(chunk) {
				if _, err := c.Write(chunk); err != nil {
					t.Fatalf("the connection broke after %d KiB: %v", sent>>10, err)
				}
			}
			resp, err := http.ReadResponse(bufio.NewReader(c), nil)
			if err != nil {
				t.Fatalf("no answer: %v", err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tc.want || !resp.Close {
				t.Fatalf("status %d, close = %v; want %d and the connection closed", resp.StatusCode, resp.Close, tc.want)
			}
		})
	}
}

// Waiting for the sender has a limit: one that does not go away, or that sends
// for ever, cannot keep its connection.
func TestRefusals_DoNotWaitForEver(t *testing.T) {
	url := serve(t, newServer(t, &fakeAppender{}, func(c *Config) { c.MaxMessageSize = 1024 }))
	// Enough of the body for the server to answer without waiting for more.
	request := "POST /webhook HTTP/1.1\r\nHost: x\r\nContent-Length: 999999999\r\n\r\n" + strings.Repeat("a", 20000)

	silent := dialServer(t, url)
	_, _ = io.WriteString(silent, request)
	if b, err := io.ReadAll(silent); err != nil || !strings.HasPrefix(string(b), "HTTP/1.1 413") {
		t.Fatalf("got %.60q, %v", b, err)
	}
	endless := dialServer(t, url)
	_, _ = io.WriteString(endless, request)
	chunk, sent := bytes.Repeat([]byte("a"), 64<<10), 0
	for ; sent < 10*lingerBytes; sent += len(chunk) {
		if _, err := endless.Write(chunk); err != nil {
			break
		}
	}
	if sent >= 10*lingerBytes {
		t.Errorf("the server swallowed %d MiB of a request it had refused", sent>>20)
	}
	// A closed connection answers what still arrives with a reset, and then the
	// next write fails.
	for deadline := time.Now().Add(15 * time.Second); ; {
		time.Sleep(lingerIdle + lingerIdle/2)
		if _, err := silent.Write([]byte("a")); err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the connection of a silent sender is still open")
		}
	}
}

// The error of a header that fasthttp cannot parse used to be logged with the
// request that carried it: its URL, its signature and the start of its body.
func TestHeaderErrors_DoNotLogTheRequest(t *testing.T) {
	for name, headers := range map[string]string{
		"two hosts":           " HTTP/1.1\r\nHost: a\r\nHost: a\r\nContent-Length: 15\r\n",
		"two content lengths": " HTTP/1.1\r\nHost: a\r\nContent-Length: 15\r\nContent-Length: 15\r\n",
		"space before colon":  " HTTP/1.1\r\nHost: a\r\nX-Bad : 1\r\nContent-Length: 15\r\n",
		"bad protocol":        " http/1.1\r\nHost: a\r\nContent-Length: 15\r\n",
	} {
		var logs lockedBuffer
		s, err := New(Config{ReadTimeout: time.Second, IdleTimeout: time.Second}, &fakeAppender{}, nil, slog.New(slog.NewTextHandler(&logs, nil)))
		if err != nil {
			t.Fatal(err)
		}
		got := exchange(t, serve(t, s), "POST /webhook?token=S3CRET"+headers+"X-Hub-Signature-256: sha256=S3CRET\r\n\r\n{\"card\":\"4242\"}")
		if !strings.HasPrefix(got, "HTTP/1.1 400 ") {
			t.Errorf("%s: %.60q", name, got)
		}
		if l := logs.String(); !strings.Contains(l, "request failed") || strings.Contains(l, "S3CRET") || strings.Contains(l, "4242") {
			t.Errorf("%s: logged %s", name, l)
		}
	}
}

// flakyListener runs out of file descriptors once.
type flakyListener struct {
	net.Listener
	failed bool
}

func (l *flakyListener) Accept() (net.Conn, error) {
	if !l.failed {
		l.failed = true
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: syscall.EMFILE}
	}
	return l.Listener.Accept()
}

// A connection that is refused never becomes a request: without these lines and
// counters, an engine at MAX_CONNECTIONS or out of descriptors looked idle.
func TestConnections_RefusalsAreVisible(t *testing.T) {
	var logs lockedBuffer
	s, err := New(Config{MaxConnections: 1, ReadTimeout: 15 * time.Second, IdleTimeout: 15 * time.Second}, &fakeAppender{}, nil, slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if open, refused := s.Connections(); open != 0 || refused != 0 {
		t.Fatalf("before serving: open = %d, refused = %d", open, refused)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = s.Serve(&flakyListener{Listener: ln}) }()
	t.Cleanup(func() { _ = s.Shutdown(time.Second) })
	url := "http://" + ln.Addr().String()
	dialServer(t, url) // takes the only place
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if open, _ := s.Connections(); open == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the first connection was never counted")
		}
	}
	// Nothing is sent: closing with unread data could reset the answer away.
	if got := exchange(t, url, ""); !strings.HasPrefix(got, "HTTP/1.1 503") {
		t.Fatalf("got %.60q", got)
	}
	if _, refused := s.Connections(); refused != 1 {
		t.Errorf("refused = %d, want 1", refused)
	}
	for _, want := range []string{"cannot accept connections", "MAX_CONNECTIONS"} {
		// The second line is written after the refused connection is closed.
		for deadline := time.Now().Add(15 * time.Second); !strings.Contains(logs.String(), want); time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("no %q in the log: %s", want, logs.String())
			}
		}
	}
}
