package server

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func expectConn(t *testing.T, url string) (net.Conn, *bufio.Reader) {
	t.Helper()
	addr := strings.TrimSuffix(strings.TrimPrefix(url, "http://"), "/webhook")
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	_ = c.SetDeadline(time.Now().Add(15 * time.Second))
	return c, bufio.NewReader(c)
}

func TestExpect_RefusesBeforeReadingTheBody(t *testing.T) {
	s := newServer(t, &fakeAppender{}, func(c *Config) { c.MaxMessageSize = 1024 })
	url := serve(t, s)
	c, br := expectConn(t, url)
	defer c.Close()
	fmt.Fprintf(c, "POST /webhook HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 5000\r\nExpect: 100-continue\r\n\r\n")
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d, want 413 before the body", resp.StatusCode)
	}
}

func TestExpect_BacklogRejectionDoesNotReadTheBody(t *testing.T) {
	w := &fakeAppender{}
	s := mustServer(t, Config{MaxMessageSize: 1024, MaxBacklogBytes: 10, AckTimeout: time.Second}, w, fakeSpool{backlog: 11})
	url := serve(t, s)
	c, br := expectConn(t, url)
	defer c.Close()
	fmt.Fprintf(c, "POST /webhook HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n")
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503 before the body", resp.StatusCode)
	}
	if len(w.got()) != 0 {
		t.Fatal("a full backlog must not admit a message")
	}
}

func TestExpect_ContinueThenDurable200(t *testing.T) {
	w := &fakeAppender{}
	s := newServer(t, w, nil)
	url := serve(t, s)
	c, br := expectConn(t, url)
	defer c.Close()
	body := `{"ok":1}`
	fmt.Fprintf(c, "POST /webhook HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\nExpect: 100-continue\r\n\r\n", len(body))
	cont, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = cont.Body.Close()
	if cont.StatusCode != http.StatusContinue {
		t.Fatalf("status %d, want 100", cont.StatusCode)
	}
	if _, err := c.Write([]byte(body)); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("final status %d", resp.StatusCode)
	}
	if got := w.got(); len(got) != 1 || got[0] != body {
		t.Fatalf("stored %v", got)
	}
}

type unavailableAppender struct{ *fakeAppender }

func (unavailableAppender) Healthy() bool { return false }

func TestExpect_RejectsDegradedWALBeforeContinue(t *testing.T) {
	w := unavailableAppender{&fakeAppender{}}
	s := newServer(t, w, nil)
	c, br := expectConn(t, serve(t, s))
	defer c.Close()
	if _, err := fmt.Fprint(c, "POST /webhook HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || len(w.got()) != 0 {
		t.Fatalf("degraded WAL should reject before consuming a body; got %d", resp.StatusCode)
	}
}

func TestBody_TruncatedChunkedRequestDoesNotReachWAL(t *testing.T) {
	w := &fakeAppender{}
	s := newServer(t, w, func(c *Config) { c.MaxBodyMemory = 4 << 20 })
	c, br := expectConn(t, serve(t, s))
	defer c.Close()
	// The first chunk is already valid JSON. The second one is incomplete.
	if _, err := fmt.Fprint(c, "POST /webhook HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n4\r\n "); err != nil {
		t.Fatal(err)
	}
	if err := c.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || len(w.got()) != 0 || s.bodyMem.Load() != 0 {
		t.Fatalf("truncated request: status=%d, stored=%v, reserved=%d", resp.StatusCode, w.got(), s.bodyMem.Load())
	}
}
