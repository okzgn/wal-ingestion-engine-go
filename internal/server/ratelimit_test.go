package server

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// forwarded is a message that comes through a proxy.
func forwarded(from string) string {
	return fmt.Sprintf("POST /webhook HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: %s\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}", from)
}

// One customer owns every address of a /64: counting them one by one is no
// limit at all.
func TestRateLimit_CountsAnIPv6NetworkAsOneClient(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		same bool
	}{
		{"2001:db8::1", "2001:db8::ffff:2", true},
		{"2001:db8::1", "2001:db8:0:1::1", false},
		{"192.0.2.1", "::ffff:192.0.2.1", true},
		{"192.0.2.1", "192.0.2.2", false},
	} {
		s := newServer(t, &fakeAppender{}, func(c *Config) {
			c.RateLimitPerMinute = 1
			c.TrustedProxies = []string{"127.0.0.1"}
		})
		url := serve(t, s)
		first, second := exchange(t, url, forwarded(tc.a)), exchange(t, url, forwarded(tc.b))
		if !strings.HasPrefix(first, "HTTP/1.1 200") || strings.HasPrefix(second, "HTTP/1.1 429") != tc.same {
			t.Errorf("%s, then %s: %.20q, %.20q", tc.a, tc.b, first, second)
		}
	}
}

// Some load balancers send "address:port", which is no address: every client
// then shares the limit of the proxy, and nothing said so.
func TestRateLimit_WarnsWhenTheProxyHidesTheClient(t *testing.T) {
	for from, warn := range map[string]bool{"192.0.2.1:51000": true, "unknown": true, "": true, "192.0.2.1": false} {
		var logs lockedBuffer
		s, err := New(Config{RateLimitPerMinute: 5, TrustedProxies: []string{"127.0.0.1"}, ReadTimeout: time.Second, IdleTimeout: time.Second},
			&fakeAppender{}, nil, slog.New(slog.NewTextHandler(&logs, nil)))
		if err != nil {
			t.Fatal(err)
		}
		exchange(t, serve(t, s), forwarded(from))
		if got := strings.Contains(logs.String(), "shares one rate limit"); got != warn {
			t.Errorf("X-Forwarded-For %q: warned = %v, want %v (%s)", from, got, warn, logs.String())
		}
	}
}
