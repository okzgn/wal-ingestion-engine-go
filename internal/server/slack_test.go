package server

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Slack registers a Request URL only if the answer to its url_verification
// request is the challenge it sent. The engine used to store it and answer "OK":
// the slack scheme was documented, but no URL could be registered against it.
func TestHandler_SlackURLVerification(t *testing.T) {
	const secret = "slack-signing-secret"
	signed := func(body, key string) map[string]string {
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		return map[string]string{
			"X-Slack-Request-Timestamp": ts,
			"X-Slack-Signature":         "v0=" + hexMAC(key, "v0:"+ts+":"+body),
		}
	}
	slack := func(c *Config) { c.SignatureScheme = SchemeSlack; c.Secret = secret }

	w := &fakeAppender{}
	s := newServer(t, w, slack)
	const handshake = `{"token": "Jhj5dZrVaK7ZwHHjRyZWjbDl", "challenge": "3eZbrw1aBm2rZgRNFdxV2595E9CY3gmdALWMmHkvFXO7tYXAYM8P", "type": "url_verification"}`
	code, body, hdr := post(t, s, handshake, signed(handshake, secret))
	if code != 200 || body != "3eZbrw1aBm2rZgRNFdxV2595E9CY3gmdALWMmHkvFXO7tYXAYM8P" {
		t.Fatalf("got %d %q, want the challenge", code, body)
	}
	if ct := hdr.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("Content-Type = %q, want text/plain", ct)
	}
	// Whoever cannot sign gets nothing back but a refusal.
	if code, body, _ := post(t, s, handshake, signed(handshake, "another key")); code != 401 || strings.Contains(body, "3eZb") {
		t.Fatalf("a request with a bad signature got %d %q", code, body)
	}
	if got := w.got(); len(got) != 0 {
		t.Fatalf("the handshake is not a message, but %q was stored", got)
	}

	// Everything else is an event, whatever it talks about.
	events := []string{
		`{"type":"event_callback","event":{"text":"what is url_verification?","challenge":"x"}}`,
		`{"type":"url_verification"}`,
		`{"type":"url_verification","challenge":7}`,
		`["url_verification"]`,
	}
	for _, e := range events {
		if code, body, _ := post(t, s, e, signed(e, secret)); code != 200 || body != "OK" {
			t.Errorf("%s: got %d %q, want 200 OK", e, code, body)
		}
	}
	if got := w.got(); !slices.Equal(got, events) {
		t.Errorf("stored %q, want %q", got, events)
	}

	// Another scheme, or none, has no such handshake: it would echo what anybody
	// sends, and drop a message that looks like it.
	for name, mutate := range map[string]func(*Config){"no secret": nil, "github": func(c *Config) { c.SignatureScheme = SchemeGitHub; c.Secret = secret }} {
		w := &fakeAppender{}
		s := newServer(t, w, mutate)
		h := map[string]string{"X-Hub-Signature-256": "sha256=" + hexMAC(secret, handshake)}
		if code, body, _ := post(t, s, handshake, h); code != 200 || body != "OK" || len(w.got()) != 1 {
			t.Errorf("%s: got %d %q with %d stored, want it stored as any other message", name, code, body, len(w.got()))
		}
	}
}
