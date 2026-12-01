// Package signature is the single source of truth for the webhook signature
// schemes the engine understands: their identifiers, default headers and
// whether they carry a separate timestamp header. It deliberately depends on
// neither config nor server so both can consume it without an import cycle.
package signature

import "strings"

// Scheme is the way a sender signs its webhooks. Every scheme is HMAC-SHA256
// with a shared secret; they differ in the headers, in what exactly is signed
// and in how the digest is written.
type Scheme string

const (
	// Generic: "<header>: sha256=<hex>" (a bare hex digest is accepted too)
	// over the raw body. With a timestamp header the MAC covers
	// "<timestamp>.<body>" and the timestamp (unix seconds) must be fresh.
	Generic Scheme = "generic"
	// GitHub: "X-Hub-Signature-256: sha256=<hex>" over the raw body. GitHub
	// sends no timestamp, so there is no replay window.
	GitHub Scheme = "github"
	// Stripe: "Stripe-Signature: t=<unix>,v1=<hex>[,v1=<hex>...]" over
	// "<t>.<body>". The timestamp must be fresh.
	Stripe Scheme = "stripe"
	// Slack: "X-Slack-Signature: v0=<hex>" over "v0:<timestamp>:<body>", the
	// timestamp coming in X-Slack-Request-Timestamp and having to be fresh.
	Slack Scheme = "slack"
)

// Defaults describes the headers a scheme reads unless configured otherwise.
type Defaults struct {
	Signature string
	Timestamp string
	// UsesTimestampHeader reports whether the scheme reads a separate
	// timestamp header at all. Generic's is optional; Slack's is implicit.
	UsesTimestampHeader bool
}

var defaults = map[Scheme]Defaults{
	Generic: {Signature: "X-Signature-256", UsesTimestampHeader: true},
	GitHub:  {Signature: "X-Hub-Signature-256"},
	Stripe:  {Signature: "Stripe-Signature"},
	Slack:   {Signature: "X-Slack-Signature", Timestamp: "X-Slack-Request-Timestamp", UsesTimestampHeader: true},
}

// Normalize returns the canonical scheme name. An empty name means generic;
// upper and lower case are accepted.
func Normalize(name string) Scheme {
	s := Scheme(strings.ToLower(strings.TrimSpace(name)))
	if s == "" {
		return Generic
	}
	return s
}

// Valid reports whether name is a known signature scheme.
func Valid(name string) bool {
	_, ok := defaults[Normalize(name)]
	return ok
}

// Lookup returns the defaults of a known scheme.
func Lookup(scheme Scheme) (Defaults, bool) {
	d, ok := defaults[Normalize(string(scheme))]
	return d, ok
}

// Headers returns the signature and timestamp headers a scheme reads, after
// applying the configured overrides (empty = the scheme's own). A scheme that
// has no separate timestamp header always returns an empty timestamp header.
func Headers(scheme Scheme, signature, timestamp string) (sig, ts string) {
	d, ok := Lookup(scheme)
	if !ok {
		// An unknown scheme must never silently behave like generic.
		return "", ""
	}
	if signature == "" {
		signature = d.Signature
	}
	if !d.UsesTimestampHeader {
		return signature, ""
	}
	if timestamp == "" {
		timestamp = d.Timestamp
	}
	return signature, timestamp
}

// UsesTimestampHeader reports whether a scheme can read a separate timestamp
// header.
func UsesTimestampHeader(scheme Scheme) bool {
	d, ok := Lookup(scheme)
	return ok && d.UsesTimestampHeader
}
