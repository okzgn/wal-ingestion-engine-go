package server

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/signature"
)

// Errors returned by Verifier.Verify.
var (
	ErrMissingSignature = errors.New("missing signature")
	ErrBadSignature     = errors.New("invalid signature")
	ErrBadTimestamp     = errors.New("missing, malformed or stale timestamp")
	ErrUnknownScheme    = errors.New("unknown signature scheme")
)

// Scheme is kept as an alias for callers of this package; the identifiers and
// defaults live in internal/signature so config and server cannot drift.
type Scheme = signature.Scheme

const (
	SchemeGeneric = signature.Generic
	SchemeGitHub  = signature.GitHub
	SchemeStripe  = signature.Stripe
	SchemeSlack   = signature.Slack
)

// ValidScheme reports whether name is a known signature scheme.
func ValidScheme(name string) bool { return signature.Valid(name) }

// SchemeHeaders returns the signature and timestamp headers a scheme reads,
// after applying the configured overrides (empty = the scheme's own).
func SchemeHeaders(scheme Scheme, signatureHeader, timestamp string) (sig, ts string) {
	return signature.Headers(scheme, signatureHeader, timestamp)
}

// Verifier checks webhook signatures.
type Verifier struct {
	scheme    Scheme
	secret    []byte
	tolerance time.Duration
	useTime   bool // generic scheme only: a timestamp header is configured
	now       func() time.Time
}

// NewVerifier returns a Verifier for the generic scheme. useTimestamp enables
// the replay check.
func NewVerifier(secret string, useTimestamp bool, tolerance time.Duration) *Verifier {
	return NewSchemeVerifier(SchemeGeneric, secret, useTimestamp, tolerance)
}

// NewSchemeVerifier returns a Verifier for scheme. useTimestamp only matters
// for the generic scheme, where the timestamp header is optional. Callers that
// pass configuration must validate the scheme first; an unknown scheme never
// falls back to generic here.
func NewSchemeVerifier(scheme Scheme, secret string, useTimestamp bool, tolerance time.Duration) *Verifier {
	if tolerance <= 0 {
		tolerance = 5 * time.Minute
	}
	if scheme == "" {
		scheme = SchemeGeneric
	}
	return &Verifier{scheme: scheme, secret: []byte(secret), useTime: useTimestamp, tolerance: tolerance, now: time.Now}
}

// Verify validates signature (and timestamp, for the schemes that carry it in
// its own header) against the raw body.
func (v *Verifier) Verify(signatureHeader, timestamp string, body []byte) error {
	signatureHeader = strings.TrimSpace(signatureHeader)
	if signatureHeader == "" {
		return ErrMissingSignature
	}
	switch v.scheme {
	case SchemeStripe:
		return v.verifyStripe(signatureHeader, body)
	case SchemeSlack:
		ts := strings.TrimSpace(timestamp)
		if err := v.fresh(ts); err != nil {
			return err
		}
		digest, ok := strings.CutPrefix(signatureHeader, "v0=")
		if !ok {
			return ErrBadSignature
		}
		return v.match(digest, "v0:"+ts+":", body)
	case SchemeGitHub:
		digest, ok := strings.CutPrefix(signatureHeader, "sha256=")
		if !ok {
			return ErrBadSignature
		}
		return v.match(digest, "", body)
	case SchemeGeneric:
		prefix := ""
		if v.useTime {
			ts := strings.TrimSpace(timestamp)
			if err := v.fresh(ts); err != nil {
				return err
			}
			prefix = ts + "."
		}
		return v.match(strings.TrimPrefix(signatureHeader, "sha256="), prefix, body)
	default:
		return ErrUnknownScheme
	}
}

// verifyStripe parses "t=<unix>,v1=<hex>,v1=<hex>,v0=<hex>". Unknown fields
// are ignored, as Stripe asks, so the header can grow new versions.
func (v *Verifier) verifyStripe(header string, body []byte) error {
	var ts string
	var digests []string
	for _, part := range strings.Split(header, ",") {
		key, value, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch key {
		case "t":
			ts = value
		case "v1":
			digests = append(digests, value)
		}
	}
	if err := v.fresh(ts); err != nil {
		return err
	}
	if len(digests) == 0 {
		return ErrBadSignature
	}
	want := v.mac(ts+".", body)
	for _, d := range digests {
		if got, err := hex.DecodeString(d); err == nil && hmac.Equal(got, want) {
			return nil
		}
	}
	return ErrBadSignature
}

// fresh checks that ts (unix seconds) is within the tolerance of now. It
// compares integer seconds instead of converting the received value to a
// time.Time or taking the absolute value of a saturated duration, so an
// extreme timestamp can never wrap into the accepted window.
func (v *Verifier) fresh(ts string) error {
	secs, err := strconv.ParseInt(strings.TrimSpace(ts), 10, 64)
	if err != nil {
		return ErrBadTimestamp
	}
	now := v.now()
	lower, upper := now.Add(-v.tolerance), now.Add(v.tolerance)
	lo := lower.Unix()
	if lower.Nanosecond() != 0 {
		// The exact lower bound lies inside second lo; a timestamp at the
		// start of that second is already outside.
		lo++
	}
	if secs < lo || secs > upper.Unix() {
		return ErrBadTimestamp
	}
	return nil
}

func (v *Verifier) mac(prefix string, body []byte) []byte {
	mac := hmac.New(sha256.New, v.secret)
	mac.Write([]byte(prefix))
	mac.Write(body)
	return mac.Sum(nil)
}

// match compares a hex digest with the MAC of prefix+body in constant time.
func (v *Verifier) match(hexDigest, prefix string, body []byte) error {
	got, err := hex.DecodeString(hexDigest)
	if err != nil {
		return ErrBadSignature
	}
	if !hmac.Equal(got, v.mac(prefix, body)) {
		return ErrBadSignature
	}
	return nil
}
