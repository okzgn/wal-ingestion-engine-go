package server

import (
	"errors"
	"math"
	"strconv"
	"testing"
	"time"
)

func TestVerifier_FreshBoundaries(t *testing.T) {
	v := NewVerifier("k", true, 10*time.Second)
	now := time.Unix(1000, 500_000_000) // a fractional second
	v.now = func() time.Time { return now }
	body := []byte(`{}`)
	ok := func(ts int64) error {
		s := strconv.FormatInt(ts, 10)
		return v.Verify(sign("k", s, string(body)), s, body)
	}
	if err := ok(now.Unix()); err != nil {
		t.Fatalf("now: %v", err)
	}
	// now-10s = 990.5s; second 990 is before the exact bound.
	if err := ok(990); !errors.Is(err, ErrBadTimestamp) {
		t.Fatalf("lower second with fraction should be stale: %v", err)
	}
	if err := ok(991); err != nil {
		t.Fatalf("first second inside: %v", err)
	}
	// now+10s = 1010.5s; the integer second of the upper bound is inclusive.
	if err := ok(1010); err != nil {
		t.Fatalf("upper second: %v", err)
	}
	if err := ok(1011); !errors.Is(err, ErrBadTimestamp) {
		t.Fatalf("outside upper: %v", err)
	}
	if err := ok(math.MaxInt64); !errors.Is(err, ErrBadTimestamp) {
		t.Fatalf("extreme future: %v", err)
	}
	if err := ok(math.MinInt64); !errors.Is(err, ErrBadTimestamp) {
		t.Fatalf("extreme past: %v", err)
	}
}

func TestVerifier_UnknownSchemeNeverFallsBackToGeneric(t *testing.T) {
	v := NewSchemeVerifier(Scheme("paypal"), "k", false, time.Minute)
	if err := v.Verify(sign("k", "", "{}"), "", []byte("{}")); !errors.Is(err, ErrUnknownScheme) {
		t.Fatalf("unknown scheme: %v", err)
	}
}

func TestNew_RejectsUnknownScheme(t *testing.T) {
	if _, err := New(Config{SignatureScheme: Scheme("paypal")}, &fakeAppender{}, nil, quiet); err == nil {
		t.Fatal("server.New must reject an unknown scheme")
	}
	if _, err := New(Config{SignatureScheme: Scheme("GitHub"), Secret: "s"}, &fakeAppender{}, nil, quiet); err != nil {
		t.Fatalf("normalized scheme: %v", err)
	}
	if _, err := New(Config{SignatureScheme: SchemeGitHub, Secret: "s", TimestampHeader: "X-Ts"}, &fakeAppender{}, nil, quiet); err == nil {
		t.Fatal("GitHub must reject a separate timestamp header")
	}
	if _, err := New(Config{SignatureScheme: SchemeStripe, Secret: "s", TimestampHeader: "X-Ts"}, &fakeAppender{}, nil, quiet); err == nil {
		t.Fatal("Stripe must reject a separate timestamp header")
	}
	if _, err := New(Config{SignatureScheme: SchemeSlack}, &fakeAppender{}, nil, quiet); err == nil {
		t.Fatal("a non-generic scheme without a secret must be rejected")
	}
	if _, err := New(Config{SignatureScheme: SchemeGeneric, TimestampHeader: "X-Ts"}, &fakeAppender{}, nil, quiet); err == nil {
		t.Fatal("a timestamp header without a secret must be rejected")
	}
	if _, err := New(Config{SignatureScheme: SchemeSlack, Secret: "s", TimestampHeader: "X-Ts"}, &fakeAppender{}, nil, quiet); err != nil {
		t.Fatalf("Slack override: %v", err)
	}
}
