package signature

import "testing"

func TestNormalizeValidAndHeaders(t *testing.T) {
	if Normalize("") != Generic || Normalize(" GitHub ") != GitHub {
		t.Fatal("normalization changed")
	}
	if Valid("paypal") || !Valid("stripe") {
		t.Fatal("validity changed")
	}
	sig, ts := Headers(GitHub, "", "X-Ts")
	if sig != "X-Hub-Signature-256" || ts != "" {
		t.Fatalf("GitHub headers = %q, %q", sig, ts)
	}
	sig, ts = Headers(Slack, "X-Sig", "X-Ts")
	if sig != "X-Sig" || ts != "X-Ts" {
		t.Fatalf("Slack override = %q, %q", sig, ts)
	}
	if UsesTimestampHeader(GitHub) {
		t.Fatal("GitHub cannot use a separate timestamp header")
	}
}
