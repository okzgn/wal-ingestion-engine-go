package config

import (
	"strings"
	"testing"
	"time"
)

// env mimics os.LookupEnv over a map: a key that is present but empty is set.
func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestLoad_Defaults(t *testing.T) {
	c, err := Load(nil, env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.ListenAddr != ":8080" || c.DataDir != "./data" || c.MaxMessageSize != 1<<20 ||
		c.Workers != 4 || c.SinkConcurrency != 8 || c.AckTimeout != 5*time.Second || c.AdminAddr != "127.0.0.1:9090" {
		t.Fatalf("unexpected defaults: %+v", c)
	}
	if c.WebhookSecret != "" || c.SinkURL != "" || c.SinkAuthorization != "" || len(c.TrustedProxies) != 0 {
		t.Fatal("secret, sink, sink auth and trusted proxies must be off by default")
	}
	if len(c.SinkPermanentStatuses) != 4 || c.SinkPermanentStatuses[0] != 400 || c.SinkPermanentStatuses[3] != 422 {
		t.Fatalf("default permanent statuses: %v", c.SinkPermanentStatuses)
	}
	if c.ProxyHeader != "X-Forwarded-For" {
		t.Fatalf("default proxy header: %q", c.ProxyHeader)
	}
}

func TestLoad_Precedence_FlagOverEnvOverDefault(t *testing.T) {
	e := env(map[string]string{"LISTEN_ADDR": ":9000", "WORKERS": "2", "MAX_FILE_SIZE": "2MiB"})
	c, err := Load([]string{"-workers", "8"}, e)
	if err != nil {
		t.Fatal(err)
	}
	if c.ListenAddr != ":9000" {
		t.Errorf("env should override default, got %q", c.ListenAddr)
	}
	if c.Workers != 8 {
		t.Errorf("flag should override env, got %d", c.Workers)
	}
	if c.MaxFileSize != 2<<20 {
		t.Errorf("size parsing: %d", c.MaxFileSize)
	}
}

// "ADMIN_ADDR=" used to be indistinguishable from an unset variable and
// silently restored the default, so the documented "empty = disabled" never
// worked through the environment.
func TestLoad_EmptyEnvCountsAsSet(t *testing.T) {
	c, err := Load(nil, env(map[string]string{"ADMIN_ADDR": ""}))
	if err != nil {
		t.Fatal(err)
	}
	if c.AdminAddr != "" {
		t.Fatalf("ADMIN_ADDR= must disable the admin listener, got %q", c.AdminAddr)
	}
	if _, err := Load(nil, env(map[string]string{"LISTEN_ADDR": ""})); err == nil || !strings.Contains(err.Error(), "LISTEN_ADDR") {
		t.Fatalf("an explicitly empty LISTEN_ADDR must be rejected, got %v", err)
	}
	c, err = Load([]string{"-admin-addr", ""}, env(nil))
	if err != nil || c.AdminAddr != "" {
		t.Fatalf("empty flag: %v %q", err, c.AdminAddr)
	}
}

func TestLoad_SecretsAreEnvOnly(t *testing.T) {
	c, err := Load(nil, env(map[string]string{"WEBHOOK_SECRET": "s", "SINK_URL": "http://localhost:9000", "SINK_AUTHORIZATION": "Bearer t", "SINK_HEADERS": "X-Api-Key: k"}))
	if err != nil || c.WebhookSecret != "s" || c.SinkAuthorization != "Bearer t" || c.SinkHeaders.Get("X-Api-Key") != "k" {
		t.Fatalf("secrets via env: %v %+v", err, c)
	}
	for _, flag := range []string{"-webhook-secret", "-sink-authorization", "-sink-headers"} {
		if _, err := Load([]string{flag, "x"}, env(nil)); err == nil {
			t.Errorf("%s would leak in the process list and must not exist", flag)
		}
	}
}

func TestLoad_SinkSettings(t *testing.T) {
	c, err := Load(nil, env(map[string]string{
		"SINK_URL":                "https://api.example.com/events",
		"SINK_HEADERS":            "X-Tenant: acme, Accept: application/json\nX-Empty:",
		"SINK_PERMANENT_STATUSES": "400, 404,422",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.SinkHeaders.Get("X-Tenant") != "acme" || c.SinkHeaders.Get("Accept") != "application/json" || c.SinkHeaders.Get("X-Empty") != "" {
		t.Fatalf("headers: %v", c.SinkHeaders)
	}
	if _, ok := c.SinkHeaders["X-Empty"]; !ok {
		t.Fatal("an empty header value is still a header")
	}
	if len(c.SinkPermanentStatuses) != 3 || c.SinkPermanentStatuses[1] != 404 {
		t.Fatalf("statuses: %v", c.SinkPermanentStatuses)
	}
	c, err = Load([]string{"-sink-permanent-statuses", ""}, env(nil))
	// Never nil: the sink reads nil as "not configured" and applies its defaults.
	if err != nil || c.SinkPermanentStatuses == nil || len(c.SinkPermanentStatuses) != 0 {
		t.Fatalf("an empty list means nothing is permanent: %v %#v", err, c.SinkPermanentStatuses)
	}
}

func TestLoad_TrustedProxies(t *testing.T) {
	c, err := Load(nil, env(map[string]string{"TRUSTED_PROXIES": "10.0.0.1, 192.168.0.0/16,fd00::/8", "PROXY_HEADER": "X-Real-IP"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.TrustedProxies) != 3 || c.ProxyHeader != "X-Real-IP" {
		t.Fatalf("%v %q", c.TrustedProxies, c.ProxyHeader)
	}
}

func TestLoad_Errors(t *testing.T) {
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want string
	}{
		{"bad int", nil, map[string]string{"WORKERS": "many"}, "WORKERS"},
		{"bad duration", nil, map[string]string{"ACK_TIMEOUT": "soon"}, "ACK_TIMEOUT"},
		{"bad size", nil, map[string]string{"MAX_FILE_SIZE": "huge"}, "MAX_FILE_SIZE"},
		{"bad bool", nil, map[string]string{"ADMIN_PPROF": "maybe"}, "ADMIN_PPROF"},
		{"zero workers", nil, map[string]string{"WORKERS": "0"}, "WORKERS must be at least 1"},
		{"zero sink concurrency", nil, map[string]string{"SINK_CONCURRENCY": "0"}, "SINK_CONCURRENCY"},
		{"huge sink concurrency", nil, map[string]string{"SINK_CONCURRENCY": "65"}, "SINK_CONCURRENCY"},
		{"tiny message limit", nil, map[string]string{"MAX_MESSAGE_SIZE": "10"}, "MAX_MESSAGE_SIZE"},
		// R9: above the reader's line limit a message was acknowledged and then truncated.
		{"message limit above the reader's", nil, map[string]string{"MAX_MESSAGE_SIZE": "32MiB", "MAX_BATCH_BYTES": "32MiB"}, "MAX_MESSAGE_SIZE must not exceed 16MiB"},
		{"write <= ack", nil, map[string]string{"WRITE_TIMEOUT": "5s", "ACK_TIMEOUT": "5s"}, "WRITE_TIMEOUT"},
		{"inflight below message", nil, map[string]string{"MAX_INFLIGHT_BYTES": "1KiB"}, "MAX_INFLIGHT_BYTES"},
		{"batch without room for the terminator", nil, map[string]string{"MAX_BATCH_BYTES": "1048576"}, "MAX_MESSAGE_SIZE+1"},
		{"huge batch", nil, map[string]string{"MAX_BATCH_BYTES": "65MiB"}, "MAX_BATCH_BYTES must not exceed"},
		{"body memory below two copies of the message", nil, map[string]string{"MAX_BODY_MEMORY": "2MiB"}, "2*MAX_MESSAGE_SIZE+1"},
		{"bad sink url", nil, map[string]string{"SINK_URL": "ftp://x"}, "SINK_URL"},
		{"credentials in sink url", nil, map[string]string{"SINK_URL": "https://user:pass@x.example/e"}, "SINK_AUTHORIZATION"},
		{"bad sink header", nil, map[string]string{"SINK_HEADERS": "no colon"}, "SINK_HEADERS"},
		{"invalid header name", nil, map[string]string{"SINK_HEADERS": "Bad Name: v"}, "SINK_HEADERS"},
		{"reserved header", nil, map[string]string{"SINK_HEADERS": "idempotency-key: v"}, "Idempotency-Key"},
		{"bad key pointer", nil, map[string]string{"SINK_KEY_JSON_POINTER": "id"}, "SINK_KEY_JSON_POINTER"},
		{"bad key pointer escape", nil, map[string]string{"SINK_KEY_JSON_POINTER": "/a~2b"}, "SINK_KEY_JSON_POINTER"},
		{"host header", nil, map[string]string{"SINK_HEADERS": "Host: evil"}, "Host"},
		{"control byte in a header", nil, map[string]string{"SINK_HEADERS": "X-Test: a\x7fb"}, "SINK_HEADERS"},
		{"control byte in the authorization", nil, map[string]string{"SINK_URL": "https://sink.example/e", "SINK_AUTHORIZATION": "Bearer a\rb"}, "SINK_AUTHORIZATION"},
		{"probe without a sink", nil, map[string]string{"SINK_PROBE_URL": "http://sink.example/health"}, "requires SINK_URL"},
		{"probe of another origin", nil, map[string]string{"SINK_URL": "https://sink.example/e", "SINK_PROBE_URL": "https://other.example/health"}, "same scheme"},
		{"bad permanent status", nil, map[string]string{"SINK_PERMANENT_STATUSES": "200"}, "SINK_PERMANENT_STATUSES"},
		{"non-numeric status", nil, map[string]string{"SINK_PERMANENT_STATUSES": "4xx"}, "SINK_PERMANENT_STATUSES"},
		{"bad trusted proxy", nil, map[string]string{"TRUSTED_PROXIES": "proxy.internal"}, "TRUSTED_PROXIES"},
		{"proxies without header", nil, map[string]string{"TRUSTED_PROXIES": "10.0.0.1", "PROXY_HEADER": ""}, "PROXY_HEADER"},
		{"timestamp without secret", nil, map[string]string{"WEBHOOK_TIMESTAMP_HEADER": "X-T"}, "WEBHOOK_SECRET"},
		{"unknown signature scheme", nil, map[string]string{"WEBHOOK_SECRET": "s", "WEBHOOK_SIGNATURE_SCHEME": "paypal"}, "WEBHOOK_SIGNATURE_SCHEME"},
		{"scheme without secret", nil, map[string]string{"WEBHOOK_SIGNATURE_SCHEME": "stripe"}, "WEBHOOK_SECRET"},
		{"timestamp header with stripe", nil, map[string]string{"WEBHOOK_SECRET": "s", "WEBHOOK_SIGNATURE_SCHEME": "stripe", "WEBHOOK_TIMESTAMP_HEADER": "X-T"}, "does not apply"},
		{"zero idle timeout", nil, map[string]string{"IDLE_TIMEOUT": "0s"}, "IDLE_TIMEOUT"},
		{"linger as long as the ack", nil, map[string]string{"COMMIT_LINGER": "5s"}, "ACK_TIMEOUT"},
		{"huge queue", nil, map[string]string{"QUEUE_SIZE": "1000000000000000"}, "QUEUE_SIZE"},
		{"sink url with a trailing space", nil, map[string]string{"SINK_URL": "http://x.example/e "}, "SINK_URL"},
		{"sink url without a host name", nil, map[string]string{"SINK_URL": "http://:9000/e"}, "SINK_URL"},
		{"sink url with an impossible port", nil, map[string]string{"SINK_URL": "http://x.example:99999/e"}, "SINK_URL"},
		{"sink credentials without a sink", nil, map[string]string{"SINK_AUTHORIZATION": "Bearer t"}, "SINK_URL"},
		{"signature header without a secret", nil, map[string]string{"WEBHOOK_SECRET": "", "WEBHOOK_SIGNATURE_HEADER": "X-Sig"}, "WEBHOOK_SECRET"},
		{"endpoint with a router constraint", nil, map[string]string{"ENDPOINT": "/hook/:id<regex([a-z)>"}, "ENDPOINT must be only a path"},
		{"trusted proxy with a zone", nil, map[string]string{"TRUSTED_PROXIES": "fe80::1%eth0"}, "TRUSTED_PROXIES"},
		{"negative free space", nil, map[string]string{"MIN_FREE_BYTES": "-1"}, "MIN_FREE_BYTES"},
		{"relative endpoint", nil, map[string]string{"ENDPOINT": "webhook"}, "ENDPOINT must start with '/'"},
		// No request could ever match these: every sender would get a 404.
		{"endpoint with a query", nil, map[string]string{"ENDPOINT": "/webhook?token=x"}, "ENDPOINT must be only a path"},
		{"endpoint with a fragment", nil, map[string]string{"ENDPOINT": "/webhook#x"}, "ENDPOINT must be only a path"},
		{"endpoint with a space", nil, map[string]string{"ENDPOINT": "/web hook"}, "ENDPOINT must be only a path"},
		{"endpoint not encoded", nil, map[string]string{"ENDPOINT": "/señal"}, "ENDPOINT must be only a path"},
		{"bad log level", nil, map[string]string{"LOG_LEVEL": "loud"}, "LOG_LEVEL"},
		{"unknown flag", []string{"-nope"}, nil, "flags"},
		{"stray argument", []string{"stray"}, nil, "unexpected arguments"},
		{"bad flag value", []string{"-ack-timeout", "x"}, nil, "-ack-timeout"},
	}
	for _, tc := range tests {
		_, err := Load(tc.args, env(tc.env))
		if err == nil {
			t.Errorf("%s: expected an error", tc.name)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %q should mention %q", tc.name, err, tc.want)
		}
	}
}

func TestLoad_ProbeOnTheDefaultPortSharesTheOrigin(t *testing.T) {
	_, err := Load(nil, env(map[string]string{"SINK_URL": "https://sink.example/e", "SINK_PROBE_URL": "https://sink.example:443/health"}))
	if err != nil {
		t.Fatal(err)
	}
}

// A configuration error is printed on stderr and ends up in the service log.
func TestLoad_InvalidSinkURLIsNotEchoed(t *testing.T) {
	for _, v := range []string{
		"ftp://user:s3cr3t@backend/in",
		"user:s3cr3t@backend/in",
		"http://backend:port/in?token=s3cr3t",
	} {
		_, err := Load(nil, env(map[string]string{"SINK_URL": v}))
		if err == nil || !strings.Contains(err.Error(), "SINK_URL") {
			t.Fatalf("%s: want an error naming SINK_URL, got %v", v, err)
		}
		if strings.Contains(err.Error(), "s3cr3t") {
			t.Errorf("the error leaks the credential: %v", err)
		}
	}
}

// The same goes for the values that are sent as headers.
func TestLoad_InvalidCredentialsAreNotEchoed(t *testing.T) {
	for name, value := range map[string]string{"SINK_AUTHORIZATION": "Bearer s3cr3t\n", "SINK_HEADERS": "X-Api-Key: s3cr3t\x7f"} {
		_, err := Load(nil, env(map[string]string{"SINK_URL": "https://sink.example/e", name: value}))
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Fatalf("want an error naming %s, got %v", name, err)
		}
		if strings.Contains(err.Error(), "s3cr3t") {
			t.Errorf("the error leaks the credential: %v", err)
		}
	}
}

// A header name with a typo never matches a request: every webhook would get
// 401, or the rate limit would key on the proxy, with nothing in the log.
func TestLoad_InvalidHeaderNamesAreRefused(t *testing.T) {
	for _, name := range []string{"WEBHOOK_SIGNATURE_HEADER", "WEBHOOK_TIMESTAMP_HEADER", "PROXY_HEADER"} {
		_, err := Load(nil, env(map[string]string{
			"WEBHOOK_SECRET": "x", "TRUSTED_PROXIES": "10.0.0.1", name: "X-Name: ",
		}))
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: want an error naming it, got %v", name, err)
		}
	}
}

func TestLoad_ReportsEveryProblemAtOnce(t *testing.T) {
	_, err := Load(nil, env(map[string]string{"WORKERS": "0", "QUEUE_SIZE": "0"}))
	if err == nil || !strings.Contains(err.Error(), "WORKERS") || !strings.Contains(err.Error(), "QUEUE_SIZE") {
		t.Fatalf("both problems should be reported, got %v", err)
	}
}

func TestParseSize(t *testing.T) {
	ok := map[string]int64{
		"0": 0, "1": 1, "10B": 10, "1KiB": 1024, "1kib": 1024, "2 MiB": 2 << 20,
		"1GiB": 1 << 30, "1KB": 1000, "64MB": 64_000_000, "1048576": 1 << 20,
	}
	for in, want := range ok {
		got, err := ParseSize(in)
		if err != nil || got != want {
			t.Errorf("ParseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	if got, err := ParseSize("8589934591GiB"); err != nil || got != 8589934591<<30 {
		t.Errorf("the largest size that fits must parse: %d, %v", got, err)
	}
	// An overflow used to wrap around silently, sometimes into a positive size.
	for _, in := range []string{"8589934592GiB", "99999999999GiB", "9223372036854775807KB"} {
		if _, err := ParseSize(in); err == nil || !strings.Contains(err.Error(), "too large") {
			t.Errorf("ParseSize(%q) must report an overflow, got %v", in, err)
		}
	}
	for _, in := range []string{"", "x", "-1", "1.5MiB", "MiB", "1TB"} {
		if _, err := ParseSize(in); err == nil {
			t.Errorf("ParseSize(%q) should fail", in)
		}
	}
}

// "-admin-pprof" used to fail with "flag needs an argument".
func TestLoad_BooleanFlagNeedsNoValue(t *testing.T) {
	for args, want := range map[string]bool{
		"-admin-pprof":       true,
		"-admin-pprof=true":  true,
		"-admin-pprof=false": false,
	} {
		c, err := Load([]string{args}, env(map[string]string{"ADMIN_PPROF": "false"}))
		if err != nil || c.AdminPprof != want {
			t.Errorf("%s: AdminPprof=%v err=%v, want %v", args, c.AdminPprof, err, want)
		}
	}
	if _, err := Load([]string{"-admin-pprof=maybe"}, env(nil)); err == nil {
		t.Error("a bad boolean must still be rejected")
	}
	// Every setting with a true/false default must be registered as boolean.
	for _, s := range settings(&Config{}) {
		if (s.def == "true" || s.def == "false") != boolSettings[s.env] {
			t.Errorf("%s: default %q but boolSettings says %v", s.env, s.def, boolSettings[s.env])
		}
	}
}

// Profiles on an address that others can reach used to be refused only once the
// data directory was open, and by a message that named no setting.
func TestLoad_PprofNeedsALoopbackAddress(t *testing.T) {
	for addr, ok := range map[string]bool{
		"127.0.0.1:9090": true, "[::1]:9090": true, "localhost:9090": true, "": true, // disabled
		":9090": false, "0.0.0.0:9090": false, "[::]:9090": false, "10.0.0.5:9090": false,
	} {
		_, err := Load(nil, env(map[string]string{"ADMIN_PPROF": "true", "ADMIN_ADDR": addr}))
		if ok && err != nil {
			t.Errorf("%q: %v", addr, err)
		}
		if !ok && (err == nil || !strings.Contains(err.Error(), "ADMIN_PPROF") || !strings.Contains(err.Error(), "ADMIN_ADDR")) {
			t.Errorf("%q: error %v, want one that names both settings", addr, err)
		}
		if _, err := Load(nil, env(map[string]string{"ADMIN_ADDR": addr})); err != nil {
			t.Errorf("%q without pprof: %v", addr, err)
		}
	}
}

func TestUsageMentionsEveryEnvVariable(t *testing.T) {
	u := Usage()
	for _, s := range settings(&Config{}) {
		if !strings.Contains(u, s.env) {
			t.Errorf("usage lacks %s", s.env)
		}
	}
}
