// Package config loads and validates the engine settings. Every setting has an
// environment variable and, except secrets, an equivalent command-line flag
// (lower-case, dashes). Precedence: flag > environment > default. An environment
// variable that is set to the empty string counts as set, so "ADMIN_ADDR="
// disables the admin listener instead of silently restoring the default.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/signature"
)

// MaxMessageSizeLimit is the ceiling of MAX_MESSAGE_SIZE. It equals the longest
// line the file reader delivers (pipeline.DefaultMaxLineSize), so a message can
// never be acknowledged and then turn out too long to be delivered, not even by
// a later run started with a lower limit.
const MaxMessageSizeLimit = 16 << 20

// MaxBatchBytesLimit is the ceiling of MAX_BATCH_BYTES. The writer allocates one
// batch buffer, so this bounds the memory a single group commit can reserve.
const MaxBatchBytesLimit = 64 << 20

// MaxSinkConcurrency caps SINK_CONCURRENCY. Every message in delivery is held
// in memory, and WORKERS x SINK_CONCURRENCY requests hit the destination at
// once: past this point a faster destination helps, more concurrency does not.
const MaxSinkConcurrency = 64

// MaxQueueSize caps QUEUE_SIZE: the whole queue is allocated at startup.
const MaxQueueSize = 1 << 20

// DefaultAdminAddr is the shared default of the server and the healthcheck
// subcommand.
const DefaultAdminAddr = "127.0.0.1:9090"

// Config holds every tunable of the engine.
type Config struct {
	ListenAddr string
	DataDir    string
	Endpoint   string

	MaxMessageSize   int64
	MaxFileSize      int64
	RotationInterval time.Duration
	MaxBatchSize     int
	MaxBatchBytes    int64
	CommitLinger     time.Duration
	QueueSize        int
	MaxInflightBytes int64
	MaxBacklogBytes  int64
	MaxBodyMemory    int64
	MaxFailedBytes   int64
	MinFreeBytes     int64

	Workers               int
	SinkConcurrency       int
	CheckpointInterval    int
	SinkURL               string
	SinkProbeURL          string
	SinkTimeout           time.Duration
	SinkMaxAttempts       int
	SinkBackoffBase       time.Duration
	SinkBackoffMax        time.Duration
	SinkAuthorization     string
	SinkHeaders           http.Header
	SinkPermanentStatuses []int
	SinkKeyJSONPointer    string
	FileRetryBase         time.Duration
	FileRetryMax          time.Duration
	MaxFileAttempts       int
	MaxLineAttempts       int

	WebhookSecret          string
	WebhookSignatureScheme string
	WebhookSignatureHeader string
	WebhookTimestampHeader string
	WebhookTolerance       time.Duration
	RateLimitPerMinute     int
	TrustedProxies         []string
	ProxyHeader            string

	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	AckTimeout      time.Duration
	MaxConnections  int
	ShutdownTimeout time.Duration

	AdminAddr  string
	AdminPprof bool
	LogLevel   string
	LogFormat  string
}

type setting struct {
	env, flag, def, usage string
	set                   func(string) error
}

func settings(c *Config) []setting {
	return []setting{
		{"LISTEN_ADDR", "listen-addr", ":8080", "address the webhook server listens on", str(&c.ListenAddr)},
		{"DATA_DIR", "data-dir", "./data", "root of ingestions/, processing/ and failed/", str(&c.DataDir)},
		{"ENDPOINT", "endpoint", "/webhook", "webhook path", str(&c.Endpoint)},

		{"MAX_MESSAGE_SIZE", "max-message-size", "1MiB", "largest accepted request body", size(&c.MaxMessageSize)},
		{"MAX_FILE_SIZE", "max-file-size", "1MiB", "rotate the WAL file at this size", size(&c.MaxFileSize)},
		{"ROTATION_INTERVAL", "rotation-interval", "10s", "rotate a non-empty WAL file after this long", dur(&c.RotationInterval)},
		{"MAX_BATCH_SIZE", "max-batch-size", "256", "max messages per group commit", num(&c.MaxBatchSize)},
		{"MAX_BATCH_BYTES", "max-batch-bytes", "1048577", "max bytes per group commit, including the LF of every record (at least MAX_MESSAGE_SIZE+1)", size(&c.MaxBatchBytes)},
		{"COMMIT_LINGER", "commit-linger", "0s", "extra wait to gather a bigger batch (0 = commit immediately)", dur(&c.CommitLinger)},
		{"QUEUE_SIZE", "queue-size", "4096", "capacity of the writer queue", num(&c.QueueSize)},
		{"MAX_INFLIGHT_BYTES", "max-inflight-bytes", "64MiB", "503 above this many bytes waiting for the disk", size(&c.MaxInflightBytes)},
		{"MAX_BACKLOG_BYTES", "max-backlog-bytes", "1GiB", "503 above this much unprocessed data on disk", size(&c.MaxBacklogBytes)},
		{"MAX_FAILED_BYTES", "max-failed-bytes", "0", "503 while failed/ holds more than this (0 = no limit)", size(&c.MaxFailedBytes)},
		{"MIN_FREE_BYTES", "min-free-bytes", "64MiB", "503 while the filesystem of DATA_DIR has less than this free, so there is always room to finish what is stored (0 = no limit)", size(&c.MinFreeBytes)},
		{"MAX_BODY_MEMORY", "max-body-memory", "256MiB", "503 above this many bytes of request bodies in memory at once (0 = no limit)", size(&c.MaxBodyMemory)},

		{"WORKERS", "workers", "4", "files processed at the same time", num(&c.Workers)},
		{"SINK_CONCURRENCY", "sink-concurrency", "8", "messages of one file in delivery at the same time (WORKERS=1 with 1 here = in-order delivery)", num(&c.SinkConcurrency)},
		{"CHECKPOINT_INTERVAL", "checkpoint-interval", "50", "lines between checkpoint saves", num(&c.CheckpointInterval)},
		{"SINK_URL", "sink-url", "", "forward every message to this URL (empty = discard)", str(&c.SinkURL)},
		{"SINK_PROBE_URL", "sink-probe-url", "", "same-origin GET used as destination evidence before giving up on a message (empty = no probe)", str(&c.SinkProbeURL)},
		{"SINK_TIMEOUT", "sink-timeout", "10s", "timeout of one delivery request", dur(&c.SinkTimeout)},
		{"SINK_MAX_ATTEMPTS", "sink-max-attempts", "5", "attempts per message before the file is postponed", num(&c.SinkMaxAttempts)},
		{"SINK_BACKOFF_BASE", "sink-backoff-base", "200ms", "first per-message retry delay", dur(&c.SinkBackoffBase)},
		{"SINK_BACKOFF_MAX", "sink-backoff-max", "30s", "per-message retry delay cap", dur(&c.SinkBackoffMax)},
		{"SINK_AUTHORIZATION", "", "", "Authorization header sent with every delivery, e.g. 'Bearer <token>'", str(&c.SinkAuthorization)},
		{"SINK_HEADERS", "", "", "extra delivery headers: 'Name: value, Name2: value2'", headers(&c.SinkHeaders)},
		{"SINK_KEY_JSON_POINTER", "sink-key-json-pointer", "", "JSON Pointer (e.g. /id) to the sender's message id; its value becomes the Idempotency-Key (empty = <file>:<line>)", str(&c.SinkKeyJSONPointer)},
		{"SINK_PERMANENT_STATUSES", "sink-permanent-statuses", "400,413,415,422", "destination statuses that dead-letter a message instead of retrying it", ints(&c.SinkPermanentStatuses)},
		{"FILE_RETRY_BASE", "file-retry-base", "1s", "first delay before a postponed file is retried", dur(&c.FileRetryBase)},
		{"FILE_RETRY_MAX", "file-retry-max", "1m", "postponed file retry delay cap", dur(&c.FileRetryMax)},
		{"MAX_FILE_ATTEMPTS", "max-file-attempts", "0", "move a file to failed/ after it is postponed this many times on the same message (0 = never)", num(&c.MaxFileAttempts)},
		{"MAX_LINE_ATTEMPTS", "max-line-attempts", "10", "dead-letter a message after it stalls its file this many times while the destination accepts others (0 = never)", num(&c.MaxLineAttempts)},

		{"WEBHOOK_SECRET", "", "", "HMAC-SHA256 secret; enables signature verification", str(&c.WebhookSecret)},
		{"WEBHOOK_SIGNATURE_SCHEME", "webhook-signature-scheme", "generic", "how the sender signs: generic, github, stripe or slack", str(&c.WebhookSignatureScheme)},
		{"WEBHOOK_SIGNATURE_HEADER", "webhook-signature-header", "", "signature header (empty = the scheme's own; X-Signature-256 for generic)", str(&c.WebhookSignatureHeader)},
		{"WEBHOOK_TIMESTAMP_HEADER", "webhook-timestamp-header", "", "generic scheme: header carrying unix seconds, enables the anti-replay check; slack: overrides X-Slack-Request-Timestamp", str(&c.WebhookTimestampHeader)},
		{"WEBHOOK_TOLERANCE", "webhook-tolerance", "5m", "accepted clock skew for the timestamp", dur(&c.WebhookTolerance)},
		{"RATE_LIMIT_PER_MINUTE", "rate-limit-per-minute", "0", "per-client request limit (0 = off)", num(&c.RateLimitPerMinute)},
		{"TRUSTED_PROXIES", "trusted-proxies", "", "IPs or CIDRs of reverse proxies whose PROXY_HEADER gives the client IP (empty = the TCP peer is the client)", list(&c.TrustedProxies)},
		{"PROXY_HEADER", "proxy-header", "X-Forwarded-For", "header set by TRUSTED_PROXIES with the client IP", str(&c.ProxyHeader)},

		{"READ_TIMEOUT", "read-timeout", "10s", "HTTP read timeout", dur(&c.ReadTimeout)},
		{"WRITE_TIMEOUT", "write-timeout", "15s", "HTTP write timeout (must exceed ACK_TIMEOUT)", dur(&c.WriteTimeout)},
		{"IDLE_TIMEOUT", "idle-timeout", "60s", "HTTP keep-alive idle timeout", dur(&c.IdleTimeout)},
		{"ACK_TIMEOUT", "ack-timeout", "5s", "max wait for the disk before answering 503", dur(&c.AckTimeout)},
		{"MAX_CONNECTIONS", "max-connections", "10000", "max concurrent HTTP connections", num(&c.MaxConnections)},
		{"SHUTDOWN_TIMEOUT", "shutdown-timeout", "15s", "grace period for in-flight work at shutdown", dur(&c.ShutdownTimeout)},

		{"ADMIN_ADDR", "admin-addr", DefaultAdminAddr, "health/metrics listener (empty = disabled)", str(&c.AdminAddr)},
		{"ADMIN_PPROF", "admin-pprof", "false", "expose /debug/pprof on the admin listener", boolean(&c.AdminPprof)},
		{"LOG_LEVEL", "log-level", "info", "debug, info, warn or error", str(&c.LogLevel)},
		{"LOG_FORMAT", "log-format", "text", "text or json", str(&c.LogFormat)},
	}
}

// Load builds the configuration from args (without the program name) and the
// environment. lookup follows os.LookupEnv: a variable that is present but
// empty is applied as empty, it does not fall back to the default.
func Load(args []string, lookup func(string) (string, bool)) (*Config, error) {
	c := &Config{}
	fs := flag.NewFlagSet("ingestor", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	table := settings(c)
	for _, s := range table {
		v := s.def
		if e, ok := lookup(s.env); ok {
			v = e
		}
		if err := s.set(v); err != nil {
			return nil, fmt.Errorf("%s: %w", s.env, err)
		}
		if s.flag != "" {
			fs.Var(&flagValue{value: v, isBool: boolSettings[s.env]}, s.flag, s.usage+" [$"+s.env+"]")
		}
	}
	if err := fs.Parse(args); err != nil {
		return nil, fmt.Errorf("flags: %w", err)
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	var visitErr error
	fs.Visit(func(f *flag.Flag) {
		for _, s := range table {
			if s.flag == f.Name {
				if err := s.set(f.Value.String()); err != nil && visitErr == nil {
					visitErr = fmt.Errorf("-%s: %w", f.Name, err)
				}
			}
		}
	})
	if visitErr != nil {
		return nil, visitErr
	}
	if err := c.validate(); err != nil {
		return nil, err
	}
	return c, nil
}

// boolSettings are the on/off settings: their flag works without a value
// ("-admin-pprof"), like every boolean flag of the standard library.
var boolSettings = map[string]bool{"ADMIN_PPROF": true}

// flagValue holds a flag as text until the setting parses it, so a flag and
// its environment variable go through exactly the same parser.
type flagValue struct {
	value  string
	isBool bool
}

func (f *flagValue) String() string     { return f.value }
func (f *flagValue) Set(v string) error { f.value = v; return nil }

// IsBoolFlag lets the flag package accept the flag without a value.
func (f *flagValue) IsBoolFlag() bool { return f.isBool }

// Usage describes every setting, for the -h output.
func Usage() string {
	var b strings.Builder
	for _, s := range settings(&Config{}) {
		name := "-" + s.flag
		if s.flag == "" {
			name = "(env only)"
		}
		fmt.Fprintf(&b, "  %-28s $%-26s default %-16q %s\n", name, s.env, s.def, s.usage)
	}
	return b.String()
}

// validate rejects inconsistent settings with a message that names the culprit.
// The parsers of the settings have done their part: a size, for one, is never
// negative here.
func (c *Config) validate() error {
	var errs []error
	bad := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	if c.ListenAddr == "" {
		bad("LISTEN_ADDR must not be empty")
	}
	if c.DataDir == "" {
		bad("DATA_DIR must not be empty")
	}
	if !strings.HasPrefix(c.Endpoint, "/") {
		bad("ENDPOINT must start with '/', got %q", c.Endpoint)
	} else if strings.ContainsFunc(c.Endpoint, func(r rune) bool { return r <= ' ' || r > '~' || strings.ContainsRune(`?#<>\`, r) }) {
		// Senders encode these or do not send them, so no request would match.
		// To the router "<" also opens a constraint, and it panics on a bad one.
		bad("ENDPOINT must be only a path, without a query, a fragment, spaces or characters that need encoding, got %q", c.Endpoint)
	}
	if c.MaxMessageSize < 1024 {
		bad("MAX_MESSAGE_SIZE must be at least 1KiB")
	}
	if c.MaxMessageSize > MaxMessageSizeLimit {
		bad("MAX_MESSAGE_SIZE must not exceed 16MiB: a larger message would be acknowledged and then be too long to deliver")
	}
	maxMsg := min(c.MaxMessageSize, MaxMessageSizeLimit) // so the sums below cannot overflow
	if c.MaxFileSize < 1 {
		bad("MAX_FILE_SIZE must be positive")
	}
	if c.RotationInterval <= 0 {
		bad("ROTATION_INTERVAL must be positive")
	}
	if c.MaxBatchSize < 1 {
		bad("MAX_BATCH_SIZE must be at least 1")
	}
	minBatch := maxMsg + 1
	if c.MaxBatchBytes < minBatch {
		bad("MAX_BATCH_BYTES (%d) must be at least MAX_MESSAGE_SIZE+1 (%d)", c.MaxBatchBytes, minBatch)
	}
	if c.MaxBatchBytes > MaxBatchBytesLimit {
		bad("MAX_BATCH_BYTES must not exceed %d bytes", MaxBatchBytesLimit)
	}
	if c.CommitLinger < 0 {
		bad("COMMIT_LINGER must not be negative")
	}
	if c.CommitLinger > 0 && c.CommitLinger >= c.AckTimeout {
		bad("COMMIT_LINGER (%s) must be below ACK_TIMEOUT (%s), or a message that comes alone would be stored and yet answered with 503", c.CommitLinger, c.AckTimeout)
	}
	if c.QueueSize < 1 || c.QueueSize > MaxQueueSize {
		bad("QUEUE_SIZE must be between 1 and %d", MaxQueueSize)
	}
	if c.MaxInflightBytes <= c.MaxMessageSize {
		bad("MAX_INFLIGHT_BYTES must exceed MAX_MESSAGE_SIZE, or the largest message could never be accepted")
	}
	if c.MaxBodyMemory != 0 && c.MaxBodyMemory < 2*maxMsg+1 {
		bad("MAX_BODY_MEMORY must be at least 2*MAX_MESSAGE_SIZE+1 (%d), or the largest message could never be accepted (0 disables the limit)", 2*maxMsg+1)
	}
	if c.Workers < 1 {
		bad("WORKERS must be at least 1")
	}
	if c.SinkConcurrency < 1 || c.SinkConcurrency > MaxSinkConcurrency {
		bad("SINK_CONCURRENCY must be between 1 and %d", MaxSinkConcurrency)
	}
	if c.Workers > math.MaxInt/max(c.SinkConcurrency, 1) {
		bad("WORKERS x SINK_CONCURRENCY does not fit in an int on this platform")
	}
	if c.CheckpointInterval < 1 {
		bad("CHECKPOINT_INTERVAL must be at least 1")
	}
	if c.SinkURL != "" {
		u, err := url.Parse(c.SinkURL)
		switch {
		case err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
			!validPort(u.Port()) || strings.TrimSpace(c.SinkURL) != c.SinkURL:
			// Not echoed: this message is logged and the value may hold a password.
			bad("SINK_URL must be an http(s) URL with a host, a valid port and no spaces around it")
		case u.User != nil:
			bad("SINK_URL must not carry credentials (they would show up in logs); use SINK_AUTHORIZATION")
		}
	} else if c.SinkAuthorization != "" || len(c.SinkHeaders) > 0 || c.SinkKeyJSONPointer != "" {
		// Somebody means to deliver, and every message would be discarded.
		bad("SINK_AUTHORIZATION, SINK_HEADERS and SINK_KEY_JSON_POINTER require SINK_URL")
	}
	if c.SinkProbeURL != "" {
		if c.SinkURL == "" {
			bad("SINK_PROBE_URL requires SINK_URL")
		}
		p, err := url.Parse(c.SinkProbeURL)
		switch {
		case err != nil || (p.Scheme != "http" && p.Scheme != "https") || p.Host == "":
			bad("SINK_PROBE_URL must be an http(s) URL")
		case p.User != nil:
			bad("SINK_PROBE_URL must not carry credentials")
		case p.Fragment != "":
			bad("SINK_PROBE_URL must not carry a fragment")
		case !sameOrigin(c.SinkURL, c.SinkProbeURL):
			bad("SINK_PROBE_URL must use the same scheme, host and effective port as SINK_URL")
		}
	}
	if c.SinkAuthorization != "" {
		if !validHeaderValue(c.SinkAuthorization) {
			bad("SINK_AUTHORIZATION contains an invalid HTTP header value")
		}
	}
	if p := c.SinkKeyJSONPointer; p != "" {
		ok := strings.HasPrefix(p, "/")
		for i := 0; ok && i < len(p); i++ {
			if p[i] == '~' && (i+1 >= len(p) || (p[i+1] != '0' && p[i+1] != '1')) {
				ok = false
			}
		}
		if !ok {
			bad("SINK_KEY_JSON_POINTER must be a JSON Pointer such as /id or /data/object/id, got %q", p)
		}
	}
	if c.SinkTimeout <= 0 {
		bad("SINK_TIMEOUT must be positive")
	}
	if c.SinkMaxAttempts < 1 {
		bad("SINK_MAX_ATTEMPTS must be at least 1")
	}
	if c.SinkBackoffBase <= 0 || c.SinkBackoffMax < c.SinkBackoffBase {
		bad("SINK_BACKOFF_BASE must be positive and not above SINK_BACKOFF_MAX")
	}
	for _, s := range c.SinkPermanentStatuses {
		if s < 400 || s > 599 {
			bad("SINK_PERMANENT_STATUSES: %d is not a 4xx or 5xx status", s)
		}
	}
	if c.FileRetryBase <= 0 || c.FileRetryMax < c.FileRetryBase {
		bad("FILE_RETRY_BASE must be positive and not above FILE_RETRY_MAX")
	}
	if c.MaxFileAttempts < 0 {
		bad("MAX_FILE_ATTEMPTS must not be negative")
	}
	if c.MaxLineAttempts < 0 {
		bad("MAX_LINE_ATTEMPTS must not be negative (0 never gives up on a message)")
	}
	switch signature.Normalize(c.WebhookSignatureScheme) {
	case signature.Generic, signature.Slack:
	case signature.GitHub, signature.Stripe:
		if c.WebhookTimestampHeader != "" {
			bad("WEBHOOK_TIMESTAMP_HEADER does not apply to the %s scheme", signature.Normalize(c.WebhookSignatureScheme))
		}
	default:
		bad("WEBHOOK_SIGNATURE_SCHEME must be generic, github, stripe or slack, got %q", c.WebhookSignatureScheme)
	}
	if c.WebhookSignatureScheme != "" && signature.Normalize(c.WebhookSignatureScheme) != signature.Generic && c.WebhookSecret == "" {
		bad("WEBHOOK_SIGNATURE_SCHEME requires WEBHOOK_SECRET")
	}
	if c.WebhookTimestampHeader != "" && c.WebhookSecret == "" {
		bad("WEBHOOK_TIMESTAMP_HEADER requires WEBHOOK_SECRET")
	}
	if c.WebhookSignatureHeader != "" && c.WebhookSecret == "" {
		bad("WEBHOOK_SIGNATURE_HEADER requires WEBHOOK_SECRET")
	}
	if c.WebhookTolerance <= 0 {
		bad("WEBHOOK_TOLERANCE must be positive")
	}
	if c.RateLimitPerMinute < 0 {
		bad("RATE_LIMIT_PER_MINUTE must not be negative")
	}
	for _, p := range c.TrustedProxies {
		if a, err := netip.ParseAddr(p); err == nil && a.Zone() == "" {
			continue
		}
		if _, err := netip.ParsePrefix(p); err == nil {
			continue
		}
		bad("TRUSTED_PROXIES: %q is neither an IP address without a zone nor a CIDR range", p)
	}
	// A misspelled name never matches a request header: every webhook would get
	// 401, or the rate limit would silently key on the proxy.
	for _, h := range []struct{ env, name string }{
		{"WEBHOOK_SIGNATURE_HEADER", c.WebhookSignatureHeader},
		{"WEBHOOK_TIMESTAMP_HEADER", c.WebhookTimestampHeader},
		{"PROXY_HEADER", c.ProxyHeader},
	} {
		if h.name != "" && !validHeaderName(h.name) {
			bad("%s must be a header name, got %q", h.env, h.name)
		}
	}
	if len(c.TrustedProxies) > 0 && c.ProxyHeader == "" {
		bad("PROXY_HEADER must not be empty when TRUSTED_PROXIES is set")
	}
	if c.AckTimeout <= 0 {
		bad("ACK_TIMEOUT must be positive")
	}
	if c.WriteTimeout <= c.AckTimeout {
		bad("WRITE_TIMEOUT (%s) must exceed ACK_TIMEOUT (%s), or the 503 could never be written", c.WriteTimeout, c.AckTimeout)
	}
	if c.ReadTimeout <= 0 || c.IdleTimeout <= 0 {
		bad("READ_TIMEOUT and IDLE_TIMEOUT must be positive: without them idle keep-alive connections hold slots forever and shutdown can hang")
	}
	if c.MaxConnections < 1 {
		bad("MAX_CONNECTIONS must be at least 1")
	}
	if c.AdminPprof && c.AdminAddr != "" && !maybeLoopback(c.AdminAddr) {
		bad("ADMIN_PPROF needs a loopback ADMIN_ADDR such as 127.0.0.1:9090 (profiles show the contents of the memory, and that listener has no authentication), got %q", c.AdminAddr)
	}
	if c.ShutdownTimeout <= 0 {
		bad("SHUTDOWN_TIMEOUT must be positive")
	}
	switch strings.ToLower(c.LogLevel) {
	case "debug", "info", "warn", "error":
	default:
		bad("LOG_LEVEL must be debug, info, warn or error, got %q", c.LogLevel)
	}
	switch strings.ToLower(c.LogFormat) {
	case "text", "json":
	default:
		bad("LOG_FORMAT must be text or json, got %q", c.LogFormat)
	}
	return errors.Join(errs...)
}

// maybeLoopback reports whether addr can be an address of this machine only. The
// admin listener checks again what a host name turned out to be.
func maybeLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return true // the listener reports what is wrong with it
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Unmap().IsLoopback()
	}
	return host != ""
}

func str(p *string) func(string) error {
	return func(v string) error { *p = v; return nil }
}

func num(p *int) func(string) error {
	return func(v string) error {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("not an integer: %q", v)
		}
		*p = n
		return nil
	}
}

func dur(p *time.Duration) func(string) error {
	return func(v string) error {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("not a duration (e.g. 500ms, 10s, 2m): %q", v)
		}
		*p = d
		return nil
	}
}

func boolean(p *bool) func(string) error {
	return func(v string) error {
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("not a boolean: %q", v)
		}
		*p = b
		return nil
	}
}

func size(p *int64) func(string) error {
	return func(v string) error {
		n, err := ParseSize(v)
		if err != nil {
			return err
		}
		*p = n
		return nil
	}
}

// list splits a comma-separated value, trimming spaces and dropping empties.
func list(p *[]string) func(string) error {
	return func(v string) error {
		*p = splitList(v)
		return nil
	}
}

// ints parses a comma-separated list of integers. An empty value is an empty
// list, never nil: "none" must not be mistaken for "not set, use the default".
func ints(p *[]int) func(string) error {
	return func(v string) error {
		out := []int{}
		for _, item := range splitList(v) {
			n, err := strconv.Atoi(item)
			if err != nil {
				return fmt.Errorf("not an integer list: %q", v)
			}
			out = append(out, n)
		}
		*p = out
		return nil
	}
}

func headers(p *http.Header) func(string) error {
	return func(v string) error {
		h, err := ParseHeaders(v)
		if err != nil {
			return err
		}
		*p = h
		return nil
	}
}

func splitList(v string) []string {
	var out []string
	for _, item := range strings.Split(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// ParseHeaders parses "Name: value, Name2: value2". Headers are separated by
// commas or newlines, so a value cannot contain a comma. Host, Idempotency-Key
// and X-Delivery-Id are reserved: the engine sets them on every delivery.
func ParseHeaders(s string) (http.Header, error) {
	h := http.Header{}
	position := 0
	for _, item := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == '\n' }) {
		position++
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		name, value, ok := strings.Cut(item, ":")
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		if !ok || !validHeaderName(name) {
			return nil, fmt.Errorf("header at position %d is not of the form \"Name: value\" with a valid name", position)
		}
		if !validHeaderValue(value) {
			return nil, fmt.Errorf("header %q at position %d has an invalid value", name, position)
		}
		for _, reserved := range []string{"Host", "Idempotency-Key", "X-Delivery-Id"} {
			if strings.EqualFold(name, reserved) {
				return nil, fmt.Errorf("header %s is set by the engine and cannot be overridden", reserved)
			}
		}
		h.Add(name, value)
	}
	return h, nil
}

// validHeaderName reports whether s is an RFC 9110 token.
func validHeaderName(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case strings.ContainsRune("!#$%&'*+-.^_`|~", r):
		default:
			return false
		}
	}
	return true
}

// validHeaderValue follows net/http's transport rule: no control characters
// other than horizontal tab, and no DEL.
func validHeaderValue(s string) bool {
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b == 0x7f || (b < 0x20 && b != '\t') {
			return false
		}
	}
	return true
}

// sameOrigin compares scheme, host and effective port.
func sameOrigin(a, b string) bool {
	ua, err := url.Parse(a)
	if err != nil {
		return false
	}
	ub, err := url.Parse(b)
	if err != nil {
		return false
	}
	return strings.EqualFold(ua.Scheme, ub.Scheme) &&
		strings.EqualFold(ua.Hostname(), ub.Hostname()) &&
		effectivePort(ua) == effectivePort(ub)
}

func effectivePort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if strings.EqualFold(u.Scheme, "https") {
		return "443"
	}
	return "80"
}

// validPort accepts an absent port. url.Parse checks only that it is digits.
func validPort(p string) bool {
	if p == "" {
		return true
	}
	n, err := strconv.ParseUint(p, 10, 16)
	return err == nil && n > 0
}

// ParseSize understands plain bytes ("1048576") and KB/MB/GB (decimal) or
// KiB/MiB/GiB (binary) suffixes, case-insensitive.
func ParseSize(s string) (int64, error) {
	t := strings.ToUpper(strings.TrimSpace(s))
	mult := int64(1)
	for _, u := range []struct {
		suffix string
		mult   int64
	}{
		{"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10},
		{"GB", 1e9}, {"MB", 1e6}, {"KB", 1e3}, {"B", 1},
	} {
		if strings.HasSuffix(t, u.suffix) {
			t, mult = strings.TrimSpace(strings.TrimSuffix(t, u.suffix)), u.mult
			break
		}
	}
	n, err := strconv.ParseInt(t, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("not a size (e.g. 512KiB, 1MiB, 64MB): %q", s)
	}
	if n > math.MaxInt64/mult {
		return 0, fmt.Errorf("size too large: %q", s)
	}
	return n * mult, nil
}
