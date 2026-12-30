// Package sink defines where processed webhook messages are delivered.
package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Sink delivers one JSON message to its final destination.
//
// Delivery is at-least-once: the same key may be delivered more than once (after
// a crash or a retry), so destinations should deduplicate on it. The key is
// deterministic, "<file name>:<line number>", and is the same on every attempt.
//
// line is borrowed read-only until Deliver returns. It must not be retained or
// modified; copy it if the implementation needs it later. Deliver must respect
// ctx and must not leave asynchronous work using the buffer.
//
// Deliver must return an error wrapped in PermanentError when retrying cannot
// help (the destination rejected the message for good). Any other error is
// considered transient and is retried.
type Sink interface {
	Deliver(ctx context.Context, key string, line []byte) error
}

// Prepared is one line prepared for delivery. The line stays borrowed for the
// life of the function; each invocation may build a fresh request.
type Prepared func(ctx context.Context) error

// Preparer is implemented by sinks that can resolve per-line metadata (the
// idempotency key, for example) once, before the retry loop.
type Preparer interface {
	Prepare(key string, line []byte) (Prepared, error)
}

// Prober is implemented by sinks that can check destination availability
// without sending a message. It is used only when no later line of the file can
// serve as evidence.
type Prober interface {
	Probe(ctx context.Context) error
}

// PermanentError marks a delivery failure that must not be retried.
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return "permanent: " + e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// InternalError marks a failure inside a sink implementation (including a
// recovered panic). It is operational: it never counts as delivery evidence
// and never activates give-up.
type InternalError struct{ Err error }

func (e *InternalError) Error() string { return "sink internal error: " + e.Err.Error() }
func (e *InternalError) Unwrap() error { return e.Err }

// IsPermanent reports whether err is, or wraps, a PermanentError.
func IsPermanent(err error) bool {
	var p *PermanentError
	return errors.As(err, &p)
}

// IsInternal reports whether err is, or wraps, an InternalError.
func IsInternal(err error) bool {
	var p *InternalError
	return errors.As(err, &p)
}

// Noop accepts everything. It is the default when no destination is configured.
type Noop struct{}

// Deliver implements Sink.
func (Noop) Deliver(context.Context, string, []byte) error { return nil }

// DefaultPermanentStatuses are the responses that mean the destination rejected
// the message itself, so retrying the same bytes cannot help: 400 Bad Request,
// 413 Content Too Large, 415 Unsupported Media Type and 422 Unprocessable
// Content. Every other failure is transient on purpose: a 401/403 after a
// credential rotation, a 404 while a route is being deployed, a 405 or a
// redirect all come from a misconfiguration that an operator fixes, and
// dead-lettering a whole backlog meanwhile would be far costlier than retrying.
var DefaultPermanentStatuses = []int{
	http.StatusBadRequest,
	http.StatusRequestEntityTooLarge,
	http.StatusUnsupportedMediaType,
	http.StatusUnprocessableEntity,
}

// HTTPConfig configures the HTTP forwarder.
type HTTPConfig struct {
	URL     string
	Timeout time.Duration // per delivery; 0 = 10s

	// ProbeURL, when set, is a same-origin endpoint used as availability
	// evidence when no real message can serve as the probe.
	ProbeURL string

	// MaxConns bounds both idle and active connections per destination host.
	// It must be at least WORKERS x SINK_CONCURRENCY.
	MaxConns int

	// Authorization, when not empty, is sent verbatim as the Authorization
	// header (for example "Bearer <token>").
	Authorization string

	// Headers are added to every delivery. Content-Type defaults to
	// application/json and may be overridden here; Host, Idempotency-Key and
	// X-Delivery-Id may not.
	Headers http.Header

	// PermanentStatuses replaces DefaultPermanentStatuses when not nil.
	PermanentStatuses []int

	// KeyPointer, when not empty, is a JSON Pointer (RFC 6901, for example
	// "/id") to the sender's own identifier of the message. Its value becomes
	// the Idempotency-Key, so the destination can also discard a message the
	// sender delivered twice (after a timeout or a 503 it retries, and the
	// engine stores the retry as a new message with a new engine key). A
	// message where the pointer finds no usable value keeps the engine key.
	KeyPointer string
}

// HTTP forwards each message with a POST.
type HTTP struct {
	cfg       HTTPConfig
	client    *http.Client
	permanent []int
	pointer   []string // parsed KeyPointer; nil = use the engine key
}

// DeliveryIDHeader always carries the engine key, "<file>:<line>": it names
// one stored message, and is the same on every attempt to deliver it.
const DeliveryIDHeader = "X-Delivery-Id"

// NewHTTP builds a forwarder. Redirects are never followed: a 301, 302 or 303
// would turn the POST into a body-less GET, and a 200 on that GET would count
// as a delivery the destination never received.
func NewHTTP(cfg HTTPConfig) *HTTP {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.MaxConns <= 0 {
		cfg.MaxConns = 16
	}
	perm := cfg.PermanentStatuses
	if perm == nil {
		perm = DefaultPermanentStatuses
	}
	pointer, _ := ParsePointer(cfg.KeyPointer) // validated by the configuration
	return &HTTP{
		cfg:       cfg,
		pointer:   pointer,
		permanent: slices.Clone(perm),
		client: &http.Client{
			Timeout: cfg.Timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{
				Proxy:               http.ProxyFromEnvironment,
				MaxIdleConns:        cfg.MaxConns,
				MaxIdleConnsPerHost: cfg.MaxConns,
				MaxConnsPerHost:     cfg.MaxConns,
				IdleConnTimeout:     60 * time.Second,
				TLSHandshakeTimeout: 10 * time.Second,
				ForceAttemptHTTP2:   true,
				DisableCompression:  true, // response bodies are discarded
				// A dial goes on after the request that asked for it has timed out,
				// and keeps one of the MaxConnsPerHost slots until it ends: without
				// a limit of its own, that is when the kernel gives up (minutes).
				DialContext: (&net.Dialer{Timeout: cfg.Timeout}).DialContext,
				// Only Location is used. The default is 10 MiB for each delivery.
				MaxResponseHeaderBytes: 64 << 10,
				// Over HTTP/2 every delivery shares one connection, and a timed-out
				// request does not close it. If a firewall or a load balancer drops
				// it without telling, only a ping finds out; without one, every
				// delivery would time out until the kernel gives up (minutes).
				HTTP2: &http.HTTP2Config{
					SendPingTimeout: cfg.Timeout,
					PingTimeout:     min(cfg.Timeout, 5*time.Second),
				},
			},
		},
	}
}

// CloseIdleConnections releases pooled connections after the last use.
func (h *HTTP) CloseIdleConnections() { h.client.CloseIdleConnections() }

// ParsePointer splits a JSON Pointer (RFC 6901) into its reference tokens.
// The empty pointer means "no pointer" and yields nil.
func ParsePointer(p string) ([]string, error) {
	if p == "" {
		return nil, nil
	}
	if !strings.HasPrefix(p, "/") {
		return nil, fmt.Errorf("JSON pointer %q must start with '/'", p)
	}
	tokens := strings.Split(p[1:], "/")
	for i, t := range tokens {
		for j := 0; j < len(t); j++ {
			if t[j] == '~' && (j+1 >= len(t) || (t[j+1] != '0' && t[j+1] != '1')) {
				return nil, fmt.Errorf("JSON pointer %q: '~' must be followed by 0 or 1", p)
			}
		}
		tokens[i] = strings.ReplaceAll(strings.ReplaceAll(t, "~1", "/"), "~0", "~")
	}
	return tokens, nil
}

// maxMessageKey bounds a key taken from the message: it travels in a header.
const maxMessageKey = 200

// MessageKey resolves pointer inside the JSON message and returns the value
// as an idempotency key. It reports false when there is no pointer, when the
// value is missing or is not a string or a number, or when it could not go in
// a header (empty, too long, or with characters a header value cannot hold).
//
// The document is traversed once with json.Decoder tokens: irrelevant branches
// are skipped without building maps, and a repeated object name keeps its last
// occurrence even when that occurrence does not resolve to a scalar.
func MessageKey(line []byte, pointer []string) (string, bool) {
	if pointer == nil {
		return "", false
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber() // keep large identifiers exact
	key, ok := resolveValue(dec, pointer)
	if !ok {
		return "", false
	}
	if key == "" || len(key) > maxMessageKey {
		return "", false
	}
	for i := 0; i < len(key); i++ {
		if key[i] < 0x21 || key[i] > 0x7e { // visible ASCII only
			return "", false
		}
	}
	return key, true
}

func resolveValue(dec *json.Decoder, tokens []string) (string, bool) {
	tok, err := dec.Token()
	if err != nil {
		return "", false
	}
	if len(tokens) == 0 {
		switch v := tok.(type) {
		case string:
			return v, true
		case json.Number:
			return v.String(), true
		case json.Delim:
			_ = skipAfterDelim(dec, v)
		}
		return "", false
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return "", false
	}
	switch delim {
	case '{':
		var last string
		found := false
		for dec.More() {
			kt, err := dec.Token()
			if err != nil {
				return "", false
			}
			key, ok := kt.(string)
			if !ok {
				return "", false
			}
			if key == tokens[0] {
				last, found = resolveValue(dec, tokens[1:]) // last wins, even when false
			} else if err := skipValue(dec); err != nil {
				return "", false
			}
		}
		end, err := dec.Token()
		if err != nil || end != json.Delim('}') {
			return "", false
		}
		return last, found
	case '[':
		idx, err := strconv.Atoi(tokens[0])
		valid := err == nil && idx >= 0 && (len(tokens[0]) == 1 || tokens[0][0] != '0')
		var out string
		found := false
		for i := 0; dec.More(); i++ {
			if valid && i == idx {
				out, found = resolveValue(dec, tokens[1:])
			} else if err := skipValue(dec); err != nil {
				return "", false
			}
		}
		end, err := dec.Token()
		if err != nil || end != json.Delim(']') {
			return "", false
		}
		return out, found
	default:
		return "", false
	}
}

func skipValue(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	return skipAfterDelim(dec, delim)
}

func skipAfterDelim(dec *json.Decoder, delim json.Delim) error {
	if delim != '{' && delim != '[' {
		return nil
	}
	depth := 1
	for depth > 0 {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		if d, ok := tok.(json.Delim); ok {
			switch d {
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
		}
	}
	return nil
}

// Prepare resolves the sender's key once and returns a delivery function that
// builds a fresh request for every attempt.
func (h *HTTP) Prepare(key string, line []byte) (Prepared, error) {
	own, _ := MessageKey(line, h.pointer) // no pointer or no usable value = engine key
	return func(ctx context.Context) error {
		return h.deliver(ctx, key, own, line)
	}, nil
}

// Deliver implements Sink.
func (h *HTTP) Deliver(ctx context.Context, key string, line []byte) error {
	prepared, err := h.Prepare(key, line)
	if err != nil {
		return err
	}
	return prepared(ctx)
}

func (h *HTTP) deliver(ctx context.Context, engineKey, ownKey string, line []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.cfg.URL, bytes.NewReader(line))
	if err != nil {
		return &PermanentError{Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	for name, values := range h.cfg.Headers {
		for i, v := range values {
			if i == 0 {
				req.Header.Set(name, v)
			} else {
				req.Header.Add(name, v)
			}
		}
	}
	if h.cfg.Authorization != "" {
		req.Header.Set("Authorization", h.cfg.Authorization)
	}
	req.Header.Set(DeliveryIDHeader, engineKey)
	key := engineKey
	if ownKey != "" {
		key = ownKey
	}
	req.Header.Set("Idempotency-Key", key)

	resp, err := h.do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	drainResponse(resp)

	code := resp.StatusCode
	switch {
	case code >= 200 && code < 300:
		return nil
	case code >= 300 && code < 400:
		target := "an unknown location"
		if loc, err := resp.Location(); err == nil {
			target = origin(loc)
		}
		return fmt.Errorf("destination answered %d redirecting to %s (path and query omitted); redirects are not followed because the body would be dropped, fix SINK_URL",
			code, target)
	case slices.Contains(h.permanent, code):
		return &PermanentError{Err: fmt.Errorf("destination rejected the message with %d", code)}
	default:
		return fmt.Errorf("destination returned %d", code)
	}
}

// do sends req. The error of http.Client quotes the whole URL, and many
// destinations take their token in the path or in the query: delivery errors
// are logged and stored in failed/*.bad, so only the origin is kept.
func (h *HTTP) do(req *http.Request) (*http.Response, error) {
	resp, err := h.client.Do(req)
	var ue *url.Error
	if errors.As(err, &ue) {
		return nil, &requestError{op: req.Method + " " + origin(req.URL), err: ue.Err}
	}
	return resp, err
}

// maxErrorText bounds what one failed request writes to the log and to
// failed/*.bad.
const maxErrorText = 512

// requestError keeps the cause for errors.Is and bounds its text. When the
// destination does not speak HTTP, net/http quotes what it sent, which can be
// our own request echoed back: that would bring in the token of its URL.
type requestError struct {
	op  string
	err error
}

func (e *requestError) Unwrap() error { return e.err }

func (e *requestError) Error() string {
	msg := e.err.Error()
	if head, _, quoted := strings.Cut(msg, `"`); quoted && strings.Contains(head, "transport connection broken") {
		msg = head + "(not HTTP; what the destination sent is not shown)"
	}
	if len(msg) > maxErrorText {
		msg = strings.ToValidUTF8(msg[:maxErrorText], "") + "..."
	}
	return e.op + ": " + msg
}

// origin is the part of a URL that cannot carry a credential.
func origin(u *url.URL) string { return u.Scheme + "://" + u.Host }

// drainResponse discards a bounded amount of the response so a keep-alive
// connection can be reused. A body known to be larger than the cap, or one
// that does not reach EOF within it, is simply closed; the status already
// carries the delivery classification.
func drainResponse(resp *http.Response) {
	const maxDiscard = 64 << 10
	if resp.ContentLength > maxDiscard {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDiscard+1))
}

// Probe performs the optional destination check. It never sends the message,
// its payload or its idempotency headers.
func (h *HTTP) Probe(ctx context.Context) error {
	if h.cfg.ProbeURL == "" {
		return fmt.Errorf("no SINK_PROBE_URL is configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.cfg.ProbeURL, nil)
	if err != nil {
		return err
	}
	for name, values := range h.cfg.Headers {
		for i, v := range values {
			if i == 0 {
				req.Header.Set(name, v)
			} else {
				req.Header.Add(name, v)
			}
		}
	}
	if h.cfg.Authorization != "" {
		req.Header.Set("Authorization", h.cfg.Authorization)
	}
	resp, err := h.do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	drainResponse(resp)
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("probe returned %d", resp.StatusCode)
}
