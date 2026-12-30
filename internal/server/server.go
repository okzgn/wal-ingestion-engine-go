// Package server is the HTTP front door. Its contract is strict: a request gets
// 200 only if its JSON is valid and has been fsynced to the WAL. Everything else
// is an explicit 4xx (the sender's problem, do not retry blindly) or 503 (ours,
// retry later) so that nothing is ever acknowledged and then lost.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/limiter"
	"github.com/valyala/fasthttp"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/logutil"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/signature"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/wal"
)

// Receipt is a message accepted for persistence. Wait returns its outcome; it
// may be called after the caller has stopped waiting, and the writer never
// blocks on a missing reader.
type Receipt interface {
	Wait(ctx context.Context) error
}

// Appender is what the server needs from the WAL.
type Appender interface {
	Submit(ctx context.Context, payload []byte) (Receipt, error)
	// Healthy and DiskLow tell beforehand that Submit would refuse a message, so
	// that its body need not be read.
	Healthy() bool
	DiskLow() bool
}

// Backlog reports how much is on disk: unprocessed data and dead letters.
type Backlog interface {
	BacklogBytes() int64
	FailedStats() metrics.FailedStats
}

// Config configures the HTTP server.
type Config struct {
	Endpoint           string
	MaxMessageSize     int
	MaxConnections     int
	ReadTimeout        time.Duration
	WriteTimeout       time.Duration
	IdleTimeout        time.Duration
	AckTimeout         time.Duration
	MaxBacklogBytes    int64
	RateLimitPerMinute int

	// MaxFailedBytes sheds load (503) while the dead-letter directory holds
	// more than this (0 = no limit). Nothing empties that directory but the
	// operator: without a limit a stream of rejected messages fills the disk,
	// and a full disk stops everything, not only the rejected ones.
	MaxFailedBytes int64

	// MaxBodyMemory bounds the request bodies and their compaction scratch
	// held in memory at once, across every connection (0 = no bound). A body
	// reserves twice its declared size (or 2*MaxMessageSize+1 when chunked)
	// before it is read.
	MaxBodyMemory int64

	// TrustedProxies lists the reverse proxies (IPs or CIDRs) whose ProxyHeader
	// is believed for the client IP that the rate limit keys on. Without it
	// every request behind a proxy shares the proxy's IP and the per-client
	// limit silently becomes a global one.
	TrustedProxies []string
	ProxyHeader    string // default X-Forwarded-For

	// Signature verification is enabled when Secret is not empty.
	Secret string
	// SignatureScheme is how the sender signs (default SchemeGeneric).
	SignatureScheme Scheme
	// SignatureHeader and TimestampHeader override the headers of the scheme.
	// With the generic scheme a TimestampHeader enables the anti-replay check.
	SignatureHeader string
	TimestampHeader string
	Tolerance       time.Duration

	// Metrics receives this instance's counters. Nil means a private set.
	Metrics *metrics.Metrics
}

// Server wraps the Fiber app.
type Server struct {
	cfg     Config
	app     *fiber.App
	handler fasthttp.RequestHandler
	w       Appender
	backlog Backlog
	ver     *Verifier
	log     *slog.Logger
	met     *metrics.Metrics

	bodyMem atomic.Int64 // bytes reserved for request bodies being handled

	baseCtx    context.Context
	baseCancel context.CancelFunc

	requestMu      sync.Mutex
	activeRequests int
	requestsClosed bool
	requestsDone   chan struct{}

	// These lines can repeat for every request while the disk is failing, a
	// sender is broken or the proxy is misconfigured; they are throttled so the
	// log keeps the signal, not the flood.
	notPersisted *logutil.Throttle
	failed       *logutil.Throttle
	sharedLimit  *logutil.Throttle
}

// New builds the server and its routes.
func New(cfg Config, w Appender, backlog Backlog, log *slog.Logger) (*Server, error) {
	if log == nil {
		log = slog.Default()
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.New()
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = "/webhook"
	}
	if cfg.MaxMessageSize <= 0 {
		cfg.MaxMessageSize = 1 << 20
	}
	if cfg.AckTimeout <= 0 {
		cfg.AckTimeout = 5 * time.Second
	}
	cfg.SignatureScheme = signature.Normalize(string(cfg.SignatureScheme))
	if !signature.Valid(string(cfg.SignatureScheme)) {
		return nil, fmt.Errorf("server: unknown signature scheme %q", cfg.SignatureScheme)
	}
	if cfg.TimestampHeader != "" && !signature.UsesTimestampHeader(cfg.SignatureScheme) {
		return nil, fmt.Errorf("server: a separate timestamp header does not apply to the %s scheme", cfg.SignatureScheme)
	}
	if cfg.Secret == "" && (cfg.SignatureScheme != signature.Generic || cfg.TimestampHeader != "") {
		return nil, fmt.Errorf("server: signature scheme %s requires a secret", cfg.SignatureScheme)
	}
	cfg.SignatureHeader, cfg.TimestampHeader = signature.Headers(cfg.SignatureScheme, cfg.SignatureHeader, cfg.TimestampHeader)
	if cfg.ProxyHeader == "" {
		cfg.ProxyHeader = fiber.HeaderXForwardedFor
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	s := &Server{
		cfg: cfg, w: w, backlog: backlog, log: log, met: cfg.Metrics,
		baseCtx: baseCtx, baseCancel: baseCancel,
		requestsDone: make(chan struct{}),
		notPersisted: logutil.NewThrottle(time.Second),
		failed:       logutil.NewThrottle(time.Second),
		sharedLimit:  logutil.NewThrottle(time.Minute),
	}
	if cfg.Secret != "" {
		s.ver = NewVerifier(cfg.SignatureScheme, cfg.Secret, cfg.TimestampHeader != "", cfg.Tolerance)
	}

	fcfg := fiber.Config{
		AppName:   "WAL Ingestion Engine",
		BodyLimit: cfg.MaxMessageSize,
		// The handler reads the body itself (see readBody): the server only
		// pre-reads the first few KiB, so a connection costs almost nothing
		// until its body has been admitted against MaxBodyMemory.
		StreamRequestBody: true,
		Concurrency:       cfg.MaxConnections,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		ErrorHandler:      s.errorHandler,
	}
	if len(cfg.TrustedProxies) > 0 {
		fcfg.TrustProxy = true
		fcfg.TrustProxyConfig = fiber.TrustProxyConfig{Proxies: cfg.TrustedProxies}
		fcfg.ProxyHeader = cfg.ProxyHeader
		// Walk a "client, proxy1, proxy2" chain from the right past the trusted
		// hops instead of believing whatever the client put first.
		fcfg.EnableIPValidation = true
	}
	s.app = fiber.New(fcfg)
	s.app.Server().CloseOnShutdown = true
	// Without this the error of a malformed header, which is logged, quotes the
	// request: its URL, its signature and the start of its body.
	s.app.Server().SecureErrorLogMessage = true
	s.app.Server().Logger = connectionLog{log}
	s.app.Use(s.recoverPanic)

	handlers := []any{s.entry, s.webhook}
	if cfg.RateLimitPerMinute > 0 {
		handlers = []any{s.entry, limiter.New(limiter.Config{
			Max:          cfg.RateLimitPerMinute,
			Expiration:   time.Minute,
			KeyGenerator: s.rateLimitKey,
			LimitReached: func(c fiber.Ctx) error {
				closeAfterAnswer(c.RequestCtx())
				return s.reject(c, fiber.StatusTooManyRequests, "rate_limited", "too many requests")
			},
		}), s.webhook}
	}
	s.app.Post(cfg.Endpoint, handlers[0], handlers[1:]...)
	s.handler = s.app.Handler()
	s.app.Server().ExpectHandler = s.expect
	return s, nil
}

// Serve blocks serving on ln until Shutdown is called. Binding the listener
// first lets a busy port fail before anything else is started.
func (s *Server) Serve(ln net.Listener) error {
	return s.app.Listener(lingerListener{ln}, fiber.ListenConfig{DisableStartupMessage: true})
}

// Connections reports the connections open now and those refused so far because
// MaxConnections were open. The latter never become a request, so no other
// counter knows about them.
func (s *Server) Connections() (open, refused int64) {
	srv := s.app.Server()
	return max(0, int64(srv.GetOpenConnectionsCount())), int64(srv.GetRejectedConnectionsCount())
}

// Shutdown stops accepting connections and gives in-flight requests up to
// timeout to finish. The listener owner closes any remaining connections.
func (s *Server) Shutdown(timeout time.Duration) error {
	err := s.app.ShutdownWithTimeout(timeout)
	s.stopRequests()
	return err
}

func (s *Server) stopRequests() {
	s.baseCancel()
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	if !s.requestsClosed {
		s.requestsClosed = true
		if s.activeRequests == 0 {
			close(s.requestsDone)
		}
	}
}

// Done closes once shutdown has disabled new handlers and active handlers have
// stopped using the WAL and spool.
func (s *Server) Done() <-chan struct{} { return s.requestsDone }

const preflightKey = "wal-ingestion.preflight"

type preflightState struct {
	preflight bool
	approved  bool
	lease     *bodyLease
}

// Close lets fasthttp release a reservation that was admitted in the header
// phase but whose body phase never ran (client disconnect, timeout, refusal).
func (p *preflightState) Close() error {
	p.lease.Close()
	p.lease = nil
	return nil
}

// bodyLease accounts one body plus its compaction scratch against the global
// budget. Releasing it twice is harmless.
type bodyLease struct {
	s       *Server
	amount  int64
	raw     int64
	once    sync.Once
	rawOnce sync.Once
}

// ReleaseRaw gives back the part of the body as it was received.
func (l *bodyLease) ReleaseRaw() {
	if l == nil {
		return
	}
	l.rawOnce.Do(func() {
		if l.raw > 0 && l.amount >= l.raw {
			l.s.subBody(l.raw)
			l.amount -= l.raw
		}
		l.raw = 0
	})
}

// Close gives back all that is left.
func (l *bodyLease) Close() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		l.ReleaseRaw()
		l.s.subBody(l.amount)
		l.amount = 0
	})
}

func (s *Server) subBody(n int64) {
	if n <= 0 || s.cfg.MaxBodyMemory <= 0 {
		return
	}
	s.bodyMem.Add(-n)
	s.met.BodyReservedBytes.Add(-n)
}

// reserveBody charges the body with this declared length (negative when it is
// chunked: then it is only known to be cut at one byte past the limit) and its
// compacted copy. The compare-and-swap with the remaining room check keeps the
// sum from overflowing or exceeding the budget by a racing admission.
func (s *Server) reserveBody(declared, limit int64) (*bodyLease, bool) {
	if s.cfg.MaxBodyMemory <= 0 {
		return &bodyLease{s: s}, true
	}
	raw, compacted := declared, declared
	if declared < 0 {
		raw, compacted = limit+1, limit
	}
	n := raw + compacted
	for {
		used := s.bodyMem.Load()
		if used > s.cfg.MaxBodyMemory || n > s.cfg.MaxBodyMemory-used {
			return nil, false
		}
		if s.bodyMem.CompareAndSwap(used, used+n) {
			s.met.BodyReservedBytes.Add(n)
			return &bodyLease{s: s, amount: n, raw: raw}, true
		}
	}
}

// entry charges the rate limit exactly once per request: the header phase runs
// the normal route chain, and the body phase bypasses the limiter that already
// counted it.
func (s *Server) entry(c fiber.Ctx) error {
	st, _ := c.Locals(preflightKey).(*preflightState)
	if st != nil {
		if st.preflight {
			return c.Next()
		}
		if st.approved {
			return s.webhook(c)
		}
	}
	return c.Next()
}

// expect is fasthttp's Expect: 100-continue hook. It runs a header-only pass
// through the same Fiber router (method, path, client IP, limiter) and only
// returns 100 after size, admission and memory checks pass.
func (s *Server) expect(ctx *fasthttp.RequestCtx) (status int) {
	st := &preflightState{preflight: true}
	ctx.SetUserValue(preflightKey, st)
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("panic in preflight", "panic_type", fmt.Sprintf("%T", r), "stack", string(debug.Stack()))
			st.approved = false
			ctx.Response.Reset()
			ctx.SetStatusCode(fiber.StatusInternalServerError)
			closeAfterAnswer(ctx)
			status = fiber.StatusInternalServerError
		}
	}()
	s.handler(ctx)
	if st.approved {
		st.preflight = false // the body phase is the normal handler now
		return fasthttp.StatusContinue
	}
	status = ctx.Response.StatusCode()
	if status <= 0 {
		status = fiber.StatusInternalServerError
	}
	return status
}

func (s *Server) webhook(c fiber.Ctx) error {
	st, _ := c.Locals(preflightKey).(*preflightState)
	if st != nil && st.preflight {
		return s.preflight(c, st)
	}

	// Fiber would transparently inflate a compressed body, bypassing BodyLimit
	// (decompression bomb) and invalidating the signature over the raw bytes.
	if c.Get(fiber.HeaderContentEncoding) != "" {
		closeAfterAnswer(c.RequestCtx())
		return s.reject(c, fiber.StatusUnsupportedMediaType, "unsupported_encoding", "Content-Encoding is not supported")
	}

	if st != nil && st.approved {
		if reason, msg, ok := s.admissionReason(); !ok {
			closeAfterAnswer(c.RequestCtx())
			return s.unavailable(c, reason, msg)
		}
	}
	body, lease, ok := s.readBody(c, st)
	if !ok {
		return nil // already answered, connection closed
	}
	defer lease.Close()
	if len(body) == 0 {
		return s.reject(c, fiber.StatusBadRequest, "empty_body", "empty body")
	}

	if s.ver != nil {
		if err := s.ver.Verify(c.Get(s.cfg.SignatureHeader), c.Get(s.cfg.TimestampHeader), body); err != nil {
			return s.reject(c, fiber.StatusUnauthorized, "bad_signature", err.Error())
		}
	}
	if !utf8.Valid(body) {
		return s.reject(c, fiber.StatusBadRequest, "invalid_json", "body is not valid UTF-8")
	}

	// One message = one line: compact away every insignificant newline. Compact
	// validates as it goes, so this is the only JSON pass over the body.
	scratch := bytes.NewBuffer(make([]byte, 0, len(body)))
	if err := json.Compact(scratch, body); err != nil {
		return s.reject(c, fiber.StatusBadRequest, "invalid_json", "body is not valid JSON")
	}
	// The raw buffer is no longer needed; release its charge now.
	lease.ReleaseRaw()

	if challenge, ok := s.slackChallenge(scratch.Bytes()); ok {
		s.log.Info("answered Slack's URL verification")
		return c.SendString(challenge)
	}

	// Conditions can change while the body is being read (especially after a
	// 100 Continue); check them again without reserving a second time.
	if reason, msg, ok := s.admissionReason(); !ok {
		return s.unavailable(c, reason, msg)
	}

	ctx, cancel := context.WithTimeout(s.baseCtx, s.cfg.AckTimeout)
	defer cancel()
	start := time.Now()
	rec, err := s.w.Submit(ctx, scratch.Bytes())
	lease.Close() // Submit owns its copy, whatever the result
	var waitErr error
	if err == nil {
		waitErr = rec.Wait(ctx)
	}
	s.met.AckLatencyMicros.Add(time.Since(start).Microseconds())
	s.met.AckCount.Add(1)

	switch {
	case err == nil && waitErr == nil:
		s.met.HTTPAckOK.Add(1)
		return c.SendStatus(fiber.StatusOK)
	case errors.Is(err, wal.ErrAckNotQueued), errors.Is(waitErr, wal.ErrAckNotQueued):
		return s.unavailable(c, "ack_not_queued", "the acknowledgement deadline expired before the message was queued")
	case errors.Is(err, wal.ErrAckTimeout), errors.Is(waitErr, wal.ErrAckTimeout):
		// The writer may still commit: the result is indeterminate.
		return s.unavailable(c, "ack_timeout", "timed out waiting for the disk; the result is indeterminate")
	case errors.Is(err, wal.ErrOverloaded), errors.Is(waitErr, wal.ErrOverloaded):
		return s.unavailable(c, "overloaded", "the server is overloaded")
	case errors.Is(err, wal.ErrDiskLow), errors.Is(waitErr, wal.ErrDiskLow):
		return s.unavailable(c, "disk_low", "the disk is almost full")
	case errors.Is(err, wal.ErrClosed), errors.Is(waitErr, wal.ErrClosed):
		return s.unavailable(c, "shutting_down", "the server is shutting down")
	case errors.Is(err, wal.ErrNewline), errors.Is(waitErr, wal.ErrNewline):
		return s.reject(c, fiber.StatusBadRequest, "invalid_json", "message cannot be framed")
	case errors.Is(err, wal.ErrTooLarge), errors.Is(waitErr, wal.ErrTooLarge):
		return s.reject(c, fiber.StatusRequestEntityTooLarge, "too_large", "Request Entity Too Large")
	case waitErr != nil:
		if ok, suppressed := s.notPersisted.Allow(); ok {
			s.log.Warn("WAL durability was not confirmed", "err", waitErr, "suppressed", suppressed)
		}
		return s.unavailable(c, "unavailable", "storage is unavailable")
	default:
		if ok, suppressed := s.notPersisted.Allow(); ok {
			s.log.Warn("message not queued", "err", err, "suppressed", suppressed)
		}
		return s.unavailable(c, "unavailable", "storage is unavailable")
	}
}

// slackChallenge returns what Slack expects back when it verifies a Request URL:
// without it the URL cannot be registered. It is a handshake and not an event,
// so it is answered and not stored, and only once its signature has been
// verified.
func (s *Server) slackChallenge(body []byte) (string, bool) {
	const kind = "url_verification"
	if s.ver == nil || s.cfg.SignatureScheme != SchemeSlack || !bytes.Contains(body, []byte(kind)) {
		return "", false
	}
	var msg struct {
		Type      string `json:"type"`
		Challenge string `json:"challenge"`
	}
	if json.Unmarshal(body, &msg) != nil || msg.Type != kind || msg.Challenge == "" {
		return "", false
	}
	return msg.Challenge, true
}

// preflight performs the header-only admission pass.
func (s *Server) preflight(c fiber.Ctx, st *preflightState) error {
	if c.Get(fiber.HeaderContentEncoding) != "" {
		closeAfterAnswer(c.RequestCtx())
		return s.reject(c, fiber.StatusUnsupportedMediaType, "unsupported_encoding", "Content-Encoding is not supported")
	}
	limit := int64(s.cfg.MaxMessageSize)
	declared := int64(c.Request().Header.ContentLength()) // negative for a chunked body
	if declared > limit {
		closeAfterAnswer(c.RequestCtx())
		return s.reject(c, fiber.StatusRequestEntityTooLarge, "too_large", "Request Entity Too Large")
	}
	if reason, msg, ok := s.admissionReason(); !ok {
		closeAfterAnswer(c.RequestCtx())
		return s.unavailable(c, reason, msg)
	}
	lease, ok := s.reserveBody(declared, limit)
	if !ok {
		closeAfterAnswer(c.RequestCtx())
		return s.unavailable(c, "body_memory_full", "too many request bodies in memory")
	}
	st.lease = lease
	st.approved = true
	return nil
}

// admissionReason evaluates the mutable load thresholds without touching disk.
func (s *Server) admissionReason() (reason, msg string, ok bool) {
	if s.backlog != nil && s.cfg.MaxBacklogBytes > 0 && s.backlog.BacklogBytes() > s.cfg.MaxBacklogBytes {
		return "backlog_full", "the processing backlog is full", false
	}
	if s.backlog != nil && s.cfg.MaxFailedBytes > 0 {
		failed := s.backlog.FailedStats()
		if !failed.Known {
			return "failed_size_unknown", "the dead-letter directory size is not known", false
		}
		if failed.Bytes > s.cfg.MaxFailedBytes {
			return "failed_full", "the dead-letter directory is full", false
		}
	}
	if !s.w.Healthy() {
		return "unavailable", "storage is unavailable", false
	}
	if s.w.DiskLow() {
		return "disk_low", "the disk is almost full", false
	}
	return "", "", true
}

// readBody admits the request body against the memory budget and reads it. On
// success the caller must call lease.Close when it no longer needs the buffer.
// When ok is false the request has already been answered and its connection is
// closing; the rest of the body is thrown away (see lingerConn).
//
// For a known Content-Length the body is read exactly; for a chunked body it is
// read up to the limit plus one byte, which is enough to reject it.
func (s *Server) readBody(c fiber.Ctx, st *preflightState) (body []byte, lease *bodyLease, ok bool) {
	limit := int64(s.cfg.MaxMessageSize)
	declared := int64(c.Request().Header.ContentLength())
	if declared > limit {
		closeAfterAnswer(c.RequestCtx())
		_ = s.reject(c, fiber.StatusRequestEntityTooLarge, "too_large", "Request Entity Too Large")
		return nil, nil, false
	}

	if st != nil && st.approved && st.lease != nil {
		lease = st.lease
		st.lease = nil
	} else {
		var reserved bool
		lease, reserved = s.reserveBody(declared, limit)
		if !reserved {
			closeAfterAnswer(c.RequestCtx())
			_ = s.unavailable(c, "body_memory_full", "too many request bodies in memory")
			return nil, nil, false
		}
	}

	held := lease
	defer func() {
		if !ok {
			held.Close()
		}
	}()
	refuse := func(reason string, code int, msg string) ([]byte, *bodyLease, bool) {
		closeAfterAnswer(c.RequestCtx())
		if code == fiber.StatusServiceUnavailable {
			_ = s.unavailable(c, reason, msg)
		} else {
			_ = s.reject(c, code, reason, msg)
		}
		return nil, nil, false
	}

	if stream := c.Request().BodyStream(); stream != nil {
		if declared >= 0 {
			// Read directly into the buffer the reservation already covers.
			// io.CopyN/Copy would allocate a transient 32 KiB buffer outside
			// MAX_BODY_MEMORY on every request.
			body = make([]byte, declared)
			n, rerr := io.ReadFull(stream, body)
			if rerr != nil || int64(n) != declared {
				return refuse(bodyFailure(rerr))
			}
		} else {
			buf := make([]byte, limit+1)
			used := 0
			for {
				n, rerr := stream.Read(buf[used:])
				used += n
				if used == len(buf) {
					return refuse("too_large", fiber.StatusRequestEntityTooLarge, "Request Entity Too Large")
				}
				if errors.Is(rerr, io.EOF) {
					body = buf[:used]
					break
				}
				if rerr != nil {
					return refuse(bodyFailure(rerr))
				}
			}
		}
	} else {
		raw := c.Request().Body()
		if int64(len(raw)) > limit {
			return refuse("too_large", fiber.StatusRequestEntityTooLarge, "Request Entity Too Large")
		}
		body = make([]byte, len(raw))
		copy(body, raw)
	}
	return body, lease, true
}

// bodyFailure tells a body that did not arrive in time, which is worth sending
// again, from one that was malformed or cut short.
func bodyFailure(err error) (reason string, code int, msg string) {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return "read_timeout", fiber.StatusRequestTimeout, "the request body did not arrive in time"
	}
	return "bad_body", fiber.StatusBadRequest, "the request body could not be read"
}

// connectionLog keeps the two lines of fasthttp about connections that never
// become a request; fasthttp already limits their rate. Every other line quotes
// what clients send, or is about a request that our own log covers.
type connectionLog struct{ log *slog.Logger }

func (l connectionLog) Printf(format string, args ...any) {
	switch {
	case strings.HasPrefix(format, "The incoming connection cannot be served"):
		l.log.Warn("refusing connections: MAX_CONNECTIONS are open")
	case strings.HasPrefix(format, "Temporary error when accepting new connections"):
		l.log.Warn("cannot accept connections", "err", fmt.Sprint(args...))
	}
}

// rateLimitKey tells the clients apart. When a trusted proxy sends no address
// that Fiber can read ("203.0.113.7:51000", "unknown", no header at all), the
// client is the proxy itself and everybody behind it shares one limit.
func (s *Server) rateLimitKey(c fiber.Ctx) string {
	ip := c.IP()
	if c.IsProxyTrusted() && ip == c.RequestCtx().RemoteIP().String() {
		if ok, suppressed := s.sharedLimit.Allow(); ok {
			s.log.Warn("no client address in the proxy header: every client of this proxy shares one rate limit",
				"header", s.cfg.ProxyHeader, "proxy", ip, "suppressed", suppressed)
		}
	}
	return clientKey(ip)
}

// clientKey is what the rate limit counts: an IPv4 address, or the /64 network
// of an IPv6 one, because a single customer owns all of its 2^64 addresses.
func clientKey(ip string) string {
	addr, err := netip.ParseAddr(ip)
	if err != nil {
		return ip
	}
	if addr = addr.Unmap().WithZone(""); addr.Is4() {
		return addr.String()
	}
	network, _ := addr.Prefix(64)
	return network.String()
}

// reject answers a client error (4xx).
func (s *Server) reject(c fiber.Ctx, code int, reason, msg string) error {
	s.met.Reject(reason)
	return c.Status(code).JSON(fiber.Map{"error": msg, "reason": reason})
}

// unavailable answers a server-side refusal (503) that is worth retrying.
func (s *Server) unavailable(c fiber.Ctx, reason, msg string) error {
	s.met.Reject(reason)
	c.Set(fiber.HeaderRetryAfter, strconv.Itoa(1))
	return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": msg, "reason": reason})
}

func (s *Server) errorHandler(c fiber.Ctx, err error) error {
	code := fiber.StatusInternalServerError
	var fe *fiber.Error
	if errors.As(err, &fe) {
		code = fe.Code
	}
	closeAfterAnswer(c.RequestCtx())
	reason := "error"
	switch code {
	case fiber.StatusRequestEntityTooLarge:
		reason = "too_large"
	case fiber.StatusMethodNotAllowed:
		reason = "method_not_allowed"
	case fiber.StatusNotFound:
		reason = "not_found"
	case fiber.StatusRequestTimeout: // the headers did not arrive in time
		reason = "read_timeout"
	default:
		if ok, suppressed := s.failed.Allow(); ok {
			s.log.Warn("request failed", "code", code, "err", err, "suppressed", suppressed)
		}
	}
	s.met.Reject(reason)
	return c.Status(code).JSON(fiber.Map{"error": fiber.NewError(code).Message, "reason": reason})
}

// recoverPanic isolates a panic in any request (including the header phase) so
// it cannot terminate the process or produce a false ACK.
func (s *Server) recoverPanic(c fiber.Ctx) (err error) {
	s.requestMu.Lock()
	if s.requestsClosed {
		s.requestMu.Unlock()
		closeAfterAnswer(c.RequestCtx())
		return s.unavailable(c, "shutting_down", "the server is shutting down")
	}
	s.activeRequests++
	s.requestMu.Unlock()
	defer func() {
		s.requestMu.Lock()
		defer s.requestMu.Unlock()
		s.activeRequests--
		if s.requestsClosed && s.activeRequests == 0 {
			close(s.requestsDone)
		}
	}()
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("panic in request", "panic_type", fmt.Sprintf("%T", r), "stack", string(debug.Stack()))
			closeAfterAnswer(c.RequestCtx())
			s.met.Reject("panic")
			err = c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": "internal server error", "reason": "panic",
			})
		}
	}()
	return c.Next()
}
