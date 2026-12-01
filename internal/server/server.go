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
	"runtime/debug"
	"strconv"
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
}

// Backlog reports how much unprocessed data is waiting on disk.
type Backlog interface {
	BacklogBytes() int64
}

// deadLetterSizer is implemented by a Backlog that can also tell how much the
// dead-letter directory holds (the spool does).
type deadLetterSizer interface {
	FailedBytes() int64
}

type failedSizeKnower interface {
	FailedSizeKnown() bool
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
	dead    deadLetterSizer // nil when the backlog cannot report it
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

	// Both lines can repeat thousands of times per second while the disk is
	// failing; they are throttled so the log keeps the signal, not the flood.
	notPersisted *logutil.Throttle
	failed       *logutil.Throttle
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
	if cfg.SignatureScheme == "" {
		cfg.SignatureScheme = signature.Generic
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
	}
	if d, ok := backlog.(deadLetterSizer); ok {
		s.dead = d
	}
	if cfg.Secret != "" {
		s.ver = NewSchemeVerifier(cfg.SignatureScheme, cfg.Secret, cfg.TimestampHeader != "", cfg.Tolerance)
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
	s.app.Use(s.recoverPanic)

	handlers := []any{s.entry, s.webhook}
	if cfg.RateLimitPerMinute > 0 {
		handlers = []any{s.entry, limiter.New(limiter.Config{
			Max:        cfg.RateLimitPerMinute,
			Expiration: time.Minute,
			LimitReached: func(c fiber.Ctx) error {
				c.Response().SetConnectionClose()
				return s.reject(c, fiber.StatusTooManyRequests, "rate_limited", "too many requests")
			},
		}), s.webhook}
	}
	s.app.Post(cfg.Endpoint, handlers[0], handlers[1:]...)
	s.handler = s.app.Handler()
	s.app.Server().ExpectHandler = s.expect
	return s, nil
}

// App exposes the Fiber app (used by tests with app.Test).
func (s *Server) App() *fiber.App { return s.app }

// Serve blocks serving on ln until Shutdown is called. Binding the listener
// first lets a busy port fail before anything else is started.
func (s *Server) Serve(ln net.Listener) error {
	return s.app.Listener(ln, fiber.ListenConfig{DisableStartupMessage: true})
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
	if p != nil && p.lease != nil {
		_ = p.lease.Close()
		p.lease = nil
	}
	return nil
}

// bodyLease accounts one body plus its compaction scratch against the global
// budget. It is idempotent: fasthttp may close it when the connection ends.
type bodyLease struct {
	s       *Server
	amount  int64
	raw     int64
	once    sync.Once
	rawOnce sync.Once
}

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

func (l *bodyLease) Close() error {
	if l == nil {
		return nil
	}
	l.once.Do(func() {
		l.rawOnce.Do(func() {
			if l.raw > 0 && l.amount >= l.raw {
				l.s.subBody(l.raw)
				l.amount -= l.raw
			}
			l.raw = 0
		})
		l.s.subBody(l.amount)
		l.amount = 0
	})
	return nil
}

func (s *Server) subBody(n int64) {
	if n <= 0 || s.cfg.MaxBodyMemory <= 0 {
		return
	}
	s.bodyMem.Add(-n)
	s.met.BodyReservedBytes.Add(-n)
}

// reserveBody uses a compare-and-swap with the remaining room check, so the
// sum can never overflow or exceed the budget by a racing admission.
func (s *Server) reserveBody(n int64) (*bodyLease, bool) {
	if s.cfg.MaxBodyMemory <= 0 {
		return &bodyLease{s: s}, true
	}
	if n < 0 {
		return nil, false
	}
	for {
		used := s.bodyMem.Load()
		if used > s.cfg.MaxBodyMemory || n > s.cfg.MaxBodyMemory-used {
			return nil, false
		}
		if s.bodyMem.CompareAndSwap(used, used+n) {
			s.met.BodyReservedBytes.Add(n)
			return &bodyLease{s: s, amount: n}, true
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
			ctx.Response.SetConnectionClose()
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
		c.Response().SetConnectionClose()
		return s.reject(c, fiber.StatusUnsupportedMediaType, "unsupported_encoding", "Content-Encoding is not supported")
	}

	if st != nil && st.approved {
		if reason, msg, ok := s.admissionReason(); !ok {
			c.Response().SetConnectionClose()
			return s.unavailable(c, reason, msg)
		}
	}
	body, lease, ok := s.readBody(c, st)
	if !ok {
		return nil // already answered, connection closed
	}
	defer func() { _ = lease.Close() }()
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
	scratchCap := len(body)
	scratch := bytes.NewBuffer(make([]byte, 0, scratchCap))
	if err := json.Compact(scratch, body); err != nil {
		return s.reject(c, fiber.StatusBadRequest, "invalid_json", "body is not valid JSON")
	}
	// The raw buffer is no longer needed; release its charge now.
	lease.ReleaseRaw()

	// Conditions can change while the body is being read (especially after a
	// 100 Continue); check them again without reserving a second time.
	if reason, msg, ok := s.admissionReason(); !ok {
		return s.unavailable(c, reason, msg)
	}

	ctx, cancel := context.WithTimeout(s.baseCtx, s.cfg.AckTimeout)
	defer cancel()
	start := time.Now()
	rec, err := s.w.Submit(ctx, scratch.Bytes())
	_ = lease.Close() // Submit owns its copy, whatever the result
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

// preflight performs the header-only admission pass.
func (s *Server) preflight(c fiber.Ctx, st *preflightState) error {
	if c.Get(fiber.HeaderContentEncoding) != "" {
		c.Response().SetConnectionClose()
		return s.reject(c, fiber.StatusUnsupportedMediaType, "unsupported_encoding", "Content-Encoding is not supported")
	}
	limit := int64(s.cfg.MaxMessageSize)
	declared := c.Request().Header.ContentLength()
	if declared >= 0 && int64(declared) > limit {
		c.Response().SetConnectionClose()
		return s.reject(c, fiber.StatusRequestEntityTooLarge, "too_large", "Request Entity Too Large")
	}
	if reason, msg, ok := s.admissionReason(); !ok {
		c.Response().SetConnectionClose()
		return s.unavailable(c, reason, msg)
	}
	amount := reservationFor(int64(declared), limit)
	lease, ok := s.reserveBody(amount)
	if !ok {
		c.Response().SetConnectionClose()
		return s.unavailable(c, "body_memory_full", "too many request bodies in memory")
	}
	var raw int64
	if declared >= 0 {
		raw = int64(declared)
	} else {
		raw = limit + 1
	}
	if lease.amount > 0 {
		lease.raw = raw
	}
	st.lease = lease
	st.approved = true
	return nil
}

func reservationFor(declared, limit int64) int64 {
	if declared >= 0 {
		return 2 * declared
	}
	return 2*limit + 1
}

// admissionReason evaluates the mutable load thresholds without touching disk.
func (s *Server) admissionReason() (reason, msg string, ok bool) {
	if s.backlog != nil && s.cfg.MaxBacklogBytes > 0 && s.backlog.BacklogBytes() > s.cfg.MaxBacklogBytes {
		return "backlog_full", "the processing backlog is full", false
	}
	if s.dead != nil && s.cfg.MaxFailedBytes > 0 {
		var failed metrics.FailedStats
		if reporter, ok := s.dead.(interface{ FailedStats() metrics.FailedStats }); ok {
			failed = reporter.FailedStats()
		} else {
			k, canTell := s.dead.(failedSizeKnower)
			failed = metrics.FailedStats{Known: !canTell || k.FailedSizeKnown(), Bytes: s.dead.FailedBytes()}
		}
		if !failed.Known {
			return "failed_size_unknown", "the dead-letter directory size is not known", false
		}
		if failed.Bytes > s.cfg.MaxFailedBytes {
			return "failed_full", "the dead-letter directory is full", false
		}
	}
	if w, ok := s.w.(interface{ Healthy() bool }); ok && !w.Healthy() {
		return "unavailable", "storage is unavailable", false
	}
	return "", "", true
}

// readBody admits the request body against the memory budget and reads it. On
// success the caller must call lease.Close when it no longer needs the buffer.
// When ok is false the request has already been answered and the connection is
// closing; no attempt is made to drain the rest of the body.
//
// For a known Content-Length the body is read exactly; for a chunked body it is
// read up to the limit plus one byte, which is enough to reject it.
func (s *Server) readBody(c fiber.Ctx, st *preflightState) (body []byte, lease *bodyLease, ok bool) {
	limit := int64(s.cfg.MaxMessageSize)
	declared := int64(c.Request().Header.ContentLength())
	if declared > limit {
		c.Response().SetConnectionClose()
		_ = s.reject(c, fiber.StatusRequestEntityTooLarge, "too_large", "Request Entity Too Large")
		return nil, nil, false
	}

	if st != nil && st.approved && st.lease != nil {
		lease = st.lease
		st.lease = nil
	} else {
		var reserved bool
		lease, reserved = s.reserveBody(reservationFor(int64(declared), limit))
		if !reserved {
			c.Response().SetConnectionClose()
			_ = s.unavailable(c, "body_memory_full", "too many request bodies in memory")
			return nil, nil, false
		}
		var raw int64
		if declared >= 0 {
			raw = int64(declared)
		} else {
			raw = limit + 1
		}
		if lease.amount > 0 {
			lease.raw = raw
		}
	}

	held := lease
	defer func() {
		if !ok {
			_ = held.Close()
		}
	}()
	refuse := func(reason string, code int, msg string) ([]byte, *bodyLease, bool) {
		c.Response().SetConnectionClose()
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
				return refuse("bad_body", fiber.StatusBadRequest, "the request body could not be read")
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
					return refuse("bad_body", fiber.StatusBadRequest, "the request body could not be read")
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
	if int64(len(body)) > limit {
		return refuse("too_large", fiber.StatusRequestEntityTooLarge, "Request Entity Too Large")
	}
	return body, lease, true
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
	reason := "error"
	switch code {
	case fiber.StatusRequestEntityTooLarge:
		reason = "too_large"
		c.Response().SetConnectionClose()
	case fiber.StatusMethodNotAllowed:
		reason = "method_not_allowed"
		c.Response().SetConnectionClose()
	case fiber.StatusNotFound:
		reason = "not_found"
		c.Response().SetConnectionClose()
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
		c.Response().SetConnectionClose()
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
			c.Response().SetConnectionClose()
			s.met.Reject("panic")
			err = c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": "internal server error", "reason": "panic",
			})
		}
	}()
	return c.Next()
}
