// Command ingestor is a crash-resilient webhook ingestion engine: it answers
// 200 only after a message is fsynced to a write-ahead log, then delivers it to
// a downstream sink at its own pace, at-least-once.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	stdlog "log"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/admin"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/buildinfo"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/config"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/logutil"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/pipeline"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/server"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/sink"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/wal"
)

// stdout receives the output of "ingestor version"; tests replace it.
var stdout io.Writer = os.Stdout

func main() {
	os.Exit(run(os.Args[1:], os.LookupEnv, os.Stderr))
}

const usage = `Usage:
  ingestor [flags]                           run the engine
  ingestor healthcheck [-admin-addr addr] [-ready]
                                             probe the admin /healthz, or /readyz (exit 0 ok)
  ingestor version                           print the version and build information

Every flag has an environment variable; flags win.

`

// run is the program. lookup follows os.LookupEnv: a variable set to the empty
// string is applied as empty, so "ADMIN_ADDR=" really disables the admin port.
func run(args []string, lookup func(string) (string, bool), stderr io.Writer) int {
	if len(args) > 0 {
		switch args[0] {
		case "healthcheck":
			// Lets container runtimes probe a binary that has no shell or
			// curl (distroless images).
			return healthcheck(args[1:], lookup, stderr)
		case "version", "-version", "--version":
			if len(args) > 1 {
				_, _ = fmt.Fprintf(stderr, "version: unexpected arguments: %v\n", args[1:])
				return 2
			}
			_, _ = fmt.Fprintln(stdout, buildinfo.Get())
			return 0
		}
	}
	cfg, err := config.Load(args, lookup)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = fmt.Fprintf(stderr, "%s%s", usage, config.Usage())
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "configuration error:\n%v\n\nRun with -h to list every setting.\n", err)
		return 2
	}
	log := newLogger(cfg, stderr)
	stdlog.SetFlags(0)
	stdlog.SetOutput(libraryLog{log, logutil.NewThrottle(time.Second)})
	if err := serve(context.Background(), cfg, log); err != nil {
		log.Error("fatal", "err", err)
		return 1
	}
	return 0
}

// healthcheck probes the local admin /healthz endpoint (or /readyz with -ready)
// and returns an exit code. It reads no engine configuration: liveness must not
// depend on the data directory, the WAL or a secret being valid.
func healthcheck(args []string, lookup func(string) (string, bool), stderr io.Writer) int {
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var flagAddr string
	var ready bool
	fs.StringVar(&flagAddr, "admin-addr", "", "admin listen address (default: ADMIN_ADDR or 127.0.0.1:9090)")
	fs.BoolVar(&ready, "ready", false, "probe /readyz (can take traffic) instead of /healthz (process alive)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "healthcheck: unexpected arguments: %v\n", fs.Args())
		return 2
	}
	setByFlag := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "admin-addr" {
			setByFlag = true
		}
	})
	addr := flagAddr
	if !setByFlag {
		if v, ok := lookup("ADMIN_ADDR"); ok {
			addr = v
		} else {
			addr = config.DefaultAdminAddr
		}
	}
	if addr == "" {
		_, _ = fmt.Fprintln(stderr, "healthcheck: the admin listener is disabled (ADMIN_ADDR is empty)")
		return 1
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "healthcheck: invalid admin address: %v\n", err)
		return 2
	}
	if !validProbeHost(host) {
		_, _ = fmt.Fprintf(stderr, "healthcheck: invalid admin host %q\n", host)
		return 2
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		_, _ = fmt.Fprintln(stderr, "healthcheck: the admin address has no valid port")
		return 2
	}
	hosts := probeHosts(host)

	tr := &http.Transport{
		Proxy:              nil, // a probe must not follow an environment proxy
		DisableKeepAlives:  true,
		DisableCompression: true,
	}
	client := &http.Client{
		Timeout:   3 * time.Second,
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	defer tr.CloseIdleConnections()

	path := "/healthz"
	if ready {
		path = "/readyz"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var lastErr error
	for _, h := range hosts {
		u := url.URL{Scheme: "http", Host: net.JoinHostPort(h, port), Path: path}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			lastErr = err
			continue
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			_, _ = fmt.Fprintf(stderr, "healthcheck: status %d\n", resp.StatusCode)
			return 1
		}
		return 0
	}
	_, _ = fmt.Fprintf(stderr, "healthcheck: %v\n", lastErr)
	return 1
}

// probeHosts resolves the wildcard forms to a local address. An omitted host
// tries IPv4 first and falls back to IPv6; an explicit host is preserved.
func probeHosts(host string) []string {
	switch host {
	case "":
		return []string{"127.0.0.1", "::1"}
	case "0.0.0.0":
		return []string{"127.0.0.1"}
	case "::":
		return []string{"::1"}
	default:
		return []string{host}
	}
}

// validProbeHost rejects a host that would only turn into a URL/transport
// error later. An omitted host is valid; it means the local loopback.
func validProbeHost(host string) bool {
	if host == "" {
		return true
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return true
	}
	host = strings.TrimSuffix(host, ".")
	if host == "" || len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if label == "" || len(label) > 63 {
			return false
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' {
				continue
			}
			return false
		}
	}
	return true
}

func newLogger(cfg *config.Config, w io.Writer) *slog.Logger {
	var level slog.Level
	_ = level.UnmarshalText([]byte(cfg.LogLevel))
	opts := &slog.HandlerOptions{Level: level}
	if strings.EqualFold(cfg.LogFormat, "json") {
		return slog.New(slog.NewJSONHandler(w, opts))
	}
	return slog.New(slog.NewTextHandler(w, opts))
}

// libraryLog takes what dependencies write with the standard log package.
// net/http uses it when the destination sends what nobody asked for, and quotes
// up to 4 KiB of it, which may be the body of a message sent back: the quoted
// part is left out, and only one line a second gets through.
type libraryLog struct {
	log   *slog.Logger
	every *logutil.Throttle
}

func (l libraryLog) Write(p []byte) (int, error) {
	if ok, suppressed := l.every.Allow(); ok {
		text, _, _ := strings.Cut(strings.TrimSpace(string(p)), `"`)
		l.log.Warn("message from a library", "text", text, "suppressed", suppressed)
	}
	return len(p), nil
}

func serve(parent context.Context, cfg *config.Config, log *slog.Logger) error {
	met := metrics.New()
	build := buildinfo.Get()
	log.Info("starting", "version", build.Version, "revision", build.Revision, "go", build.GoVersion, "platform", build.Platform)

	// 1. Listeners first: a busy port is the most common start-up error and
	//    must be reported before the data directory is locked and touched.
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.ListenAddr, err)
	}
	trackLn := newTrackingListener(ln)
	defer func() { _ = trackLn.Close() }()
	var adminLn net.Listener
	if cfg.AdminAddr != "" {
		if adminLn, err = net.Listen("tcp", cfg.AdminAddr); err != nil {
			return fmt.Errorf("admin listen on %s: %w", cfg.AdminAddr, err)
		}
		defer func() { _ = adminLn.Close() }()
	}

	// 2. Data directory: exclusive lock, then recover what a previous run left.
	sp, err := spool.Open(cfg.DataDir, log, spool.Options{MaxFailedBytes: cfg.MaxFailedBytes})
	if err != nil {
		return err
	}
	if err := sp.Recover(); err != nil {
		_ = sp.Close()
		return fmt.Errorf("recover: %w", err)
	}

	// 3. The write-ahead log.
	w, err := wal.New(wal.Config{
		Dir:              sp.Dirs.Ingestions,
		MaxFileSize:      cfg.MaxFileSize,
		RotationInterval: cfg.RotationInterval,
		MaxBatchSize:     cfg.MaxBatchSize,
		MaxBatchBytes:    cfg.MaxBatchBytes,
		QueueSize:        cfg.QueueSize,
		MaxInflightBytes: cfg.MaxInflightBytes,
		Linger:           cfg.CommitLinger,
		MinFree:          cfg.MinFreeBytes,
		Handoff:          sp,
		Logger:           log,
		Metrics:          met,
	})
	if err != nil {
		_ = sp.Close()
		return fmt.Errorf("start wal: %w", err)
	}
	stopStarted := func(cause error) error {
		return errors.Join(cause, stopWALAndSpool(w, sp, cfg.ShutdownTimeout, log))
	}

	// 4. Workers.
	dst := newSink(cfg)
	if cfg.SinkURL == "" {
		log.Warn("SINK_URL is not set: messages are stored and then discarded")
	}
	runner := &pipeline.Runner{
		Spool: sp,
		Proc: pipeline.NewProcessor(pipeline.Options{
			Sink:               dst,
			FailedDir:          sp.Dirs.Failed,
			MaxLineSize:        config.MaxMessageSizeLimit,
			Concurrency:        cfg.SinkConcurrency,
			MaxLineAttempts:    cfg.MaxLineAttempts,
			CheckpointInterval: cfg.CheckpointInterval,
			Retry:              pipeline.RetryPolicy{MaxAttempts: cfg.SinkMaxAttempts, BaseDelay: cfg.SinkBackoffBase, MaxDelay: cfg.SinkBackoffMax},
			Logger:             log,
			Metrics:            met,
			FailedNote:         sp.NoteFailedSize,
			FailedReserve:      sp.ReserveFailedSize,
		}),
		Workers:         cfg.Workers,
		MaxFileAttempts: cfg.MaxFileAttempts,
		RetryBase:       cfg.FileRetryBase,
		RetryMax:        cfg.FileRetryMax,
		DrainTimeout:    time.Duration(float64(cfg.ShutdownTimeout) * 0.90),
		Logger:          log,
		Metrics:         met,
	}

	// 5. HTTP front door, then the workers and admin endpoints.
	if cfg.WebhookSecret == "" {
		log.Warn("WEBHOOK_SECRET is not set: requests are not authenticated")
	} else if strings.TrimSpace(cfg.WebhookSecret) != cfg.WebhookSecret {
		// Typically the newline of `echo secret | base64` in a Kubernetes Secret.
		log.Warn("WEBHOOK_SECRET starts or ends with white space, which is part of the key: unless the senders sign with it too, every request gets a 401")
	}
	if cfg.RateLimitPerMinute > 0 && slices.ContainsFunc(cfg.TrustedProxies, func(p string) bool { return strings.HasSuffix(p, "/0") }) {
		log.Warn("TRUSTED_PROXIES trusts every address: a client that reaches this port directly chooses the address its rate limit is counted by")
	}
	srv, err := server.New(server.Config{
		Endpoint:           cfg.Endpoint,
		MaxMessageSize:     int(cfg.MaxMessageSize),
		MaxConnections:     cfg.MaxConnections,
		ReadTimeout:        cfg.ReadTimeout,
		WriteTimeout:       cfg.WriteTimeout,
		IdleTimeout:        cfg.IdleTimeout,
		AckTimeout:         cfg.AckTimeout,
		MaxBacklogBytes:    cfg.MaxBacklogBytes,
		MaxBodyMemory:      cfg.MaxBodyMemory,
		MaxFailedBytes:     cfg.MaxFailedBytes,
		RateLimitPerMinute: cfg.RateLimitPerMinute,
		TrustedProxies:     cfg.TrustedProxies,
		ProxyHeader:        cfg.ProxyHeader,
		Secret:             cfg.WebhookSecret,
		SignatureScheme:    server.Scheme(cfg.WebhookSignatureScheme),
		SignatureHeader:    cfg.WebhookSignatureHeader,
		TimestampHeader:    cfg.WebhookTimestampHeader,
		Tolerance:          cfg.WebhookTolerance,
		Metrics:            met,
	}, walAppender{w}, sp, log)
	if err != nil {
		return stopStarted(err)
	}

	var ready atomic.Bool
	var adm *admin.Admin
	if adminLn != nil {
		adm, err = admin.Start(admin.Options{
			Listener: adminLn,
			Pprof:    cfg.AdminPprof,
			Metrics:  met,
			Backlog:  sp.BacklogStats,
			Failed:   sp.FailedStats,
			Build:    build,

			Connections: srv.Connections,
			Ready: func() (bool, string) {
				if !ready.Load() {
					return false, "shutting down"
				}
				if !w.Healthy() {
					return false, "write-ahead log is not accepting data"
				}
				if w.DiskLow() {
					return false, "disk is almost full"
				}
				if cfg.MaxBacklogBytes > 0 && sp.BacklogBytes() > cfg.MaxBacklogBytes {
					return false, "processing backlog is full"
				}
				if cfg.MaxFailedBytes > 0 {
					st := sp.FailedStats()
					if !st.Known {
						return false, "dead-letter size is unknown"
					}
					if st.Bytes > cfg.MaxFailedBytes {
						return false, "dead-letter directory is full"
					}
				}
				return true, ""
			},
			Logger: log,
		})
		if err != nil {
			return stopStarted(fmt.Errorf("admin listener: %w", err))
		}
		log.Info("admin listening", "addr", adm.Addr())
	}

	runCtx, stopRunner := context.WithCancel(context.Background())
	runnerDone := make(chan struct{})
	go func() { runner.Run(runCtx); close(runnerDone) }()
	ready.Store(true)

	sigCtx, stop := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	defer stop()
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(trackLn) }()
	log.Info("ready", "addr", ln.Addr().String(), "endpoint", cfg.Endpoint, "data_dir", cfg.DataDir, "pid", os.Getpid(), "version", build.Version)

	var runErr error
	select {
	case <-sigCtx.Done():
		log.Info("shutdown requested")
	case runErr = <-serveErr:
		log.Error("http server stopped", "err", runErr)
	}
	stop() // a second Ctrl+C now terminates immediately

	// 6. One deadline for the whole sequence. A phase that expires is reported and
	//    the next one goes on. The spool lock is released only once everything
	//    that writes to the spool has stopped; if that does not happen in time,
	//    the process exits with the lock held, and the system frees it when
	//    nothing of this run can write any more.
	start := time.Now()
	deadline := start.Add(cfg.ShutdownTimeout)
	httpDeadline := start.Add(time.Duration(float64(cfg.ShutdownTimeout) * 0.60))
	walDeadline := start.Add(time.Duration(float64(cfg.ShutdownTimeout) * 0.85))
	ready.Store(false)
	// The workers start nothing new from now on, but the deliveries in flight may
	// finish while the rest shuts down, until DrainTimeout: aborting them would
	// make the next start repeat messages the destination already has.
	stopRunner()

	var errs []error
	adminDone := make(chan error, 1)
	if adm != nil {
		adminCtx, adminCancel := context.WithDeadline(context.Background(), deadline)
		go func() {
			defer adminCancel()
			adminDone <- adm.Shutdown(adminCtx)
		}()
	}

	if err := srv.Shutdown(time.Until(httpDeadline)); err != nil {
		log.Warn("http shutdown did not drain in time; closing active connections", "err", err)
		// A client that stalls was never answered, so nothing it sent is lost: it
		// must not turn a clean stop into a failure. A commit that is stuck shows
		// up in the phases below.
		if !errors.Is(err, context.DeadlineExceeded) {
			errs = append(errs, fmt.Errorf("http shutdown: %w", err))
		}
	}
	trackLn.CloseAll()

	walCtx, cancelWal := context.WithDeadline(context.Background(), walDeadline)
	werr := w.Close(walCtx)
	cancelWal()
	if werr != nil {
		log.Error("wal did not close cleanly; unsynced data may remain in ingestions/ for recovery", "err", werr)
		errs = append(errs, werr)
	}

	if !waitUntil(runnerDone, deadline) {
		log.Warn("workers did not stop in time; their files resume from the last checkpoint")
		errs = append(errs, errors.New("workers did not stop before the shutdown deadline"))
	}

	if adm != nil {
		select {
		case aerr := <-adminDone:
			if aerr != nil {
				if errors.Is(aerr, context.DeadlineExceeded) {
					_ = adm.Close()
					errs = append(errs, errors.New("admin shutdown reached the global deadline; active connections were closed"))
				} else {
					errs = append(errs, fmt.Errorf("admin shutdown: %w", aerr))
				}
			}
		case <-time.After(time.Until(deadline)):
			_ = adm.Close()
			errs = append(errs, errors.New("admin shutdown exceeded the global deadline"))
		}
	}

	finalized := make(chan struct{})
	var finalErr error
	go func() {
		defer close(finalized)
		<-srv.Done()
		<-w.Done()
		<-runnerDone
		if h, ok := dst.(*sink.HTTP); ok {
			h.CloseIdleConnections()
		}
		finalErr = sp.Close()
		if finalErr != nil {
			log.Error("cannot release spool", "err", finalErr)
			return
		}
		backlog := sp.BacklogStats()
		log.Info("stopped", "files_left_for_next_start", backlog.Files, "bytes_left_for_next_start", backlog.Bytes)
	}()
	if waitUntil(finalized, deadline) {
		if finalErr != nil {
			errs = append(errs, finalErr)
		}
	} else {
		log.Warn("shutdown deadline expired with work still active; exiting anyway, the next start recovers it",
			"http_pending", !channelClosed(srv.Done()), "wal_pending", !channelClosed(w.Done()),
			"workers_pending", !channelClosed(runnerDone))
		errs = append(errs, errors.New("spool shutdown exceeded the global deadline"))
	}
	if len(errs) > 0 {
		return errors.Join(append([]error{runErr}, errs...)...)
	}
	return runErr
}

// newSink builds the destination of the messages. Without SINK_URL it accepts
// everything and keeps nothing.
func newSink(cfg *config.Config) sink.Sink {
	if cfg.SinkURL == "" {
		return sink.Noop{}
	}
	return sink.NewHTTP(sink.HTTPConfig{
		URL:               cfg.SinkURL,
		ProbeURL:          cfg.SinkProbeURL,
		Timeout:           cfg.SinkTimeout,
		MaxConns:          cfg.Workers * cfg.SinkConcurrency, // one warm connection per delivery in flight
		Authorization:     cfg.SinkAuthorization,
		Headers:           cfg.SinkHeaders,
		PermanentStatuses: cfg.SinkPermanentStatuses,
		KeyPointer:        cfg.SinkKeyJSONPointer,
	})
}

// walAppender adapts the concrete WAL writer to the server's interface, which
// keeps the server independent of the writer's receipt type.
type walAppender struct{ w *wal.Writer }

func (a walAppender) Submit(ctx context.Context, payload []byte) (server.Receipt, error) {
	return a.w.Submit(ctx, payload)
}

func (a walAppender) Healthy() bool { return a.w.Healthy() }
func (a walAppender) DiskLow() bool { return a.w.DiskLow() }

func channelClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func waitUntil(ch <-chan struct{}, deadline time.Time) bool {
	if channelClosed(ch) {
		return true
	}
	select {
	case <-ch:
		return true
	case <-time.After(time.Until(deadline)):
		return channelClosed(ch)
	}
}

// stopWALAndSpool is the shutdown of a start that failed after the WAL was
// opened. It never releases the spool lock while the writer may still be
// committing or handing off: on timeout the lock stays taken until w.Done closes
// or the process exits.
func stopWALAndSpool(w *wal.Writer, sp *spool.Spool, timeout time.Duration, log *slog.Logger) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	werr := w.Close(ctx)
	cancel()
	done := make(chan struct{})
	var closeErr error
	go func() {
		defer close(done)
		<-w.Done()
		closeErr = sp.Close()
		if closeErr != nil {
			log.Error("cannot release spool after startup failure", "err", closeErr)
		}
	}()
	deadline, _ := ctx.Deadline()
	if !waitUntil(done, deadline) {
		return errors.Join(werr, errors.New("spool shutdown exceeded the startup failure deadline"))
	}
	return errors.Join(werr, closeErr)
}

// trackingListener records every accepted connection so shutdown can close the
// ones still active when the HTTP grace period expires. It also refuses new
// connections once closing starts.
type trackingListener struct {
	net.Listener
	mu      sync.Mutex
	conns   map[*trackedConn]struct{}
	closing bool
}

func newTrackingListener(ln net.Listener) *trackingListener {
	return &trackingListener{Listener: ln, conns: map[*trackedConn]struct{}{}}
}

func (l *trackingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	if l.closing {
		l.mu.Unlock()
		_ = c.Close()
		return nil, net.ErrClosed
	}
	tc := &trackedConn{Conn: c, owner: l}
	l.conns[tc] = struct{}{}
	l.mu.Unlock()
	return tc, nil
}

func (l *trackingListener) Close() error {
	l.mu.Lock()
	l.closing = true
	l.mu.Unlock()
	return l.Listener.Close()
}

// CloseAll closes active connections without accepting new ones.
func (l *trackingListener) CloseAll() {
	l.mu.Lock()
	l.closing = true
	conns := make([]*trackedConn, 0, len(l.conns))
	for c := range l.conns {
		conns = append(conns, c)
	}
	l.mu.Unlock()
	_ = l.Listener.Close()
	for _, c := range conns {
		_ = c.Close()
	}
}

type trackedConn struct {
	net.Conn
	owner *trackingListener
	once  sync.Once
}

func (c *trackedConn) Close() error {
	c.once.Do(func() {
		c.owner.mu.Lock()
		delete(c.owner.conns, c)
		c.owner.mu.Unlock()
	})
	return c.Conn.Close()
}

// CloseWrite ends only our side, which the server needs to close a connection
// without losing the last answer.
func (c *trackedConn) CloseWrite() error {
	if w, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return w.CloseWrite()
	}
	return errors.ErrUnsupported
}
