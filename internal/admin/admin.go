// Package admin serves the operational endpoints on a separate listener (by
// default bound to localhost only): liveness, readiness, expvar metrics and,
// optionally, pprof. It uses only net/http so it keeps working when the
// webhook server is saturated.
package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"expvar"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/buildinfo"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
)

// Options configures the admin server.
type Options struct {
	// Listener is already bound, so that a busy port fails before the engine
	// touches its data directory.
	Listener net.Listener
	Pprof    bool
	// Ready reports whether the engine can take traffic, with a reason when not.
	Ready  func() (ok bool, reason string)
	Logger *slog.Logger

	// Metrics is this instance's series. Nil means a private empty set.
	Metrics *metrics.Metrics
	// Backlog and Failed provide one consistent snapshot per response.
	Backlog func() metrics.BacklogStats
	Failed  func() metrics.FailedStats
	// Connections reports the webhook connections open now and those refused
	// because the limit was reached.
	Connections func() (open, refused int64)

	// Build identifies the running binary in /debug/vars ("build"). The zero
	// value omits it.
	Build buildinfo.Info
}

// Admin is a running admin listener.
type Admin struct {
	srv *http.Server
	ln  net.Listener
}

// Start serves the listener in the background. It takes the listener over: when
// it fails, the listener is closed.
func Start(o Options) (*Admin, error) {
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	ln := o.Listener
	if o.Pprof && !loopback(ln.Addr()) {
		_ = ln.Close()
		return nil, fmt.Errorf("pprof requires a loopback listener, got %s", ln.Addr())
	}
	writeTimeout := 5 * time.Second
	if o.Pprof {
		writeTimeout = 35 * time.Second
	}
	a := &Admin{ln: ln, srv: &http.Server{
		Handler:           Handler(o),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       60 * time.Second,
		ErrorLog:          slog.NewLogLogger(o.Logger.With("component", "admin").Handler(), slog.LevelError),
	}}
	go func() {
		if err := a.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			o.Logger.Error("admin server stopped", "err", err)
		}
	}()
	return a, nil
}

// loopback reports whether a bound address can only be reached from this
// machine. A host name such as localhost is resolved by then.
func loopback(addr net.Addr) bool {
	tcp, ok := addr.(*net.TCPAddr)
	return ok && tcp.IP.IsLoopback()
}

// Addr is the bound address.
func (a *Admin) Addr() string { return a.ln.Addr().String() }

// Shutdown stops the listener gracefully.
func (a *Admin) Shutdown(ctx context.Context) error { return a.srv.Shutdown(ctx) }

// Close drops active admin connections at the global shutdown deadline.
func (a *Admin) Close() error { return a.srv.Close() }

// Handler builds the admin routes (exported for tests).
func Handler(o Options) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		ok, reason := true, ""
		if o.Ready != nil {
			ok, reason = o.Ready()
		}
		if !ok {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ready": false, "reason": reason})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ready": true})
	})
	mux.HandleFunc("GET /debug/vars", vars(o))
	if o.Pprof {
		mux.HandleFunc("/debug/pprof/cmdline", func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "404 page not found", http.StatusNotFound)
		})
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		return validPprofSeconds(mux)
	}
	return mux
}

// validPprofSeconds rejects an invalid or oversized duration before the
// profile handler starts.
func validPprofSeconds(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimSuffix(r.URL.Path, "/")
		if path != "/debug/pprof" && !strings.HasPrefix(path, "/debug/pprof/") {
			next.ServeHTTP(w, r)
			return
		}
		if r.Method != http.MethodGet && path != "/debug/pprof/cmdline" && path != "/debug/pprof/symbol" {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		max := 30
		if path == "/debug/pprof/trace" {
			max = 5
		}
		query := r.URL.Query()
		if query.Has("seconds") {
			n, err := strconv.Atoi(query.Get("seconds"))
			if err != nil || n <= 0 || n > max {
				http.Error(w, "invalid seconds", http.StatusBadRequest)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// vars writes this instance's series plus one backlog and failed/ snapshot. It
// never walks the global expvar registry (so another instance's counters and
// the process command line cannot leak here).
func vars(o Options) http.HandlerFunc {
	met := o.Metrics
	if met == nil {
		met = metrics.New()
	}
	// The build never changes while the process runs: encode it once.
	var build []byte
	if o.Build.Version != "" {
		build, _ = json.Marshal(o.Build)
	}
	return func(w http.ResponseWriter, _ *http.Request) {
		backlog := metrics.BacklogStats{}
		if o.Backlog != nil {
			backlog = o.Backlog()
		}
		failed := metrics.FailedStats{}
		if o.Failed != nil {
			failed = o.Failed()
		}
		var b bytes.Buffer
		b.WriteString("{\n")
		first := true
		write := func(key, raw string) {
			if !first {
				b.WriteString(",\n")
			}
			first = false
			fmt.Fprintf(&b, "%q: %s", key, raw)
		}
		for _, kv := range met.Snapshot() {
			write(kv.Key, kv.Value.String())
		}
		write("backlog_files", strconv.FormatInt(backlog.Files, 10))
		write("backlog_bytes", strconv.FormatInt(backlog.Bytes, 10))
		write("handoff_pending", strconv.FormatInt(backlog.HandoffPending, 10))
		write("handoff_pending_bytes", strconv.FormatInt(backlog.HandoffPendingBytes, 10))
		write("backlog_unknown_time_files", strconv.FormatInt(backlog.UnknownTimeFiles, 10))
		write("backlog_oldest_seconds", strconv.FormatFloat(backlog.OldestSeconds, 'g', -1, 64))
		write("failed_bytes", strconv.FormatInt(failed.Bytes, 10))
		if failed.Known {
			write("failed_size_known", "1")
		} else {
			write("failed_size_known", "0")
		}
		age := -1.0
		if !failed.At.IsZero() {
			age = time.Since(failed.At).Seconds()
		}
		write("failed_scan_age_seconds", strconv.FormatFloat(age, 'g', -1, 64))
		var open, refused int64
		if o.Connections != nil {
			open, refused = o.Connections()
		}
		write("connections_open", strconv.FormatInt(open, 10))
		write("connections_refused", strconv.FormatInt(refused, 10))
		if build != nil {
			write("build", string(build))
		}
		if mem := expvar.Get("memstats"); mem != nil {
			write("memstats", mem.String())
		}
		b.WriteString("\n}\n")
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = w.Write(b.Bytes())
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
