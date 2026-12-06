// Package httpx is the matex web layer: a thin, framework-free HTTP
// server on top of net/http (Go 1.22+ ServeMux with method patterns and
// path values).
//
// Business handlers use the envelope convention — they neither touch the
// ResponseWriter nor know about status codes:
//
//	type HandlerFunc func(ctx context.Context, r *http.Request) (any, error)
//
// The wrapper owns the whole response: panic recovery, per-request
// timeout, trace id, access logging, metrics, JSON rendering and error
// mapping (pkg/core/errs). Responses are uniformly:
//
//	success: 200 {"code":0,"msg":"ok","data":<data>}   (204 when data is nil)
//	error:   <status> {"code":<code>,"msg":"<msg>","data":null}
//
// Cross-cutting concerns plug into two middleware slots — see
// middleware.go. Use(Middleware) wraps handlers inside the wrapper (so it
// speaks the envelope and can short-circuit with an errs value);
// UseOuter(OuterMiddleware) wraps the whole mux at the net/http level.
//
// For full control (streams, files, custom encodings) register raw
// handlers via HandleRaw.
package httpx

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/once"
)

// Config configures the HTTP server.
type Config struct {
	Addr    string        `json:"addr" default:":8080"`
	Timeout time.Duration `json:"timeout" default:"10s"`
	MaxBody int64         `json:"max_body" default:"33554432"` // 32MB
	// Pprof mounts the standard profiler under /debug/pprof/. Off by
	// default: a heap profile can contain credentials, and generating one
	// costs CPU on the serving process. Enable it only where the endpoint is
	// reachable by operators alone (a sidecar port, an internal network).
	Pprof bool `json:"pprof" default:"false"`
	// ReadHeaderTimeout caps how long a client may take to send its request
	// headers: without it a slowloris client holds a connection forever.
	// ReadTimeout is deliberately unset — it would also cap body uploads
	// of legitimate large requests; drain slow uploads with an outer
	// middleware if a route needs it.
	ReadHeaderTimeout time.Duration `json:"read_header_timeout" default:"10s"`
	// IdleTimeout closes keep-alive connections nobody is using.
	IdleTimeout time.Duration `json:"idle_timeout" default:"120s"`
}

// HandlerFunc is the matex handler signature.
type HandlerFunc func(ctx context.Context, r *http.Request) (any, error)

// Option customizes a Server.
type Option func(*Server)

// WithLogger overrides the logger (default: slog.Default()).
func WithLogger(l *slog.Logger) Option { return func(s *Server) { s.log = l } }

// WithMetrics enables /metrics and request metrics.
func WithMetrics(m *obs.Metrics) Option { return func(s *Server) { s.metrics = m } }

// WithReadyCheck overrides the readiness probe (default: always ready).
func WithReadyCheck(fn func(ctx context.Context) error) Option {
	return func(s *Server) { s.ready = fn }
}

// Server is the matex web server.
type Server struct {
	cfg     Config
	mux     *http.ServeMux
	log     *slog.Logger
	metrics *obs.Metrics
	ready   func(ctx context.Context) error
	http    *http.Server

	mws    []Middleware      // envelope middleware, applied per route
	outers []OuterMiddleware // net/http middleware, applied around the mux

	mu     sync.Mutex
	routes []Route // what Handle/HandleRaw registered, for Routes
}

// Route is one registered route, as reported by Server.Routes.
type Route struct {
	// Method is the HTTP method ("GET", "POST", ...). It is empty for a
	// HandleRaw pattern that names no method, which matches them all.
	Method string
	// Pattern is the ServeMux pattern, e.g. "/api/v1/users/{id}".
	Pattern string
}

// New creates a Server with /healthz, /readyz and (if metrics are
// provided) /metrics pre-registered.
func New(cfg Config, opts ...Option) *Server {
	s := &Server{cfg: cfg, mux: http.NewServeMux(), log: slog.Default(), ready: func(context.Context) error { return nil }}
	for _, o := range opts {
		o(s)
	}
	// Secure by default, and first in the chain: UseOuter appends behind it,
	// so a later CORSPolicy can still decide what an allowed origin sees.
	s.outers = []OuterMiddleware{SecureHeaders}
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	s.mux.HandleFunc("GET /readyz", s.handleReady)
	if s.metrics != nil {
		s.mux.Handle("GET /metrics", s.metrics.Handler())
	}
	if s.cfg.Pprof {
		mountPprof(s.mux)
	}
	s.http = &http.Server{
		Addr:              cfg.Addr,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		IdleTimeout:       cfg.IdleTimeout,
	}
	s.rebuildHandler()
	return s
}

// Handle registers a matex handler for "METHOD /path" (ServeMux syntax,
// e.g. "POST /api/v1/users/{id}"). Panics on duplicate patterns — route
// conflicts must surface at startup. Middleware added with Use before
// this call guards the route.
func (s *Server) Handle(method, pattern string, h HandlerFunc) {
	s.mux.HandleFunc(method+" "+pattern, s.wrap(s.apply(h)))
	s.recordRoute(method, pattern)
}

// HandleRaw registers a raw http.HandlerFunc (escape hatch for
// streams, files, custom encodings). Named HandleRaw — not HandleFunc —
// to avoid confusion with net/http.HandlerFunc and this package's own
// HandlerFunc type.
func (s *Server) HandleRaw(pattern string, h http.HandlerFunc) {
	s.mux.HandleFunc(pattern, h)
	method, rest := "", strings.TrimSpace(pattern)
	if i := strings.IndexAny(rest, " \t"); i >= 0 {
		method = rest[:i]
		rest = strings.TrimLeft(rest[i:], " \t")
	}
	s.recordRoute(method, rest)
}

func (s *Server) recordRoute(method, pattern string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.routes = append(s.routes, Route{Method: method, Pattern: pattern})
}

// Routes returns every route registered via Handle or HandleRaw, in
// registration order (built-in probes and metrics are excluded). net/http's
// mux cannot be introspected, so the server keeps its own list; it is what
// a route:list command, a startup log or a test that checks the API
// surface reads.
func (s *Server) Routes() []Route {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.routes)
}

// WriteRoutes prints the registered routes as an aligned table.
func (s *Server) WriteRoutes(w io.Writer) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	for _, r := range s.Routes() {
		method := r.Method
		if method == "" {
			method = "*"
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\n", method, r.Pattern); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// Addr returns the listen address.
func (s *Server) Addr() string { return s.cfg.Addr }

// Handler returns the http.Handler that serves these routes. It is the
// escape hatch for mounting matex routes inside another mux, and for
// tests (httptest.NewRecorder + Handler().ServeHTTP).
func (s *Server) Handler() http.Handler { return s.http.Handler }

// ListenAndServe starts serving (blocks).
func (s *Server) ListenAndServe() error { return s.http.ListenAndServe() }

// Shutdown gracefully drains connections.
func (s *Server) Shutdown(ctx context.Context) error { return s.http.Shutdown(ctx) }

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.ready(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// guard is the outermost layer: panic recovery and request body
// limiting. It stays outside every OuterMiddleware so a panicking
// middleware is still converted into a 500 instead of killing the
// connection.
func (s *Server) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if p := recover(); p != nil {
				s.log.Error("panic", "err", p, "stack", string(debug.Stack()), "path", r.URL.Path)
				writeJSON(w, http.StatusInternalServerError, envelope{Code: 50000, Msg: "internal error"})
			}
		}()
		if s.cfg.MaxBody > 0 {
			r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBody)
		}
		next.ServeHTTP(w, r)
	})
}

// wrap turns a HandlerFunc into an http.HandlerFunc: trace id, timeout,
// response rendering, access log and metrics.
func (s *Server) wrap(h HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}

		// Continue the caller's trace and open a server span. Both are
		// no-ops unless tracing is enabled, so this costs nothing by default.
		spanCtx, span := obs.StartHTTPSpan(r.Context(), r)
		defer func() { obs.EndHTTPSpan(span, sw.code) }()

		// Correlation id precedence: what the caller sent, else the trace
		// id, else a fresh one. Echoing it back lets a client correlate
		// without a trace backend.
		traceID := r.Header.Get("X-Request-ID")
		if len(traceID) > maxTraceIDLen {
			// An oversized id would ride along in every log line.
			traceID = traceID[:maxTraceIDLen]
		}
		if traceID == "" {
			traceID = obs.TraceID(spanCtx)
		}
		if traceID == "" {
			traceID = newTraceID()
		}
		w.Header().Set("X-Request-ID", traceID)
		// ctx is detached from the connection: derived from
		// r.Context() it would fire on a client disconnect and be reported
		// as a timeout. Detached, the handler keeps running after we answer,
		// so its effect (and idempotency outcome) completes instead of being
		// killed mid-write, and a duplicated request replays the truth.
		// The once scope lasts exactly as long as the request: values
		// memoized through pkg/core/once are shared by middleware and
		// handler, and by nothing after them.
		ctx, cancel := context.WithTimeout(
			once.WithScope(context.WithoutCancel(obs.WithTraceID(spanCtx, traceID))), s.cfg.Timeout)
		defer cancel()

		type result struct {
			data any
			err  error
		}
		ch := make(chan result, 1)
		go func() {
			defer func() {
				if p := recover(); p != nil {
					s.log.Error("handler panic", "err", p, "stack", string(debug.Stack()), "path", r.URL.Path)
					ch <- result{nil, errs.Internal(50000, "internal error")}
				}
			}()
			data, err := h(ctx, r)
			ch <- result{data, err}
		}()

		select {
		case res := <-ch:
			if res.err != nil {
				s.writeError(ctx, sw, res.err)
			} else {
				writeData(sw, res.data)
			}
		case <-r.Context().Done():
			// The client went away: nobody reads a response, and the
			// handler has been told so through its request context. Logged
			// as 499 (a status that is never sent, nginx's convention) rather
			// than 504, which would blame the server for a slow client.
			sw.code = 499
		case <-ctx.Done():
			s.writeError(ctx, sw, errs.Timeout(50400, "request timeout"))
		}

		dur := time.Since(start)
		if !skipAccessLog(r.URL.Path) {
			obs.Log(ctx).Info("http", "method", r.Method, "path", r.URL.Path,
				"code", sw.code, "dur_ms", dur.Milliseconds(), "remote", r.RemoteAddr)
		}
		if s.metrics != nil {
			s.metrics.HTTPDuration.WithLabelValues(r.Pattern, r.Method, strconv.Itoa(sw.code)).Observe(dur.Seconds())
			s.metrics.HTTPRequests.WithLabelValues(r.Pattern, r.Method, strconv.Itoa(sw.code)).Inc()
		}
	}
}

func (s *Server) writeError(ctx context.Context, w http.ResponseWriter, err error) {
	status, code, msg := errs.Status(err)
	if status >= 500 {
		obs.Log(ctx).Error("request failed", "err", err, "status", status)
	}
	// An error may carry structured details for the client (which fields
	// failed validation, for instance). They travel in "data"; without
	// any, "data" stays null as before.
	details, _ := errs.DetailsOf(err)
	writeJSON(w, status, envelope{Code: code, Msg: msg, Data: details})
}

type envelope struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
	Data any    `json:"data"`
}

func writeData(w http.ResponseWriter, data any) {
	if data == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, envelope{Code: 0, Msg: "ok", Data: data})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = jsonx.Encode(w, v)
}

// maxTraceIDLen bounds an echoed X-Request-ID (W3C trace ids are 32 hex
// chars; anything longer is not a correlation id).
const maxTraceIDLen = 128

// statusWriter records the status code (and stays write-through). Streaming
// answers don't come through it: they use HandleRaw, which registers the
// handler directly on the mux and so never enters wrap's timeout select.
type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) WriteHeader(code int) {
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func skipAccessLog(path string) bool {
	return path == "/metrics" || path == "/healthz"
}

func newTraceID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])[:8]
}

// ReadJSON decodes the request body into v (body size already limited
// by the server). Errors are ready to be wrapped into errs.Invalid.
func ReadJSON(r *http.Request, v any) error {
	if err := jsonx.Decode(r.Body, v); err != nil {
		return fmt.Errorf("read json body: %w", err)
	}
	return nil
}
