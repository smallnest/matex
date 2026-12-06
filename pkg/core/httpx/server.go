// Package httpx provides a thin, idiomatic net/http server wrapper with
// standard response envelopes, zero-goroutine synchronous timeout execution,
// panic recovery, trace ID propagation, access logging, and Prometheus metrics.
package httpx

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/once"
)

const (
	defaultHandlerTimeout = 30 * time.Second
	maxTraceIDLen         = 128
)

var (
	healthOKJSON      = []byte(`{"status":"ok"}`)
	readyOKJSON       = []byte(`{"status":"ready"}`)
	readyFailJSON     = []byte(`{"status":"not ready"}`)
	internalErrorJSON = []byte(`{"code":50000,"msg":"internal error","data":null}`)
)

// Config configures HTTP server timeouts, limits, and diagnostics.
type Config struct {
	Addr              string        `json:"addr" default:":8080"`
	Timeout           time.Duration `json:"timeout" default:"10s"`
	MaxBody           int64         `json:"max_body" default:"33554432"`
	Pprof             bool          `json:"pprof" default:"false"`
	ReadHeaderTimeout time.Duration `json:"read_header_timeout" default:"10s"`
	IdleTimeout       time.Duration `json:"idle_timeout" default:"120s"`
}

// HandlerFunc is the matex HTTP handler signature.
type HandlerFunc func(ctx context.Context, r *http.Request) (any, error)

// Option customizes a Server.
type Option func(*Server)

// WithLogger overrides the logger (default: context-aware obs.Log).
func WithLogger(l *slog.Logger) Option { return func(s *Server) { s.log = l } }

// WithMetrics enables /metrics and request histograms/counters.
func WithMetrics(m *obs.Metrics) Option { return func(s *Server) { s.metrics = m } }

// WithReadyCheck overrides the readiness probe (default: always ready).
func WithReadyCheck(fn func(ctx context.Context) error) Option {
	return func(s *Server) { s.ready = fn }
}

// Route records a registered HTTP route for diagnostics.
type Route struct {
	Method  string
	Pattern string
}

// Server wraps net/http.Server with envelope rendering, middleware stacks,
// and standard operational endpoints.
type Server struct {
	cfg     Config
	mux     *http.ServeMux
	log     *slog.Logger
	metrics *obs.Metrics
	ready   func(context.Context) error
	http    *http.Server
	mws     []Middleware
	outers  []OuterMiddleware

	routesMu sync.RWMutex
	routes   []Route
}

// New creates a Server with /healthz, /readyz, and optional /metrics and pprof.
func New(cfg Config, opts ...Option) *Server {
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultHandlerTimeout
	}
	s := &Server{
		cfg:   cfg,
		mux:   http.NewServeMux(),
		ready: func(context.Context) error { return nil },
	}
	for _, o := range opts {
		if o != nil {
			o(s)
		}
	}
	s.outers = []OuterMiddleware{SecureHeaders}
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeRawJSON(w, http.StatusOK, healthOKJSON)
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

func (s *Server) logger(ctx context.Context) *slog.Logger {
	if s.log != nil {
		return s.log
	}
	return obs.Log(ctx)
}

// Handle registers an envelope handler using active Use middlewares.
func (s *Server) Handle(method, pattern string, h HandlerFunc) {
	wrapped := s.wrap(s.apply(h))
	s.mux.HandleFunc(method+" "+pattern, wrapped)
	s.recordRoute(method, pattern)
}

// HandleRaw registers a standard http.HandlerFunc (bypassing envelope rendering).
func (s *Server) HandleRaw(pattern string, h http.HandlerFunc) {
	s.mux.HandleFunc(pattern, h)
	if idx := strings.IndexAny(pattern, " \t"); idx >= 0 {
		s.recordRoute(pattern[:idx], strings.TrimSpace(pattern[idx:]))
		return
	}
	s.recordRoute("", pattern)
}

func (s *Server) recordRoute(method, pattern string) {
	s.routesMu.Lock()
	s.routes = append(s.routes, Route{Method: method, Pattern: pattern})
	s.routesMu.Unlock()
}

// Routes returns a copy of registered routes in registration order.
func (s *Server) Routes() []Route {
	s.routesMu.RLock()
	out := make([]Route, len(s.routes))
	copy(out, s.routes)
	s.routesMu.RUnlock()
	return out
}

// WriteRoutes writes the route table to w using aligned columns.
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

// Handler returns the root http.Handler.
func (s *Server) Handler() http.Handler { return s.http.Handler }

// ListenAndServe starts serving HTTP requests until closed or errored.
func (s *Server) ListenAndServe() error { return s.http.ListenAndServe() }

// Shutdown gracefully drains connections until ctx expires.
func (s *Server) Shutdown(ctx context.Context) error { return s.http.Shutdown(ctx) }

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.ready(ctx); err != nil {
		writeRawJSON(w, http.StatusServiceUnavailable, readyFailJSON)
		return
	}
	writeRawJSON(w, http.StatusOK, readyOKJSON)
}

// guard catches outer-middleware panics and enforces MaxBody on raw/wrapped routes.
func (s *Server) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
		defer func() {
			if p := recover(); p != nil {
				s.logger(r.Context()).Error("panic", "err", p, "stack", string(debug.Stack()), "path", r.URL.Path)
				if !sw.wrote {
					writeRawJSON(sw, http.StatusInternalServerError, internalErrorJSON)
				}
			}
		}()
		if s.cfg.MaxBody > 0 {
			r.Body = http.MaxBytesReader(sw, r.Body, s.cfg.MaxBody)
		}
		next.ServeHTTP(sw, r)
	})
}

func (s *Server) wrap(chain HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw, isWrapped := w.(*statusWriter)
		if !isWrapped {
			sw = &statusWriter{ResponseWriter: w, code: http.StatusOK}
		}

		spanCtx, span := obs.StartHTTPSpan(r.Context(), r)
		defer func() { obs.EndHTTPSpan(span, sw.code) }()

		traceID := truncateUTF8(r.Header.Get("X-Request-ID"), maxTraceIDLen)
		if traceID == "" {
			traceID = obs.TraceID(spanCtx)
		}
		if traceID == "" {
			traceID = newTraceID()
		}
		sw.Header().Set("X-Request-ID", traceID)

		ctx, cancel := context.WithTimeout(
			once.WithScope(obs.WithTraceID(spanCtx, traceID)),
			s.cfg.Timeout,
		)
		defer cancel()

		var data any
		var err error
		func() {
			defer func() {
				if p := recover(); p != nil {
					s.logger(ctx).Error("handler panic", "err", p, "stack", string(debug.Stack()), "path", r.URL.Path)
					err = errs.Internal(50000, "internal error")
				}
			}()
			data, err = chain(ctx, r)
		}()

		if err != nil {
			switch {
			case r.Context().Err() != nil && errors.Is(err, context.Canceled):
				sw.code = 499
			case errors.Is(err, context.DeadlineExceeded):
				s.writeError(ctx, sw, errs.Timeout(50400, "request timeout"))
			default:
				s.writeError(ctx, sw, err)
			}
		} else if data == nil {
			sw.WriteHeader(http.StatusNoContent)
		} else {
			s.writeData(ctx, sw, data)
		}

		dur := time.Since(start)
		if !skipAccessLog(r.URL.Path) {
			s.logger(ctx).Info("http", "method", r.Method, "path", r.URL.Path,
				"code", sw.code, "dur_ms", dur.Milliseconds(), "remote", r.RemoteAddr)
		}
		if s.metrics != nil {
			codeStr := statusCodeString(sw.code)
			s.metrics.HTTPDuration.WithLabelValues(r.Pattern, r.Method, codeStr).Observe(dur.Seconds())
			s.metrics.HTTPRequests.WithLabelValues(r.Pattern, r.Method, codeStr).Inc()
		}
	}
}

func (s *Server) writeError(ctx context.Context, w http.ResponseWriter, err error) {
	status, code, msg := errs.Status(err)
	if status >= 500 {
		s.logger(ctx).Error("request failed", "err", err, "status", status)
	}
	var details any
	if d, ok := errs.DetailsOf(err); ok {
		details = d
	}
	s.marshalAndWrite(ctx, w, status, envelope{Code: code, Msg: msg, Data: details})
}

func (s *Server) writeData(ctx context.Context, w http.ResponseWriter, data any) {
	s.marshalAndWrite(ctx, w, http.StatusOK, envelope{Code: 0, Msg: "ok", Data: data})
}

func (s *Server) marshalAndWrite(ctx context.Context, w http.ResponseWriter, status int, v any) {
	b, err := jsonx.Marshal(v)
	if err != nil {
		s.logger(ctx).Error("marshal response failed", "err", err)
		writeRawJSON(w, http.StatusInternalServerError, internalErrorJSON)
		return
	}
	writeRawJSON(w, status, b)
}

type envelope struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
	Data any    `json:"data"`
}

func writeRawJSON(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

type statusWriter struct {
	http.ResponseWriter
	code  int
	wrote bool
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) WriteHeader(code int) {
	w.code = code
	w.wrote = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	w.wrote = true
	return w.ResponseWriter.Write(p)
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
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	var hexBuf [32]byte
	hex.Encode(hexBuf[:], raw[:])
	return string(hexBuf[:])
}

func truncateUTF8(s string, maxRunes int) string {
	if len(s) <= maxRunes {
		return s
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	return s
}

func statusCodeString(code int) string {
	switch code {
	case 200:
		return "200"
	case 201:
		return "201"
	case 204:
		return "204"
	case 400:
		return "400"
	case 401:
		return "401"
	case 403:
		return "403"
	case 404:
		return "404"
	case 409:
		return "409"
	case 422:
		return "422"
	case 429:
		return "429"
	case 499:
		return "499"
	case 500:
		return "500"
	case 503:
		return "503"
	case 504:
		return "504"
	default:
		return strconv.Itoa(code)
	}
}

// ReadJSON decodes the request body into v (body size already limited by guard).
func ReadJSON(r *http.Request, v any) error {
	if err := jsonx.Decode(r.Body, v); err != nil {
		return fmt.Errorf("read json body: %w", err)
	}
	return nil
}
