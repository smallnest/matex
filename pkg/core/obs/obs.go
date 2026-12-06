// Package obs provides observability: structured logging (slog),
// Prometheus metrics and OpenTelemetry tracing.
//
// Logging is JSON to stdout with a "service" field. Request context
// carries a correlation id that is attached to every log line via the
// ctx-aware package functions:
//
//	obs.Info(ctx, "user created", "user_id", 123)
//
// That id is the active OpenTelemetry span's trace id when tracing is
// enabled (see InitTracing), and the X-Request-ID otherwise — so logs
// line up with traces the moment tracing is switched on, with no change
// at the call sites.
package obs

import (
	"context"
	"io"
	"log/slog"
	"os"
)

// LogConfig configures the logger.
type LogConfig struct {
	Level string `json:"level" default:"info"`
}

// Init sets up the default slog logger (JSON, stdout).
// Call it once at startup, before any other package is used.
func Init(service string, level string) error {
	return InitWithWriter(service, level, os.Stdout)
}

// InitWithWriter sets up the default slog logger writing JSON to w.
func InitWithWriter(service, level string, w io.Writer) error {
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(level)); err != nil {
		lv = slog.LevelInfo
	}
	base := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lv}).
		WithAttrs([]slog.Attr{slog.String("service", service)})
	slog.SetDefault(slog.New(&traceHandler{next: base}))
	return nil
}

type traceHandler struct {
	next slog.Handler
}

func (h *traceHandler) Enabled(ctx context.Context, lv slog.Level) bool {
	return h.next.Enabled(ctx, lv)
}

func (h *traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if id := TraceID(ctx); id != "" {
		r.AddAttrs(slog.String("trace_id", id))
	}
	return h.next.Handle(ctx, r)
}

func (h *traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &traceHandler{next: h.next.WithAttrs(attrs)}
}

func (h *traceHandler) WithGroup(name string) slog.Handler {
	return &traceHandler{next: h.next.WithGroup(name)}
}

// Logger returns the default logger.
func Logger() *slog.Logger { return slog.Default() }

type traceIDKey struct{}

// TraceIDContextKey returns the context key used by WithTraceID. Packages
// implementing custom transport contexts (such as rpcx's *share.Context) can
// store trace ids directly under this key without wrapping the context.
func TraceIDContextKey() any { return traceIDKey{} }

// WithTraceID stores the trace id in ctx.
func WithTraceID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, traceIDKey{}, id)
}

// TraceID returns the correlation id of ctx: the active span's trace id
// when tracing is enabled, otherwise the request-scoped id installed by
// WithTraceID ("" when neither is present).
func TraceID(ctx context.Context) string {
	if TracingEnabled() {
		if id := SpanTraceID(ctx); id != "" {
			return id
		}
	}
	if v, ok := ctx.Value(traceIDKey{}).(string); ok {
		return v
	}
	return ""
}

// Log returns a logger carrying trace_id when a custom handler replaced traceHandler.
// With Init/traceHandler active, Log returns slog.Default() with zero allocations.
func Log(ctx context.Context) *slog.Logger {
	def := slog.Default()
	if _, ok := def.Handler().(*traceHandler); ok {
		return def
	}
	if id := TraceID(ctx); id != "" {
		return def.With("trace_id", id)
	}
	return def
}

// ctx-aware level helpers.
func Debug(ctx context.Context, msg string, args ...any) { Log(ctx).DebugContext(ctx, msg, args...) }
func Info(ctx context.Context, msg string, args ...any)  { Log(ctx).InfoContext(ctx, msg, args...) }
func Warn(ctx context.Context, msg string, args ...any)  { Log(ctx).WarnContext(ctx, msg, args...) }
func Error(ctx context.Context, msg string, args ...any) { Log(ctx).ErrorContext(ctx, msg, args...) }
