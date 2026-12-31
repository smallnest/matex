package audit

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/obs"
)

// captureLogs points slog (which obs logs through) at a buffer.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	prev := slog.Default()
	var buf bytes.Buffer
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func TestDefaultSinkLogsEveryField(t *testing.T) {
	buf := captureLogs(t)

	ctx := obs.WithTraceID(context.Background(), "trace-1")
	_ = Record(ctx, Event{Actor: "user-7", Action: "order.refund", Resource: "order/42", Result: Success})

	var line map[string]any
	if err := jsonx.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("audit line is not JSON: %v (%s)", err, buf.String())
	}
	want := map[string]string{
		"msg":            "audit",
		"audit_actor":    "user-7",
		"audit_action":   "order.refund",
		"audit_resource": "order/42",
		"audit_result":   "success",
		"trace_id":       "trace-1",
	}
	for k, v := range want {
		if got, _ := line[k].(string); got != v {
			t.Errorf("%s = %q, want %q (line: %s)", k, line[k], v, buf.String())
		}
	}
	if at, _ := line["audit_at"].(string); at == "" {
		t.Error("audit_at is missing; the event was not stamped")
	}
}

func TestDetailAndFailureResult(t *testing.T) {
	buf := captureLogs(t)
	_ = Record(context.Background(), Event{
		Actor: "admin", Action: "user.delete", Resource: "user/9", Result: Failure,
		Detail: map[string]string{"reason": "not the owner"},
	})
	if !strings.Contains(buf.String(), `"audit_result":"failure"`) ||
		!strings.Contains(buf.String(), "not the owner") {
		t.Fatalf("line = %s", buf.String())
	}
}

func TestSetSinkRoutes(t *testing.T) {
	buf := captureLogs(t)
	var got []Event
	rec := sinkFunc(func(_ context.Context, e Event) error {
		got = append(got, e)
		return nil
	})
	SetSink(rec)
	t.Cleanup(func() { SetSink(nil) })

	when := time.Unix(1700000000, 0)
	_ = Record(obs.WithTraceID(context.Background(), "trace-2"), Event{At: when, Actor: "a", Action: "x", Result: Success})
	if len(got) != 1 {
		t.Fatalf("sink saw %d events, want 1", len(got))
	}
	// An explicit time is kept, not overwritten.
	if !got[0].At.Equal(when) || got[0].TraceID != "trace-2" {
		t.Fatalf("event = %+v; At kept and TraceID stamped expected", got[0])
	}
	if buf.Len() != 0 {
		t.Fatalf("the default sink also wrote: %s", buf.String())
	}

	// nil restores the log sink.
	SetSink(nil)
	_ = Record(context.Background(), Event{Actor: "a", Action: "x", Result: Success})
	if buf.Len() == 0 {
		t.Fatal("SetSink(nil) did not restore the default log sink")
	}
}

type sinkFunc func(context.Context, Event) error

func (f sinkFunc) Write(ctx context.Context, e Event) error { return f(ctx, e) }

func TestRecordSurfacesSinkErrorAndPreservesTraceID(t *testing.T) {
	wantErr := errors.New("disk full")
	var got Event
	SetSink(sinkFunc(func(_ context.Context, e Event) error {
		got = e
		return wantErr
	}))
	t.Cleanup(func() { SetSink(nil) })

	ctx := obs.WithTraceID(context.Background(), "ctx-trace")
	err := Record(ctx, Event{TraceID: "explicit-trace", Actor: "a", Action: "x", Result: Success})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Record err = %v, want %v", err, wantErr)
	}
	if got.TraceID != "explicit-trace" {
		t.Fatalf("TraceID = %q, want explicit-trace preserved", got.TraceID)
	}
}

func TestRecordConcurrentSetSink(t *testing.T) {
	SetSink(sinkFunc(func(context.Context, Event) error { return nil }))
	t.Cleanup(func() { SetSink(nil) })

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for range 50 {
				if id%2 == 0 {
					SetSink(sinkFunc(func(context.Context, Event) error { return nil }))
				} else {
					_ = Record(context.Background(), Event{Actor: "u", Action: "a", Result: Success})
				}
			}
		}(i)
	}
	wg.Wait()
}
