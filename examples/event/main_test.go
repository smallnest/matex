package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/event"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/task"
)

// newHandler builds the service without verticle: Setup only reads cfg.
func newHandler(t *testing.T, delay time.Duration) (*eventService, http.Handler) {
	t.Helper()
	svc := &eventService{cfg: eventConfig{ReceiptDelay: delay}, stats: &stats{}}
	svc.wire()
	srv := httpx.New(httpx.Config{Timeout: time.Second})
	if err := svc.BuildRouter(srv); err != nil {
		t.Fatalf("router: %v", err)
	}
	return svc, srv.Handler()
}

func place(t *testing.T, h http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/orders", strings.NewReader(body)))
	return rec
}

func TestDispatchWaitsForSyncAndNotAsync(t *testing.T) {
	svc, h := newHandler(t, 40*time.Millisecond)

	start := time.Now()
	rec := place(t, h, `{"id":1,"total":99,"buyer":"alice"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body)
	}
	if elapsed := time.Since(start); elapsed >= 40*time.Millisecond {
		t.Fatalf("the request waited for the async listener: %s", elapsed)
	}
	if got := svc.stats.snapshot(); got["orders"] != 1 || got["total"] != 99 {
		t.Fatalf("sync listener did not run before Dispatch returned: %v", got)
	}
	if got := svc.stats.receipts.Load(); got != 0 {
		t.Fatalf("async listener ran inline")
	}
	// Wait cleanly so the background receipt finishes before the test exits.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := task.MainDrainer.Wait(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if got := svc.stats.receipts.Load(); got != 1 {
		t.Fatalf("async receipt count = %d, want 1", got)
	}
}

func TestFailedListenerStopsDispatch(t *testing.T) {
	bus := event.New()
	defer bus.Reset()
	var later bool
	bus.On(func(context.Context, OrderPlaced) error { return context.Canceled })
	bus.On(func(context.Context, OrderPlaced) error { later = true; return nil })
	err := bus.Dispatch(context.Background(), OrderPlaced{ID: 1})
	if err == nil {
		t.Fatal("Dispatch hid the listener's error")
	}
	if later {
		t.Fatal("a listener after the failure ran")
	}
}

func TestInterfaceListenerReceivesEveryAuditableEvent(t *testing.T) {
	bus := event.New()
	defer bus.Reset()
	var seen []string
	bus.On(func(_ context.Context, a Auditable) error {
		action, resource := a.AuditEntry()
		seen = append(seen, action+"/"+resource)
		return nil
	})
	if err := bus.Dispatch(context.Background(), OrderPlaced{ID: 7}); err != nil {
		t.Fatal(err)
	}
	if err := bus.Dispatch(context.Background(), "not auditable"); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || seen[0] != "order.place/7" {
		t.Fatalf("seen = %v, want one audit entry for the order", seen)
	}
}
