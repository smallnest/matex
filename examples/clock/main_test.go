package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/clock"
	"github.com/smallnest/matex/pkg/core/httpx"
)

func TestSessionExpiryWithoutSleeping(t *testing.T) {
	start := time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
	fake := clock.NewFake(start)
	ctx := clock.WithFake(context.Background(), fake)
	s := &Session{StartedAt: clock.Now(ctx), TTL: 24 * time.Hour}

	cases := []struct {
		advance time.Duration
		expired bool
	}{
		{time.Minute, false},
		{23 * time.Hour, false},
		{2 * time.Hour, true}, // 25h after start
	}
	for _, c := range cases {
		fake.Advance(c.advance)
		if got := s.Expired(ctx); got != c.expired {
			t.Errorf("at +%s more: expired = %v, want %v", c.advance, got, c.expired)
		}
	}
}

func TestSessionUsesTheRealClockWithoutAFake(t *testing.T) {
	s := &Session{StartedAt: time.Now().Add(-time.Hour), TTL: 24 * time.Hour}
	if s.Expired(context.Background()) {
		t.Fatal("a session started an hour ago reports expired")
	}
}

func TestSessionRouteRespectsRequestClock(t *testing.T) {
	svc := &clockService{}
	srv := httpx.New(httpx.Config{Timeout: time.Second})
	if err := svc.BuildRouter(srv); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(48 * time.Hour)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/session", nil)
	req = req.WithContext(clock.WithFake(req.Context(), clock.NewFake(future)))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"expired":true`) {
		t.Fatalf("expected expired:true when request clock is +48h, got %s", rec.Body.String())
	}
}
