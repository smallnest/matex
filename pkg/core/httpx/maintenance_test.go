package httpx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/once"
)

func TestRoutesListsEveryRegisteredRoute(t *testing.T) {
	s := newTestServer(t, Config{Timeout: time.Second})
	s.Handle("GET", "/api/v1/users/{id}", func(context.Context, *http.Request) (any, error) { return nil, nil })
	s.Handle("POST", "/api/v1/users", func(context.Context, *http.Request) (any, error) { return nil, nil })
	s.HandleRaw("GET /raw", func(http.ResponseWriter, *http.Request) {})
	s.HandleRaw("GET\t/tab", func(http.ResponseWriter, *http.Request) {})
	s.HandleRaw("POST  /spaces", func(http.ResponseWriter, *http.Request) {})
	s.HandleRaw("/stream", func(http.ResponseWriter, *http.Request) {})

	want := []Route{
		{Method: "GET", Pattern: "/api/v1/users/{id}"},
		{Method: "POST", Pattern: "/api/v1/users"},
		{Method: "GET", Pattern: "/raw"},
		{Method: "GET", Pattern: "/tab"},
		{Method: "POST", Pattern: "/spaces"},
		{Method: "", Pattern: "/stream"},
	}
	got := s.Routes()
	if len(got) != len(want) {
		t.Fatalf("Routes() = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("route %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	// Routes returns a copy: a caller that sorts it must not reorder the
	// server's own list.
	got[0].Pattern = "mutated"
	if s.Routes()[0].Pattern != "/api/v1/users/{id}" {
		t.Fatal("Routes() exposed its backing slice")
	}

	var b strings.Builder
	if err := s.WriteRoutes(&b); err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{"GET", "/api/v1/users/{id}", "POST", "*", "/stream"} {
		if !strings.Contains(b.String(), line) {
			t.Fatalf("WriteRoutes output %q lacks %q", b.String(), line)
		}
	}
}

func TestErrorDetailsTravelInData(t *testing.T) {
	s := newTestServer(t, Config{Timeout: time.Second})
	fields := map[string][]string{"title": {"The title field is required."}}
	s.Handle("POST", "/api/v1/posts", func(context.Context, *http.Request) (any, error) {
		return nil, errs.WithDetails(errs.Unprocessable(42201, "validation failed"), fields)
	})
	s.Handle("GET", "/api/v1/plain", func(context.Context, *http.Request) (any, error) {
		return nil, errs.Invalid(40001, "bad input")
	})

	rec := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/posts", nil))
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("code = %d, want 422; body: %s", rec.Code, rec.Body.String())
	}
	var env struct {
		Code int                 `json:"code"`
		Msg  string              `json:"msg"`
		Data map[string][]string `json:"data"`
	}
	if err := jsonx.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	if env.Code != 42201 || env.Msg != "validation failed" {
		t.Fatalf("envelope = %+v", env)
	}
	if len(env.Data["title"]) != 1 || env.Data["title"][0] != fields["title"][0] {
		t.Fatalf("data = %v, want the field errors", env.Data)
	}

	rec = httptest.NewRecorder()
	s.http.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/plain", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("code = %d, want 400", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"data":null`) {
		t.Fatalf("an error without details changed the envelope: %s", rec.Body.String())
	}
}

func TestRequestCarriesAOnceScope(t *testing.T) {
	s := newTestServer(t, Config{Timeout: time.Second})
	var scoped [2]bool
	var shared bool
	load := once.Once(func(context.Context) (int, error) { return 1, nil })

	s.Use(func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, r *http.Request) (any, error) {
			scoped[0] = once.HasScope(ctx)
			if _, err := load(ctx); err != nil {
				return nil, err
			}
			return next(ctx, r)
		}
	})
	s.Handle("GET", "/api/v1/x", func(ctx context.Context, r *http.Request) (any, error) {
		scoped[1] = once.HasScope(ctx)
		_, err := load(ctx) // memoized by the middleware
		shared = err == nil
		return nil, nil
	})

	rec := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/x", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("code = %d body: %s", rec.Code, rec.Body.String())
	}
	if !scoped[0] || !scoped[1] {
		t.Fatalf("once scope missing: middleware=%v handler=%v", scoped[0], scoped[1])
	}
	if !shared {
		t.Fatal("the handler did not reuse the middleware's memoized value")
	}
}

func TestMaintenance(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "down")
	s := newTestServer(t, Config{Timeout: time.Second})
	s.UseOuter(Maintenance(MaintenanceConfig{File: marker, Secret: "s3cret", RetryAfter: 30, StatTTL: -1}))
	s.Handle("GET", "/api/v1/x", func(context.Context, *http.Request) (any, error) { return "ok", nil })

	get := func(path string, header map[string]string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		for k, v := range header {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		s.http.Handler.ServeHTTP(rec, req)
		return rec
	}

	// Up: no marker file.
	if rec := get("/api/v1/x", nil); rec.Code != http.StatusOK {
		t.Fatalf("with no marker: code = %d, want 200", rec.Code)
	}

	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	rec := get("/api/v1/x", nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("with marker: code = %d, want 503; body: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") != "30" {
		t.Fatalf("Retry-After = %q, want 30", rec.Header().Get("Retry-After"))
	}
	if !strings.Contains(rec.Body.String(), `"code":50300`) {
		t.Fatalf("body = %s, want the error envelope", rec.Body.String())
	}

	// Probes keep answering so an orchestrator does not restart the pods.
	for _, path := range []string{"/healthz", "/readyz"} {
		if rec := get(path, nil); rec.Code == http.StatusServiceUnavailable {
			t.Fatalf("%s = 503 during maintenance", path)
		}
	}

	// The secret gets a caller through by header only (query params leak to access logs).
	if rec := get("/api/v1/x", map[string]string{MaintenanceSecretHeader: "s3cret"}); rec.Code != http.StatusOK {
		t.Fatalf("with the secret header: code = %d, want 200", rec.Code)
	}
	if rec := get("/api/v1/x?secret=s3cret", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("with the secret query: code = %d, want 503", rec.Code)
	}
	if rec := get("/api/v1/x", map[string]string{MaintenanceSecretHeader: "wrong"}); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("with a wrong secret: code = %d, want 503", rec.Code)
	}

	// Removing the marker brings the API back without a restart.
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if rec := get("/api/v1/x", nil); rec.Code != http.StatusOK {
		t.Fatalf("after removing the marker: code = %d, want 200", rec.Code)
	}
}

func TestMaintenanceWithoutSecretLetsNobodyBypass(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "down")
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s := newTestServer(t, Config{Timeout: time.Second})
	s.UseOuter(Maintenance(MaintenanceConfig{File: marker}))

	req := httptest.NewRequest(http.MethodGet, "/api/v1/x?secret=", nil)
	req.Header.Set(MaintenanceSecretHeader, "")
	rec := httptest.NewRecorder()
	s.http.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("code = %d, want 503", rec.Code)
	}
	if rec.Header().Get("Retry-After") != "60" {
		t.Fatalf("Retry-After = %q, want the default 60", rec.Header().Get("Retry-After"))
	}
}
