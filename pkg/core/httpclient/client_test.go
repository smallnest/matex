package httpclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/smallnest/matex/pkg/core/breaker"
	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/obs"
)

type user struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

func newClient(t *testing.T, h http.HandlerFunc, mutate func(*Config)) (*Client, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	cfg := Config{BaseURL: srv.URL, Timeout: 2 * time.Second, BaseDelay: time.Millisecond}
	if mutate != nil {
		mutate(&cfg)
	}
	return New(cfg), srv
}

func TestPathAndQueryBuilding(t *testing.T) {
	var gotPath, gotQuery string
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotQuery = r.URL.Path, r.URL.RawQuery
		w.WriteHeader(http.StatusNoContent)
	}, func(cfg *Config) { cfg.BaseURL += "/api/v1" })

	err := c.Get(context.Background(), "/users/%d", 42).Query("page", 2).Query("tag", "a").Query("tag", "b").Error()
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/api/v1/users/42" {
		t.Fatalf("path = %q, want /api/v1/users/42", gotPath)
	}
	if gotQuery != "page=2&tag=a&tag=b" {
		t.Fatalf("query = %q", gotQuery)
	}

	// The base path survives joining; ".." climbs out of the request path
	// without escaping the base.
	if u, _ := c.Resolve("/health"); u != c.cfg.BaseURL+"/health" {
		t.Fatalf("Resolve = %q", u)
	}
	if u, _ := c.Resolve("u2"); u != c.cfg.BaseURL+"/u2" {
		t.Fatalf("Resolve = %q", u)
	}
}

func TestJSONSendAndReceive(t *testing.T) {
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		var in user
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("content-type = %q", ct)
		}
		if r.Method != http.MethodPost {
			t.Errorf("method = %s", r.Method)
		}
		_ = json.NewEncoder(w).Encode(user{ID: in.ID, Name: strings.ToUpper(in.Name)})
	}, nil)

	var out user
	err := c.Post(context.Background(), "/users").JSONBody(user{ID: 7, Name: "ann"}).Send(&out)
	if err != nil {
		t.Fatal(err)
	}
	if out.ID != 7 || out.Name != "ANN" {
		t.Fatalf("out = %+v", out)
	}

	// 204 leaves the target untouched.
	srv204 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv204.Close)
	out = user{ID: 1}
	if err := New(Config{BaseURL: srv204.URL}).Put(context.Background(), "/x").JSONBody(user{}).Send(&out); err != nil || out.ID != 1 {
		t.Fatalf("204 Send = %v, out = %+v", err, out)
	}
}

func TestNullDecoderTarget(t *testing.T) {
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"id":1}`)
	}, nil)
	if err := c.Get(context.Background(), "/x").Send(nil); err != nil {
		t.Fatal(err)
	}
}

func TestHeadersBearerAndForm(t *testing.T) {
	var got http.Header
	var form string
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		b, _ := io.ReadAll(r.Body)
		form = string(b)
	}, func(cfg *Config) {
		cfg.Headers = map[string]string{"User-Agent": "matex-test"}
		cfg.Bearer = "tok"
	})

	err := c.Put(context.Background(), "/x").Header("X-Y", "z").FormValues(map[string][]string{"a": {"1", "2"}}).Error()
	if err != nil {
		t.Fatal(err)
	}
	if got.Get("Authorization") != "Bearer tok" || got.Get("User-Agent") != "matex-test" || got.Get("X-Y") != "z" {
		t.Fatalf("headers = %v", got)
	}
	if got.Get("Content-Type") != "application/x-www-form-urlencoded" {
		t.Fatalf("content-type = %q", got.Get("Content-Type"))
	}
	if form != "a=1&a=2" {
		t.Fatalf("form = %q", form)
	}
}

func TestDerivedClientDoesNotMutateParent(t *testing.T) {
	var mu sync.Mutex
	got := map[string]string{}
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got[r.URL.Path] = r.Header.Get("X-Tenant")
		mu.Unlock()
	}, func(cfg *Config) { cfg.Headers = map[string]string{"A": "1"} })

	tenant := c.With(WithHeader("X-Tenant", "t1"))
	if err := tenant.Get(context.Background(), "/tenant").Error(); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), "/parent").Error(); err != nil {
		t.Fatal(err)
	}
	if got["/tenant"] != "t1" || got["/parent"] != "" {
		t.Fatalf("X-Tenant by path = %v", got)
	}
	if _, ok := c.cfg.Headers["X-Tenant"]; ok {
		t.Fatal("parent client gained the derived header")
	}
	if tenant.cfg.Headers["A"] != "1" {
		t.Fatal("copy lost the parent header")
	}
}

func TestErrorOn404NoRetry(t *testing.T) {
	var calls atomic.Int32
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("X-Request-ID", "req-9")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"code":40401}`)
	}, func(cfg *Config) {
		cfg.Retries = 3
		cfg.BaseDelay = time.Millisecond
	})

	var u user
	err := c.Get(context.Background(), "/users/9").Send(&u)
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("err = %v, want *Error", err)
	}
	if e.Status != http.StatusNotFound || e.Retryable || e.RequestID != "req-9" || !strings.Contains(string(e.Body), "40401") {
		t.Fatalf("error = %+v", e)
	}
	if !strings.Contains(e.Error(), "GET") || !strings.Contains(e.Error(), "404") {
		t.Fatalf("Error() = %q", e.Error())
	}
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1 (404 is not retried)", calls.Load())
	}
	if Retryable(err) {
		t.Fatal("404 classified retryable")
	}
}

func TestErrorOn500RetriesOnGet(t *testing.T) {
	var calls atomic.Int32
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = io.WriteString(w, `{"id":1}`)
	}, func(cfg *Config) {
		cfg.Retries = 3
		cfg.BaseDelay = time.Millisecond
	})

	var u user
	if err := c.Get(context.Background(), "/flaky").Send(&u); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 3 || u.ID != 1 {
		t.Fatalf("calls = %d, u = %+v", calls.Load(), u)
	}
}

func TestErrorOn500ExhaustsRetries(t *testing.T) {
	var calls atomic.Int32
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}, func(cfg *Config) { cfg.Retries = 2; cfg.BaseDelay = time.Millisecond })

	_, err := c.Get(context.Background(), "/down").Bytes()
	var e *Error
	if !errors.As(err, &e) || e.Status != http.StatusBadGateway || !e.Retryable {
		t.Fatalf("err = %v", err)
	}
	if calls.Load() != 3 {
		t.Fatalf("calls = %d, want 3 (1 + 2 retries)", calls.Load())
	}
}

func TestPostIsNotRetriedOn500ButTransportErrorsAre(t *testing.T) {
	var calls atomic.Int32
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}, func(cfg *Config) { cfg.Retries = 3; cfg.BaseDelay = time.Millisecond })

	if err := c.Post(context.Background(), "/charge").JSONBody(user{}).Error(); err == nil {
		t.Fatal("want error")
	}
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1 (POST is not replayed on 5xx)", calls.Load())
	}

	// A connection that dies before a response is safe for any method.
	var connCalls atomic.Int32
	c2 := New(Config{BaseURL: "http://example.invalid", Retries: 3, BaseDelay: time.Millisecond,
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if connCalls.Add(1) <= 2 {
				return nil, io.EOF
			}
			return &http.Response{StatusCode: http.StatusCreated, Body: io.NopCloser(strings.NewReader("")),
				Header: http.Header{}, Request: r}, nil
		})})
	req := c2.Post(context.Background(), "/charge").JSONBody(user{})
	if err := req.Error(); err != nil {
		t.Fatalf("POST with aborted connections: %v", err)
	}
	if connCalls.Load() != 3 {
		t.Fatalf("calls = %d, want 3", connCalls.Load())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestUnsafeRetryRetriesPost(t *testing.T) {
	var calls atomic.Int32
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 2 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}, func(cfg *Config) { cfg.Retries = 2; cfg.BaseDelay = time.Millisecond })

	if err := c.Post(context.Background(), "/x").UnsafeRetry().Error(); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2", calls.Load())
	}

	calls.Store(0)
	if err := c.Post(context.Background(), "/x").Error(); err == nil || calls.Load() != 1 {
		t.Fatalf("without UnsafeRetry: err = %v, calls = %d", err, calls.Load())
	}
}

func TestTimeout(t *testing.T) {
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}, func(cfg *Config) { cfg.Timeout = 30 * time.Millisecond })

	start := time.Now()
	_, err := c.Get(context.Background(), "/slow").Bytes()
	if err == nil || !Retryable(err) {
		t.Fatalf("err = %v, want retryable timeout", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("timeout not honoured")
	}

	// A per-request timeout wins over the client's.
	c.cfg.Timeout = time.Hour
	if _, err := c.Get(context.Background(), "/slow").Timeout(20 * time.Millisecond).Bytes(); err == nil {
		t.Fatal("request timeout not applied")
	}
}

func TestContextCancellationIsNotRetried(t *testing.T) {
	var calls atomic.Int32
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		<-r.Context().Done()
	}, func(cfg *Config) { cfg.Timeout = time.Hour; cfg.Retries = 3 })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := c.Get(ctx, "/slow").Bytes()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1", calls.Load())
	}
}

func TestTraceparentPropagation(t *testing.T) {
	prevProp := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}))
	t.Cleanup(func() { otel.SetTextMapPropagator(prevProp) })

	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	otel.SetTracerProvider(tp)

	var tpHeader, rid string
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		tpHeader = r.Header.Get("traceparent")
		rid = r.Header.Get("X-Request-ID")
	}, nil)

	ctx, span := obs.StartSpan(context.Background(), "caller")
	ctx = obs.WithTraceID(ctx, "rid-123")
	err := c.Get(ctx, "/traced").Header("X-Request-ID", "rid-123").Error()
	span.End()
	if err != nil {
		t.Fatal(err)
	}
	want := "00-" + obs.SpanTraceID(ctx) + "-"
	if !strings.HasPrefix(tpHeader, want) {
		t.Fatalf("traceparent = %q, want prefix %q", tpHeader, want)
	}
	if rid != "rid-123" {
		t.Fatalf("X-Request-ID = %q", rid)
	}
	if len(rec.Ended()) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(rec.Ended()))
	}
}

func TestBreakerOpenFailsFast(t *testing.T) {
	var calls atomic.Int32
	b := breaker.New(breaker.Config{Failures: 1, Cooldown: time.Hour})
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}, func(cfg *Config) { cfg.Breaker = b })

	if err := c.Get(context.Background(), "/down").Error(); err == nil || errors.Is(err, breaker.ErrOpen) {
		t.Fatalf("first err = %v, want the 500", err)
	}
	err := c.Get(context.Background(), "/down").Error()
	if !errors.Is(err, breaker.ErrOpen) {
		t.Fatalf("err = %v, want ErrOpen", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1 (open breaker sends nothing)", calls.Load())
	}
}

func TestBreakerIgnores4xx(t *testing.T) {
	b := breaker.New(breaker.Config{Failures: 1, IsFailure: func(err error) bool {
		var e *Error
		return errors.As(err, &e) && e.Status >= 500
	}})
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}, func(cfg *Config) { cfg.Breaker = b })

	for range 3 {
		if err := c.Get(context.Background(), "/x").Error(); err == nil || errors.Is(err, breaker.ErrOpen) {
			t.Fatalf("err = %v", err)
		}
	}
}

func TestPoolRunsConcurrently(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-time.After(2 * time.Second):
		}
		_, _ = io.WriteString(w, `{"id":1}`)
	}))
	t.Cleanup(srv.Close)
	c := New(Config{BaseURL: srv.URL, Timeout: time.Second})

	// The first handler waits until the second has started, so the call
	// only finishes if both run at the same time.
	second := make(chan struct{})
	err := Pool(context.Background(),
		func(ctx context.Context) error {
			select {
			case <-second:
				return nil
			case <-time.After(time.Second):
				return errors.New("requests did not run concurrently")
			}
		},
		func(ctx context.Context) error { close(second); return nil },
	)
	if err != nil {
		t.Fatal(err)
	}

	var user, team user
	go func() { time.Sleep(10 * time.Millisecond); close(release) }()
	err = Pool(context.Background(),
		func(ctx context.Context) error {
			return c.Get(ctx, "/user").Send(&user)
		},
		func(ctx context.Context) error {
			return c.Get(ctx, "/team").Send(&team)
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if user.ID != 1 || team.ID != 1 {
		t.Fatalf("user = %+v, team = %+v", user, team)
	}
}

func TestPoolReturnsFirstErrorAndCancels(t *testing.T) {
	boom := errors.New("boom")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	c := New(Config{BaseURL: srv.URL, Timeout: 5 * time.Second})

	done := make(chan struct{})
	err := Pool(context.Background(),
		func(ctx context.Context) error {
			defer close(done)
			_, err := c.Get(ctx, "/forever").Bytes()
			return err
		},
		func(ctx context.Context) error { time.Sleep(10 * time.Millisecond); return boom },
	)
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	<-done
}

func TestLines(t *testing.T) {
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: a\n\ndata: b\n\n")
	}, nil)
	var got []string
	err := c.Get(context.Background(), "/events").Lines(func(line []byte) error {
		if len(line) > 0 {
			got = append(got, string(line))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, "|") != "data: a|data: b" {
		t.Fatalf("lines = %q", got)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	err = New(Config{BaseURL: srv.URL}).Get(context.Background(), "/x").Lines(func([]byte) error { return nil })
	var e *Error
	if !errors.As(err, &e) || e.Status != http.StatusForbidden {
		t.Fatalf("err = %v", err)
	}
}

func TestPackageLevelHelpers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, `"%s %s"`, r.Method, r.URL.Path)
	}))
	t.Cleanup(srv.Close)

	s, err := Get(context.Background(), srv.URL+"/ping").Text()
	if err != nil || s != `"GET /ping"` {
		t.Fatalf("Text = %q, %v", s, err)
	}
	resp, err := Do(context.Background(), http.MethodPost, srv.URL+"/x", user{})
	if err != nil || resp.Text() != `"POST /x"` {
		t.Fatalf("Do = %v, %v", resp, err)
	}
}

func TestJSONBodyEncodeError(t *testing.T) {
	c := New(Config{})
	_, err := c.Post(context.Background(), "http://127.0.0.1:1/x").JSONBody(make(chan int)).Bytes()
	if err == nil || !strings.Contains(err.Error(), "encode json body") {
		t.Fatalf("err = %v", err)
	}
}

func TestErrorTextTruncates(t *testing.T) {
	e := &Error{Method: "GET", URL: "https://x/y", Status: 500, Body: []byte(strings.Repeat("a", 1000))}
	if n := len(e.Error()); n > 400 {
		t.Fatalf("Error() length %d, not truncated", n)
	}
}

func TestRetryAfterSleepIsHonored(t *testing.T) {
	var calls atomic.Int32
	c, _ := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}, func(cfg *Config) { cfg.Retries = 1; cfg.BaseDelay = time.Millisecond })

	start := time.Now()
	if err := c.Get(context.Background(), "/rate").Error(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < 900*time.Millisecond {
		t.Fatalf("elapsed = %v, Retry-After: 1 was not honored", elapsed)
	}
}

func TestResolveQueryURLAndStatusValidation(t *testing.T) {
	c := New(Config{BaseURL: "https://api.example.com/v1"})
	got, err := c.Resolve("/items?next=https://other.example/x")
	if err != nil || got != "https://api.example.com/v1/items?next=https://other.example/x" {
		t.Fatalf("Resolve = %q, %v", got, err)
	}
	if d, ok := parseRetryAfter(http.Header{"Retry-After": {"-5"}}); ok || d != 0 {
		t.Fatalf("negative Retry-After accepted: %v, %v", d, ok)
	}
	if d, ok := parseRetryAfter(http.Header{"Retry-After": {"1m"}}); ok || d != 0 {
		t.Fatalf("duration string Retry-After accepted: %v, %v", d, ok)
	}
	if isTransportError(context.Canceled) || isTransportError(fmt.Errorf("wrap: %w", errTooManyRedirects)) {
		t.Fatal("context.Canceled or redirect loop must not be transport errors")
	}
	var dst user
	if err := (&Response{Body: []byte("{bad")}).JSON(&dst); err == nil {
		t.Fatal("expected decode error with nil URL without panic")
	}
}

func TestUnseekableBodyNotRetriedAndLinesSendsBody(t *testing.T) {
	var calls atomic.Int32
	c := New(Config{
		BaseURL: "http://example.invalid",
		Retries: 2,
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}, Request: r}, nil
		}),
	})
	_ = c.Put(context.Background(), "/upload").Body(strings.NewReader("stream")).Error() // strings.Reader implements io.Seeker -> retried 3 times
	if calls.Load() != 3 {
		t.Fatalf("seekable reader calls = %d, want 3", calls.Load())
	}

	calls.Store(0)
	unseekable := io.NopCloser(strings.NewReader("stream"))
	_ = c.Put(context.Background(), "/upload").Body(unseekable).Error()
	if calls.Load() != 1 {
		t.Fatalf("unseekable reader calls = %d, want 1", calls.Load())
	}

	// Lines sends JSONBody and uses Breaker.
	b := breaker.New(breaker.Config{Failures: 1})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_, _ = fmt.Fprintf(w, "%s\n", raw)
	}))
	t.Cleanup(srv.Close)
	var line string
	err := New(Config{BaseURL: srv.URL, Breaker: b}).Post(context.Background(), "/stream").
		JSONBody(map[string]string{"hi": "there"}).
		Lines(func(l []byte) error { line = string(l); return nil })
	if err != nil || line != `{"hi":"there"}` {
		t.Fatalf("Lines body = %q, err = %v", line, err)
	}
}

func TestHardenedRedirectsRawPathUTF8AndBreakerStreamAbort(t *testing.T) {
	// 1. Resolve preserves %2F without double-unescaping.
	c := New(Config{BaseURL: "https://api.example.com/v1"})
	got, err := c.Resolve("/items/a%2Fb")
	if err != nil || got != "https://api.example.com/v1/items/a%2Fb" {
		t.Fatalf("Resolve(%q) = %q, %v", "/items/a%2Fb", got, err)
	}

	// 2. HTTPStatusCoder satisfies errs.Status cleanly.
	var e errs.HTTPStatusCoder = &Error{Status: 429}
	if e.HTTPStatus() != 429 {
		t.Fatalf("HTTPStatus = %d, want 429", e.HTTPStatus())
	}

	// 3. UTF-8 rune-safe Error truncation.
	utf8Err := (&Error{Method: "GET", Status: 500, Body: []byte(strings.Repeat("世", 120))}).Error()
	if !utf8.ValidString(utf8Err) {
		t.Fatalf("truncated Error() produced invalid UTF-8: %q", utf8Err)
	}

	// 4. Redirect HTTPS -> HTTP strips sensitive headers.
	req, _ := http.NewRequest(http.MethodGet, "http://api.example.com/target", nil)
	req.Header.Set("Authorization", "Bearer secret")
	req.Header.Set("X-Api-Key", "k")
	req.Header.Set("Cookie", "sid=1")
	viaReq, _ := http.NewRequest(http.MethodGet, "https://api.example.com/start", nil)
	if err := checkRedirect(req, []*http.Request{viaReq}); err != nil {
		t.Fatal(err)
	}
	if req.Header.Get("Authorization") != "" || req.Header.Get("X-Api-Key") != "" || req.Header.Get("Cookie") != "" {
		t.Fatalf("sensitive headers survived HTTPS->HTTP downgrade: %v", req.Header)
	}

	// 5. Caller aborting Lines does not trip circuit breaker.
	b := breaker.New(breaker.Config{Failures: 1})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintln(w, "line1")
	}))
	t.Cleanup(srv.Close)
	stopErr := errors.New("stop early")
	if err := New(Config{BaseURL: srv.URL, Breaker: b}).Get(context.Background(), "/s").
		Lines(func([]byte) error { return stopErr }); !errors.Is(err, stopErr) {
		t.Fatalf("Lines err = %v, want stopErr", err)
	}
	if b.State() != breaker.StateClosed {
		t.Fatalf("breaker state = %v after stream abort, want StateClosed", b.State())
	}
}
