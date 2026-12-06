// Package httpclient calls other services and third-party APIs with the
// ergonomics of the matex HTTP boundary: context first, no framework.
//
//	c := httpclient.New(httpclient.Config{
//		BaseURL: "https://api.example.com",
//		Timeout: 5 * time.Second,
//		Retries: 2,
//		Bearer:  token,
//	})
//	var u User
//	err := c.Get(ctx, "/users/%d", id).Query("expand", "team").Send(&u)
package httpclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/smallnest/matex/pkg/core/breaker"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/task"
)

// DefaultTimeout bounds one attempt when Config.Timeout is zero.
const DefaultTimeout = 30 * time.Second

var defaultPooledTransport = cloneDefaultTransport()

func cloneDefaultTransport() http.RoundTripper {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		t := dt.Clone()
		t.MaxIdleConns = 100
		t.MaxIdleConnsPerHost = 100
		t.ForceAttemptHTTP2 = true
		return t
	}
	return http.DefaultTransport
}

// Config configures a Client. Zero values take the documented defaults.
type Config struct {
	BaseURL   string
	Timeout   time.Duration
	Retries   int
	Headers   map[string]string
	Bearer    string
	BasicAuth [2]string
	BaseDelay time.Duration
	Breaker   *breaker.Breaker
	Transport http.RoundTripper
}

// Client is one upstream API. Safe for concurrent use across goroutines.
type Client struct {
	cfg        Config
	http       *http.Client
	streamHTTP *http.Client
	base       *url.URL
	setup      error
}

var errTooManyRedirects = errors.New("httpclient: stopped after 10 redirects")

// New creates a Client. An invalid BaseURL surfaces on the first request.
func New(cfg Config) *Client {
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = 100 * time.Millisecond
	}
	if cfg.Retries < 0 {
		cfg.Retries = 0
	}
	tr := cfg.Transport
	if tr == nil {
		tr = defaultPooledTransport
	}
	c := &Client{cfg: cfg}
	c.initClients(tr)
	if cfg.BaseURL != "" {
		if u, err := url.Parse(cfg.BaseURL); err == nil {
			c.base = u
		} else {
			c.setup = fmt.Errorf("httpclient: base url %q: %w", cfg.BaseURL, err)
		}
	}
	return c
}

func (c *Client) initClients(tr http.RoundTripper) {
	c.http = &http.Client{
		Transport:     tr,
		CheckRedirect: checkRedirect,
	}
	streamTr := tr
	if ht, ok := tr.(*http.Transport); ok && c.cfg.Timeout > 0 {
		st := ht.Clone()
		st.ResponseHeaderTimeout = c.cfg.Timeout
		streamTr = st
	}
	c.streamHTTP = &http.Client{
		Transport:     streamTr,
		CheckRedirect: checkRedirect,
	}
}

// CloseIdleConnections closes idle HTTP connections held by this client's transport.
func (c *Client) CloseIdleConnections() {
	if c.http != nil {
		c.http.CloseIdleConnections()
	}
	if c.streamHTTP != nil && c.streamHTTP != c.http {
		c.streamHTTP.CloseIdleConnections()
	}
}

func checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errTooManyRedirects
	}
	if len(via) > 0 {
		first, prev := via[0].URL, via[len(via)-1].URL
		crossHost := !strings.EqualFold(first.Host, req.URL.Host) || !strings.EqualFold(prev.Host, req.URL.Host)
		downgrade := (strings.EqualFold(first.Scheme, "https") || strings.EqualFold(prev.Scheme, "https")) && !strings.EqualFold(req.URL.Scheme, "https")
		if crossHost || downgrade {
			req.Header.Del("Authorization")
			req.Header.Del("Cookie")
			req.Header.Del("Proxy-Authorization")
			req.Header.Del("X-Api-Key")
		}
	}
	return nil
}

// With returns a derived Client with the options applied; the parent is untouched.
func (c *Client) With(opts ...Option) *Client {
	d := *c
	if c.cfg.Headers != nil {
		h := make(map[string]string, len(c.cfg.Headers)+len(opts))
		for k, v := range c.cfg.Headers {
			h[k] = v
		}
		d.cfg.Headers = h
	} else {
		d.cfg.Headers = nil
	}
	for _, o := range opts {
		o(&d)
	}
	d.initClients(c.http.Transport)
	return &d
}

// Option edits a derived client.
type Option func(*Client)

// WithHeader sets one default header on the derived client.
func WithHeader(key, value string) Option {
	return func(c *Client) {
		if c.cfg.Headers == nil {
			c.cfg.Headers = map[string]string{}
		}
		c.cfg.Headers[key] = value
	}
}

// WithTimeout overrides the per-attempt timeout on the derived client.
func WithTimeout(d time.Duration) Option {
	return func(c *Client) { c.cfg.Timeout = d }
}

func (c *Client) Get(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodGet, path, args)
}
func (c *Client) Post(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodPost, path, args)
}
func (c *Client) Put(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodPut, path, args)
}
func (c *Client) Patch(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodPatch, path, args)
}
func (c *Client) Delete(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodDelete, path, args)
}
func (c *Client) Head(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodHead, path, args)
}
func (c *Client) Req(ctx context.Context, method, path string, args ...any) *Request {
	return c.newRequest(ctx, method, path, args)
}

func (c *Client) newRequest(ctx context.Context, method, path string, args []any) *Request {
	if ctx == nil {
		ctx = context.Background()
	}
	p := path
	if len(args) > 0 {
		p = fmt.Sprintf(path, args...)
	}
	return &Request{c: c, ctx: ctx, method: method, path: p, retries: c.cfg.Retries}
}

// Resolve joins path onto the client's BaseURL without double-unescaping segments.
func (c *Client) Resolve(path string) (string, error) {
	u, err := c.resolve(path)
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

func (c *Client) resolve(path string) (*url.URL, error) {
	if c.setup != nil {
		return nil, c.setup
	}
	ref, err := url.Parse(path)
	if err != nil {
		return nil, fmt.Errorf("httpclient: path %q: %w", path, err)
	}
	if ref.IsAbs() || c.base == nil {
		return ref, nil
	}
	u := *c.base
	u.Fragment = ""
	joined := joinPath(c.base.EscapedPath(), ref.EscapedPath())
	if unescaped, err := url.PathUnescape(joined); err == nil {
		u.Path = unescaped
		u.RawPath = joined
	} else {
		u.Path = joined
		u.RawPath = ""
	}
	u.RawQuery = ref.RawQuery
	return &u, nil
}

func joinPath(base, ref string) string {
	if ref == "" {
		return base
	}
	if base == "" {
		return ref
	}
	return collapseURLPath(base+"/"+ref, strings.HasSuffix(ref, "/"))
}

func collapseURLPath(p string, keepTrailing bool) string {
	segs := strings.Split(p, "/")
	out := make([]string, 0, len(segs))
	for _, s := range segs {
		switch s {
		case "", ".":
		case "..":
			if len(out) > 0 {
				out = out[:len(out)-1]
			}
		default:
			out = append(out, s)
		}
	}
	r := "/" + strings.Join(out, "/")
	if keepTrailing && !strings.HasSuffix(r, "/") {
		r += "/"
	}
	return r
}

// Retryable reports whether err is a transient failure worth retrying.
func Retryable(err error) bool {
	if err == nil || errors.Is(err, breaker.ErrOpen) {
		return false
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Retryable
	}
	return isTransportError(err)
}

func isTransportError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, errTooManyRedirects) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		return !errors.Is(ue.Err, context.Canceled) && !errors.Is(ue.Err, errTooManyRedirects)
	}
	var ne net.Error
	return errors.As(err, &ne)
}

func idempotent(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete, http.MethodOptions:
		return true
	}
	return false
}

func statusError(method string, u *url.URL, resp *http.Response, body []byte) *Error {
	e := &Error{
		Method:    method,
		URL:       u.Redacted(),
		Status:    resp.StatusCode,
		Header:    resp.Header,
		Body:      body,
		RequestID: resp.Header.Get("X-Request-ID"),
		Retryable: resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests,
	}
	if d, ok := parseRetryAfter(resp.Header); ok {
		e.retryAfter = d
	}
	return e
}

func parseRetryAfter(h http.Header) (time.Duration, bool) {
	v := strings.TrimSpace(h.Get("Retry-After"))
	if v == "" {
		return 0, false
	}
	if isDigits(v) {
		secs, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, false
		}
		const maxSecs = int64(time.Duration(1<<63-1) / time.Second)
		if secs > maxSecs {
			secs = maxSecs
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d, true
		}
		return 0, true
	}
	return 0, false
}

func isDigits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return len(s) > 0
}

func logAttempt(ctx context.Context, method string, u *url.URL, attempt int, status int, dur time.Duration, err error) {
	l := obs.Log(ctx)
	if err != nil {
		l.Warn("httpclient", "method", method, "url", u.Redacted(), "attempt", attempt,
			"status", status, "dur_ms", dur.Milliseconds(), "err", err)
		return
	}
	if l.Enabled(ctx, slog.LevelDebug) {
		l.Debug("httpclient", "method", method, "url", u.Redacted(), "attempt", attempt,
			"status", status, "dur_ms", dur.Milliseconds())
	}
}

var defaultClient = New(Config{})

func Get(ctx context.Context, u string, args ...any) *Request {
	return defaultClient.Get(ctx, u, args...)
}
func Post(ctx context.Context, u string, args ...any) *Request {
	return defaultClient.Post(ctx, u, args...)
}
func Put(ctx context.Context, u string, args ...any) *Request {
	return defaultClient.Put(ctx, u, args...)
}
func Patch(ctx context.Context, u string, args ...any) *Request {
	return defaultClient.Patch(ctx, u, args...)
}
func Delete(ctx context.Context, u string, args ...any) *Request {
	return defaultClient.Delete(ctx, u, args...)
}

// Do sends a request on the default client.
func Do(ctx context.Context, method, u string, body any) (*Response, error) {
	r := defaultClient.Req(ctx, method, u)
	switch b := body.(type) {
	case nil:
	case url.Values:
		r.FormValues(b)
	case []byte:
		r.Body(bytes.NewReader(b))
	default:
		r.JSONBody(b)
	}
	return r.Do()
}

// Pool runs the requests concurrently and returns the first error.
func Pool(ctx context.Context, reqs ...func(ctx context.Context) error) error {
	fns := make([]task.Func, len(reqs))
	for i, f := range reqs {
		fns[i] = f
	}
	return task.Run(ctx, fns...)
}
