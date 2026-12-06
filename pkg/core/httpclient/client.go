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
//
// A Client holds the settings shared by every call to one host — base URL,
// credentials, timeout, retry budget, breaker. A Request holds the
// per-call details — path, query, headers, body, overrides — and is
// built fluently on top of the client. Nothing is sent until Do, Bytes,
// Send or Error is called; those decode the response and turn a non-2xx
// status into a *Error.
//
// Every attempt stamps the W3C traceparent into its headers (a no-op when
// tracing is off), so the callee joins the caller's trace, and logs the
// outcome on the request's context logger.
//
// Retries default to idempotent methods only (GET, HEAD, PUT, DELETE):
// a POST replayed after a timeout may charge the card twice. Retryable
// failures are 5xx, 429 and transport errors; for POST and PATCH only
// transport errors are retried — a connection that never carried the
// request did no work — unless UnsafeRetry opts in to more.
package httpclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/smallnest/matex/pkg/core/breaker"
	"github.com/smallnest/matex/pkg/core/obs"
)

// DefaultTimeout bounds one attempt when Config.Timeout is zero.
const DefaultTimeout = 30 * time.Second

// Config configures a Client. Zero values take the documented defaults.
type Config struct {
	// BaseURL is prefixed to every relative path, e.g.
	// "https://api.example.com". A trailing slash is dropped. Requests to
	// absolute URLs ignore it.
	BaseURL string
	// Timeout bounds one attempt, not the whole retry sequence; the
	// caller's context bounds that. Zero means DefaultTimeout.
	Timeout time.Duration
	// Retries is how many extra attempts a retryable failure gets.
	Retries int
	// Headers are sent on every request.
	Headers map[string]string
	// Bearer is sent as "Authorization: Bearer <token>".
	Bearer string
	// BasicAuth sends HTTP basic authentication when both fields are set;
	// it is ignored when Bearer is set.
	BasicAuth [2]string
	// BaseDelay is the backoff before the first retry; it doubles each
	// time, with full jitter, up to 5s. Zero means 100ms.
	BaseDelay time.Duration
	// Breaker, when set, gates every call: while it is open requests fail
	// fast with breaker.ErrOpen instead of waiting out the timeout.
	Breaker *breaker.Breaker
	// Transport replaces http.DefaultTransport. Set connection-pool
	// limits here.
	Transport http.RoundTripper
}

// Client is one upstream API. It is safe for concurrent use and its
// methods never mutate it, so a single Client is shared by the whole
// process.
type Client struct {
	cfg   Config
	http  *http.Client
	base  *url.URL
	setup error
}

var errTooManyRedirects = errors.New("httpclient: stopped after 10 redirects")

// New creates a Client. An invalid BaseURL is not an error here (New has
// no error to return); it surfaces on the first request.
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
	c := &Client{cfg: cfg}
	c.http = &http.Client{
		Transport: cfg.Transport,
		// A redirect must not carry credentials to another host.
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errTooManyRedirects
			}
			if len(via) > 0 && via[0].URL.Host != req.URL.Host {
				req.Header.Del("Authorization")
			}
			return nil
		},
	}
	if cfg.BaseURL != "" {
		if u, err := url.Parse(cfg.BaseURL); err == nil {
			c.base = u
		} else {
			c.setup = fmt.Errorf("httpclient: base url %q: %w", cfg.BaseURL, err)
		}
	}
	return c
}

// With returns a copy of the client with an extra default header. The
// parent is untouched, so per-tenant tokens can share one transport:
//
//	tenant := c.With(httpclient.WithHeader("X-Tenant", t.ID))
func (c *Client) With(opts ...Option) *Client {
	d := *c
	// Copy before the options run: an option that writes into the map
	// would otherwise change the parent's headers too.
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
	// The copy gets its own http.Client so a changed timeout or auth
	// cannot race with callers still using the parent.
	d.http = &http.Client{
		Transport:     c.http.Transport,
		CheckRedirect: c.http.CheckRedirect,
	}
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

// Get starts a request with an optional fmt-formatted path. The result is
// not sent until Send, Bytes, Do or Error is called.
func (c *Client) Get(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodGet, path, args)
}

// Post starts a POST. Pass a body with JSONBody, Body or FormValues.
func (c *Client) Post(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodPost, path, args)
}

// Put starts a PUT.
func (c *Client) Put(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodPut, path, args)
}

// Patch starts a PATCH.
func (c *Client) Patch(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodPatch, path, args)
}

// Delete starts a DELETE.
func (c *Client) Delete(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodDelete, path, args)
}

// Head starts a HEAD.
func (c *Client) Head(ctx context.Context, path string, args ...any) *Request {
	return c.newRequest(ctx, http.MethodHead, path, args)
}

// Req starts a request with any method.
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
	return &Request{
		c:       c,
		ctx:     ctx,
		method:  method,
		path:    p,
		retries: c.cfg.Retries,
	}
}

// Resolve joins the path onto the client and request URLs. Exported so
// callers can build a URL for logging or signing before sending.
func (c *Client) Resolve(path string) (string, error) {
	u, err := c.resolve(path)
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

// resolve mirrors net/url.ResolveReference but keeps BaseURL's path as a
// prefix: base "https://h/api" plus "/users" is "https://h/api/users",
// while the stdlib would drop "/api". A "../" segments still climbs, as
// callers expect from a relative reference.
func (c *Client) resolve(path string) (*url.URL, error) {
	if c.setup != nil {
		return nil, c.setup
	}
	ref, err := url.Parse(path)
	if err != nil {
		return nil, fmt.Errorf("httpclient: path %q: %w", path, err)
	}
	if ref.IsAbs() {
		return ref, nil
	}
	if c.base == nil {
		return ref, nil
	}
	u := *c.base
	u.RawQuery, u.Fragment = "", ""
	u.Path = joinPath(c.base.Path, ref.Path)
	u.RawPath = ""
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
	dir := strings.HasSuffix(ref, "/")
	// path.Join-like cleaning, written by hand to avoid importing path
	// just for url segments with percent-escapes.
	return collapseURLPath(base+"/"+ref, dir)
}

// collapseURLPath removes "." and ".." segments and duplicate slashes.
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

// Retryable reports whether err is a failure a retry might fix: a
// *Error with Retryable set, or a transport-level error. Used as the
// predicate for retry.Config.
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, breaker.ErrOpen) {
		return false
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Retryable
	}
	return isTransportError(err)
}

// isTransportError reports requests that failed on the wire — the
// connection broke or timed out, no response arrived. A 4xx/5xx is not
// one: it carries a *Error and is classified there.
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

// idempotent reports whether replaying the method is safe by construction.
func idempotent(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete, http.MethodOptions:
		return true
	}
	return false
}

// statusError maps a non-2xx response onto *Error.
func statusError(method string, u *url.URL, resp *http.Response, body []byte) *Error {
	e := &Error{
		Method:    method,
		URL:       u.Redacted(),
		Status:    resp.StatusCode,
		Header:    resp.Header,
		Body:      body,
		RequestID: resp.Header.Get("X-Request-ID"),
	}
	e.Retryable = resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests
	if retryAfter, ok := parseRetryAfter(resp.Header); ok {
		e.retryAfter = retryAfter
	}
	return e
}

// parseRetryAfter reads Retry-After in its two RFC 9110 forms:
// non-negative delta-seconds or HTTP-date.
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

// logAttempt logs one attempt's outcome: failures at warn, everything
// else at debug so a hot client does not flood the access log.
func logAttempt(ctx context.Context, method string, u *url.URL, attempt int, status int, dur time.Duration, err error) {
	args := []any{"method", method, "url", u.Redacted(), "attempt", attempt,
		"status", status, "dur_ms", dur.Milliseconds()}
	if err != nil {
		obs.Log(ctx).Warn("httpclient", append(args, "err", err)...)
		return
	}
	obs.Log(ctx).Debug("httpclient", args...)
}
