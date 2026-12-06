package httpclient

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/smallnest/matex/pkg/core/breaker"
	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/retry"
)

// Request is one outgoing call in the making. Its methods return it so
// they chain; it is not safe for concurrent use and is meant to live for
// a single call.
type Request struct {
	c       *Client
	ctx     context.Context
	method  string
	path    string
	query   url.Values
	headers http.Header
	body    bodySource

	timeout time.Duration
	retries int
	unsafe  bool
	noRetry bool
}

// Query adds a query parameter.
func (r *Request) Query(key string, value any) *Request {
	if r.query == nil {
		r.query = url.Values{}
	}
	r.query.Add(key, fmt.Sprint(value))
	return r
}

// QueryValues merges a url.Values into the query string. Slice values
// stay repeated parameters.
func (r *Request) QueryValues(v url.Values) *Request {
	if len(v) == 0 {
		return r
	}
	if r.query == nil {
		r.query = url.Values{}
	}
	for k, vs := range v {
		r.query[k] = append(r.query[k], vs...)
	}
	return r
}

// Header sets a request header, replacing any default of the same name.
func (r *Request) Header(key, value string) *Request {
	if r.headers == nil {
		r.headers = http.Header{}
	}
	r.headers.Set(key, value)
	return r
}

// JSONBody sends v as a JSON body and sets Content-Type. Encoding
// happens at send time; an unencodable value (a channel, a NaN) comes
// back from Send rather than panicking.
func (r *Request) JSONBody(v any) *Request {
	r.body = bodySource{value: v, kind: bodyJSON}
	return r
}

// Body sends the reader as the raw request body. With respect to
// retries, a reader is not assumed rewindable: a retry re-reads it only
// when it implements io.Seeker and has been rewound.
func (r *Request) Body(rd io.Reader) *Request {
	r.body = bodySource{reader: rd, kind: bodyReader}
	return r
}

// FormValues sends v as application/x-www-form-urlencoded.
func (r *Request) FormValues(v url.Values) *Request {
	r.body = bodySource{value: v, kind: bodyForm}
	return r
}

// Timeout overrides the client's per-attempt timeout for this request.
func (r *Request) Timeout(d time.Duration) *Request {
	r.timeout = d
	return r
}

// Retries overrides the client's retry budget for this request.
func (r *Request) Retries(n int) *Request {
	r.retries = n
	if n < 0 {
		r.retries = 0
	}
	return r
}

// NoRetry disables retries for this request, e.g. a payment call whose
// idempotency is not guaranteed downstream.
func (r *Request) NoRetry() *Request {
	r.noRetry = true
	return r
}

// UnsafeRetry lets a non-idempotent method (POST, PATCH) be retried on
// 5xx and 429 as well as transport errors. Use it only when the endpoint
// is idempotent in effect — an idempotency key, an upsert, a query-like
// POST.
func (r *Request) UnsafeRetry() *Request {
	r.unsafe = true
	return r
}

// WithContext replaces the request's context, for passing it through a
// builder step in another package.
func (r *Request) WithContext(ctx context.Context) *Request {
	if ctx != nil {
		r.ctx = ctx
	}
	return r
}

// Body kind.
type bodyKind int

const (
	bodyNone bodyKind = iota
	bodyJSON
	bodyForm
	bodyReader
)

// bodySource is the request body before it is rendered. Rendering is
// deferred so JSONBody is called in the middle of a chain without the
// encoding error interrupting it.
type bodySource struct {
	kind   bodyKind
	value  any
	reader io.Reader
}

func (b bodySource) render() ([]byte, io.Reader, string, error) {
	switch b.kind {
	case bodyJSON:
		raw, err := jsonx.Marshal(b.value)
		if err != nil {
			return nil, nil, "", fmt.Errorf("encode json body: %w", err)
		}
		return raw, nil, "application/json", nil
	case bodyForm:
		v, ok := b.value.(url.Values)
		if !ok {
			return nil, nil, "", fmt.Errorf("httpclient: FormValues expects url.Values, got %T", b.value)
		}
		return []byte(v.Encode()), nil, "application/x-www-form-urlencoded", nil
	case bodyReader:
		return nil, b.reader, "", nil
	}
	return nil, nil, "", nil
}

func (r *Request) buildHTTPRequest(ctx context.Context, accept string) (*url.URL, *http.Request, error) {
	c := r.c
	u, err := c.resolve(r.path)
	if err != nil {
		return nil, nil, err
	}
	if len(r.query) > 0 {
		q := u.Query()
		for k, vs := range r.query {
			q[k] = append(q[k], vs...)
		}
		u.RawQuery = q.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, r.method, u.String(), nil)
	if err != nil {
		return nil, nil, fmt.Errorf("httpclient: %w", err)
	}
	for k, v := range c.cfg.Headers {
		req.Header.Set(k, v)
	}
	if c.cfg.Bearer != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.Bearer)
	} else if c.cfg.BasicAuth[0] != "" {
		req.SetBasicAuth(c.cfg.BasicAuth[0], c.cfg.BasicAuth[1])
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}

	if r.body.kind != bodyNone {
		raw, rd, ctype, err := r.body.render()
		if err != nil {
			return nil, nil, fmt.Errorf("httpclient: %s %s: %w", r.method, u.Redacted(), err)
		}
		if rd != nil {
			if s, ok := rd.(io.Seeker); ok {
				if _, err := s.Seek(0, io.SeekStart); err != nil {
					return nil, nil, fmt.Errorf("httpclient: rewind body: %w", err)
				}
				req.GetBody = func() (io.ReadCloser, error) {
					if _, err := s.Seek(0, io.SeekStart); err != nil {
						return nil, err
					}
					return io.NopCloser(rd), nil
				}
			}
			req.Body = io.NopCloser(rd)
		} else {
			req.ContentLength = int64(len(raw))
			req.Body = io.NopCloser(bytes.NewReader(raw))
			req.GetBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(raw)), nil
			}
		}
		if ctype != "" {
			req.Header.Set("Content-Type", ctype)
		}
	}

	for k, v := range r.headers {
		req.Header[k] = slices.Clone(v)
	}
	// After the caller's headers: a caller-set traceparent is respected,
	// mirroring the inbound side.
	obs.InjectHTTP(r.ctx, req.Header)
	return u, req, nil
}

// attempt runs one try: build, send, read the bounded body, classify.
func (r *Request) attempt(attemptNum int) (*Response, error) {
	c := r.c
	ctx := r.ctx
	timeout := r.timeout
	if timeout <= 0 {
		timeout = c.cfg.Timeout
	}
	actx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	u, req, err := r.buildHTTPRequest(actx, "")
	if err != nil {
		return nil, err
	}

	start := time.Now()
	resp, err := c.http.Do(req)
	if err != nil {
		err = &Error{Method: r.method, URL: u.Redacted(), Retryable: isTransportError(err), cause: err}
		logAttempt(ctx, r.method, u, attemptNum, 0, time.Since(start), err)
		return nil, err
	}
	defer resp.Body.Close()

	b, readErr := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if readErr != nil {
		out := &Response{Status: resp.StatusCode, Header: resp.Header, Body: b, URL: u, RequestID: resp.Header.Get("X-Request-ID")}
		err = &Error{Method: r.method, URL: u.Redacted(), Status: resp.StatusCode, Body: b,
			Header: resp.Header, RequestID: resp.Header.Get("X-Request-ID"), Retryable: true,
			cause: readErr}
		logAttempt(ctx, r.method, u, attemptNum, resp.StatusCode, time.Since(start), err)
		return out, err
	}
	if len(b) > maxBody {
		err = &Error{Method: r.method, URL: u.Redacted(), Status: resp.StatusCode,
			Header: resp.Header, RequestID: resp.Header.Get("X-Request-ID"), Retryable: false,
			cause: fmt.Errorf("httpclient: response body exceeded %d bytes", maxBody)}
		logAttempt(ctx, r.method, u, attemptNum, resp.StatusCode, time.Since(start), err)
		return nil, err
	}

	out := &Response{Status: resp.StatusCode, Header: resp.Header, Body: b, URL: u, RequestID: resp.Header.Get("X-Request-ID")}
	logAttempt(ctx, r.method, u, attemptNum, resp.StatusCode, time.Since(start), nil)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return out, statusError(r.method, u, resp, b)
	}
	return out, nil
}

// execute sends the request, retrying through the breaker when asked,
// and returns the final response.
func (r *Request) execute() (*Response, error) {
	attempts := 1
	if !r.noRetry {
		attempts += r.retries
	}
	cfg := retry.Config{
		Attempts:  attempts,
		BaseDelay: r.c.cfg.BaseDelay,
		MaxDelay:  5 * time.Second,
		Retryable: func(err error) bool { return r.retryable(err) },
		OnRetry: func(attempt int, err error, delay time.Duration) {
			if e, ok := err.(*Error); ok && e.retryAfter > delay {
				delay = e.retryAfter
			}
			obs.Debug(r.ctx, "httpclient retry", "method", r.method, "attempt", attempt,
				"delay_ms", delay.Milliseconds(), "err", err)
		},
	}

	var (
		attemptNum     int
		lastRetryAfter time.Duration
		lastErrAt      time.Time
	)
	call := func(ctx context.Context) (*Response, error) {
		attemptNum++
		if attemptNum > 1 && lastRetryAfter > 0 {
			if rem := lastRetryAfter - time.Since(lastErrAt); rem > 0 {
				t := time.NewTimer(rem)
				select {
				case <-ctx.Done():
					t.Stop()
					return nil, ctx.Err()
				case <-t.C:
				}
			}
		}
		lastRetryAfter = 0
		rc := *r
		rc.ctx = ctx
		resp, err := rc.attempt(attemptNum)
		if err != nil {
			var e *Error
			if errors.As(err, &e) && e.retryAfter > 0 {
				lastRetryAfter = e.retryAfter
				lastErrAt = time.Now()
			}
		}
		return resp, err
	}
	if r.c.cfg.Breaker != nil {
		return breaker.DoValue(r.ctx, r.c.cfg.Breaker, func(ctx context.Context) (*Response, error) {
			return retry.DoValue(ctx, cfg, call)
		})
	}
	return retry.DoValue(r.ctx, cfg, call)
}

// retryable is Retryable narrowed by the method's safety and body rewindability.
func (r *Request) retryable(err error) bool {
	if !Retryable(err) {
		return false
	}
	if r.body.kind == bodyReader && r.body.reader != nil {
		if _, ok := r.body.reader.(io.Seeker); !ok {
			return false
		}
	}
	if idempotent(r.method) || r.unsafe {
		return true
	}
	// A 5xx or 429 on POST may mean the write happened; only a failure to
	// reach the server is safe to replay.
	var e *Error
	if errors.As(err, &e) {
		return e.Status == 0
	}
	return true
}

// Do sends the request and returns the Response. The body is already
// read and closed, so Response.Body is a []byte — after Do returns the
// connection is free for reuse regardless of what the caller does.
func (r *Request) Do() (*Response, error) { return r.execute() }

// Bytes sends the request and returns the body. A non-2xx status
// returns the *Error; its Body holds the response for inspection.
func (r *Request) Bytes() ([]byte, error) {
	resp, err := r.execute()
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// Send sends the request and decodes a JSON response into v. A 204 or an
// empty body leaves v untouched and returns nil, so callers can pass an
// optional output pointer.
func (r *Request) Send(v any) error {
	resp, err := r.execute()
	if err != nil {
		return err
	}
	return resp.decode(v)
}

// Error sends the request and returns nil for 2xx, the *Error otherwise.
// Use it for fire-and-forget calls and webhooks that answer 204.
func (r *Request) Error() error {
	_, err := r.execute()
	return err
}

// Text sends the request and returns the body as a string.
func (r *Request) Text() (string, error) {
	b, err := r.Bytes()
	return string(b), err
}

// Lines sends the request and calls fn for each line of the response
// body, streaming it. It suits server-sent events and newline-delimited
// JSON; fn returning an error stops reading and returns that error.
//
// Lines is a single attempt: a stream that has started cannot be
// replayed for the receiver, so retries do not apply.
func (r *Request) Lines(fn func(line []byte) error) error {
	run := func(ctx context.Context) error {
		actx := ctx
		if r.timeout > 0 {
			var cancel context.CancelFunc
			actx, cancel = context.WithTimeout(ctx, r.timeout)
			defer cancel()
		}
		u, req, err := r.buildHTTPRequest(actx, "text/event-stream")
		if err != nil {
			return err
		}
		start := time.Now()
		resp, err := r.c.http.Do(req)
		if err != nil {
			err = &Error{Method: r.method, URL: u.Redacted(), Retryable: isTransportError(err), cause: err}
			logAttempt(ctx, r.method, u, 1, 0, time.Since(start), err)
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, maxBody))
			err = statusError(r.method, u, resp, b)
			logAttempt(ctx, r.method, u, 1, resp.StatusCode, time.Since(start), err)
			return err
		}
		logAttempt(ctx, r.method, u, 1, resp.StatusCode, time.Since(start), nil)
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 0, 64<<10), maxLine)
		for sc.Scan() {
			if err := fn(sc.Bytes()); err != nil {
				return &streamAbortError{err: err}
			}
		}
		if err := sc.Err(); err != nil {
			return &Error{Method: r.method, URL: u.Redacted(), Status: resp.StatusCode, Retryable: true, cause: err}
		}
		return nil
	}

	var err error
	if r.c.cfg.Breaker != nil {
		err = r.c.cfg.Breaker.Do(r.ctx, run)
	} else {
		err = run(r.ctx)
	}
	var abort *streamAbortError
	if errors.As(err, &abort) {
		return abort.err
	}
	return err
}

type streamAbortError struct{ err error }

func (e *streamAbortError) Error() string { return e.err.Error() }
func (e *streamAbortError) Unwrap() error { return e.err }

const (
	// maxBody bounds how much of a response is read into memory.
	maxBody = 32 << 20
	// maxLine bounds one streamed line.
	maxLine = 1 << 20
)

// String renders the request as "METHOD url" without sending it.
func (r *Request) String() string {
	u, err := r.c.resolve(r.path)
	if err != nil {
		return strings.ToUpper(r.method) + " " + r.path
	}
	if len(r.query) > 0 {
		q := u.Query()
		for k, vs := range r.query {
			q[k] = append(q[k], vs...)
		}
		u.RawQuery = q.Encode()
	}
	return strings.ToUpper(r.method) + " " + u.Redacted()
}
