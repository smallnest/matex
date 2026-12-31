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

const (
	maxBody = 32 << 20
	maxLine = 1 << 20
)

// Response is a successful (2xx) reply with its body already read.
type Response struct {
	Status    int
	Header    http.Header
	Body      []byte
	URL       *url.URL
	RequestID string
}

// Text returns the body as a string.
func (r *Response) Text() string { return string(r.Body) }

// JSON decodes the body into v. An empty body decodes to no-op.
func (r *Response) JSON(v any) error { return r.decode(v) }

func (r *Response) decode(v any) error {
	if v == nil || len(bytes.TrimSpace(r.Body)) == 0 {
		return nil
	}
	if err := jsonx.Unmarshal(r.Body, v); err != nil {
		u := ""
		if r.URL != nil {
			u = r.URL.Redacted()
		}
		return fmt.Errorf("httpclient: decode %s body: %w", u, err)
	}
	return nil
}

// Request is one outgoing call in the making.
type Request struct {
	c         *Client
	ctx       context.Context
	method    string
	path      string
	query     url.Values
	headers   http.Header
	body      bodySource
	timeout   time.Duration
	retries   int
	unsafe    bool
	noRetry   bool
	retryWhen func(error) bool
}

func (r *Request) Query(key string, value any) *Request {
	if r.query == nil {
		r.query = url.Values{}
	}
	r.query.Add(key, fmt.Sprint(value))
	return r
}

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

func (r *Request) Header(key, value string) *Request {
	if r.headers == nil {
		r.headers = http.Header{}
	}
	r.headers.Set(key, value)
	return r
}

func (r *Request) JSONBody(v any) *Request {
	r.body = bodySource{value: v, kind: bodyJSON}
	return r
}

func (r *Request) Body(rd io.Reader) *Request {
	r.body = bodySource{reader: rd, kind: bodyReader}
	return r
}

func (r *Request) FormValues(v url.Values) *Request {
	r.body = bodySource{value: v, kind: bodyForm}
	return r
}

func (r *Request) Timeout(d time.Duration) *Request {
	r.timeout = d
	return r
}

func (r *Request) Retries(n int) *Request {
	if n < 0 {
		n = 0
	}
	r.retries = n
	return r
}

func (r *Request) NoRetry() *Request {
	r.noRetry = true
	return r
}

func (r *Request) UnsafeRetry() *Request {
	r.unsafe = true
	return r
}

// RetryWhen overrides the retryability predicate (default Retryable).
func (r *Request) RetryWhen(fn func(error) bool) *Request {
	r.retryWhen = fn
	return r
}

func (r *Request) WithContext(ctx context.Context) *Request {
	if ctx != nil {
		r.ctx = ctx
	}
	return r
}

type bodyKind int

const (
	bodyNone bodyKind = iota
	bodyJSON
	bodyForm
	bodyReader
)

type bodySource struct {
	kind   bodyKind
	value  any
	reader io.Reader
}

type preparedRequest struct {
	url         *url.URL
	rawBody     []byte
	reader      io.Reader
	seeker      io.Seeker
	startOffset int64
	contentType string
}

func (r *Request) prepare() (*preparedRequest, error) {
	u, err := r.c.resolve(r.path)
	if err != nil {
		return nil, err
	}
	if len(r.query) > 0 {
		q := u.Query()
		for k, vs := range r.query {
			q[k] = append(q[k], vs...)
		}
		u.RawQuery = q.Encode()
	}
	p := &preparedRequest{url: u}
	switch r.body.kind {
	case bodyJSON:
		raw, err := jsonx.Marshal(r.body.value)
		if err != nil {
			return nil, fmt.Errorf("httpclient: %s %s: encode json body: %w", r.method, u.Redacted(), err)
		}
		p.rawBody = raw
		p.contentType = "application/json"
	case bodyForm:
		v, ok := r.body.value.(url.Values)
		if !ok {
			return nil, fmt.Errorf("httpclient: %s %s: FormValues expects url.Values, got %T", r.method, u.Redacted(), r.body.value)
		}
		p.rawBody = []byte(v.Encode())
		p.contentType = "application/x-www-form-urlencoded"
	case bodyReader:
		p.reader = r.body.reader
		if s, ok := r.body.reader.(io.Seeker); ok {
			pos, err := s.Seek(0, io.SeekCurrent)
			if err != nil {
				return nil, fmt.Errorf("httpclient: inspect body position: %w", err)
			}
			p.seeker = s
			p.startOffset = pos
		}
	}
	return p, nil
}

func (r *Request) buildHTTPRequest(ctx context.Context, p *preparedRequest, accept string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, r.method, p.url.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("httpclient: %w", err)
	}
	for k, v := range r.c.cfg.Headers {
		req.Header.Set(k, v)
	}
	if r.c.cfg.Bearer != "" {
		req.Header.Set("Authorization", "Bearer "+r.c.cfg.Bearer)
	} else if r.c.cfg.BasicAuth[0] != "" {
		req.SetBasicAuth(r.c.cfg.BasicAuth[0], r.c.cfg.BasicAuth[1])
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	if p.rawBody != nil {
		raw := p.rawBody
		req.ContentLength = int64(len(raw))
		req.Body = io.NopCloser(bytes.NewReader(raw))
		req.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(raw)), nil
		}
	} else if p.reader != nil {
		if p.seeker != nil {
			if _, err := p.seeker.Seek(p.startOffset, io.SeekStart); err != nil {
				return nil, fmt.Errorf("httpclient: rewind body: %w", err)
			}
			s, off, rd := p.seeker, p.startOffset, p.reader
			req.GetBody = func() (io.ReadCloser, error) {
				if _, err := s.Seek(off, io.SeekStart); err != nil {
					return nil, err
				}
				return io.NopCloser(rd), nil
			}
		}
		req.Body = io.NopCloser(p.reader)
	}
	if p.contentType != "" {
		req.Header.Set("Content-Type", p.contentType)
	}
	for k, v := range r.headers {
		req.Header[k] = slices.Clone(v)
	}
	obs.InjectHTTP(r.ctx, req.Header)
	return req, nil
}

func (r *Request) sendRaw(ctx context.Context, p *preparedRequest, accept string, streamMode bool, attemptNum int) (*http.Response, time.Time, error) {
	httpClient := r.c.http
	if streamMode {
		httpClient = r.c.streamHTTP
	}
	req, err := r.buildHTTPRequest(ctx, p, accept)
	if err != nil {
		return nil, time.Time{}, err
	}
	start := time.Now()
	resp, err := httpClient.Do(req)
	if err != nil {
		he := &Error{Method: r.method, URL: p.url.Redacted(), Retryable: isTransportError(err), cause: err}
		logAttempt(r.ctx, r.method, p.url, attemptNum, 0, time.Since(start), he)
		return nil, start, he
	}
	return resp, start, nil
}

func (r *Request) attempt(ctx context.Context, p *preparedRequest, attemptNum int) (*Response, error) {
	timeout := r.timeout
	if timeout <= 0 {
		timeout = r.c.cfg.Timeout
	}
	actx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	resp, start, err := r.sendRaw(actx, p, "", false, attemptNum)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	b, readErr := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	reqID := resp.Header.Get("X-Request-ID")
	if readErr != nil {
		out := &Response{Status: resp.StatusCode, Header: resp.Header, Body: b, URL: p.url, RequestID: reqID}
		err = &Error{Method: r.method, URL: p.url.Redacted(), Status: resp.StatusCode, Body: b,
			Header: resp.Header, RequestID: reqID, Retryable: true, cause: readErr}
		logAttempt(r.ctx, r.method, p.url, attemptNum, resp.StatusCode, time.Since(start), err)
		return out, err
	}
	if len(b) > maxBody {
		err = &Error{Method: r.method, URL: p.url.Redacted(), Status: resp.StatusCode,
			Header: resp.Header, RequestID: reqID, Retryable: false,
			cause: fmt.Errorf("httpclient: response body exceeded %d bytes", maxBody)}
		logAttempt(r.ctx, r.method, p.url, attemptNum, resp.StatusCode, time.Since(start), err)
		return nil, err
	}

	out := &Response{Status: resp.StatusCode, Header: resp.Header, Body: b, URL: p.url, RequestID: reqID}
	logAttempt(r.ctx, r.method, p.url, attemptNum, resp.StatusCode, time.Since(start), nil)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return out, statusError(r.method, p.url, resp, b)
	}
	return out, nil
}

func (r *Request) retryCfg() retry.Config {
	attempts := 1
	if !r.noRetry {
		attempts += r.retries
	}
	return retry.Config{
		Attempts:  attempts,
		BaseDelay: r.c.cfg.BaseDelay,
		MaxDelay:  5 * time.Second,
		Retryable: r.retryable,
		DelayOverride: func(err error) (time.Duration, bool) {
			var e *Error
			if errors.As(err, &e) && e.retryAfter > 0 {
				return e.retryAfter, true
			}
			return 0, false
		},
		OnRetry: func(attempt int, err error, delay time.Duration) {
			obs.Debug(r.ctx, "httpclient retry", "method", r.method, "attempt", attempt,
				"delay_ms", delay.Milliseconds(), "err", err)
		},
	}
}

func (r *Request) execute() (*Response, error) {
	p, err := r.prepare()
	if err != nil {
		return nil, err
	}
	var attemptNum int
	call := func(ctx context.Context) (*Response, error) {
		attemptNum++
		return r.attempt(ctx, p, attemptNum)
	}
	if r.c.cfg.Breaker != nil {
		return breaker.DoValue(r.ctx, r.c.cfg.Breaker, func(ctx context.Context) (*Response, error) {
			return retry.DoValue(ctx, r.retryCfg(), call)
		})
	}
	return retry.DoValue(r.ctx, r.retryCfg(), call)
}

func (r *Request) retryable(err error) bool {
	if errors.Is(err, breaker.ErrOpen) {
		return false
	}
	if r.body.kind == bodyReader && r.body.reader != nil {
		if _, ok := r.body.reader.(io.Seeker); !ok {
			return false
		}
	}
	if r.retryWhen != nil {
		return r.retryWhen(err)
	}
	if !Retryable(err) {
		return false
	}
	if idempotent(r.method) || r.unsafe {
		return true
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Status == 0
	}
	return true
}

func (r *Request) Do() (*Response, error) { return r.execute() }

func (r *Request) Bytes() ([]byte, error) {
	resp, err := r.execute()
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

func (r *Request) Send(v any) error {
	resp, err := r.execute()
	if err != nil {
		return err
	}
	return resp.decode(v)
}

func (r *Request) Error() error {
	_, err := r.execute()
	return err
}

func (r *Request) Text() (string, error) {
	b, err := r.Bytes()
	return string(b), err
}

// Stream sends the request (with initial-connection retries + breaker) and
// returns the open 2xx *http.Response for streaming reads. The caller owns
// closing resp.Body.
func (r *Request) Stream(accept string) (*http.Response, error) {
	p, err := r.prepare()
	if err != nil {
		return nil, err
	}
	var attemptNum int
	open := func(ctx context.Context) (*http.Response, error) {
		attemptNum++
		resp, start, err := r.sendRaw(ctx, p, accept, true, attemptNum)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			se := statusError(r.method, p.url, resp, b)
			logAttempt(r.ctx, r.method, p.url, attemptNum, resp.StatusCode, time.Since(start), se)
			return nil, se
		}
		logAttempt(r.ctx, r.method, p.url, attemptNum, resp.StatusCode, time.Since(start), nil)
		return resp, nil
	}
	if r.c.cfg.Breaker != nil {
		return breaker.DoValue(r.ctx, r.c.cfg.Breaker, func(ctx context.Context) (*http.Response, error) {
			return retry.DoValue(ctx, r.retryCfg(), open)
		})
	}
	return retry.DoValue(r.ctx, r.retryCfg(), open)
}

// Lines sends the request and calls fn for each line of the response body.
// Stopping early via fn does not trip the circuit breaker.
func (r *Request) Lines(fn func(line []byte) error) error {
	reqCopy := *r
	reqCopy.noRetry = true
	if r.timeout > 0 {
		var cancel context.CancelFunc
		reqCopy.ctx, cancel = context.WithTimeout(r.ctx, r.timeout)
		defer cancel()
	}
	resp, err := reqCopy.Stream("text/event-stream")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64<<10), maxLine)
	for sc.Scan() {
		if err := fn(sc.Bytes()); err != nil {
			return err
		}
	}
	if err := sc.Err(); err != nil {
		return &Error{Method: r.method, URL: resp.Request.URL.Redacted(), Status: resp.StatusCode, Retryable: true, cause: err}
	}
	return nil
}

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
