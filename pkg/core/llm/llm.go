// Package llm is the unified LLM client of matex.
//
// It speaks four wire protocols behind one canonical request/response shape:
// OpenAI Chat Completions, OpenAI Responses, Anthropic Messages and Google
// Gemini generateContent, plus System One / Jev decision APIs (Decide).
// All HTTP transport, connection pooling, W3C trace propagation, and bounded
// backoff run through pkg/core/httpclient and pkg/core/retry.
package llm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/httpclient"
	"github.com/smallnest/matex/pkg/core/retry"
)

// Protocol is a wire API the client can speak.
type Protocol string

const (
	ProtocolChat      Protocol = "chat"
	ProtocolResponses Protocol = "responses"
	ProtocolAnthropic Protocol = "anthropic"
	ProtocolGemini    Protocol = "gemini"
	ProtocolJev       Protocol = "jev"
)

const (
	maxReplyBytes             = 16 << 20
	defaultTimeout            = 60 * time.Second
	defaultAnthropicMaxTokens = 4096
)

// JevVia is how the decision API is addressed.
type JevVia string

const (
	JevViaSystemOne  JevVia = "systemone"
	JevViaVercelEval JevVia = "vercel-eval"
	JevViaCloudflare JevVia = "cloudflare"
)

// Message is one conversation turn, protocol-independent.
type Message struct {
	Role       string
	Content    string
	ToolCallID string
	Name       string
	ToolCalls  []ToolCall
}

// ToolCall is a function call the model made.
type ToolCall struct {
	ID        string
	Name      string
	Arguments string
}

// Tool is a function the model may call.
type Tool struct {
	Name        string
	Description string
	Schema      any
}

// Request is a canonical model call.
type Request struct {
	Model       string
	System      string
	Messages    []Message
	Tools       []Tool
	ToolChoice  string
	MaxTokens   int
	Temperature *float64
	TopP        *float64
	Stop        []string
	Stream      bool
}

// Usage counts tokens of a reply.
type Usage struct {
	InputTokens  int
	OutputTokens int
	TotalTokens  int
}

// Response is a canonical non-streaming reply.
type Response struct {
	ID           string
	Model        string
	Content      string
	ToolCalls    []ToolCall
	FinishReason string
	Usage        Usage
}

// EventKind identifies a streamed event payload.
type EventKind int

const (
	EventText EventKind = iota
	EventToolCall
	EventUsage
	EventDone
)

// Event is one canonical streamed reply item.
type Event struct {
	Kind     EventKind
	Text     string
	ToolCall ToolCall
	Usage    Usage
	Stop     string
}

// Stream reads canonical events synchronously from a streaming completion.
// Call Next in a loop, read Event per step, check Err after iteration, and
// defer Close to release the underlying HTTP body when stopping early.
type Stream struct {
	body io.ReadCloser
	step func() ([]Event, bool, error)

	q      []Event
	qi     int
	cur    Event
	err    error
	eof    bool
	mu     sync.Mutex
	closed bool
}

// Next advances to the next Event. It returns false when the stream ends,
// fails, or is closed.
func (s *Stream) Next() bool {
	for {
		if s.qi < len(s.q) {
			s.cur = s.q[s.qi]
			s.qi++
			return true
		}
		if s.eof || s.err != nil {
			_ = s.Close()
			return false
		}
		s.mu.Lock()
		closed := s.closed
		s.mu.Unlock()
		if closed {
			return false
		}

		evs, more, err := s.step()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				s.err = err
			}
			_ = s.Close()
			return false
		}
		if !more {
			s.eof = true
			_ = s.Close()
		}
		s.q = evs
		s.qi = 0
		if len(s.q) == 0 && s.eof {
			return false
		}
	}
}

// Event returns the current event produced by Next.
func (s *Stream) Event() Event { return s.cur }

// Err returns any terminal error encountered while reading or decoding the stream.
func (s *Stream) Err() error { return s.err }

// Close terminates the stream and releases its HTTP connection.
func (s *Stream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.body != nil {
		return s.body.Close()
	}
	return nil
}

// Client is a unified LLM client backed by pkg/core/httpclient.
type Client struct {
	baseURL   string
	apiKey    string
	model     string
	protocol  Protocol
	maxTokens int
	jevVia    JevVia
	timeout   time.Duration
	customHC  *http.Client
	hc        *httpclient.Client
	retry     retry.Config
}

// Option configures a Client.
type Option func(*Client)

func WithBaseURL(u string) Option        { return func(c *Client) { c.baseURL = strings.TrimRight(u, "/") } }
func WithAPIKey(k string) Option         { return func(c *Client) { c.apiKey = k } }
func WithModel(m string) Option          { return func(c *Client) { c.model = m } }
func WithProtocol(p Protocol) Option     { return func(c *Client) { c.protocol = p } }
func WithTimeout(d time.Duration) Option { return func(c *Client) { c.timeout = d } }
func WithMaxTokens(n int) Option         { return func(c *Client) { c.maxTokens = n } }
func WithJevVia(v JevVia) Option         { return func(c *Client) { c.jevVia = v } }
func WithRetry(cfg retry.Config) Option  { return func(c *Client) { c.retry = cfg } }
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) { c.customHC = hc }
}

// New builds a Client from the options.
func New(opts ...Option) *Client {
	c := &Client{timeout: defaultTimeout}
	for _, o := range opts {
		o(c)
	}
	if c.protocol == "" {
		c.protocol = inferProtocol(c.baseURL)
	}
	if c.jevVia == "" {
		c.jevVia = JevViaSystemOne
	}
	timeout := c.timeout
	var tr http.RoundTripper
	if c.customHC != nil {
		tr = c.customHC.Transport
		if c.customHC.Timeout > 0 && timeout == defaultTimeout {
			timeout = c.customHC.Timeout
		}
	}
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	c.hc = httpclient.New(httpclient.Config{
		BaseURL:   c.baseURL,
		Timeout:   timeout,
		Transport: tr,
	})
	return c
}

// Protocol returns the wire protocol configured on c.
func (c *Client) Protocol() Protocol { return c.protocol }

// Close releases idle HTTP connections held by the client.
func (c *Client) Close() error {
	if c.hc != nil {
		c.hc.CloseIdleConnections()
	}
	return nil
}

// Chat sends req and returns the canonical reply.
func (c *Client) Chat(ctx context.Context, req Request) (*Response, error) {
	a, err := c.adapter()
	if err != nil {
		return nil, err
	}
	req = c.fill(req)
	if req.Model == "" {
		return nil, errs.Invalid(0, "llm: model is required (WithModel or Request.Model)")
	}
	req.Stream = false
	body, err := a.build(req)
	if err != nil {
		return nil, errs.InternalWrap(0, err, "llm: build request")
	}
	respBody, err := c.postBytes(ctx, a.path(req), a.headers(c), body)
	if err != nil {
		return nil, err
	}
	out, err := a.parse(respBody)
	if err != nil {
		return nil, errs.InternalWrap(0, err, "llm: parse reply")
	}
	return out, nil
}

// ChatStream sends req and returns a synchronous, closable *Stream.
func (c *Client) ChatStream(ctx context.Context, req Request) (*Stream, error) {
	a, err := c.adapter()
	if err != nil {
		return nil, err
	}
	req = c.fill(req)
	if req.Model == "" {
		return nil, errs.Invalid(0, "llm: model is required (WithModel or Request.Model)")
	}
	req.Stream = true
	body, err := a.build(req)
	if err != nil {
		return nil, errs.InternalWrap(0, err, "llm: build request")
	}
	resp, err := c.postStream(ctx, a.path(req), a.headers(c), body)
	if err != nil {
		return nil, err
	}
	return &Stream{
		body: resp.Body,
		step: a.newStepper(newSSE(resp.Body)),
	}, nil
}

func (c *Client) fill(req Request) Request {
	if req.Model == "" {
		req.Model = c.model
	}
	if req.MaxTokens <= 0 && c.maxTokens > 0 {
		req.MaxTokens = c.maxTokens
	}
	return req
}

func (c *Client) buildHTTPReq(ctx context.Context, path string, headers http.Header, body []byte) *httpclient.Request {
	req := c.hc.Post(ctx, "%s", path).NoRetry().Body(bytes.NewReader(body))
	for k, vs := range headers {
		if len(vs) > 0 {
			req.Header(k, vs[0])
		}
	}
	req.Header("Content-Type", "application/json")
	return req
}

func (c *Client) postBytes(ctx context.Context, path string, headers http.Header, body []byte) ([]byte, error) {
	if c.baseURL == "" {
		return nil, errs.Invalid(0, "llm: base URL is required (WithBaseURL)")
	}
	call := func(ctx context.Context) ([]byte, error) {
		resp, err := c.buildHTTPReq(ctx, path, headers, body).Do()
		if err != nil {
			return nil, mapHTTPError(err)
		}
		if len(resp.Body) > maxReplyBytes {
			return nil, errs.Internal(0, "llm: reply exceeds 16MiB")
		}
		return resp.Body, nil
	}
	if c.retry.Attempts <= 1 {
		return call(ctx)
	}
	cfg := c.retry
	cfg.Retryable = retryable
	return retry.DoValue(ctx, cfg, call)
}

func (c *Client) postStream(ctx context.Context, path string, headers http.Header, body []byte) (*http.Response, error) {
	if c.baseURL == "" {
		return nil, errs.Invalid(0, "llm: base URL is required (WithBaseURL)")
	}
	call := func(ctx context.Context) (*http.Response, error) {
		resp, err := c.buildHTTPReq(ctx, path, headers, body).Stream("text/event-stream")
		if err != nil {
			return nil, mapHTTPError(err)
		}
		return resp, nil
	}
	if c.retry.Attempts <= 1 {
		return call(ctx)
	}
	cfg := c.retry
	cfg.Retryable = retryable
	return retry.DoValue(ctx, cfg, call)
}

func retryable(err error) bool {
	status, _, _ := errs.Status(err)
	switch status {
	case 0,
		http.StatusRequestTimeout, http.StatusConflict, http.StatusTooEarly,
		http.StatusTooManyRequests, http.StatusInternalServerError,
		http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func mapHTTPError(err error) error {
	var he *httpclient.Error
	if errors.As(err, &he) {
		if he.Status == 0 {
			return transportErr(he.Unwrap())
		}
		return upstreamErr(he.Status, he.Body)
	}
	return transportErr(err)
}

func (c *Client) adapter() (adapter, error) {
	a, ok := adapters[c.protocol]
	if !ok {
		return nil, errs.Invalid(0, "llm: unsupported protocol %q", c.protocol)
	}
	return a, nil
}

func inferProtocol(base string) Protocol {
	u, err := url.Parse(base)
	if err != nil {
		return ProtocolChat
	}
	host := strings.ToLower(u.Hostname())
	switch {
	case host == "api.anthropic.com" || strings.HasSuffix(host, ".anthropic.com"):
		return ProtocolAnthropic
	case host == "generativelanguage.googleapis.com" || strings.HasSuffix(host, ".googleapis.com"):
		return ProtocolGemini
	case host == "api.typesafe.ai" || strings.HasSuffix(host, ".typesafe.ai") || strings.HasSuffix(host, ".typesafe.com"):
		return ProtocolJev
	default:
		return ProtocolChat
	}
}

func transportErr(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errs.Wrap(errs.KindTimeout, 0, err, "llm: request timeout")
	}
	return errs.Wrap(errs.KindUnavailable, 0, err, "llm: request failed")
}

func upstreamErr(status int, body []byte) error {
	msg := strings.TrimSpace(string(body))
	if len(msg) > 300 {
		n := 300
		for n > 0 && !utf8.RuneStart(msg[n]) {
			n--
		}
		msg = msg[:n] + "…"
	}
	if msg == "" {
		msg = "(empty body)"
	}
	var kind errs.Kind
	switch {
	case status == http.StatusUnauthorized:
		kind = errs.KindUnauthorized
	case status == http.StatusForbidden:
		kind = errs.KindForbidden
	case status == http.StatusNotFound:
		kind = errs.KindNotFound
	case status == http.StatusTooManyRequests:
		kind = errs.KindRateLimited
	case status >= 500:
		kind = errs.KindUnavailable
	default:
		kind = errs.KindInvalidArgument
	}
	return errs.Newf(kind, 0, "llm: upstream %d: %s", status, msg)
}
