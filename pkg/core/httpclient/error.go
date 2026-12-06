package httpclient

import (
	"fmt"
	"net/http"
	"strings"
	"time"
)

// Error is a failed call: a non-2xx status, or a request that never got a
// usable response. It always carries the method and URL so a log line or
// a wrapped error says where the failure came from.
type Error struct {
	// Method is the HTTP method.
	Method string
	// URL is the request URL with credentials redacted.
	URL string
	// Status is the HTTP status; 0 when no response arrived.
	Status int
	// Body is the (possibly truncated) response body.
	Body []byte
	// Header is the response header; nil when no response arrived.
	Header http.Header
	// RequestID is the X-Request-ID the server echoed.
	RequestID string
	// Retryable reports whether another attempt could help: 5xx, 429 and
	// transport errors are retryable; 4xx other than 429 are not.
	Retryable bool

	cause      error
	retryAfter time.Duration
}

// Error renders "METHOD URL: status: body" with the body cut short.
func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString(e.Method)
	if e.URL != "" {
		b.WriteString(" ")
		b.WriteString(e.URL)
	}
	if e.Status != 0 {
		fmt.Fprintf(&b, ": %d %s", e.Status, http.StatusText(e.Status))
	} else if e.cause != nil {
		b.WriteString(": ")
		b.WriteString(e.cause.Error())
	}
	if body := strings.TrimSpace(string(e.Body)); body != "" {
		if len(body) > 256 {
			body = body[:256] + "..."
		}
		b.WriteString(": ")
		b.WriteString(body)
	}
	return b.String()
}

// Unwrap exposes the transport error, so errors.Is(err, context.DeadlineExceeded)
// answers whether a timeout caused it.
func (e *Error) Unwrap() error { return e.cause }

// RetryAfter is the delay the server asked for in Retry-After, or 0.
func (e *Error) RetryAfter() time.Duration { return e.retryAfter }
