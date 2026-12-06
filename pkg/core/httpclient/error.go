package httpclient

import (
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

// Error is a failed call: a non-2xx status, or a request that never got a
// usable response.
type Error struct {
	Method    string
	URL       string
	Status    int
	Body      []byte
	Header    http.Header
	RequestID string
	Retryable bool

	cause      error
	retryAfter time.Duration
}

// HTTPStatus satisfies errs.HTTPStatusCoder.
func (e *Error) HTTPStatus() int { return e.Status }

// Unwrap exposes the underlying transport error.
func (e *Error) Unwrap() error { return e.cause }

// RetryAfter is the delay the server asked for in Retry-After, or 0.
func (e *Error) RetryAfter() time.Duration { return e.retryAfter }

// Error renders "METHOD URL: status: body" with UTF-8 rune-safe truncation.
func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString(e.Method)
	if e.URL != "" {
		b.WriteByte(' ')
		b.WriteString(e.URL)
	}
	if e.Status != 0 {
		fmt.Fprintf(&b, ": %d %s", e.Status, http.StatusText(e.Status))
	} else if e.cause != nil {
		b.WriteString(": ")
		b.WriteString(e.cause.Error())
	}
	if body := strings.TrimSpace(string(e.Body)); body != "" {
		b.WriteString(": ")
		b.WriteString(truncateUTF8(body, 256))
	}
	return b.String()
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
}
