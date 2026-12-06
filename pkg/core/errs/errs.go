// Package errs defines the error model of matex.
//
// Every error carries a Kind (mapped to an HTTP status), a business Code
// and a human readable message. The HTTP layer renders them uniformly as
// {"code":<code>,"msg":"<msg>"} with the matching status code.
//
// Recommended code scheme: <http-status>*100 + sub, e.g. 40401 for a
// "user not found" NotFound error. Codes are per-service constants.
package errs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
)

// Kind classifies an error and determines its HTTP status.
type Kind int

const (
	KindInvalidArgument Kind = iota + 1 // 400
	KindUnauthorized                    // 401
	KindForbidden                       // 403
	KindNotFound                        // 404
	KindConflict                        // 409
	KindRateLimited                     // 429
	KindInternal                        // 500
	KindUnavailable                     // 503
	KindTimeout                         // 504
	// KindUnprocessable is 422: the request was understood but its content
	// failed validation. It is last so the values above never shift.
	KindUnprocessable // 422
)

// HTTPStatus maps the kind to its HTTP status code.
func (k Kind) HTTPStatus() int {
	switch k {
	case KindInvalidArgument:
		return 400
	case KindUnauthorized:
		return 401
	case KindForbidden:
		return 403
	case KindNotFound:
		return 404
	case KindConflict:
		return 409
	case KindRateLimited:
		return 429
	case KindInternal:
		return 500
	case KindUnavailable:
		return 503
	case KindTimeout:
		return 504
	case KindUnprocessable:
		return 422
	}
	return 500
}

// Error is the matex error type.
type Error struct {
	Kind  Kind
	Code  int
	Msg   string
	Cause error
	// Details is optional structured context for the client — the fields
	// that failed validation, for instance. The HTTP layer renders it as
	// the envelope's "data"; nil leaves "data" null.
	Details any
}

func (e *Error) Error() string {
	if e.Cause != nil {
		return e.Msg + ": " + e.Cause.Error()
	}
	return e.Msg
}

func (e *Error) Unwrap() error { return e.Cause }

// New creates an Error.
func New(kind Kind, code int, msg string) *Error {
	return &Error{Kind: kind, Code: code, Msg: msg}
}

// Newf creates an Error with a formatted message.
func Newf(kind Kind, code int, format string, a ...any) *Error {
	return &Error{Kind: kind, Code: code, Msg: fmt.Sprintf(format, a...)}
}

// Wrap creates an Error wrapping cause.
func Wrap(kind Kind, code int, cause error, msg string) *Error {
	return &Error{Kind: kind, Code: code, Msg: msg, Cause: cause}
}

// WithDetails returns a shallow clone of e with details attached, leaving e
// untouched so shared sentinel errors are never mutated. Details are shown to
// the client, so they must not carry anything the message would not.
func WithDetails(e *Error, details any) *Error {
	if e == nil {
		return nil
	}
	clone := *e
	clone.Details = details
	return &clone
}

// HTTPStatusCoder is implemented by non-*errs.Error types (such as downstream
// HTTP client errors) that expose an HTTP status code for classification.
type HTTPStatusCoder interface {
	error
	HTTPStatus() int
}

// Status extracts (httpStatus, code, msg) from err. Non-matex errors do not
// leak raw upstream error messages.
func Status(err error) (httpStatus, code int, msg string) {
	if e, ok := errors.AsType[*Error](err); ok {
		c := e.Code
		if c == 0 {
			c = e.Kind.HTTPStatus() * 100
		}
		return e.Kind.HTTPStatus(), c, e.Msg
	}
	if hs, ok := errors.AsType[HTTPStatusCoder](err); ok {
		s := hs.HTTPStatus()
		if s <= 0 {
			s = 500
		}
		m := http.StatusText(s)
		if m == "" {
			m = "upstream error"
		}
		return s, s * 100, m
	}
	// A bare context error keeps its meaning instead of turning into a
	// generic 500: callers that return ctx.Err() get a truthful status.
	if errors.Is(err, context.DeadlineExceeded) {
		return KindTimeout.HTTPStatus(), KindTimeout.HTTPStatus() * 100, "request timeout"
	}
	if errors.Is(err, context.Canceled) {
		return KindUnavailable.HTTPStatus(), KindUnavailable.HTTPStatus() * 100, "request canceled"
	}
	return 500, 50000, "internal error"
}

// IsServerError reports whether err represents a server-side (5xx) failure.
func IsServerError(err error) bool {
	if err == nil {
		return false
	}
	status, _, _ := Status(err)
	return status >= 500
}

// IsRetryable reports whether err is transient and safe to retry by default:
// context cancellation/deadline errors, explicit IsRetryable() == false, and
// 4xx client errors (other than 408 and 429) are not retried.
func IsRetryable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if rc, ok := errors.AsType[interface {
		error
		IsRetryable() bool
	}](err); ok {
		return rc.IsRetryable()
	}
	if e, ok := errors.AsType[*Error](err); ok {
		switch e.Kind {
		case KindInternal, KindUnavailable, KindTimeout, KindRateLimited:
			return true
		default:
			return false
		}
	}
	if hs, ok := errors.AsType[HTTPStatusCoder](err); ok {
		s := hs.HTTPStatus()
		return s == 0 || s == 408 || s == 429 || s >= 500
	}
	return true
}

// KindOf returns the Kind of err (KindInternal for non-matex errors,
// KindTimeout/KindUnavailable for a bare context error).
func KindOf(err error) Kind {
	if e, ok := errors.AsType[*Error](err); ok {
		return e.Kind
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return KindTimeout
	}
	if errors.Is(err, context.Canceled) {
		return KindUnavailable
	}
	return KindInternal
}

// Shorthand constructors. Code 0 falls back to http-status*100.

func Invalid(code int, format string, a ...any) *Error {
	return Newf(KindInvalidArgument, code, format, a...)
}

func Unauthorized(code int, format string, a ...any) *Error {
	return Newf(KindUnauthorized, code, format, a...)
}

func Forbidden(code int, format string, a ...any) *Error {
	return Newf(KindForbidden, code, format, a...)
}

func NotFound(code int, format string, a ...any) *Error {
	return Newf(KindNotFound, code, format, a...)
}

func Conflict(code int, format string, a ...any) *Error {
	return Newf(KindConflict, code, format, a...)
}

func RateLimited(code int, format string, a ...any) *Error {
	return Newf(KindRateLimited, code, format, a...)
}

func Internal(code int, format string, a ...any) *Error {
	return Newf(KindInternal, code, format, a...)
}

func InternalWrap(code int, cause error, format string, a ...any) *Error {
	return Wrap(KindInternal, code, cause, fmt.Sprintf(format, a...))
}

func Unavailable(code int, format string, a ...any) *Error {
	return Newf(KindUnavailable, code, format, a...)
}

func Timeout(code int, format string, a ...any) *Error {
	return Newf(KindTimeout, code, format, a...)
}

// Unprocessable is 422: the content was well-formed but failed validation.
func Unprocessable(code int, format string, a ...any) *Error {
	return Newf(KindUnprocessable, code, format, a...)
}

// DetailsOf returns the details attached to err, if any.
func DetailsOf(err error) (any, bool) {
	if e, ok := errors.AsType[*Error](err); ok && e.Details != nil {
		return e.Details, true
	}
	return nil, false
}
