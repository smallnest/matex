package errs

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestStatusMapping(t *testing.T) {
	cases := []struct {
		err    error
		status int
		code   int
	}{
		{NotFound(40401, "user %d not found", 1), 404, 40401},
		{Invalid(40002, "bad input"), 400, 40002},
		{Unauthorized(40100, "no token"), 401, 40100},
		{Timeout(50400, "timeout"), 504, 50400},
		{New(KindInternal, 0, "boom"), 500, 50000}, // code 0 → status*100
		{errors.New("plain"), 500, 50000},          // non-matex → internal
	}
	for _, c := range cases {
		status, code, _ := Status(c.err)
		if status != c.status || code != c.code {
			t.Errorf("Status(%v) = (%d,%d), want (%d,%d)", c.err, status, code, c.status, c.code)
		}
	}
}

func TestUnwrapAndIs(t *testing.T) {
	cause := errors.New("pg: timeout")
	wrapped := Wrap(KindInternal, 50001, cause, "save failed")
	if !errors.Is(wrapped, cause) {
		t.Fatal("errors.Is should traverse the cause")
	}
	// survives a %w re-wrap
	outer := fmt.Errorf("outer: %w", wrapped)
	if !errors.Is(outer, cause) {
		t.Fatal("errors.Is should traverse through fmt wrapping")
	}
	if KindOf(outer) != KindInternal {
		t.Fatalf("KindOf: %v", KindOf(outer))
	}
}

func TestErrorString(t *testing.T) {
	e := Newf(KindNotFound, 40400, "missing %s", "key")
	if e.Error() != "missing key" {
		t.Fatalf("Error(): %q", e.Error())
	}
	w := Wrap(KindInternal, 50000, errors.New("x"), "boom")
	if w.Error() != "boom: x" {
		t.Fatalf("Error(): %q", w.Error())
	}
}

// A handler that returns ctx.Err() must not be reported as an internal
// failure: cancellation and deadline are distinct outcomes.
func TestBareContextErrorsKeepTheirMeaning(t *testing.T) {
	status, code, _ := Status(context.DeadlineExceeded)
	if status != 504 || code != 50400 || KindOf(context.DeadlineExceeded) != KindTimeout {
		t.Fatalf("deadline: %d %d %v", status, code, KindOf(context.DeadlineExceeded))
	}
	status, code, _ = Status(fmt.Errorf("load user: %w", context.Canceled))
	if status != 503 || code != 50300 || KindOf(context.Canceled) != KindUnavailable {
		t.Fatalf("canceled: %d %d %v", status, code, KindOf(context.Canceled))
	}
	if status, _, _ := Status(errors.New("boom")); status != 500 {
		t.Fatalf("plain error status = %d, want 500", status)
	}
}

func TestUnprocessable(t *testing.T) {
	fields := map[string][]string{"a": {"x"}}
	e := WithDetails(Unprocessable(42200, "bad"), fields)
	status, code, msg := Status(e)
	if status != 422 || code != 42200 || msg != "bad" {
		t.Fatalf("Status = %d %d %q", status, code, msg)
	}
	got, ok := DetailsOf(e)
	if !ok {
		t.Fatal("DetailsOf returned false")
	}
	if m, ok := got.(map[string][]string); !ok || len(m["a"]) != 1 || m["a"][0] != "x" {
		t.Fatalf("DetailsOf = %#v", got)
	}
	wrapped := fmt.Errorf("wrap: %w", e)
	if _, ok := DetailsOf(wrapped); !ok {
		t.Fatal("DetailsOf missed wrapped error details")
	}
	if _, ok := DetailsOf(errors.New("plain")); ok {
		t.Fatal("DetailsOf returned true for plain error")
	}
	if WithDetails(nil, fields) != nil {
		t.Fatal("WithDetails(nil, ...) did not return nil")
	}
}

type fakeHTTPError int

func (f fakeHTTPError) Error() string   { return fmt.Sprintf("http %d", f) }
func (f fakeHTTPError) HTTPStatus() int { return int(f) }

func TestWithDetailsClonesAndClassificationHelpers(t *testing.T) {
	sentinel := NotFound(40401, "missing")
	with := WithDetails(sentinel, "x")
	if sentinel.Details != nil || with == sentinel {
		t.Fatal("WithDetails mutated original sentinel Error")
	}
	if IsServerError(fakeHTTPError(404)) || !IsServerError(fakeHTTPError(502)) {
		t.Fatal("IsServerError misclassified HTTPStatusCoder")
	}
	if IsRetryable(NotFound(40400, "x")) || IsRetryable(fakeHTTPError(400)) {
		t.Fatal("4xx client errors should not be retryable")
	}
	if !IsRetryable(RateLimited(42900, "slow")) || !IsRetryable(fakeHTTPError(503)) || !IsRetryable(errors.New("eof")) {
		t.Fatal("expected transient/5xx/429 errors to be retryable")
	}
}
