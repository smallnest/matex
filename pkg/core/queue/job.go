package queue

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Job is a unit of background work. Its fields are the input: they are
// stored as JSON when the job is dispatched and decoded again before each
// attempt. Keep them serializable (exported, JSON-tagged when renamed).
//
//	type SendWelcomeMail struct {
//		UserID int64 `json:"user_id"`
//	}
//
//	func (j SendWelcomeMail) Handle(ctx context.Context) error {
//		// ctx carries the dispatch context (trace id), the attempt deadline
//		// and cancellation when the worker shuts down.
//		return mail.SendWelcome(ctx, j.UserID)
//	}
type Job interface {
	Handle(ctx context.Context) error
}

// Named gives a job a stable name. Without it, the job's type name —
// "queue_test.SendWelcomeMail" — names the stored row: that breaks on
// package move, but detects a type renamed in place.
type Named interface {
	JobName() string
}

// Optioner lets a job declare its own retry policy. The worker reads it
// from the value decoded out of the row, so the policy applies to jobs
// that are already queued, and one job type can vary it per field. A
// DispatchOption overrides it.
type Optioner interface {
	JobOptions() Options
}

// Failer receives the final error, once, when a job runs out of tries.
// Its error is logged and does not change the recorded failure.
type Failer interface {
	Failed(ctx context.Context, err error) error
}

const (
	// DefaultQueue is used when no queue name is set on the job or the
	// dispatch.
	DefaultQueue = "default"
	// DefaultTries matches Laravel: a job that fails is not retried
	// unless it asks for more.
	DefaultTries = 1
	// DefaultBackoff waits this long before a retry whose policy lists no
	// backoff.
	DefaultBackoff = 5 * time.Second
)

// Options is a job's retry and routing policy.
type Options struct {
	// Queue is the queue the job is pushed to.
	Queue string
	// Tries is the maximum attempts, including the first. Zero means
	// DefaultTries.
	Tries int
	// Backoff is the wait before retry N: Backoff[N-1] (a duration, or a
	// string such as "1m"); the last entry repeats. Empty means
	// DefaultBackoff. Negative entries retry immediately.
	Backoff []time.Duration
	// Timeout bounds one attempt. The job's ctx is cancelled when it
	// passes. Zero means no limit.
	Timeout time.Duration
	// MaxExceptions fails the job for good once this many attempts (the
	// first included) returned an error, even if tries remain. A panic
	// counts. Zero means tries alone decide. Untagged on purpose: the
	// dispatch path carries it as a DispatchOption.
	MaxExceptions int
}

// backoffFor returns the wait before attempt n+1 (n attempts are done).
func (o Options) backoffFor(n int) time.Duration {
	i := n - 1
	if i < 0 || len(o.Backoff) == 0 {
		return 0
	}
	if i >= len(o.Backoff) {
		i = len(o.Backoff) - 1
	}
	return o.Backoff[i]
}

// maxExceptionsReached reports whether attempt (1-based) has hit the
// MaxExceptions limit, i.e. the limit counts from the first attempt as
// OnTries does.
func (o Options) maxExceptionsReached(attempt int) bool {
	return o.MaxExceptions > 0 && attempt >= o.MaxExceptions
}

// TimeoutError is the cause of a job context that expired, so a job can
// tell queue.TimeoutErrorOf(ctx) from the worker shutting down.
type TimeoutError struct{ Timeout time.Duration }

func (e *TimeoutError) Error() string { return "queue: job timed out after " + e.Timeout.String() }

// TimeoutErrorOf reports whether ctx was cancelled by its attempt timeout
// and returns that timeout.
func TimeoutErrorOf(ctx context.Context) (*TimeoutError, bool) {
	var e *TimeoutError
	if errors.As(context.Cause(ctx), &e) {
		return e, true
	}
	return nil, false
}

// PanicError is a panic recovered from Handle, Failed or a batch hook.
// Stack is logged with the failure, not shown to the next attempt.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string { return fmt.Sprintf("queue: panic: %v", e.Value) }

// Unwrap lets errors.As reach a panicked error value.
func (e *PanicError) Unwrap() error {
	if err, ok := e.Value.(error); ok {
		return err
	}
	return nil
}
