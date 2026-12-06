// Package task runs work concurrently and keeps each piece of work
// attached to the context it was started from.
//
// A handler that needs three independent lookups should not ask for them
// one after another:
//
//	var user, team User
//	var orders []Order
//	err := task.Run(ctx,
//		func(ctx context.Context) (err error) { user, err = users.ByID(ctx, id); return },
//		func(ctx context.Context) (err error) { team, err = teams.ByID(ctx, teamID); return },
//		func(ctx context.Context) (err error) { orders, err = orders.ByUser(ctx, id); return },
//	)
//
// The request then costs the slowest lookup instead of the sum. Every
// function receives the caller's context — trace, deadline, once scope,
// request values — so the database, cache and logs behave as they do in
// the handler.
//
// A panic inside a function is recovered and returned as an error (500
// when it reaches the HTTP layer) instead of killing the process, which is
// what a bare `go` statement does.
//
// Work that nobody waits for is Go: it starts now and is waited for by
// Wait at the end of the request, or by the server at shutdown.
package task

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"
)

// Func is one piece of concurrent work.
type Func func(ctx context.Context) error

// PanicError is the error a recovered panic becomes. The panic value is
// the message; the stack is kept for the log, not for the client.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string { return fmt.Sprintf("task: panic: %v", e.Value) }

// Run executes fns concurrently, waits for all of them and returns the
// first non-nil error. When one fails, the context given to the rest is
// cancelled with that error as the cause so they can stop early; Run still
// waits for every function to return, so after Run returns the results can
// be read without locks.
//
// Each function must write only its own variables. A function that ignores
// its context cannot be stopped, so Run waits for it like any other.
func Run(ctx context.Context, fns ...Func) error {
	if len(fns) == 0 {
		return nil
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
	)
	for _, fn := range fns {
		wg.Go(func() {
			if err := call(ctx, fn); err != nil {
				once.Do(func() {
					first = err
					cancel(err)
				})
			}
		})
	}
	wg.Wait()
	return first
}

// Both runs fn1 and fn2 concurrently and returns both values, or the first
// error. It is Run for the common two-lookup case:
//
//	user, team, err := task.Both(ctx, users.ByID, teams.ByID)
func Both[A, B any](ctx context.Context, fn1 func(context.Context) (A, error), fn2 func(context.Context) (B, error)) (A, B, error) {
	var (
		a   A
		b   B
		err error
	)
	err = Run(ctx,
		func(ctx context.Context) (e error) { a, e = callValue(ctx, fn1); return },
		func(ctx context.Context) (e error) { b, e = callValue(ctx, fn2); return },
	)
	return a, b, err
}

// First runs fns concurrently and returns the result of the first one that
// succeeds (or all errors joined if all fail), cancelling the rest: a race
// for a primary key held by two rows, or the fastest of several replicas.
func First[T any](ctx context.Context, fns ...func(context.Context) (T, error)) (T, error) {
	var zero T
	if len(fns) == 0 {
		return zero, errors.New("task: First requires at least one function")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type result struct {
		i   int
		v   T
		err error
	}
	results := make(chan result, len(fns))
	for i, fn := range fns {
		go func() {
			v, err := callValue(ctx, fn)
			results <- result{i, v, err}
		}()
	}
	errs := make([]error, len(fns))
	for range fns {
		select {
		case r := <-results:
			if r.err == nil {
				return r.v, nil
			}
			errs[r.i] = r.err
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}
	return zero, errors.Join(errs...)
}

// Timeout runs fn with a deadline and returns its error. When the deadline
// passes first, the returned error is context.DeadlineExceeded (wrapped
// with the name), never fn's own — a function that checks its context
// promptly costs nothing more than the deadline. If the parent context is
// cancelled first, that cancellation error is returned.
func Timeout(parent context.Context, d time.Duration, fn Func) error {
	ctx, cancel := context.WithTimeout(parent, d)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- call(ctx, fn) }()
	select {
	case err := <-done:
		if parent.Err() != nil && (err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return parent.Err()
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) && (err == nil || errors.Is(err, context.DeadlineExceeded)) {
			return fmt.Errorf("task: timed out after %s: %w", d, context.DeadlineExceeded)
		}
		return err
	case <-ctx.Done():
		if parent.Err() != nil {
			return parent.Err()
		}
		return fmt.Errorf("task: timed out after %s: %w", d, context.DeadlineExceeded)
	}
}

// Sleep waits for d or until ctx is done, whichever comes first. Unlike
// time.Sleep it returns as soon as the request is cancelled, so a worker
// does not hold a goroutine past its deadline.
func Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Task is work started by Go and collected by Wait.
type Task[T any] struct {
	done <-chan result[T]
	once sync.Once
	v    T
	err  error
}

type result[T any] struct {
	v   T
	err error
}

// Go starts fn now and returns a handle. Wait returns its result; a Task
// that is never waited for is still recovered from a panic, so it cannot
// take the process down.
func Go[T any](ctx context.Context, fn func(context.Context) (T, error)) *Task[T] {
	ch := make(chan result[T], 1)
	go func() {
		v, err := callValue(ctx, fn)
		ch <- result[T]{v, err}
	}()
	return &Task[T]{done: ch}
}

// Wait blocks until the task finishes and returns its result. Calling it
// twice returns the same result.
func (t *Task[T]) Wait() (T, error) {
	t.once.Do(func() {
		r := <-t.done
		t.v, t.err = r.v, r.err
	})
	return t.v, t.err
}

// call runs fn, turning a panic into a *PanicError.
func call(ctx context.Context, fn Func) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = &PanicError{Value: p, Stack: debug.Stack()}
		}
	}()
	return fn(ctx)
}

// callValue is call for a function that returns a value.
func callValue[T any](ctx context.Context, fn func(context.Context) (T, error)) (v T, err error) {
	defer func() {
		if p := recover(); p != nil {
			var zero T
			v = zero
			err = &PanicError{Value: p, Stack: debug.Stack()}
		}
	}()
	return fn(ctx)
}

// IsPanic reports whether err came from a recovered panic.
func IsPanic(err error) bool {
	var p *PanicError
	return errors.As(err, &p)
}
