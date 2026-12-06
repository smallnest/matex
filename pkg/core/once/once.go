// Package once memoizes a call for the duration of one unit of work —
// an HTTP request, a job attempt, a command.
//
// Middleware and handlers often need the same lookup. Without memoization
// each of them queries; with a package-level variable the result is shared
// by every request, which is a stale-data bug. once keys the memo on the
// context, so the value lives exactly as long as the request:
//
//	var Team = once.Once(func(ctx context.Context) (*models.Team, error) {
//		return teams.ByID(ctx, tenant.From(ctx))
//	})
//
//	team, err := Team(ctx) // queried once per request
//
// The scope is installed by the caller: httpx installs one per request,
// and a worker or command does it with WithScope. Without a scope the
// wrapped function runs every time — nothing is cached and nothing fails,
// which keeps library code usable from a bare context.
//
// Concurrent callers of the same key wait for the first call instead of
// starting a second one. A function must not call itself (directly or
// through another once-wrapped function that calls back into it): the
// second call would wait for the first, which is waiting for the second.
// A panic is not cached — it is re-raised in every caller.
package once

import (
	"context"
	"errors"
	"sync"
)

type scopeKey struct{}

// scope holds the memoized results of one unit of work.
type scope struct {
	mu      sync.Mutex
	entries map[any]*entry
}

type entry struct {
	done  chan struct{}
	value any
	err   error
	panic any // set when fn panicked; every caller re-raises it
}

// WithScope returns a context that memoizes once-wrapped calls. Install it
// once per unit of work; every context derived from it shares the memo.
func WithScope(ctx context.Context) context.Context {
	if _, ok := ctx.Value(scopeKey{}).(*scope); ok {
		return ctx
	}
	return context.WithValue(ctx, scopeKey{}, &scope{entries: map[any]*entry{}})
}

// HasScope reports whether ctx memoizes once-wrapped calls.
func HasScope(ctx context.Context) bool {
	_, ok := ctx.Value(scopeKey{}).(*scope)
	return ok
}

// id names one wrapped function. It is never empty, so each new one has an
// address of its own.
type id struct{ _ byte }

// key identifies one wrapped function, optionally with the argument of an
// OnceFor call. The pointer makes every wrapped function distinct even
// when two of them share a type.
type key struct {
	fn *id
	k  any
}

// Once wraps fn so it runs at most once per scope. Later calls in the same
// scope return the first call's value and error without running fn.
func Once[T any](fn func(ctx context.Context) (T, error)) func(ctx context.Context) (T, error) {
	name := new(id)

	return func(ctx context.Context) (T, error) {
		v, err := memo(ctx, key{fn: name}, func(ctx context.Context) (any, error) {
			return fn(ctx)
		})
		if v == nil {
			var zero T
			return zero, err
		}
		typed, _ := v.(T)
		return typed, err
	}
}

// OnceFor wraps fn so it runs at most once per key in each scope.
func OnceFor[K comparable, T any](fn func(ctx context.Context, k K) (T, error)) func(ctx context.Context, key K) (T, error) {
	name := new(id)

	return func(ctx context.Context, k K) (T, error) {
		v, err := memo(ctx, key{fn: name, k: k}, func(ctx context.Context) (any, error) {
			return fn(ctx, k)
		})
		if v == nil {
			var zero T
			return zero, err
		}
		typed, _ := v.(T)
		return typed, err
	}
}

// memo returns the scope's result for k, running fn once to produce it.
// Without a scope fn runs on every call.
func memo(ctx context.Context, k key, fn func(context.Context) (any, error)) (value any, err error) {
	s, ok := ctx.Value(scopeKey{}).(*scope)
	if !ok {
		return fn(ctx)
	}

	s.mu.Lock()
	e, running := s.entries[k]
	if !running {
		e = &entry{done: make(chan struct{})}
		s.entries[k] = e
	}
	s.mu.Unlock()

	if running {
		select {
		case <-e.done:
			if e.panic != nil {
				panic(e.panic)
			}
			return e.value, e.err
		case <-ctx.Done():
			// The first caller may never finish (it may be waiting on us,
			// or on a context of its own); a caller that is itself done
			// stops waiting rather than blocking forever.
			return nil, ctx.Err()
		}
	}

	completed := false
	defer func() {
		p := recover()
		if p != nil || !completed {
			if p != nil {
				e.panic = p
			} else {
				e.err = errors.New("once: caller terminated abnormally")
			}
			s.mu.Lock()
			if s.entries[k] == e {
				delete(s.entries, k)
			}
			s.mu.Unlock()
			close(e.done)
			if p != nil {
				panic(p)
			}
		}
	}()

	e.value, e.err = fn(ctx)
	completed = true
	if ctx.Err() != nil && e.err != nil && (errors.Is(e.err, context.Canceled) || errors.Is(e.err, context.DeadlineExceeded)) {
		// Caller cancellation must not poison subsequent callers with live contexts.
		s.mu.Lock()
		if s.entries[k] == e {
			delete(s.entries, k)
		}
		s.mu.Unlock()
	}
	close(e.done)
	return e.value, e.err
}
