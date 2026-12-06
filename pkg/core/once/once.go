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
	"sync/atomic"
)

type scopeKey struct{}

// scope holds the memoized results of one unit of work.
type scope struct {
	mu      sync.RWMutex
	entries map[any]*entry
}

type entry struct {
	done     atomic.Bool
	ch       chan struct{}
	value    any
	err      error
	panic    any
	canceled bool
}

// WithScope returns a context that memoizes once-wrapped calls. Install it
// once per unit of work; every context derived from it shares the memo.
func WithScope(ctx context.Context) context.Context {
	if _, ok := ctx.Value(scopeKey{}).(*scope); ok {
		return ctx
	}
	return context.WithValue(ctx, scopeKey{}, &scope{})
}

// HasScope reports whether ctx memoizes once-wrapped calls.
func HasScope(ctx context.Context) bool {
	_, ok := ctx.Value(scopeKey{}).(*scope)
	return ok
}

type id struct{ _ byte }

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

func (s *scope) get(k any) *entry {
	s.mu.RLock()
	e := s.entries[k]
	s.mu.RUnlock()
	return e
}

func (s *scope) deleteIfSame(k any, e *entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries[k] == e {
		delete(s.entries, k)
	}
}

func finishResult(e *entry) (any, error) {
	if e.panic != nil {
		panic(e.panic)
	}
	return e.value, e.err
}

// memo returns the scope's result for k, running fn once to produce it.
// Without a scope fn runs on every call.
func memo(ctx context.Context, k key, fn func(context.Context) (any, error)) (any, error) {
	s, ok := ctx.Value(scopeKey{}).(*scope)
	if !ok {
		return fn(ctx)
	}

	for {
		if e := s.get(k); e != nil && e.done.Load() {
			if e.canceled {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				// Concurrent cleanup in flight; spin past slow path to retry cleanly.
			} else {
				return finishResult(e)
			}
		}

		s.mu.Lock()
		e, exists := s.entries[k]
		if !exists {
			if s.entries == nil {
				s.entries = make(map[any]*entry)
			}
			e = &entry{ch: make(chan struct{})}
			s.entries[k] = e
		}
		s.mu.Unlock()

		if !exists {
			return runLeader(ctx, s, k, e, fn)
		}

		if e.done.Load() {
			if e.canceled {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				continue
			}
			return finishResult(e)
		}

		select {
		case <-e.ch:
			if e.canceled {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				continue
			}
			return finishResult(e)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func runLeader(ctx context.Context, s *scope, k key, e *entry, fn func(context.Context) (any, error)) (any, error) {
	completed := false
	defer func() {
		p := recover()
		if p != nil || !completed {
			if p != nil {
				e.panic = p
			} else {
				e.err = errors.New("once: caller terminated abnormally")
			}
			s.deleteIfSame(k, e)
			e.done.Store(true)
			close(e.ch)
			if p != nil {
				panic(p)
			}
		}
	}()

	e.value, e.err = fn(ctx)
	completed = true
	if ctx.Err() != nil && e.err != nil && (errors.Is(e.err, context.Canceled) || errors.Is(e.err, context.DeadlineExceeded)) {
		e.canceled = true
		s.deleteIfSame(k, e)
	}
	e.done.Store(true)
	close(e.ch)
	return e.value, e.err
}
