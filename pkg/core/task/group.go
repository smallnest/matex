package task

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// Group collects a dynamic set of concurrent functions, with an optional
// limit on how many run at once:
//
//	var g task.Group
//	g.SetLimit(8)
//	for _, id := range ids {
//		g.Go(func(ctx context.Context) (err error) { return fetch(ctx, id); })
//	}
//	err := g.Wait()
//
// The first error cancels the context of the remaining functions; Wait
// returns all non-nil errors joined, so errors.Is finds any of them.
type Group struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	sem    chan struct{}

	once sync.Once
	wg   sync.WaitGroup
	mu   sync.Mutex
	errs []error
}

// SetLimit caps how many functions run at once; further functions wait for
// a slot in their own goroutine, so Go never blocks the caller. Call it
// before starting functions.
func (g *Group) SetLimit(n int) {
	if n > 0 {
		g.sem = make(chan struct{}, n)
	} else {
		g.sem = nil
	}
}

// WithContext binds the group to ctx: cancelling it cancels the context
// the functions receive, and Wait may still be called once the last
// function returns. Call it before starting functions.
func (g *Group) WithContext(ctx context.Context) *Group {
	base := ctx
	if base == nil {
		base = context.Background()
	}
	if g.cancel != nil {
		g.cancel(nil)
	}
	g.ctx, g.cancel = context.WithCancelCause(base)
	return g
}

// Go starts fn. A nil fn is a no-op.
func (g *Group) Go(fn Func) {
	if fn == nil {
		return
	}
	g.once.Do(g.init)
	g.wg.Go(func() {
		g.run(fn)
	})
}

// Wait waits for every function and returns their non-nil errors joined, or nil.
func (g *Group) Wait() error {
	g.once.Do(g.init)
	g.wg.Wait()
	g.mu.Lock()
	defer g.mu.Unlock()
	var err error
	if len(g.errs) > 0 {
		err = errors.Join(g.errs...)
	} else if g.ctx.Err() != nil {
		err = context.Cause(g.ctx)
	}
	if g.cancel != nil {
		g.cancel(nil)
	}
	return err
}

func (g *Group) init() {
	if g.ctx == nil {
		g.ctx, g.cancel = context.WithCancelCause(context.Background())
	}
}

func (g *Group) run(fn Func) {
	if g.sem != nil {
		if g.ctx.Err() != nil {
			return
		}
		select {
		case g.sem <- struct{}{}:
			defer func() { <-g.sem }()
			if g.ctx.Err() != nil {
				return
			}
		case <-g.ctx.Done():
			return
		}
	}
	if err := call(g.ctx, fn); err != nil {
		g.fail(err)
	}
}

func (g *Group) fail(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.errs) == 0 && g.cancel != nil {
		g.cancel(err)
	}
	g.errs = append(g.errs, err)
}

// Map calls fn for every item concurrently, with at most limit workers in
// flight (limit <= 0 means one per item), and returns the results in input
// order. A failure cancels the remaining work, and all non-nil errors are
// returned joined.
func Map[T, R any](ctx context.Context, items []T, limit int, fn func(ctx context.Context, item T) (R, error)) ([]R, error) {
	if len(items) == 0 {
		return []R{}, nil
	}
	if limit <= 0 || limit > len(items) {
		limit = len(items)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	out := make([]R, len(items))
	errs := make([]error, len(items))
	var next atomic.Int64
	var wg sync.WaitGroup
	for range limit {
		wg.Go(func() {
			for {
				if ctx.Err() != nil {
					return
				}
				i := int(next.Add(1) - 1)
				if i >= len(items) {
					return
				}
				item := items[i]
				v, err := callValue(ctx, func(ctx context.Context) (R, error) { return fn(ctx, item) })
				if err != nil {
					errs[i] = err
					cancel(err)
					return
				}
				out[i] = v
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	return out, nil
}

// Each is Map for side effects: it calls fn for every item and returns the
// joined errors after every call has finished.
func Each[T any](ctx context.Context, items []T, limit int, fn func(ctx context.Context, item T) error) error {
	_, err := Map(ctx, items, limit, func(ctx context.Context, item T) (struct{}, error) {
		return struct{}{}, fn(ctx, item)
	})
	return err
}
