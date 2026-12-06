package task

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/smallnest/matex/pkg/core/obs"
)

var afterCommitHook atomic.Pointer[func(context.Context, func(context.Context) error) error]

// RegisterAfterCommit installs a transaction after-commit deferrer
// (registered automatically by pkg/core/db on init).
func RegisterAfterCommit(fn func(context.Context, func(context.Context) error) error) {
	if fn == nil {
		afterCommitHook.Store(nil)
		return
	}
	afterCommitHook.Store(&fn)
}

// Background runs fn in a goroutine nobody waits for at the call site. It
// receives a context detached from the caller's cancellation — a response
// that has been written cannot be un-sent, so finishing the work is the only
// sensible outcome — but keeps the caller's values (trace id, once scope).
//
// Inside a transaction (db.WithTx) the work starts only after the
// transaction commits, and a rollback discards it.
//
// Background work lives in memory and is not retried: a crash loses it. Use
// a queued job for work that must survive the process. Drainer.Wait should
// run at shutdown (verticle wires that) so live work finishes before the
// infrastructure closes underneath it.
func Background(ctx context.Context, fn Func) {
	launch := func(c context.Context) error {
		MainDrainer.Go(context.WithoutCancel(c), fn)
		return nil
	}
	if h := afterCommitHook.Load(); h != nil {
		_ = (*h)(ctx, launch)
		return
	}
	_ = launch(ctx)
}

// Drainer tracks background work so shutdown can wait for it.
type Drainer struct {
	mu     sync.Mutex
	active int
	done   chan struct{}
	limit  chan struct{}
}

// MainDrainer is the process-wide tracker Background uses. verticle closes
// it at shutdown; SetLimit bounds how many background functions run at once.
var MainDrainer = &Drainer{}

// SetLimit caps concurrent background functions (n <= 0 clears the limit).
// Call it once at startup before starting work.
func (d *Drainer) SetLimit(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n > 0 {
		d.limit = make(chan struct{}, n)
	} else {
		d.limit = nil
	}
}

// Go starts fn as background work.
func (d *Drainer) Go(ctx context.Context, fn Func) {
	if fn == nil {
		return
	}
	d.mu.Lock()
	if d.active == 0 {
		d.done = make(chan struct{})
	}
	d.active++
	limit := d.limit
	done := d.done
	d.mu.Unlock()

	go func() {
		defer func() {
			d.mu.Lock()
			d.active--
			if d.active == 0 {
				close(done)
			}
			d.mu.Unlock()
		}()
		if limit != nil {
			select {
			case limit <- struct{}{}:
				defer func() { <-limit }()
			case <-ctx.Done():
				obs.Warn(ctx, "background task skipped: context done before it started")
				return
			}
		}
		if err := call(ctx, fn); err != nil {
			obs.Error(ctx, "background task failed", "err", err)
		}
	}()
}

// Wait waits until every started function returns or ctx is done. It
// returns ctx's error on timeout, and it is safe to call while work is
// still being started concurrently.
func (d *Drainer) Wait(ctx context.Context) error {
	d.mu.Lock()
	if d.active == 0 {
		d.mu.Unlock()
		return nil
	}
	ch := d.done
	d.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitFor is Wait with a timeout.
func (d *Drainer) WaitFor(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.Wait(ctx)
}
