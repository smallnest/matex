package db

import (
	"context"
	"errors"
	"sync"

	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/task"
)

func init() {
	task.RegisterAfterCommit(func(ctx context.Context, fn func(context.Context) error) error {
		return AfterCommit(ctx, fn)
	})
}

type afterCommitKey struct{}
type txContextKey struct{}

// Hook is called after the enclosing transaction commits cleanly.
type Hook func(ctx context.Context) error

type afterCommitHooks struct {
	mu   sync.Mutex
	list []Hook
}

// TxFrom returns the active *Tx stored in ctx by WithTx, if any.
func TxFrom(ctx context.Context) (*Tx, bool) {
	if ctx == nil {
		return nil, false
	}
	tx, ok := ctx.Value(txContextKey{}).(*Tx)
	return tx, ok && tx != nil
}

// InTx reports whether ctx is inside a WithTx transaction.
func InTx(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	h, ok := ctx.Value(afterCommitKey{}).(*afterCommitHooks)
	return ok && h != nil
}

// AfterCommit registers fn to run after the enclosing transaction commits.
// Outside a transaction it runs immediately and returns fn's error.
func AfterCommit(ctx context.Context, fn Hook) error {
	if ctx != nil {
		if h, ok := ctx.Value(afterCommitKey{}).(*afterCommitHooks); ok && h != nil {
			h.mu.Lock()
			h.list = append(h.list, fn)
			h.mu.Unlock()
			return nil
		}
	}
	return fn(ctx)
}

func withTx(ctx context.Context, tx *Tx, begin func() (txHandle, error), isSavepoint bool, fn func(context.Context, *Tx) error) (err error) {
	handle, err := begin()
	if err != nil {
		return wrapErr(err)
	}
	child := &Tx{
		tx:     handle,
		db:     tx.db,
		driver: tx.driver,
		slow:   tx.slow,
	}

	var parentHooks *afterCommitHooks
	if isSavepoint && ctx != nil {
		parentHooks, _ = ctx.Value(afterCommitKey{}).(*afterCommitHooks)
	}
	hooks := &afterCommitHooks{}
	txCtx := context.WithValue(ctx, afterCommitKey{}, hooks)
	txCtx = context.WithValue(txCtx, txContextKey{}, child)

	committed := false
	defer func() {
		if p := recover(); p != nil {
			if !committed {
				_ = handle.rollback()
			}
			panic(p)
		}
	}()

	if err = fn(txCtx, child); err != nil {
		_ = handle.rollback()
		return err
	}
	if err = handle.commit(); err != nil {
		return wrapErr(err)
	}
	committed = true

	hooks.mu.Lock()
	snapshot := hooks.list
	hooks.list = nil
	hooks.mu.Unlock()

	if isSavepoint {
		if parentHooks != nil && len(snapshot) > 0 {
			parentHooks.mu.Lock()
			parentHooks.list = append(parentHooks.list, snapshot...)
			parentHooks.mu.Unlock()
		}
		return nil
	}

	if len(snapshot) == 0 {
		return nil
	}

	// Hooks run outside the committed tx and caller deadline/cancel.
	hookCtx := context.WithoutCancel(ctx)
	hookCtx = context.WithValue(hookCtx, afterCommitKey{}, (*afterCommitHooks)(nil))
	hookCtx = context.WithValue(hookCtx, txContextKey{}, (*Tx)(nil))

	for i := 0; i < len(snapshot); i++ {
		runAfterCommitHook(hookCtx, snapshot[i])
	}
	return nil
}

func runAfterCommitHook(ctx context.Context, fn Hook) {
	defer func() {
		if p := recover(); p != nil {
			obs.Error(ctx, "after-commit hook panicked", "panic", p)
		}
	}()
	if err := fn(ctx); err != nil && !errors.Is(err, context.Canceled) {
		obs.Error(ctx, "after-commit hook failed", "err", err)
	}
}
