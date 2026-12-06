package db

import (
	"context"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/obs"
)

// After-commit hooks.
//
// A side effect that belongs to a write — an event, a queued job, a
// background task — must not run before the transaction that produced it
// commits: a listener would read rows nobody else can see yet, and a
// rollback would leave the effect without its cause. Code inside
// WithTx registers the effect here instead of running it:
//
//	err := d.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
//		if _, err := tx.Exec(ctx, `INSERT INTO orders ...`); err != nil {
//			return err
//		}
//		return event.Dispatch(ctx, events.OrderPlaced{ID: id})
//	})
//
// Outside a transaction there is nothing to wait for, so fn runs right
// away and its error is returned. Inside one, fn is queued and AfterCommit
// returns nil; it runs when the outermost transaction commits and is
// dropped when it rolls back.
//
// A queued hook that fails cannot undo the commit, so its error (or panic)
// is logged and the remaining hooks still run. WithTx returns nil in that
// case — the data is durable, and a caller that retried would duplicate it.
type afterCommitKey struct{}

type commitHooks struct {
	mu  sync.Mutex
	fns []func(context.Context) error
}

func (h *commitHooks) add(fn func(context.Context) error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.fns = append(h.fns, fn)
}

func (h *commitHooks) appendAll(other *commitHooks) {
	other.mu.Lock()
	fns := slices.Clone(other.fns)
	other.mu.Unlock()
	if len(fns) == 0 {
		return
	}
	h.mu.Lock()
	h.fns = append(h.fns, fns...)
	h.mu.Unlock()
}

func (h *commitHooks) run(ctx context.Context) {
	h.mu.Lock()
	fns := slices.Clone(h.fns)
	h.mu.Unlock()
	for i, fn := range fns {
		runHook(ctx, i, fn)
	}
}

func runHook(ctx context.Context, i int, fn func(context.Context) error) {
	defer func() {
		if p := recover(); p != nil {
			obs.Error(ctx, "db after-commit hook panicked", "index", i, "panic", p, "stack", string(debug.Stack()))
		}
	}()
	if err := fn(ctx); err != nil {
		obs.Error(ctx, "db after-commit hook failed", "index", i, "err", err)
	}
}

// AfterCommit runs fn once the transaction on ctx commits, or right away
// when ctx is not inside one (returning fn's error). See the section
// comment above for the full contract.
func AfterCommit(ctx context.Context, fn func(context.Context) error) error {
	h, ok := ctx.Value(afterCommitKey{}).(*commitHooks)
	if !ok || h == nil {
		return fn(ctx)
	}
	h.add(fn)
	return nil
}

// InTx reports whether ctx is inside a WithTx transaction.
func InTx(ctx context.Context) bool {
	h, ok := ctx.Value(afterCommitKey{}).(*commitHooks)
	return ok && h != nil
}

// withTx runs fn in a transaction opened by opener and, on commit, runs or
// promotes the hooks it registered. When isSavepoint is true and ctx already
// holds an outer transaction's hook list, the savepoint collects its own hooks
// and merges them into the outer list only if the savepoint commits; an
// independent (*DB).WithTx always owns its own hook list and runs it on
// commit.
func withTx(ctx context.Context, opener txOpener, isSavepoint bool, driver Driver, slow time.Duration, fn func(ctx context.Context, tx *Tx) error) error {
	var outer *commitHooks
	if isSavepoint {
		outer, _ = ctx.Value(afterCommitKey{}).(*commitHooks)
	}
	h := &commitHooks{}
	txCtx := context.WithValue(ctx, afterCommitKey{}, h)

	raw, err := opener.openTx(ctx)
	if err != nil {
		return wrapErr(err)
	}
	tx := &Tx{tx: raw, driver: driver, slow: slow}
	committed := false
	defer func() {
		if !committed {
			_ = raw.Rollback()
		}
	}()
	if err := fn(txCtx, tx); err != nil {
		return err
	}
	if err := raw.Commit(); err != nil {
		return wrapErr(err)
	}
	committed = true
	if outer != nil {
		outer.appendAll(h)
		return nil
	}
	// The hooks outlive the caller's deadline: the request timeout is
	// sized for the handler, and a hook that queues a job at the last
	// moment must not be cut off half-way. Values (trace id, scope)
	// are kept. The hook list itself is cleared, so a hook that
	// registers another hook runs it immediately instead of adding it
	// to a list nobody drains.
	hookCtx := context.WithValue(context.WithoutCancel(ctx), afterCommitKey{}, (*commitHooks)(nil))
	h.run(hookCtx)
	return nil
}
