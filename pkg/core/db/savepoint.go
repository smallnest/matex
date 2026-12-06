package db

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"time"
)

const savepointCleanupTimeout = 5 * time.Second

// txOpener begins either a top-level pooled transaction or a nested savepoint.
type txOpener interface {
	openTx(ctx context.Context) (sqlTx, error)
}

// sqlTx is one level of transaction: a real transaction on a pooled
// connection, or a savepoint inside one.
type sqlTx interface {
	txOpener
	executor
	Commit() error
	Rollback() error
}

type poolOpener struct{ db *sql.DB }

func (p poolOpener) openTx(ctx context.Context) (sqlTx, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &poolTx{tx: tx}, nil
}

// poolTx is a transaction started on the pool.
type poolTx struct{ tx *sql.Tx }

func (t *poolTx) openTx(ctx context.Context) (sqlTx, error) { return savepoint(ctx, t.tx) }

func (t *poolTx) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	return t.tx.ExecContext(ctx, q, args...)
}

func (t *poolTx) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	return t.tx.QueryContext(ctx, q, args...)
}

func (t *poolTx) Commit() error   { return t.tx.Commit() }
func (t *poolTx) Rollback() error { return t.tx.Rollback() }

// savepointTx wraps an existing transaction in a savepoint. Release is the
// commit; rollback to the savepoint and then releasing it discards only
// this level's writes and leaves the outer transaction usable.
type savepointTx struct {
	tx  *sql.Tx
	ctx context.Context
	n   int
}

func (t *savepointTx) openTx(ctx context.Context) (sqlTx, error) { return savepoint(ctx, t.tx) }

func (t *savepointTx) name() string {
	if t.n == 0 {
		t.n = nextSavepoint()
	}
	return fmt.Sprintf("matex_sp_%d", t.n)
}

func (t *savepointTx) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	return t.tx.ExecContext(ctx, q, args...)
}

func (t *savepointTx) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	return t.tx.QueryContext(ctx, q, args...)
}

func (t *savepointTx) Commit() error {
	_, err := t.tx.ExecContext(t.ctx, "RELEASE SAVEPOINT "+t.name())
	return err
}

func (t *savepointTx) Rollback() error {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(t.ctx), savepointCleanupTimeout)
	defer cancel()
	name := t.name()
	if _, err := t.tx.ExecContext(rctx, "ROLLBACK TO SAVEPOINT "+name); err != nil {
		return err
	}
	_, err := t.tx.ExecContext(rctx, "RELEASE SAVEPOINT "+name)
	return err
}

func savepoint(ctx context.Context, tx *sql.Tx) (sqlTx, error) {
	sp := &savepointTx{tx: tx, ctx: ctx}
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+sp.name()); err != nil {
		return nil, err
	}
	return sp, nil
}

// savepointSeq names savepoints. The name only has to be unique among the
// savepoints open on one connection, but a process-wide counter is simpler
// than tracking names per connection, and the names never carry user input.
var savepointSeq atomic.Int64

func nextSavepoint() int { return int(savepointSeq.Add(1)) }
