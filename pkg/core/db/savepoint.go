package db

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
)

type txHandle interface {
	executor
	commit() error
	rollback() error
}

type poolTx struct {
	*sql.Tx
}

func (p poolTx) commit() error   { return p.Tx.Commit() }
func (p poolTx) rollback() error { return p.Tx.Rollback() }

type savepointTx struct {
	tx   txHandle
	name string
}

var savepointSeq atomic.Uint64

func beginSavepoint(ctx context.Context, parent txHandle) (*savepointTx, error) {
	name := fmt.Sprintf("sp_%d", savepointSeq.Add(1))
	if _, err := parent.ExecContext(ctx, "SAVEPOINT "+name); err != nil {
		return nil, err
	}
	return &savepointTx{tx: parent, name: name}, nil
}

func (s *savepointTx) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	return s.tx.ExecContext(ctx, q, args...)
}

func (s *savepointTx) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	return s.tx.QueryContext(ctx, q, args...)
}

func (s *savepointTx) QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row {
	return s.tx.QueryRowContext(ctx, q, args...)
}

func (s *savepointTx) commit() error {
	_, err := s.tx.ExecContext(context.Background(), "RELEASE SAVEPOINT "+s.name)
	return err
}

func (s *savepointTx) rollback() error {
	_, err := s.tx.ExecContext(context.Background(), "ROLLBACK TO SAVEPOINT "+s.name)
	if err != nil {
		return err
	}
	_, _ = s.tx.ExecContext(context.Background(), "RELEASE SAVEPOINT "+s.name)
	return nil
}
