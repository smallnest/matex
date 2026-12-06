package db

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// openHooksDB returns a file-backed SQLite pool with one table, t(id, v).
func openHooksDB(t *testing.T) *DB {
	t.Helper()
	ctx := context.Background()
	d, err := Open(ctx, Config{Driver: SQLite, DSN: "file:" + filepath.Join(t.TempDir(), "hooks.db")})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v VARCHAR(32) NOT NULL)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	return d
}

func countRows(t *testing.T, ctx context.Context, d *DB) int {
	t.Helper()
	n, err := d.QueryScalar[int](ctx, `SELECT COUNT(*) FROM t`)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func TestAfterCommitOutsideTxRunsImmediately(t *testing.T) {
	want := errors.New("hook failed")

	if InTx(context.Background()) {
		t.Fatal("InTx is true outside a transaction")
	}
	if err := AfterCommit(context.Background(), func(context.Context) error { return want }); !errors.Is(err, want) {
		t.Fatalf("AfterCommit = %v, want the hook's error %v", err, want)
	}
	if err := AfterCommit(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("AfterCommit = %v, want nil", err)
	}
}

func TestAfterCommitRunsAfterCommit(t *testing.T) {
	d := openHooksDB(t)
	ctx := context.Background()

	var order []string
	var seen int
	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		if !InTx(ctx) {
			t.Error("InTx is false inside a transaction")
		}
		if _, err := tx.Exec(ctx, `INSERT INTO t (v) VALUES (?)`, "a"); err != nil {
			return err
		}
		// Registered while the row is still invisible to the pool.
		return AfterCommit(ctx, func(ctx context.Context) error {
			order = append(order, "first")
			seen = countRows(t, ctx, d)
			return AfterCommit(ctx, func(context.Context) error {
				order = append(order, "second")
				return nil
			})
		})
	})
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}
	if seen != 1 {
		t.Fatalf("hook saw %d rows, want 1 (committed)", seen)
	}
	if len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Fatalf("hook order = %v, want [first second]", order)
	}
	if n := countRows(t, ctx, d); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

func TestAfterCommitDroppedOnRollback(t *testing.T) {
	d := openHooksDB(t)
	ctx := context.Background()
	boom := errors.New("business rule")

	ran := false
	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO t (v) VALUES (?)`, "a"); err != nil {
			return err
		}
		if err := AfterCommit(ctx, func(context.Context) error { ran = true; return nil }); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("WithTx = %v, want %v", err, boom)
	}
	if ran {
		t.Fatal("a hook ran for a rolled-back transaction")
	}
	if n := countRows(t, ctx, d); n != 0 {
		t.Fatalf("rows = %d, want 0", n)
	}
}

func TestAfterCommitDroppedOnPanic(t *testing.T) {
	d := openHooksDB(t)

	ran := false
	func() {
		defer func() {
			if p := recover(); p == nil {
				t.Fatal("the panic did not reach the caller")
			}
		}()
		_ = d.WithTx(context.Background(), func(ctx context.Context, tx *Tx) error {
			if err := AfterCommit(ctx, func(context.Context) error { ran = true; return nil }); err != nil {
				return err
			}
			panic("boom")
		})
	}()
	if ran {
		t.Fatal("a hook ran for a transaction that panicked")
	}
}

func TestAfterCommitHookFailureDoesNotFailTheTx(t *testing.T) {
	d := openHooksDB(t)
	ctx := context.Background()

	var order []string
	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO t (v) VALUES (?)`, "a"); err != nil {
			return err
		}
		if err := AfterCommit(ctx, func(context.Context) error { order = append(order, "fails"); return errors.New("hook failed") }); err != nil {
			return err
		}
		if err := AfterCommit(ctx, func(context.Context) error { order = append(order, "panics"); panic("hook panic") }); err != nil {
			return err
		}
		// A failing or panicking hook must not stop the ones after it.
		return AfterCommit(ctx, func(context.Context) error { order = append(order, "last"); return nil })
	})
	if err != nil {
		t.Fatalf("WithTx = %v, want nil (the commit succeeded)", err)
	}
	if len(order) != 3 || order[0] != "fails" || order[1] != "panics" || order[2] != "last" {
		t.Fatalf("hooks run = %v, want [fails panics last]", order)
	}
	if n := countRows(t, ctx, d); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

func TestAfterCommitHookOutlivesTheCallerContext(t *testing.T) {
	d := openHooksDB(t)
	caller, cancel := context.WithCancel(context.Background())

	var hookErr error
	err := d.WithTx(caller, func(ctx context.Context, tx *Tx) error {
		return AfterCommit(ctx, func(ctx context.Context) error {
			cancel() // the request goes away while the hooks run
			hookErr = ctx.Err()
			return nil
		})
	})
	cancel()
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}
	if hookErr != nil {
		t.Fatalf("hook context error = %v, want nil (hooks are detached from the caller)", hookErr)
	}
}

func TestAfterCommitNestedTxBelongsToTheOutermost(t *testing.T) {
	d := openHooksDB(t)
	ctx := context.Background()

	var order []string
	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		if err := AfterCommit(ctx, func(context.Context) error { order = append(order, "outer"); return nil }); err != nil {
			return err
		}
		// Nested on the same *Tx: d.WithTx here would take a second pool
		// connection, and SQLite's single writer would wait on the first
		// transaction forever.
		return tx.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO t (v) VALUES (?)`, "inner"); err != nil {
				return err
			}
			return AfterCommit(ctx, func(context.Context) error { order = append(order, "inner"); return nil })
		})
	})
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}
	if len(order) != 2 || order[0] != "outer" || order[1] != "inner" {
		t.Fatalf("hook order = %v, want [outer inner] after the outer commit", order)
	}
}

func TestAfterCommitHookMayWriteInATx(t *testing.T) {
	d := openHooksDB(t)
	ctx := context.Background()
	var nestedHookRan bool
	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		return AfterCommit(ctx, func(ctx context.Context) error {
			// The hook context carries a typed nil hook list; a write and its
			// own AfterCommit hook inside it must both run.
			return d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
				if _, err := tx.Exec(ctx, `INSERT INTO t (v) VALUES (?)`, "hook"); err != nil {
					return err
				}
				return AfterCommit(ctx, func(context.Context) error {
					nestedHookRan = true
					return nil
				})
			})
		})
	})
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}
	if !nestedHookRan {
		t.Fatal("AfterCommit hook inside a hook's WithTx was dropped")
	}
	got, err := QueryScalar[int64](ctx, d, `SELECT COUNT(*) FROM t WHERE v = ?`, "hook")
	if err != nil || got != 1 {
		t.Fatalf("rows written by the hook = %d, %v; want 1", got, err)
	}
}

func TestAfterCommitIndependentDBTxOwnsItsHooks(t *testing.T) {
	d1 := openHooksDB(t)
	d2 := openHooksDB(t)
	ctx := context.Background()
	var d2HookRan bool
	boom := errors.New("outer rollback")
	err := d1.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		if err := d2.WithTx(ctx, func(ctx context.Context, tx2 *Tx) error {
			return AfterCommit(ctx, func(context.Context) error {
				d2HookRan = true
				return nil
			})
		}); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("outer WithTx = %v, want %v", err, boom)
	}
	if !d2HookRan {
		t.Fatal("independent DB.WithTx hook did not run when inner DB committed")
	}
}

func TestAfterCommitNestedRollbackDropsOnlyItsOwnHooks(t *testing.T) {
	d := openHooksDB(t)
	ctx := context.Background()
	boom := errors.New("inner failed")

	var order []string
	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		if err := AfterCommit(ctx, func(context.Context) error { order = append(order, "outer"); return nil }); err != nil {
			return err
		}
		if err := tx.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
			if err := AfterCommit(ctx, func(context.Context) error { order = append(order, "inner"); return nil }); err != nil {
				return err
			}
			return boom
		}); !errors.Is(err, boom) {
			t.Fatalf("inner WithTx = %v, want %v", err, boom)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}
	if len(order) != 1 || order[0] != "outer" {
		t.Fatalf("hooks run = %v, want [outer] only", order)
	}
}

func TestAfterCommitHooksRegisteredConcurrently(t *testing.T) {
	d := openHooksDB(t)
	ctx := context.Background()

	const hooks = 20
	var done int
	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		finished := make(chan struct{}, hooks)
		for range hooks {
			go func() {
				defer func() { finished <- struct{}{} }()
				_ = AfterCommit(ctx, func(context.Context) error { done++; return nil })
			}()
		}
		for range hooks {
			<-finished
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}
	if done != hooks {
		t.Fatalf("hooks run = %d, want %d", done, hooks)
	}
}

func TestAfterCommitHookSeesNoDeadlineFromTheCaller(t *testing.T) {
	d := openHooksDB(t)
	caller, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	var hasDeadline bool
	err := d.WithTx(caller, func(ctx context.Context, tx *Tx) error {
		return AfterCommit(ctx, func(ctx context.Context) error {
			_, hasDeadline = ctx.Deadline()
			return nil
		})
	})
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}
	if hasDeadline {
		t.Fatal("the hook inherited the caller's deadline")
	}
}

func TestSavepointNestedTxRollsBackOnlyItsOwnWrites(t *testing.T) {
	d := openHooksDB(t)
	ctx := context.Background()
	boom := errors.New("inner failed")

	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO t (v) VALUES (?)`, "outer"); err != nil {
			return err
		}
		inner := tx.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO t (v) VALUES (?)`, "inner"); err != nil {
				return err
			}
			return boom
		})
		if !errors.Is(inner, boom) {
			t.Fatalf("inner WithTx = %v, want %v", inner, boom)
		}
		// The outer transaction is still usable after the inner rollback.
		_, err := tx.Exec(ctx, `INSERT INTO t (v) VALUES (?)`, "after")
		return err
	})
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}

	rows, err := d.QueryAll[struct{ V string }](ctx, `SELECT v FROM t ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range rows {
		got = append(got, r.V)
	}
	if len(got) != 2 || got[0] != "outer" || got[1] != "after" {
		t.Fatalf("rows = %v, want [outer after]", got)
	}
}

func TestSavepointNestedTxCommit(t *testing.T) {
	d := openHooksDB(t)
	ctx := context.Background()

	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		return tx.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
			return tx.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
				_, err := tx.Exec(ctx, `INSERT INTO t (v) VALUES (?)`, "deep")
				return err
			})
		})
	})
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}
	if n := countRows(t, ctx, d); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

func TestSavepointNestedTxAddsNoContextKey(t *testing.T) {
	d := openHooksDB(t)
	ctx := context.Background()

	var outer bool
	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		outer = InTx(ctx)
		return tx.WithTx(ctx, func(ctx context.Context, tx *Tx) error { return nil })
	})
	if err != nil {
		t.Fatal(err)
	}
	if !outer {
		t.Fatal("InTx is false inside the outer transaction")
	}
}
