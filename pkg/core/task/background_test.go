package task

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
)

func TestBackgroundRunsDetached(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	Background(ctx, func(ctx context.Context) error {
		time.Sleep(20 * time.Millisecond)
		done <- ctx.Err()
		return nil
	})
	cancel() // the request ends; the background work must not be cut short

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("background context error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("background work did not run")
	}
}

func TestBackgroundRecoversPanic(t *testing.T) {
	done := make(chan struct{})
	Background(context.Background(), func(context.Context) error {
		defer close(done)
		panic("boom")
	})
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("panicking background work never returned")
	}
}

func TestBackgroundInsideTxWaitsForCommit(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(ctx, db.Config{Driver: db.SQLite, DSN: "file:" + filepath.Join(t.TempDir(), "bg.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}

	ran := make(chan int, 1)
	err = d.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO t (id) VALUES (1)`)
		if err != nil {
			return err
		}
		Background(ctx, func(ctx context.Context) error {
			// The row is visible to a pool query only after the commit.
			n, err := d.QueryScalar[int](ctx, `SELECT COUNT(*) FROM t`)
			if err == nil {
				ran <- n
			}
			return err
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-ran:
		if n != 1 {
			t.Fatalf("background saw %d rows, want 1", n)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("background work did not run after commit")
	}
}

func TestBackgroundInsideTxDroppedOnRollback(t *testing.T) {
	ctx := context.Background()
	d, err := db.Open(ctx, db.Config{Driver: db.SQLite, DSN: "file:" + filepath.Join(t.TempDir(), "bg.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })

	ran := make(chan struct{}, 1)
	boom := errors.New("boom")
	err = d.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		Background(ctx, func(context.Context) error { ran <- struct{}{}; return nil })
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("WithTx = %v", err)
	}
	select {
	case <-ran:
		t.Fatal("background work ran for a rolled-back transaction")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestDrainerWaits(t *testing.T) {
	var d Drainer
	var n atomic.Int32
	for range 5 {
		d.Go(context.Background(), func(context.Context) error {
			time.Sleep(10 * time.Millisecond)
			n.Add(1)
			return nil
		})
	}
	if err := d.WaitFor(time.Second); err != nil {
		t.Fatal(err)
	}
	if n.Load() != 5 {
		t.Fatalf("n = %d, want 5", n.Load())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	block := make(chan struct{})
	defer close(block)
	d.Go(context.Background(), func(context.Context) error { <-block; return nil })
	if err := d.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Wait = %v, want DeadlineExceeded", err)
	}
}

func TestDrainerConcurrentGoAndWait(t *testing.T) {
	var d Drainer
	var done atomic.Int32
	// Rapid cycles of Go overlapping with Wait must never panic on WaitGroup reuse.
	for range 20 {
		d.Go(context.Background(), func(context.Context) error {
			time.Sleep(time.Millisecond)
			done.Add(1)
			return nil
		})
		if err := d.WaitFor(time.Second); err != nil {
			t.Fatalf("WaitFor: %v", err)
		}
	}
	if done.Load() != 20 {
		t.Fatalf("done = %d, want 20", done.Load())
	}
}
