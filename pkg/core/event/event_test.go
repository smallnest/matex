package event

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
)

type OrderPlaced struct {
	OrderID int64
}

type OrderShipped struct {
	OrderID int64
}

type Auditable interface {
	AuditEntry() string
}

func (o OrderPlaced) AuditEntry() string { return "order.placed" }

func TestDispatchRunsListenersInOrder(t *testing.T) {
	bus := New()
	var mu sync.Mutex
	var order []string
	bus.On(func(context.Context, OrderPlaced) error {
		mu.Lock()
		order = append(order, "first")
		mu.Unlock()
		return nil
	})
	bus.On(func(context.Context, OrderPlaced) error {
		mu.Lock()
		order = append(order, "second")
		mu.Unlock()
		return nil
	})
	// A listener for another event is not called.
	bus.On(func(context.Context, OrderShipped) error { t.Error("OrderShipped listener ran"); return nil })

	if err := bus.Dispatch(context.Background(), OrderPlaced{OrderID: 1}); err != nil {
		t.Fatal(err)
	}
	if len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Fatalf("order = %v", order)
	}
}

func TestInterfaceListenerReceivesEveryImplementer(t *testing.T) {
	bus := New()
	var seen []string
	bus.On(func(_ context.Context, e Auditable) error {
		seen = append(seen, e.AuditEntry())
		return nil
	})

	if err := bus.Dispatch(context.Background(), OrderPlaced{}); err != nil {
		t.Fatal(err)
	}
	if err := bus.Dispatch(context.Background(), OrderShipped{}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || seen[0] != "order.placed" {
		t.Fatalf("seen = %v, want [order.placed]", seen)
	}
}

func TestFailureStopsTheRest(t *testing.T) {
	bus := New()
	boom := errors.New("boom")
	bus.On(func(context.Context, OrderPlaced) error { return boom })
	var ran atomic.Bool
	bus.On(func(context.Context, OrderPlaced) error { ran.Store(true); return nil })

	if err := bus.Dispatch(context.Background(), OrderPlaced{}); !errors.Is(err, boom) {
		t.Fatalf("Dispatch = %v, want %v", err, boom)
	}
	if ran.Load() {
		t.Fatal("a listener ran after the failing one")
	}
}

func TestPanicBecomesAnError(t *testing.T) {
	bus := New()
	bus.On(func(context.Context, OrderPlaced) error { panic("boom") })
	if err := bus.Dispatch(context.Background(), OrderPlaced{}); err == nil {
		t.Fatal("a panicking listener did not fail the dispatch")
	}
}

func TestAsyncListenerDoesNotBlockOrFail(t *testing.T) {
	bus := New()
	done := make(chan struct{})
	bus.On(func(context.Context, OrderPlaced) error {
		defer close(done)
		return errors.New("ignored")
	}, Async())

	start := time.Now()
	if err := bus.Dispatch(context.Background(), OrderPlaced{}); err != nil {
		t.Fatalf("an async listener failed the dispatch: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("Dispatch waited for an async listener")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("the async listener did not run")
	}
}

func TestCancelRemovesTheListener(t *testing.T) {
	bus := New()
	var calls atomic.Int32
	cancel := bus.On(func(context.Context, OrderPlaced) error { calls.Add(1); return nil })
	if !HasListeners[OrderPlaced](bus) {
		t.Fatal("HasListeners is false right after On")
	}
	cancel()
	if HasListeners[OrderPlaced](bus) {
		t.Fatal("HasListeners is true after cancel")
	}
	if err := bus.Dispatch(context.Background(), OrderPlaced{}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 0 {
		t.Fatal("a cancelled listener ran")
	}
}

func TestDispatchWithoutListenersIsFree(t *testing.T) {
	if err := New().Dispatch(context.Background(), OrderPlaced{}); err != nil {
		t.Fatal(err)
	}
}

func TestDefaultBus(t *testing.T) {
	Default.Reset()
	t.Cleanup(Default.Reset)
	var got int64
	OnDefault(func(_ context.Context, e OrderPlaced) error { got = e.OrderID; return nil })
	if err := DispatchDefault(context.Background(), OrderPlaced{OrderID: 9}); err != nil {
		t.Fatal(err)
	}
	if got != 9 {
		t.Fatalf("got %d", got)
	}
}

func openDB(t *testing.T) *db.DB {
	t.Helper()
	ctx := context.Background()
	d, err := db.Open(ctx, db.Config{Driver: db.SQLite, DSN: "file:" + filepath.Join(t.TempDir(), "event.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestDispatchInsideTxRunsAfterCommit(t *testing.T) {
	d := openDB(t)
	bus := New()
	seen := make(chan int64, 1)
	bus.On(func(ctx context.Context, e OrderPlaced) error {
		// The listener reads through the pool: the row must be committed.
		n, err := d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM orders`)
		if err == nil {
			seen <- n
		}
		return err
	})

	err := d.WithTx(context.Background(), func(ctx context.Context, tx *db.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO orders (id) VALUES (?)`, 1); err != nil {
			return err
		}
		return bus.Dispatch(ctx, OrderPlaced{OrderID: 1})
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-seen:
		if n != 1 {
			t.Fatalf("listener saw %d rows, want 1", n)
		}
	case <-time.After(time.Second):
		t.Fatal("the listener did not run after the commit")
	}
}

func TestDispatchInsideTxDroppedOnRollback(t *testing.T) {
	d := openDB(t)
	bus := New()
	var ran atomic.Bool
	bus.On(func(context.Context, OrderPlaced) error { ran.Store(true); return nil })
	boom := errors.New("boom")

	err := d.WithTx(context.Background(), func(ctx context.Context, tx *db.Tx) error {
		if err := bus.Dispatch(ctx, OrderPlaced{OrderID: 1}); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("WithTx = %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	if ran.Load() {
		t.Fatal("a listener ran for a rolled-back transaction")
	}
}

func TestDispatchViaInterfaceValueReachesConcreteListener(t *testing.T) {
	bus := New()
	var got int64
	bus.On(func(_ context.Context, e OrderPlaced) error {
		got = e.OrderID
		return nil
	})
	var ev Auditable = OrderPlaced{OrderID: 77}
	if err := bus.Dispatch(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	if got != 77 {
		t.Fatalf("concrete listener got %d, want 77", got)
	}
}

func TestDispatchNilAndTypedNilDoesNotPanic(t *testing.T) {
	bus := New()
	var called atomic.Bool
	bus.On(func(context.Context, Auditable) error { called.Store(true); return nil })
	bus.On(func(context.Context, *OrderPlaced) error { called.Store(true); return nil })

	if err := bus.Dispatch(context.Background(), (*OrderPlaced)(nil)); err != nil {
		t.Fatal(err)
	}
	var anyVal any
	if err := bus.Dispatch(context.Background(), anyVal); err != nil {
		t.Fatal(err)
	}
	if called.Load() {
		t.Fatal("nil/typed-nil event should not invoke listeners")
	}
}

func TestDispatchInsideTxMatchesAtCommitTime(t *testing.T) {
	d := openDB(t)
	bus := New()
	var ran atomic.Bool
	cancel := bus.On(func(context.Context, OrderPlaced) error { ran.Store(true); return nil })

	err := d.WithTx(context.Background(), func(ctx context.Context, _ *db.Tx) error {
		if err := bus.Dispatch(ctx, OrderPlaced{OrderID: 1}); err != nil {
			return err
		}
		cancel()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if ran.Load() {
		t.Fatal("listener cancelled before commit must not run")
	}
}

func BenchmarkDispatch(b *testing.B) {
	bus := New()
	bus.On(func(context.Context, OrderPlaced) error { return nil })
	ctx := context.Background()
	ev := OrderPlaced{OrderID: 1}
	b.ReportAllocs()
	for b.Loop() {
		if err := bus.Dispatch(ctx, ev); err != nil {
			b.Fatal(err)
		}
	}
}
