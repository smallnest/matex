package once

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOnceMemoizesPerScope(t *testing.T) {
	var calls atomic.Int32
	load := Once(func(context.Context) (int, error) {
		calls.Add(1)
		return 42, nil
	})

	ctx := WithScope(context.Background())
	for range 3 {
		got, err := load(ctx)
		if err != nil || got != 42 {
			t.Fatalf("load = (%d, %v), want (42, nil)", got, err)
		}
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("fn ran %d times in one scope, want 1", n)
	}

	// A second scope — the next request — loads again.
	if _, err := load(WithScope(context.Background())); err != nil {
		t.Fatal(err)
	}
	if n := calls.Load(); n != 2 {
		t.Fatalf("fn ran %d times across two scopes, want 2", n)
	}
}

func TestOnceWithoutScopeRunsEveryTime(t *testing.T) {
	var calls atomic.Int32
	load := Once(func(context.Context) (int, error) {
		calls.Add(1)
		return 1, nil
	})

	for range 3 {
		if _, err := load(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if n := calls.Load(); n != 3 {
		t.Fatalf("fn ran %d times without a scope, want 3", n)
	}
	if HasScope(context.Background()) {
		t.Fatal("a bare context reports a scope")
	}
}

func TestOnceCachesErrors(t *testing.T) {
	want := errors.New("boom")
	var calls atomic.Int32
	load := Once(func(context.Context) (int, error) {
		calls.Add(1)
		return 0, want
	})

	ctx := WithScope(context.Background())
	for range 2 {
		if _, err := load(ctx); !errors.Is(err, want) {
			t.Fatalf("err = %v, want %v", err, want)
		}
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("fn ran %d times, want 1", n)
	}
}

func TestOnceForKeysIndependently(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]int{}
	find := OnceFor(func(_ context.Context, id string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		seen[id]++
		return "user-" + id, nil
	})

	ctx := WithScope(context.Background())
	for _, id := range []string{"1", "2", "1"} {
		got, err := find(ctx, id)
		if err != nil || got != "user-"+id {
			t.Fatalf("find(%q) = (%q, %v)", id, got, err)
		}
	}
	if seen["1"] != 1 || seen["2"] != 1 {
		t.Fatalf("calls per key = %v, want one each", seen)
	}
}

func TestOnceSeparatesFunctionsOfTheSameType(t *testing.T) {
	var calls atomic.Int32
	mk := func() func(context.Context) (int, error) {
		return Once(func(context.Context) (int, error) {
			calls.Add(1)
			return 1, nil
		})
	}
	first, second := mk(), mk()

	ctx := WithScope(context.Background())
	if _, err := first(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := second(ctx); err != nil {
		t.Fatal(err)
	}
	if n := calls.Load(); n != 2 {
		t.Fatalf("fn ran %d times, want 2 (two distinct wrapped functions)", n)
	}
}

func TestOnceConcurrentCallersShareOneRun(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	load := Once(func(context.Context) (int, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return 7, nil
	})

	ctx := WithScope(context.Background())
	const callers = 8
	results := make(chan int, callers)
	var wg sync.WaitGroup
	for range callers {
		wg.Go(func() {
			got, err := load(ctx)
			if err != nil {
				t.Errorf("load: %v", err)
			}
			results <- got
		})
	}
	<-started
	close(release)
	wg.Wait()
	close(results)

	for got := range results {
		if got != 7 {
			t.Fatalf("got %d, want 7", got)
		}
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("fn ran %d times, want 1", n)
	}
}

func TestOncePanicIsNotCached(t *testing.T) {
	var calls atomic.Int32
	load := Once(func(context.Context) (int, error) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		return 5, nil
	})

	ctx := WithScope(context.Background())
	func() {
		defer func() {
			if p := recover(); p == nil {
				t.Fatal("the first call did not panic")
			}
		}()
		_, _ = load(ctx)
	}()

	got, err := load(ctx)
	if err != nil || got != 5 {
		t.Fatalf("after a panic: (%d, %v), want (5, nil)", got, err)
	}
}

func TestOnceNilValueIsPreserved(t *testing.T) {
	var calls atomic.Int32
	load := Once(func(context.Context) (*int, error) {
		calls.Add(1)
		return nil, nil
	})

	ctx := WithScope(context.Background())
	for range 2 {
		got, err := load(ctx)
		if got != nil || err != nil {
			t.Fatalf("load = (%v, %v), want (nil, nil)", got, err)
		}
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("fn ran %d times, want 1", n)
	}
}

type derivedKey struct{}

func TestWithScopeIsIdempotent(t *testing.T) {
	ctx := WithScope(context.Background())
	if got := WithScope(ctx); got != ctx {
		t.Fatal("WithScope replaced an existing scope")
	}

	var calls atomic.Int32
	load := Once(func(context.Context) (int, error) {
		calls.Add(1)
		return 1, nil
	})
	derived := context.WithValue(ctx, derivedKey{}, "v")
	if _, err := load(derived); err != nil {
		t.Fatal(err)
	}
	if _, err := load(WithScope(derived)); err != nil {
		t.Fatal(err)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("fn ran %d times, want 1", n)
	}
}

func TestOnceCallerCancelDoesNotPoisonCache(t *testing.T) {
	var calls atomic.Int32
	load := Once(func(ctx context.Context) (int, error) {
		if calls.Add(1) == 1 {
			<-ctx.Done()
			return 0, ctx.Err()
		}
		return 99, nil
	})
	base := WithScope(context.Background())
	cctx, cancel := context.WithCancel(base)
	cancel()
	if _, err := load(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("first err = %v, want context.Canceled", err)
	}
	got, err := load(base)
	if err != nil || got != 99 {
		t.Fatalf("second call = (%d, %v), want (99, nil)", got, err)
	}
}

func TestOnceGoexitWakesWaitersAndRetries(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	load := Once(func(context.Context) (int, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
			runtime.Goexit()
		}
		return 42, nil
	})
	ctx := WithScope(context.Background())

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = load(ctx)
	}()
	<-started

	waiterErr := make(chan error, 1)
	waiterStarted := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		close(waiterStarted)
		_, err := load(ctx)
		waiterErr <- err
	}()
	<-waiterStarted
	time.Sleep(5 * time.Millisecond)
	close(release)
	wg.Wait()
	if err := <-waiterErr; err == nil {
		t.Fatal("waiter should receive abnormal termination error, not deadlock")
	}
	got, err := load(ctx)
	if err != nil || got != 42 {
		t.Fatalf("retry after Goexit = (%d, %v), want (42, nil)", got, err)
	}
}

func TestOnceWaiterRetriesWhenFirstCallerCancels(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	load := Once(func(ctx context.Context) (int, error) {
		n := calls.Add(1)
		if n == 1 {
			close(started)
			<-release
			<-ctx.Done()
			return 0, ctx.Err()
		}
		return 77, nil
	})

	base := WithScope(context.Background())
	cctx, cancel := context.WithCancel(base)
	go func() { _, _ = load(cctx) }()
	<-started

	waiterRes := make(chan int, 1)
	waiterErr := make(chan error, 1)
	go func() {
		v, err := load(base)
		waiterRes <- v
		waiterErr <- err
	}()
	time.Sleep(5 * time.Millisecond)
	cancel()
	close(release)

	if err := <-waiterErr; err != nil {
		t.Fatalf("waiter with live ctx got err=%v, want retry success", err)
	}
	if v := <-waiterRes; v != 77 {
		t.Fatalf("waiter val=%d, want 77", v)
	}
}

func BenchmarkOnceHit(b *testing.B) {
	load := Once(func(context.Context) (int, error) { return 42, nil })
	ctx := WithScope(context.Background())
	_, _ = load(ctx)
	b.ReportAllocs()
	for b.Loop() {
		if v, err := load(ctx); err != nil || v != 42 {
			b.Fatal(err)
		}
	}
}
