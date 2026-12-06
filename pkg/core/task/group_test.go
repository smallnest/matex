package task

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGroupRunsAllAndJoinsErrors(t *testing.T) {
	want := []error{errors.New("a"), errors.New("b")}
	var g Group
	var n atomic.Int32
	for _, err := range want {
		g.Go(func(context.Context) error { return err })
	}
	for range 2 {
		g.Go(func(context.Context) error { n.Add(1); return nil })
	}
	err := g.Wait()
	if n.Load() != 2 {
		t.Fatalf("ran %d functions, want 2", n.Load())
	}
	for _, w := range want {
		if !errors.Is(err, w) {
			t.Fatalf("Wait = %v, missing %v", err, w)
		}
	}
}

func TestGroupLimit(t *testing.T) {
	var running, peak atomic.Int32
	var g Group
	g.SetLimit(3)
	for range 20 {
		g.Go(func(ctx context.Context) error {
			cur := running.Add(1)
			for {
				p := peak.Load()
				if cur <= p || peak.CompareAndSwap(p, cur) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			running.Add(-1)
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	if peak.Load() > 3 {
		t.Fatalf("peak concurrency = %d, want <= 3", peak.Load())
	}
}

func TestGroupCancelReachesRunningFunctions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var g Group
	g.WithContext(ctx)
	started := make(chan struct{})
	var sawCancel atomic.Bool
	g.Go(func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		sawCancel.Store(true)
		return ctx.Err()
	})
	<-started
	cancel()
	err := g.Wait()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait = %v, want context.Canceled", err)
	}
	if !sawCancel.Load() {
		t.Fatal("running function did not observe parent cancellation")
	}
}

func TestMapKeepsInputOrder(t *testing.T) {
	items := []int{5, 1, 3, 2, 4}
	out, err := Map(context.Background(), items, 2, func(_ context.Context, n int) (int, error) {
		time.Sleep(time.Duration(n) * time.Millisecond)
		return n * 2, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []int{10, 2, 6, 4, 8}
	if len(out) != len(want) {
		t.Fatalf("got %d results", len(out))
	}
	for i := range want {
		if out[i] != want[i] {
			t.Fatalf("out = %v, want %v", out, want)
		}
	}
}

func TestMapLimitAndErrors(t *testing.T) {
	var running, peak atomic.Int32
	items := make([]int, 30)
	_, err := Map(context.Background(), items, 4, func(context.Context, int) (int, error) {
		cur := running.Add(1)
		for {
			p := peak.Load()
			if cur <= p || peak.CompareAndSwap(p, cur) {
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
		running.Add(-1)
		return 0, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if peak.Load() > 4 {
		t.Fatalf("peak = %d, want <= 4", peak.Load())
	}

	boom := errors.New("boom")
	out, err := Map(context.Background(), []int{1, 2, 3}, 0, func(_ context.Context, n int) (int, error) {
		if n == 2 {
			return 0, boom
		}
		return n, nil
	})
	if !errors.Is(err, boom) || out != nil {
		t.Fatalf("Map = (%v, %v), want (nil, boom)", out, err)
	}
}

func TestEach(t *testing.T) {
	var mu sync.Mutex
	seen := map[int]bool{}
	err := Each(context.Background(), []int{1, 2, 3}, 2, func(_ context.Context, n int) error {
		mu.Lock()
		defer mu.Unlock()
		seen[n] = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(seen) != 3 {
		t.Fatalf("seen = %v", seen)
	}
}

func TestMapReturnsContextErrWhenCancelledEarly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var ran atomic.Int32
	out, err := Map(ctx, []int{1, 2, 3}, 2, func(_ context.Context, n int) (int, error) {
		ran.Add(1)
		return n, nil
	})
	if !errors.Is(err, context.Canceled) || out != nil {
		t.Fatalf("Map on cancelled ctx = (%v, %v), want (nil, context.Canceled)", out, err)
	}
	if ran.Load() != 0 {
		t.Fatalf("ran = %d, want 0", ran.Load())
	}
}

func TestGroupSkipsQueuedWorkOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var g Group
	g.WithContext(ctx)
	g.SetLimit(1)

	started := make(chan struct{})
	var secondRan atomic.Bool
	g.Go(func(c context.Context) error {
		close(started)
		<-c.Done()
		return nil
	})
	<-started
	g.Go(func(context.Context) error {
		secondRan.Store(true)
		return nil
	})
	cancel()
	err := g.Wait()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait = %v, want context.Canceled", err)
	}
	if secondRan.Load() {
		t.Fatal("queued function ran after group cancellation")
	}
}
