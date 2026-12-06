package task

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunWaitsForAllAndReturnsTheFirstError(t *testing.T) {
	var a, b, c int
	boom := errors.New("boom")

	err := Run(context.Background(),
		func(context.Context) error { time.Sleep(10 * time.Millisecond); a = 1; return nil },
		func(context.Context) error { b = 2; return nil },
		func(context.Context) error { c = 3; return boom },
	)
	if !errors.Is(err, boom) {
		t.Fatalf("Run = %v, want %v", err, boom)
	}
	// Even after an error, every function has returned.
	if a != 1 || b != 2 || c != 3 {
		t.Fatalf("results not ready after Run: a=%d b=%d c=%d", a, b, c)
	}
}

func TestRunIsConcurrent(t *testing.T) {
	const n = 8
	release := make(chan struct{})
	var started sync.WaitGroup
	started.Add(n)
	done := make(chan error, 1)
	go func() {
		done <- Run(context.Background(), funcs(n, func(context.Context) error {
			started.Done()
			<-release // every function must be running before any is released
			return nil
		})...)
	}()
	// If Run were sequential, the first function would block the second
	// forever and this wait would time out.
	all := make(chan struct{})
	go func() { started.Wait(); close(all) }()
	select {
	case <-all:
	case <-time.After(2 * time.Second):
		t.Fatal("functions did not all start at once")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func funcs(n int, fn Func) []Func {
	out := make([]Func, n)
	for i := range out {
		out[i] = fn
	}
	return out
}

func TestRunCancelsTheRestWithTheError(t *testing.T) {
	boom := errors.New("boom")
	cause := make(chan error, 1)

	err := Run(context.Background(),
		func(context.Context) error { return boom },
		func(ctx context.Context) error {
			<-ctx.Done()
			cause <- context.Cause(ctx)
			return ctx.Err()
		},
	)
	if !errors.Is(err, boom) {
		t.Fatalf("Run = %v, want %v", err, boom)
	}
	if got := <-cause; !errors.Is(got, boom) {
		t.Fatalf("cancel cause = %v, want %v", got, boom)
	}
}

func TestPanicBecomesAnError(t *testing.T) {
	err := Run(context.Background(), func(context.Context) error { panic("boom") })
	if !IsPanic(err) {
		t.Fatalf("Run = %v, want a PanicError", err)
	}

	v, err := Go(context.Background(), func(context.Context) (int, error) { panic("boom") }).Wait()
	if !IsPanic(err) || v != 0 {
		t.Fatalf("Go = (%d, %v), want (0, PanicError)", v, err)
	}

	_, err = First(context.Background(), func(context.Context) (int, error) { panic("boom") })
	if !IsPanic(err) {
		t.Fatalf("First = %v, want a PanicError", err)
	}

	if err := Timeout(context.Background(), time.Second, func(context.Context) error { panic("boom") }); !IsPanic(err) {
		t.Fatalf("Timeout = %v, want a PanicError", err)
	}
}

func TestRunWithoutFunctions(t *testing.T) {
	if err := Run(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestBoth(t *testing.T) {
	a, b, err := Both(context.Background(),
		func(context.Context) (int, error) { time.Sleep(5 * time.Millisecond); return 1, nil },
		func(context.Context) (string, error) { return "two", nil },
	)
	if err != nil || a != 1 || b != "two" {
		t.Fatalf("Both = (%d, %q, %v)", a, b, err)
	}

	boom := errors.New("boom")
	_, _, err = Both(context.Background(),
		func(context.Context) (int, error) { return 0, boom },
		func(context.Context) (string, error) { return "", nil },
	)
	if !errors.Is(err, boom) {
		t.Fatalf("Both = %v, want %v", err, boom)
	}
}

func TestFirstReturnsTheFastestSuccess(t *testing.T) {
	slow := errors.New("slow failed")
	got, err := First(context.Background(),
		func(ctx context.Context) (string, error) {
			select {
			case <-time.After(5 * time.Second):
				return "slow", nil
			case <-ctx.Done():
				return "", ctx.Err()
			}
		},
		func(context.Context) (string, error) { return "fast", nil },
	)
	if err != nil || got != "fast" {
		t.Fatalf("First = (%q, %v), want (fast, nil)", got, err)
	}

	// All failing returns the first error.
	_, err = First(context.Background(),
		func(context.Context) (int, error) { return 0, slow },
		func(context.Context) (int, error) { return 0, errors.New("other") },
	)
	if !errors.Is(err, slow) {
		t.Fatalf("First with all failures = %v, want %v", err, slow)
	}
}

func TestFirstStopsWhenTheCallerIsDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := First(ctx, func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, ctx.Err() })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("First = %v, want context.Canceled", err)
	}
}

func TestTimeout(t *testing.T) {
	err := Timeout(context.Background(), 10*time.Millisecond, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Timeout = %v, want DeadlineExceeded", err)
	}

	// A function that ignores its context still times out.
	err = Timeout(context.Background(), 10*time.Millisecond, func(context.Context) error {
		time.Sleep(200 * time.Millisecond)
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unextinguishable function: %v, want DeadlineExceeded", err)
	}

	// A fast function returns its own result untouched.
	if err := Timeout(context.Background(), time.Second, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}

	// Parent cancellation is reported as Canceled, not DeadlineExceeded.
	pctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = Timeout(pctx, time.Second, func(context.Context) error {
		time.Sleep(50 * time.Millisecond)
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("parent cancel: %v, want Canceled", err)
	}

	if _, err := First[int](context.Background()); err == nil {
		t.Fatal("First() with no functions should return an error")
	}
}

func TestSleepReturnsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	if err := Sleep(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("Sleep = %v, want context.Canceled", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("Sleep did not return on cancellation")
	}
	if err := Sleep(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if err := Sleep(context.Background(), time.Millisecond); err != nil {
		t.Fatal(err)
	}
}

func TestGoAndWaitTwice(t *testing.T) {
	var calls atomic.Int32
	task := Go(context.Background(), func(context.Context) (int, error) {
		calls.Add(1)
		return 7, nil
	})
	for range 2 {
		v, err := task.Wait()
		if err != nil || v != 7 {
			t.Fatalf("Wait = (%d, %v)", v, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("fn ran %d times", calls.Load())
	}
}

func TestTimeoutAttribution(t *testing.T) {
	pctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	err := Timeout(pctx, time.Second, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if err.Error() != context.DeadlineExceeded.Error() {
		t.Fatalf("parent deadline should not be wrapped with inner duration: %v", err)
	}

	boom := errors.New("boom")
	err = Timeout(context.Background(), time.Second, func(context.Context) error {
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
}
