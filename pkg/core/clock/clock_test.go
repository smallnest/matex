package clock

import (
	"context"
	"testing"
	"time"
)

func TestNowFallsBackToTheRealClock(t *testing.T) {
	before := time.Now()
	got := Now(context.Background())
	after := time.Now()

	if got.Before(before) || got.After(after) {
		t.Fatalf("Now() = %v, want between %v and %v", got, before, after)
	}
	if _, ok := From(context.Background()); ok {
		t.Fatal("From() reported a clock on a bare context")
	}
}

func TestFakeStartsFrozen(t *testing.T) {
	start := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	f := NewFake(start)
	ctx := WithFake(context.Background(), f)

	if got := Now(ctx); !got.Equal(start) {
		t.Fatalf("Now() = %v, want %v", got, start)
	}
	if got := Now(ctx); !got.Equal(start) {
		t.Fatalf("a frozen clock moved: %v", got)
	}
}

func TestFakeAdvanceAndSet(t *testing.T) {
	start := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	f := NewFake(start)

	if got := f.Advance(90 * time.Minute); !got.Equal(start.Add(90 * time.Minute)) {
		t.Fatalf("Advance returned %v", got)
	}
	if got := f.Travel(2 * time.Hour); !got.Equal(start.Add(90*time.Minute + 2*time.Hour)) {
		t.Fatalf("Travel returned %v", got)
	}

	next := start.Add(72 * time.Hour)
	f.Set(next)
	if got := f.Now(); !got.Equal(next) {
		t.Fatalf("after Set: %v, want %v", got, next)
	}
}

func TestFakeUnfreezeTicksFromTheFakeMoment(t *testing.T) {
	start := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	f := NewFake(start)
	f.Unfreeze()

	first := f.Now()
	if first.Before(start) {
		t.Fatalf("an unfrozen clock went backwards: %v < %v", first, start)
	}
	if first.Sub(start) > time.Second {
		t.Fatalf("an unfrozen clock jumped: %v", first.Sub(start))
	}
	time.Sleep(2 * time.Millisecond)
	if second := f.Now(); !second.After(first) {
		t.Fatalf("an unfrozen clock did not tick: %v then %v", first, second)
	}

	f.Freeze()
	frozen := f.Now()
	if got := f.Now(); !got.Equal(frozen) {
		t.Fatalf("Freeze did not hold: %v then %v", frozen, got)
	}
}

func TestFakeFrom(t *testing.T) {
	f := NewFake(time.Now())
	if _, ok := FakeFrom(context.Background()); ok {
		t.Fatal("FakeFrom found a fake on a bare context")
	}
	if got, ok := FakeFrom(WithFake(context.Background(), f)); !ok || got != f {
		t.Fatalf("FakeFrom = (%v, %v), want the attached fake", got, ok)
	}
	// Nil fake must not panic or install a typed-nil Clock.
	nilCtx := WithFake(context.Background(), nil)
	if _, ok := From(nilCtx); ok {
		t.Fatal("WithFake(nil) installed a clock")
	}
	_ = Now(nilCtx)
}

func TestFakeUnfrozenSetAndAdvance(t *testing.T) {
	start := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	f := NewFake(start)
	f.Unfreeze()
	time.Sleep(15 * time.Millisecond)

	target := start.Add(24 * time.Hour)
	f.Set(target)
	got := f.Now()
	if got.Before(target) || got.Sub(target) > 10*time.Millisecond {
		t.Fatalf("Set while unfrozen jumped: got %v, want ~%v", got, target)
	}

	time.Sleep(15 * time.Millisecond)
	adv := f.Advance(time.Hour)
	if adv.Before(target.Add(time.Hour + 10*time.Millisecond)) {
		t.Fatalf("Advance while unfrozen dropped elapsed time: %v vs %v", adv, target.Add(time.Hour))
	}
}
