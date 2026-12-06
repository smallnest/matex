// Package clock is the service's single source of "now".
//
// Code that needs the current time reads it from the context:
//
//	createdAt := clock.Now(ctx)
//
// With no clock attached that is time.Now(), so nothing has to be wired to
// use it. Tests attach a Fake and move time by hand instead of sleeping:
//
//	fake := clock.NewFake(time.Now())
//	ctx = clock.WithFake(ctx, fake)
//	... code under test ...
//	fake.Advance(25 * time.Hour)
//
// Anything that decides by time — expiry, retry backoff, rate windows,
// cron — can then be tested in microseconds. Reading time from the context
// rather than calling time.Now() directly costs one context lookup and
// removes the only reason a test ever has to sleep.
package clock

import (
	"context"
	"reflect"
	"sync"
	"time"
)

// Clock reports the current time.
type Clock interface {
	Now() time.Time
}

type clockKey struct{}

// With returns a context that reads time from c.
func With(ctx context.Context, c Clock) context.Context {
	if c == nil {
		return ctx
	}
	rv := reflect.ValueOf(c)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Func, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan:
		if rv.IsNil() {
			return ctx
		}
	}
	return context.WithValue(ctx, clockKey{}, c)
}

// From returns the clock attached to ctx.
func From(ctx context.Context) (Clock, bool) {
	c, ok := ctx.Value(clockKey{}).(Clock)
	return c, ok && c != nil
}

// Now returns the time of the clock attached to ctx, or time.Now() when
// there is none.
func Now(ctx context.Context) time.Time {
	if c, ok := From(ctx); ok {
		return c.Now()
	}
	return time.Now()
}

// WithFake attaches f to ctx. Passing a nil *Fake leaves ctx unchanged.
func WithFake(ctx context.Context, f *Fake) context.Context {
	if f == nil {
		return ctx
	}
	return With(ctx, f)
}

// FakeFrom returns the Fake attached to ctx.
func FakeFrom(ctx context.Context) (*Fake, bool) {
	f, ok := ctx.Value(clockKey{}).(*Fake)
	return f, ok
}

// Fake is a clock the test drives by hand. It starts frozen, so the time
// two calls read is the same until the test moves it; Unfreeze lets it
// tick again from the current fake moment.
//
// A Fake is safe for concurrent use. Workers that poll should expose a
// "run one round" method for tests rather than waiting on the fake clock:
// a frozen clock never fires a timer.
type Fake struct {
	mu     sync.Mutex
	at     time.Time // the fake moment
	since  time.Time // the real moment it started ticking from
	frozen bool
}

// NewFake returns a Fake frozen at t.
func NewFake(t time.Time) *Fake { return &Fake{at: t, frozen: true} }

// Now implements Clock.
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nowLocked()
}

// Set moves the clock to t, keeping frozen/unfrozen as it is.
func (f *Fake) Set(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at = t
	if !f.frozen {
		f.since = time.Now()
	}
}

// Advance moves the clock forward by d and returns the new time.
func (f *Fake) Advance(d time.Duration) time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at = f.nowLocked().Add(d)
	if !f.frozen {
		f.since = time.Now()
	}
	return f.at
}

// Travel is Advance by another name, for reading like the test's intent.
func (f *Fake) Travel(d time.Duration) time.Time { return f.Advance(d) }

// Freeze stops the clock at the current fake time.
func (f *Fake) Freeze() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at = f.nowLocked()
	f.frozen = true
}

// Unfreeze lets the clock tick in real time from the current fake time.
func (f *Fake) Unfreeze() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at = f.nowLocked()
	f.since = time.Now()
	f.frozen = false
}

// nowLocked reads the current fake time; the caller holds the lock.
// A ticking clock advances from the fake moment it was unfrozen at, not
// from the real one: a fake set a year ahead keeps its offset.
func (f *Fake) nowLocked() time.Time {
	if f.frozen {
		return f.at
	}
	return f.at.Add(time.Since(f.since))
}
