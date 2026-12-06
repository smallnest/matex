// Package breaker provides a thread-safe three-state circuit breaker supporting
// both error-ratio sliding windows and consecutive failure thresholds.
package breaker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/smallnest/matex/pkg/core/errs"
)

// State represents the circuit state.
type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// ErrOpen is returned without running fn while the circuit is open or saturated in half-open.
var ErrOpen = errors.New("breaker: circuit is open")

// Config configures a Breaker.
type Config struct {
	Failures      int
	Successes     int
	Cooldown      time.Duration
	Window        time.Duration
	Ratio         float64
	MinSamples    int
	IsFailure     func(error) bool
	OnStateChange func(from, to State)
}

func (c Config) withDefaults() Config {
	if c.Failures <= 0 {
		c.Failures = 5
	}
	if c.Ratio < 0 {
		c.Ratio = 0
	}
	if c.Ratio > 0 {
		if c.Ratio > 1 {
			c.Ratio = 1
		}
		if c.Window <= 0 {
			c.Window = 60 * time.Second
		}
		if c.MinSamples <= 0 {
			c.MinSamples = 20
		}
	}
	if c.IsFailure == nil {
		c.IsFailure = errs.IsServerError
	}
	if c.Successes <= 0 {
		c.Successes = 2
	}
	if c.Cooldown <= 0 {
		c.Cooldown = 10 * time.Second
	}
	return c
}

type transition struct {
	from, to State
}

// Breaker protects dependencies via a three-state state machine.
type Breaker struct {
	cfg        Config
	now        func() time.Time
	atomicStat atomic.Int32

	mu        sync.Mutex
	state     State
	failures  int
	successes int
	openedAt  time.Time
	probing   bool
	probeGen  uint64
	window    *ratioWindow
}

// New creates a Breaker configured by cfg.
func New(cfg Config) *Breaker {
	cfg = cfg.withDefaults()
	b := &Breaker{cfg: cfg, now: time.Now}
	if cfg.Ratio > 0 {
		b.window = newWindow(cfg.Window)
	}
	return b
}

// Do runs fn under the breaker's protection.
func (b *Breaker) Do(ctx context.Context, fn func(context.Context) error) error {
	_, err := DoValue(ctx, b, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, fn(ctx)
	})
	return err
}

// DoValue runs fn returning T under the breaker's protection, safely recovering
// probe state on panics and ignoring 4xx client errors by default.
func DoValue[T any](ctx context.Context, b *Breaker, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	allowed, gen := b.allow()
	if !allowed {
		return zero, ErrOpen
	}

	completed := false
	defer func() {
		if !completed {
			b.record(errors.New("breaker: panic"), gen)
		}
	}()

	v, err := fn(ctx)
	completed = true
	b.record(err, gen)
	return v, err
}

// State returns the current breaker state via a lock-free atomic read.
func (b *Breaker) State() State {
	return State(b.atomicStat.Load())
}

func (b *Breaker) allow() (allowed bool, probeGen uint64) {
	if b.atomicStat.Load() == int32(StateClosed) {
		return true, 0
	}

	b.mu.Lock()
	var tr *transition
	switch b.state {
	case StateClosed:
		allowed = true
	case StateOpen:
		if b.now().Sub(b.openedAt) < b.cfg.Cooldown {
			allowed = false
		} else {
			tr = b.setStateLocked(StateHalfOpen)
			b.probing = true
			b.probeGen++
			probeGen = b.probeGen
			allowed = true
		}
	default: // StateHalfOpen
		if b.probing {
			allowed = false
		} else {
			b.probing = true
			b.probeGen++
			probeGen = b.probeGen
			allowed = true
		}
	}
	b.mu.Unlock()

	if tr != nil && b.cfg.OnStateChange != nil {
		b.cfg.OnStateChange(tr.from, tr.to)
	}
	return allowed, probeGen
}

func (b *Breaker) record(err error, gen uint64) {
	failed := b.cfg.IsFailure(err)

	b.mu.Lock()
	now := b.now()
	var tr *transition

	if gen != 0 && gen == b.probeGen {
		b.probing = false
	}

	switch b.state {
	case StateClosed:
		if b.window != nil {
			b.window.add(now, !failed)
			if over, _ := b.window.tripped(b.cfg.Ratio, b.cfg.MinSamples); over {
				b.openedAt = now
				b.window.clear()
				tr = b.setStateLocked(StateOpen)
			}
		} else if !failed {
			b.failures = 0
		} else {
			b.failures++
			if b.failures >= b.cfg.Failures {
				b.openedAt = now
				tr = b.setStateLocked(StateOpen)
			}
		}
	case StateHalfOpen:
		// Ignore stale non-probe calls completed from earlier closed/open generations.
		if gen != 0 && gen == b.probeGen {
			if failed {
				b.failures = 0
				b.openedAt = now
				tr = b.setStateLocked(StateOpen)
			} else {
				b.successes++
				if b.successes >= b.cfg.Successes {
					b.failures, b.successes = 0, 0
					if b.window != nil {
						b.window.clear()
					}
					tr = b.setStateLocked(StateClosed)
				}
			}
		}
	case StateOpen:
	}
	b.mu.Unlock()

	if tr != nil && b.cfg.OnStateChange != nil {
		b.cfg.OnStateChange(tr.from, tr.to)
	}
}

func (b *Breaker) setStateLocked(next State) *transition {
	if b.state == next {
		return nil
	}
	from := b.state
	b.state = next
	b.atomicStat.Store(int32(next))
	if next == StateHalfOpen {
		b.successes = 0
	}
	return &transition{from: from, to: next}
}
