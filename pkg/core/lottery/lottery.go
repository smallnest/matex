// Package lottery samples a fraction of events: log one slow query in a
// hundred, trace one request in a thousand, keep one percent of payloads
// for debugging.
//
//	if lottery.Odds(1, 100).Win() {
//		obs.Warn(ctx, "slow query", "sql", query, "dur_ms", dur.Milliseconds())
//	}
//
// The decision is local and random — no counter, no shared state, no
// coordination between replicas — so it costs one random number. Sampling
// keeps a hot path's cost proportional to what is kept, but it is not a
// rate limit: the events that lose are gone, and a single event that
// matters is not guaranteed to be kept. Use it for observability, not for
// correctness.
package lottery

import (
	"math"
	"math/rand/v2"
)

// Lottery decides whether an event wins. The zero value never wins.
type Lottery struct {
	wins, of int
}

// Odds returns a lottery in which wins out of every of events win.
// Odds(1, 100) is one percent; Odds(0, n) and Odds(n, 0) never win;
// Odds(n, n) always wins.
func Odds(wins, of int) Lottery {
	if wins <= 0 || of <= 0 {
		return Lottery{}
	}
	if wins >= of {
		return Lottery{wins: 1, of: 1}
	}
	return Lottery{wins: wins, of: of}
}

// Percent returns a lottery in which p percent of events win. Values
// outside (0, 100) — including NaN — are never and always.
func Percent(p float64) Lottery {
	switch {
	case !(p > 0):
		return Lottery{}
	case p >= 100:
		return Lottery{wins: 1, of: 1}
	}
	// 1e-4 percent steps: finer than any sampling rate worth having, and
	// rounding avoids IEEE-754 truncation (e.g. 29.9 * 10000 = 298999.9999...).
	const steps = 1_000_000
	return Lottery{wins: int(math.Round(p * steps / 100)), of: steps}
}

// Win reports whether this event is one of the winners.
func (l Lottery) Win() bool {
	if l.wins <= 0 || l.of <= 0 {
		return false
	}
	if l.wins >= l.of {
		return true
	}
	return rand.IntN(l.of) < l.wins
}
