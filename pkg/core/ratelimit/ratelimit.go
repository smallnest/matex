// Package ratelimit implements sharded local token buckets and Redis fixed-window limiters.
package ratelimit

import (
	"context"
	"math"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/redis"
)

const (
	CodeRateLimited  = 42901
	localShardCount  = 64
	defaultMaxKeys   = 100_000
	evictSampleLimit = 16
)

// Limiter decides whether one more request for key is permitted.
type Limiter interface {
	Allow(ctx context.Context, key string) (bool, error)
}

// KeyFunc extracts a rate-limit key from an HTTP request. Empty string skips limiting.
type KeyFunc func(r *http.Request) string

// ---------------------------------------------------------------- local

type localShard struct {
	mu      sync.Mutex
	buckets map[string]bucket
	lastGC  time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

// Local is a 64-shard bounded in-process token-bucket rate limiter.
type Local struct {
	rate        float64
	burst       float64
	idle        time.Duration
	maxPerShard int
	now         func() time.Time
	shards      [localShardCount]localShard
	lastGC      time.Time // retained for test clock initialization
}

// NewLocal creates a token-bucket limiter capped at 100,000 tracked keys.
func NewLocal(rate float64, burst int) *Local {
	return NewLocalWithLimit(rate, burst, defaultMaxKeys)
}

// NewLocalWithLimit creates a token-bucket limiter with an explicit max key capacity.
func NewLocalWithLimit(rate float64, burst int, maxKeys int) *Local {
	if rate <= 0 {
		panic("ratelimit: rate must be positive")
	}
	if burst <= 0 {
		panic("ratelimit: burst must be positive")
	}
	if maxKeys <= 0 {
		maxKeys = defaultMaxKeys
	}
	full := time.Duration(float64(time.Second) * float64(burst) / rate)
	idle := max(2*full, time.Minute)
	perShard := max((maxKeys+localShardCount-1)/localShardCount, 1)
	now := time.Now()
	l := &Local{
		rate:        rate,
		burst:       float64(burst),
		idle:        idle,
		maxPerShard: perShard,
		now:         time.Now,
		lastGC:      now,
	}
	for i := range l.shards {
		l.shards[i].buckets = make(map[string]bucket)
		l.shards[i].lastGC = now
	}
	return l
}

func shardIndex(key string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h & (localShardCount - 1)
}

// Allow implements Limiter with shard-local locking and inside-lock clock sampling.
func (l *Local) Allow(_ context.Context, key string) (bool, error) {
	if key == "" {
		return true, nil
	}
	sh := &l.shards[shardIndex(key)]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	now := l.now()
	if sh.lastGC.Before(l.lastGC) {
		sh.lastGC = l.lastGC
	}
	if now.Sub(sh.lastGC) >= l.idle {
		for k, b := range sh.buckets {
			if now.Sub(b.last) >= l.idle {
				delete(sh.buckets, k)
			}
		}
		sh.lastGC = now
	}

	b, ok := sh.buckets[key]
	if !ok {
		if len(sh.buckets) >= l.maxPerShard {
			evictShardLocked(sh, now, l.idle)
		}
		b = bucket{tokens: l.burst, last: now}
	} else if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = math.Min(l.burst, b.tokens+elapsed*l.rate)
	}
	b.last = now
	if b.tokens < 1 {
		sh.buckets[key] = b
		return false, nil
	}
	b.tokens--
	sh.buckets[key] = b
	return true, nil
}

func evictShardLocked(sh *localShard, now time.Time, idle time.Duration) {
	// First sweep idle entries, bounded if none expired.
	checked := 0
	var oldestKey string
	var oldestTime time.Time
	for k, b := range sh.buckets {
		if now.Sub(b.last) >= idle {
			delete(sh.buckets, k)
			return
		}
		if oldestKey == "" || b.last.Before(oldestTime) {
			oldestKey, oldestTime = k, b.last
		}
		checked++
		if checked >= evictSampleLimit && oldestKey != "" {
			delete(sh.buckets, oldestKey)
			return
		}
	}
	if oldestKey != "" {
		delete(sh.buckets, oldestKey)
	}
}

// Keys reports tracked non-idle keys across all shards.
func (l *Local) Keys() int {
	now := l.now()
	total := 0
	for i := range l.shards {
		sh := &l.shards[i]
		sh.mu.Lock()
		for k, b := range sh.buckets {
			if now.Sub(b.last) >= l.idle {
				delete(sh.buckets, k)
			}
		}
		total += len(sh.buckets)
		sh.mu.Unlock()
	}
	return total
}

// ---------------------------------------------------------------- redis

// Redis counts requests in fixed windows shared across instances.
type Redis struct {
	client *redis.Client
	limit  int
	window time.Duration
}

// NewRedis creates a shared fixed-window limiter.
func NewRedis(client *redis.Client, limit int, window time.Duration) *Redis {
	if client == nil {
		panic("ratelimit: redis client is nil")
	}
	if limit <= 0 {
		panic("ratelimit: limit must be positive")
	}
	if window <= 0 {
		panic("ratelimit: window must be positive")
	}
	return &Redis{client: client, limit: limit, window: window}
}

func (r *Redis) Allow(ctx context.Context, key string) (bool, error) {
	if key == "" {
		return true, nil
	}
	n, err := r.client.IncrBy(ctx, "ratelimit:"+key, 1, r.window)
	if err != nil {
		return false, err
	}
	return n <= int64(r.limit), nil
}

// ---------------------------------------------------------------- middleware

// Middleware enforces l per derived key, failing open when the backend errors.
func Middleware(l Limiter, key KeyFunc) httpx.Middleware {
	return func(next httpx.HandlerFunc) httpx.HandlerFunc {
		return func(ctx context.Context, r *http.Request) (any, error) {
			k := key(r)
			if k == "" {
				return next(ctx, r)
			}
			ok, err := l.Allow(ctx, k)
			if err != nil {
				obs.Warn(ctx, "rate limiter unavailable; letting request through", "err", err)
				return next(ctx, r)
			}
			if !ok {
				obs.Warn(ctx, "rate limited", "key", k, "path", r.URL.Path)
				return nil, errs.RateLimited(CodeRateLimited, "too many requests")
			}
			return next(ctx, r)
		}
	}
}

// ByIP derives the key from r.RemoteAddr (not spoofable headers).
func ByIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// ByHeader limits by a request header (note: callers without the header get key "",
// skipping rate limiting; use only behind a trusted proxy or authenticated header).
func ByHeader(name string) KeyFunc {
	return func(r *http.Request) string { return r.Header.Get(name) }
}

func ByRoute(r *http.Request) string      { return r.Pattern }
func ByIPAndRoute(r *http.Request) string { return ByIP(r) + "|" + r.Pattern }
