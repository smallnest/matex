// Package cache implements cache-aside loading with stampede protection
// (singleflight) and synchronized-expiry jitter over Redis or Memcache stores.
package cache

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strings"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/obs"
)

// DefaultTTL is used when Config.TTL is zero or negative.
const DefaultTTL = time.Minute

// Store is the minimal byte-level cache backend implemented by *redis.Client and *memcache.Client.
type Store interface {
	GetBytes(ctx context.Context, key string) ([]byte, bool, error)
	SetBytes(ctx context.Context, key string, val []byte, ttl time.Duration) error
	Del(ctx context.Context, keys ...string) error
}

// Config configures cache-aside TTL and expiry jitter.
type Config struct {
	TTL    time.Duration
	Jitter time.Duration
}

// ttl returns the base TTL minus a random slice of the configured jitter, so
// entries written together do not all expire together. The jitter is capped at
// half the TTL, keeping the effective TTL in [ttl/2, ttl): an uncapped jitter
// can push an entry to a near-zero expiry, which Redis reads as "delete
// immediately", defeating the cache for exactly the entries that were written
// in a burst.
func (c Config) ttl() time.Duration {
	ttl := c.TTL
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	if c.Jitter <= 0 {
		return ttl
	}
	jitter := min(c.Jitter, ttl/2)
	if jitter <= 0 {
		return ttl
	}
	return ttl - time.Duration(rand.Int64N(int64(jitter)))
}

var fallbackGroup singleflight.Group

func groupFor(s Store) *singleflight.Group {
	if p, ok := s.(interface{ Singleflight() *singleflight.Group }); ok {
		return p.Singleflight()
	}
	return &fallbackGroup
}

func isNilStore(s Store) bool {
	if s == nil {
		return true
	}
	rv := reflect.ValueOf(s)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func:
		return rv.IsNil()
	default:
		return false
	}
}

// GetOrLoad returns the cached JSON-decoded value for key or executes load once
// per concurrent miss burst via singleflight and caches the result with jitter.
func GetOrLoad[T any](ctx context.Context, s Store, key string, cfg Config, load func(context.Context) (T, error)) (T, error) {
	var zero T
	if isNilStore(s) {
		return load(ctx)
	}

	if v, ok := readTyped[T](ctx, s, key); ok {
		return v, nil
	}

	res, err, _ := groupFor(s).Do(key, func() (any, error) {
		// A caller can miss before a previous flight fills the cache and only
		// enter Do after it finishes; re-checking here avoids a duplicate load.
		if v, ok := readTyped[T](ctx, s, key); ok {
			return v, nil
		}
		v, err := load(ctx)
		if err != nil {
			return zero, err
		}
		if b, mErr := jsonx.Marshal(v); mErr != nil {
			obs.Warn(ctx, "cache marshal failed", "key", key, "err", mErr)
		} else if wErr := s.SetBytes(ctx, key, b, cfg.ttl()); wErr != nil {
			obs.Warn(ctx, "cache write failed", "key", key, "err", wErr)
		}
		return v, nil
	})
	if err != nil {
		return zero, err
	}
	if res == nil {
		return zero, nil
	}
	v, ok := res.(T)
	if !ok {
		return zero, errors.New("cache: stored value has an unexpected type")
	}
	return v, nil
}

func readTyped[T any](ctx context.Context, s Store, key string) (T, bool) {
	var zero T
	b, ok, err := s.GetBytes(ctx, key)
	if err != nil {
		obs.Warn(ctx, "cache read failed; loading from source", "key", key, "err", err)
		return zero, false
	}
	if !ok {
		return zero, false
	}
	var v T
	if err := jsonx.Unmarshal(b, &v); err != nil {
		obs.Warn(ctx, "cache unmarshal failed; reloading from source", "key", key, "err", err)
		return zero, false
	}
	return v, true
}

// Invalidate removes keys from cache store s (safe when s is nil).
func Invalidate(ctx context.Context, s Store, keys ...string) error {
	if isNilStore(s) || len(keys) == 0 {
		return nil
	}
	return s.Del(ctx, keys...)
}

// Key joins parts with ':' to construct a namespaced cache key.
func Key(parts ...any) string {
	var b strings.Builder
	for i, p := range parts {
		if i > 0 {
			b.WriteByte(':')
		}
		fmt.Fprint(&b, p)
	}
	return b.String()
}
