// Package memcache wraps gomemcache with JSON helpers, safe TTL encoding,
// and cache.Store compatibility.
package memcache

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	gomc "github.com/bradfitz/gomemcache/memcache"
	"golang.org/x/sync/singleflight"

	"github.com/smallnest/matex/pkg/core/jsonx"
)

const maxRelativeTTLSeconds = 30 * 24 * 60 * 60

// Config configures a Memcache client. Empty Addrs leaves Memcache disabled.
type Config struct {
	Addrs   []string      `json:"addrs" env:"MEMCACHE_ADDRS" optional:""`
	Timeout time.Duration `json:"timeout" default:"500ms"`
	MaxIdle int           `json:"max_idle" default:"16"`
}

// Client is the matex Memcache client.
type Client struct {
	mc *gomc.Client
	sf singleflight.Group
}

// Open creates a Memcache client (lazily connects on first operation).
func Open(cfg Config) *Client {
	mc := gomc.New(cfg.Addrs...)
	if cfg.Timeout > 0 {
		mc.Timeout = cfg.Timeout
	}
	if cfg.MaxIdle > 0 {
		mc.MaxIdleConns = cfg.MaxIdle
	}
	return &Client{mc: mc}
}

// Singleflight returns the client-scoped request coalescing group for pkg/core/cache.
func (c *Client) Singleflight() *singleflight.Group { return &c.sf }

// SetJSON marshals v and stores it with ttl.
func (c *Client) SetJSON(key string, v any, ttl time.Duration) error {
	b, err := jsonx.Marshal(v)
	if err != nil {
		return fmt.Errorf("memcache: marshal %s: %w", key, err)
	}
	return c.SetBytes(context.Background(), key, b, ttl)
}

// SetBytes stores raw bytes under key with ttl.
func (c *Client) SetBytes(_ context.Context, key string, b []byte, ttl time.Duration) error {
	exp, err := seconds(ttl)
	if err != nil {
		return err
	}
	if err := c.mc.Set(&gomc.Item{Key: key, Value: b, Expiration: exp}); err != nil {
		return fmt.Errorf("memcache: set %s: %w", key, err)
	}
	return nil
}

// GetBytes reads raw bytes for key; ok is false on miss.
func (c *Client) GetBytes(_ context.Context, key string) ([]byte, bool, error) {
	item, err := c.mc.Get(key)
	if errors.Is(err, gomc.ErrCacheMiss) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("memcache: get %s: %w", key, err)
	}
	return item.Value, true, nil
}

// GetJSON fetches and unmarshals v; ok is false on cache miss.
func GetJSON[T any](c *Client, key string) (v T, ok bool, err error) {
	b, hit, err := c.GetBytes(context.Background(), key)
	if err != nil || !hit {
		return v, false, err
	}
	if err := jsonx.Unmarshal(b, &v); err != nil {
		return v, false, fmt.Errorf("memcache: unmarshal %s: %w", key, err)
	}
	return v, true, nil
}

// Del removes one or more keys (missing keys are ignored).
func (c *Client) Del(_ context.Context, keys ...string) error {
	for _, k := range keys {
		if err := c.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

// Delete removes key (missing keys are not an error).
func (c *Client) Delete(key string) error {
	err := c.mc.Delete(key)
	if errors.Is(err, gomc.ErrCacheMiss) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("memcache: delete %s: %w", key, err)
	}
	return nil
}

// Touch extends key's TTL.
func (c *Client) Touch(key string, ttl time.Duration) error {
	exp, err := seconds(ttl)
	if err != nil {
		return err
	}
	if err := c.mc.Touch(key, exp); err != nil {
		return fmt.Errorf("memcache: touch %s: %w", key, err)
	}
	return nil
}

// seconds converts ttl to Memcached expiration units:
//   - negative ttl -> error
//   - 0 -> 0 (never expires)
//   - (0, 1s) -> 1 second (avoids truncating to "never expires")
//   - <= 30 days -> relative seconds
//   - > 30 days -> absolute Unix timestamp (per Memcached protocol spec)
func seconds(ttl time.Duration) (int32, error) {
	if ttl < 0 {
		return 0, fmt.Errorf("memcache: negative ttl %v", ttl)
	}
	if ttl == 0 {
		return 0, nil
	}
	if ttl < time.Second {
		return 1, nil
	}
	secs := int64(ttl / time.Second)
	if secs <= maxRelativeTTLSeconds {
		return int32(secs), nil
	}
	ts := time.Now().Unix() + secs
	if ts > math.MaxInt32 {
		ts = math.MaxInt32
	}
	return int32(ts), nil
}
