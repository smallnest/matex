// Package redis wraps go-redis with initialization, JSON helpers, counters,
// cache.Store support, and distributed locks.
package redis

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"github.com/smallnest/matex/pkg/core/jsonx"
)

const (
	defaultPoolSize    = 20
	defaultDialTimeout = 3 * time.Second
	defaultRWTimeout   = time.Second
)

// Config configures the Redis client. Leave Addr empty to disable Redis.
type Config struct {
	Addr         string        `json:"addr" env:"REDIS_ADDR"`
	Username     string        `json:"username" optional:""`
	Password     string        `json:"password" optional:""`
	DB           int           `json:"db" default:"0"`
	DialTimeout  time.Duration `json:"dial_timeout" default:"3s"`
	ReadTimeout  time.Duration `json:"read_timeout" default:"1s"`
	WriteTimeout time.Duration `json:"write_timeout" default:"1s"`
	PoolSize     int           `json:"pool_size" default:"20"`
}

// Client is the matex Redis client.
type Client struct {
	c  *goredis.Client
	sf singleflight.Group
}

// Open connects to Redis and verifies connectivity with Ping.
func Open(cfg Config) (*Client, error) {
	poolSize := cfg.PoolSize
	if poolSize <= 0 {
		poolSize = defaultPoolSize
	}
	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultDialTimeout
	}
	readTimeout := cfg.ReadTimeout
	if readTimeout <= 0 {
		readTimeout = defaultRWTimeout
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultRWTimeout
	}

	c := goredis.NewClient(&goredis.Options{
		Addr:         cfg.Addr,
		Username:     cfg.Username,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  dialTimeout,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
		PoolSize:     poolSize,
	})
	ctx, cancel := context.WithTimeout(context.Background(), dialTimeout)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("redis: ping %s: %w", cfg.Addr, err)
	}
	return &Client{c: c}, nil
}

// New wraps an existing go-redis client (used by tests).
func New(c *goredis.Client) *Client { return &Client{c: c} }

// Cmdable exposes the full go-redis command API.
func (c *Client) Cmdable() goredis.Cmdable { return c.c }

// Singleflight returns the client-scoped request coalescing group for pkg/core/cache.
func (c *Client) Singleflight() *singleflight.Group { return &c.sf }

// Ping verifies Redis connectivity.
func (c *Client) Ping(ctx context.Context) error { return c.c.Ping(ctx).Err() }

// Close closes the underlying Redis pool.
func (c *Client) Close() error { return c.c.Close() }

// SetJSON marshals v and stores it with ttl.
func (c *Client) SetJSON(ctx context.Context, key string, v any, ttl time.Duration) error {
	b, err := jsonx.Marshal(v)
	if err != nil {
		return fmt.Errorf("redis: marshal %s: %w", key, err)
	}
	return c.SetBytes(ctx, key, b, ttl)
}

// SetBytes stores raw bytes under key with ttl.
func (c *Client) SetBytes(ctx context.Context, key string, b []byte, ttl time.Duration) error {
	if err := c.c.Set(ctx, key, b, ttl).Err(); err != nil {
		return fmt.Errorf("redis: set %s: %w", key, err)
	}
	return nil
}

// GetBytes reads raw bytes for key; ok is false on a miss.
func (c *Client) GetBytes(ctx context.Context, key string) ([]byte, bool, error) {
	b, err := c.c.Get(ctx, key).Bytes()
	if errors.Is(err, goredis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("redis: get %s: %w", key, err)
	}
	return b, true, nil
}

// GetJSON fetches and unmarshals v. ok is false on miss.
func GetJSON[T any](ctx context.Context, c *Client, key string) (v T, ok bool, err error) {
	b, hit, err := c.GetBytes(ctx, key)
	if err != nil || !hit {
		return v, false, err
	}
	if err := jsonx.Unmarshal(b, &v); err != nil {
		return v, false, fmt.Errorf("redis: unmarshal %s: %w", key, err)
	}
	return v, true, nil
}

// IsNotFound reports whether err is a missing-key sentinel.
func IsNotFound(err error) bool { return errors.Is(err, goredis.Nil) }

// Del removes keys (missing keys are ignored).
func (c *Client) Del(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	if err := c.c.Del(ctx, keys...).Err(); err != nil {
		return fmt.Errorf("redis: del %v: %w", keys, err)
	}
	return nil
}

// Claim atomically sets key for ttl if absent (used for windowed leader election).
func (c *Client) Claim(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	ok, err := c.c.SetNX(ctx, key, "1", ttl).Result()
	if err != nil {
		return false, fmt.Errorf("redis: claim %s: %w", key, err)
	}
	return ok, nil
}

// Script wraps a reusable Lua script.
type Script struct{ s *goredis.Script }

// NewScript compiles src into a reusable Script.
func NewScript(src string) *Script { return &Script{s: goredis.NewScript(src)} }

func (s *Script) RunInt(ctx context.Context, c *Client, keys []string, args ...any) (int64, error) {
	return s.s.Run(ctx, c.c, keys, args...).Int64()
}

func (s *Script) Run(ctx context.Context, c *Client, keys []string, args ...any) *goredis.Cmd {
	return s.s.Run(ctx, c.c, keys, args...)
}

// IncrBy atomically adds n to key and arms ttl when key is created or refreshed from zero.
func (c *Client) IncrBy(ctx context.Context, key string, n int64, ttl time.Duration) (int64, error) {
	v, err := incrWithTTL.RunInt(ctx, c, []string{key}, n, max(ttl.Milliseconds(), 1))
	if err != nil {
		return 0, fmt.Errorf("redis: incr %s: %w", key, err)
	}
	return v, nil
}

var incrWithTTL = NewScript(`local n = redis.call("incrby", KEYS[1], ARGV[1])
if n == tonumber(ARGV[1]) then
	redis.call("pexpire", KEYS[1], ARGV[2])
end
return n`)

func randomToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func randomToken64() uint64 {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return binary.BigEndian.Uint64(b[:])
}
