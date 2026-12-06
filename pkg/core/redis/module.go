package redis

import (
	"context"

	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/verticle"
)

type module struct{}

// Module returns the verticle.Module that initializes *redis.Client from `redis:`.
func Module() verticle.Module { return module{} }

func (module) Section() string { return "redis" }

func (module) Init(ctx context.Context, raw map[string]any, env *verticle.Env) error {
	if raw == nil {
		return nil
	}
	var cfg Config
	if err := config.ParseMap(raw, &cfg); err != nil {
		return err
	}
	if cfg.Addr == "" {
		return nil
	}
	c, err := Open(cfg)
	if err != nil {
		return err
	}
	verticle.Provide(env, c)
	env.AddReadyCheck("redis", c.Ping)
	env.AddCloser(func() { _ = c.Close() })
	obs.Info(ctx, "redis initialized", "addr", cfg.Addr)
	return nil
}

// From returns the Redis client registered on env, if configured.
func From(env *verticle.Env) (*Client, bool) { return verticle.From[*Client](env) }

// Require returns the Redis client from env or fails boot when absent.
func Require(env *verticle.Env) (*Client, error) { return verticle.Require[*Client](env) }
