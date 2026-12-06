package memcache

import (
	"context"

	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/verticle"
)

type module struct{}

// Module returns the verticle.Module that initializes *memcache.Client from `memcache:`.
func Module() verticle.Module { return module{} }

func (module) Section() string { return "memcache" }

func (module) Init(ctx context.Context, raw map[string]any, env *verticle.Env) error {
	if raw == nil {
		return nil
	}
	var cfg Config
	if err := config.ParseMap(raw, &cfg); err != nil {
		return err
	}
	if len(cfg.Addrs) == 0 {
		return nil
	}
	c := Open(cfg)
	verticle.Provide(env, c)
	env.AddReadyCheck("memcache", func(context.Context) error {
		_, _, err := GetJSON[struct{}](c, "matex:readyz")
		return err
	})
	obs.Info(ctx, "memcache initialized", "addrs", cfg.Addrs)
	return nil
}

// From returns the Memcache client registered on env, if configured.
func From(env *verticle.Env) (*Client, bool) { return verticle.From[*Client](env) }

// Require returns the Memcache client from env or fails boot when absent.
func Require(env *verticle.Env) (*Client, error) { return verticle.Require[*Client](env) }
