package db

import (
	"context"

	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/verticle"
)

type module struct{}

// Module returns the verticle.Module that initializes *db.DB from the `db:` section.
func Module() verticle.Module { return module{} }

func (module) Section() string { return "db" }

func (module) Init(ctx context.Context, raw map[string]any, env *verticle.Env) error {
	if raw == nil {
		return nil
	}
	var cfg Config
	if err := config.ParseMap(raw, &cfg); err != nil {
		return err
	}
	if cfg.DSN == "" {
		return nil
	}
	d, err := Open(ctx, cfg)
	if err != nil {
		return err
	}
	verticle.Provide(env, d)
	env.AddReadyCheck("db", d.Ping)
	env.AddCloser(func() { _ = d.Close() })
	obs.Info(ctx, "db initialized", "driver", cfg.Driver)
	return nil
}

// From returns the database handle registered on env, if configured.
func From(env *verticle.Env) (*DB, bool) { return verticle.From[*DB](env) }

// Require returns the database handle from env or fails boot when absent.
func Require(env *verticle.Env) (*DB, error) { return verticle.Require[*DB](env) }
