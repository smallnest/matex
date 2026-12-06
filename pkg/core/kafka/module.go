package kafka

import (
	"context"

	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/verticle"
)

type module struct{}

// Module returns the verticle.Module that loads `kafka:` config and initializes *kafka.Producer.
func Module() verticle.Module { return module{} }

func (module) Section() string { return "kafka" }

func (module) Init(ctx context.Context, raw map[string]any, env *verticle.Env) error {
	if raw == nil {
		return nil
	}
	var cfg Config
	if err := config.ParseMap(raw, &cfg); err != nil {
		return err
	}
	verticle.Provide(env, cfg)
	if len(cfg.Brokers) == 0 {
		return nil
	}
	p, err := NewProducer(cfg)
	if err != nil {
		return err
	}
	verticle.Provide(env, p)
	env.AddCloser(p.Close)
	obs.Info(ctx, "kafka producer initialized", "brokers", cfg.Brokers)
	return nil
}

// From returns the Kafka producer registered on env, if configured.
func From(env *verticle.Env) (*Producer, bool) { return verticle.From[*Producer](env) }

// Require returns the Kafka producer from env or fails boot when absent.
func Require(env *verticle.Env) (*Producer, error) { return verticle.Require[*Producer](env) }

// ConfigFrom returns the parsed kafka.Config registered on env.
func ConfigFrom(env *verticle.Env) (Config, bool) { return verticle.From[Config](env) }
