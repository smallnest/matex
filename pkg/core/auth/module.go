package auth

import (
	"context"

	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/verticle"
)

type module struct{}

// Module returns the verticle.Module that initializes *auth.Verifier from `auth:`.
func Module() verticle.Module { return module{} }

func (module) Section() string { return "auth" }

func (module) Init(ctx context.Context, raw map[string]any, env *verticle.Env) error {
	if raw == nil {
		return nil
	}
	var cfg Config
	if err := config.ParseMap(raw, &cfg); err != nil {
		return err
	}
	if cfg.Secret == "" && cfg.JWKSURL == "" {
		return nil
	}
	v, err := New(cfg)
	if err != nil {
		return err
	}
	verticle.Provide(env, v)
	mode := "hmac"
	if cfg.JWKSURL != "" {
		mode = "jwks"
	}
	obs.Info(ctx, "auth initialized", "mode", mode)
	return nil
}

// From returns the Verifier registered on env, if configured.
func From(env *verticle.Env) (*Verifier, bool) { return verticle.From[*Verifier](env) }

// Require returns the Verifier from env or fails boot when absent.
func Require(env *verticle.Env) (*Verifier, error) { return verticle.Require[*Verifier](env) }
