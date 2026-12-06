package rpcx

import (
	"context"

	rpcxclient "github.com/smallnest/rpcx/client"
	rpcxserver "github.com/smallnest/rpcx/server"

	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/verticle"
)

// Registrar is implemented by services that expose rpcx services via rpcx.Module().
type Registrar interface {
	RegisterRPCX(s *rpcxserver.Server) error
}

type module struct{}

// Module returns the verticle.Module that loads `rpcx:` and binds Registrar services.
func Module() verticle.Module { return module{} }

func (module) Section() string { return "rpcx" }

func (module) Init(ctx context.Context, raw map[string]any, env *verticle.Env) error {
	if raw == nil {
		return nil
	}
	var cfg Config
	if err := config.ParseMap(raw, &cfg); err != nil {
		return err
	}
	verticle.Provide(env, cfg)
	if cfg.Addr == "" {
		return nil
	}
	env.OnAfterSetup(func(svc verticle.Service) error {
		r, ok := svc.(Registrar)
		if !ok {
			obs.Warn(ctx, "rpcx section configured but service does not implement rpcx.Registrar", "addr", cfg.Addr)
			return nil
		}
		srv := New(cfg)
		if err := r.RegisterRPCX(srv.RPCX()); err != nil {
			return err
		}
		env.Serve("rpcx", srv.Addr(), srv.Serve, srv.Shutdown)
		obs.Info(ctx, "rpcx services registered", "addr", srv.Addr())
		return nil
	})
	return nil
}

// ConfigFrom returns the parsed rpcx.Config registered on env.
func ConfigFrom(env *verticle.Env) (Config, bool) { return verticle.From[Config](env) }

// PeerClientEnv creates a peer-to-peer rpcx client and registers Close on env shutdown.
func PeerClientEnv(env *verticle.Env, servicePath, target string) (rpcxclient.XClient, error) {
	c, err := PeerClient(servicePath, target)
	if err != nil {
		return nil, err
	}
	if env != nil {
		env.AddCloser(func() { _ = c.Close() })
	}
	return c, nil
}

// ClientWithEnv creates a discovery-backed rpcx client and registers Close on env shutdown.
func ClientWithEnv(env *verticle.Env, servicePath string, d rpcxclient.ServiceDiscovery) rpcxclient.XClient {
	c := NewClient(servicePath, d)
	if env != nil {
		env.AddCloser(func() { _ = c.Close() })
	}
	return c
}
