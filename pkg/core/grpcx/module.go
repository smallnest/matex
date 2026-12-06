package grpcx

import (
	"context"
	"time"

	"google.golang.org/grpc"

	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/verticle"
)

// Registrar is implemented by services that expose gRPC servers via grpcx.Module().
type Registrar interface {
	RegisterGRPC(s *grpc.Server)
}

type module struct{}

// Module returns the verticle.Module that loads `grpc:` and binds Registrar services.
func Module() verticle.Module { return module{} }

func (module) Section() string { return "grpc" }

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
			obs.Warn(ctx, "grpc section configured but service does not implement grpcx.Registrar", "addr", cfg.Addr)
			return nil
		}
		srv, err := New(cfg)
		if err != nil {
			return err
		}
		r.RegisterGRPC(srv.GRPC())
		env.Serve("grpc", cfg.Addr, srv.Serve, srv.Shutdown)
		obs.Info(ctx, "grpc services registered", "addr", cfg.Addr)
		return nil
	})
	return nil
}

// ConfigFrom returns the parsed grpcx.Config registered on env.
func ConfigFrom(env *verticle.Env) (Config, bool) { return verticle.From[Config](env) }

// DialEnv dials a gRPC target using grpcx.Config's DialTimeout (default 5s)
// and registers Conn.Close on env shutdown.
func DialEnv(ctx context.Context, env *verticle.Env, target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	timeout := 5 * time.Second
	if cfg, ok := ConfigFrom(env); ok && cfg.DialTimeout > 0 {
		timeout = cfg.DialTimeout
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := Dial(cctx, target, opts...)
	if err != nil {
		return nil, err
	}
	if env != nil {
		env.AddCloser(func() { _ = conn.Close() })
	}
	return conn, nil
}
