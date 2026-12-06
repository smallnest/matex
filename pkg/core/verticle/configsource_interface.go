package verticle

import "context"

// ConfigSource loads initial remote configuration and watches for live updates.
type ConfigSource interface {
	Load(ctx context.Context) (fw, svc map[string]any, err error)
	Watch(ctx context.Context, onChange func(fw, svc map[string]any)) error
}

// ConfigSourceFactory is an optional capability of config-center modules (such
// as nacos.Module) that construct a ConfigSource from local file settings.
type ConfigSourceFactory interface {
	Module
	BuildSource(raw map[string]any, svcName string) (ConfigSource, error)
}
