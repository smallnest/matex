package verticle

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/obs"
)

type remoteGen struct {
	fw  map[string]any
	svc map[string]any
}

func remoteTimeout(src ConfigSource) time.Duration {
	if t, ok := src.(interface{ Timeout() time.Duration }); ok {
		if d := t.Timeout(); d > 0 {
			return d
		}
	}
	return 10 * time.Second
}

func seedRemote(src ConfigSource) (*remoteGen, error) {
	ctx, cancel := context.WithTimeout(context.Background(), remoteTimeout(src))
	defer cancel()

	fw, svc, err := src.Load(ctx)
	if err != nil {
		return nil, err
	}
	return &remoteGen{fw: orEmpty(fw), svc: svc}, nil
}

func orEmpty(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}

func watchRemote(ctx context.Context, src ConfigSource, boot *remoteGen, svc Service, env *Env) error {
	var mu sync.Mutex
	prev := &remoteGen{fw: orEmpty(boot.fw), svc: boot.svc}

	err := src.Watch(ctx, func(fw, sec map[string]any) {
		g := &remoteGen{fw: orEmpty(fw), svc: sec}
		mu.Lock()
		defer mu.Unlock()
		if reflect.DeepEqual(prev, g) {
			return
		}
		if !reflect.DeepEqual(prev.fw, g.fw) {
			obs.Warn(ctx, "framework config changed on the config center; restart or roll out to apply it")
		}
		if g.svc != nil && !reflect.DeepEqual(prev.svc, g.svc) {
			env.setServiceSection(g.svc)
			if cw, ok := svc.(ConfigWatcher); ok {
				cw.OnServiceConfigChange(g.svc)
			}
			obs.Info(ctx, "service config reloaded", "source", "config center")
		}
		prev = g
	})
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func remoteOverlay(file map[string]any, g *remoteGen, svcKey string) map[string]any {
	fw := g.fw
	if _, hasSvc := fw[svcKey]; hasSvc {
		clean := make(map[string]any, len(fw))
		for k, v := range fw {
			if k != svcKey {
				clean[k] = v
			}
		}
		fw = clean
	}
	return config.Merge(file, fw)
}
