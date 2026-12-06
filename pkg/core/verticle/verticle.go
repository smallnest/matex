// Package verticle defines the matex service microkernel: a deployment unit is
// a Service with Name, Setup, and BuildRouter, assembled with optional Modules
// via verticle.With(...) so services link only the drivers they import.
package verticle

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/smallnest/matex/pkg/core/app"
	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/feature"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/task"
)

// Service is the deployment-unit contract.
type Service interface {
	Name() string
	Setup(ctx context.Context, env *Env) error
	BuildRouter(s *httpx.Server) error
}

// ConfigWatcher is the optional hot-reload hook invoked on service-section changes.
type ConfigWatcher interface {
	OnServiceConfigChange(raw map[string]any)
}

// ReadyChecker is the optional custom readiness check hook.
type ReadyChecker interface {
	Ready(ctx context.Context) error
}

// FrameworkConfig defines the shared core configuration sections built into verticle.
type FrameworkConfig struct {
	HTTP    httpx.Config    `json:"http"`
	Trace   obs.TraceConfig `json:"trace" optional:""`
	Log     obs.LogConfig   `json:"log"`
	Feature map[string]bool `json:"feature" optional:""`
}

type options struct {
	confPath  string
	noWatch   bool
	remote    ConfigSource
	routeList io.Writer
	modules   []Module
}

// Option customizes verticle.Run.
type Option func(*options)

// WithConf pins the configuration file path (falls back to CONFIG_FILE or configs/config.yaml).
func WithConf(path string) Option {
	return func(o *options) {
		if path != "" {
			o.confPath = path
		}
	}
}

// WithoutConfigWatch disables the local config-file watcher.
func WithoutConfigWatch() Option { return func(o *options) { o.noWatch = true } }

// WithRouteList writes the registered HTTP route table to w and exits without serving.
func WithRouteList(w io.Writer) Option { return func(o *options) { o.routeList = w } }

// RouteListFlag is the CLI flag name convention for WithRouteList.
const RouteListFlag = "routes"

// WithConfig overrides the remote ConfigSource (e.g. a mock source in tests).
func WithConfig(src ConfigSource) Option {
	return func(o *options) {
		if src != nil {
			o.remote = src
		}
	}
}

// With registers optional infrastructure or transport Modules (db.Module(), redis.Module(), ...).
func With(mods ...Module) Option {
	return func(o *options) {
		for _, m := range mods {
			if m != nil {
				o.modules = append(o.modules, m)
			}
		}
	}
}

// Run boots configuration, logging, tracing, registered Modules, Service.Setup,
// HTTP/auxiliary servers, config watchers, and blocks until shutdown.
func Run(ctx context.Context, svc Service, opts ...Option) error {
	var o options
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	confPath := o.confPath
	if confPath == "" {
		if env := os.Getenv("CONFIG_FILE"); env != "" {
			confPath = env
		} else {
			confPath = "configs/config.yaml"
		}
	}

	raw, err := config.LoadMap(confPath)
	if err != nil {
		return fmt.Errorf("verticle: load config: %w", err)
	}
	svcKey := strings.ToLower(svc.Name())

	src := o.remote
	if src == nil {
		for _, mod := range o.modules {
			if factory, ok := mod.(ConfigSourceFactory); ok {
				s, err := factory.BuildSource(raw, svc.Name())
				if err != nil {
					return fmt.Errorf("verticle: config center (%s): %w", mod.Section(), err)
				}
				if s != nil {
					src = s
					break
				}
			}
		}
	}

	var gen *remoteGen
	if src != nil {
		gen, err = seedRemote(src)
		if err != nil {
			return fmt.Errorf("verticle: config center: %w", err)
		}
		raw = remoteOverlay(raw, gen, svcKey)
	}

	serviceRaw, _ := raw[svcKey].(map[string]any)
	if gen != nil && gen.svc != nil {
		serviceRaw = gen.svc
	}

	var fc FrameworkConfig
	if err := config.ParseMap(raw, &fc); err != nil {
		return fmt.Errorf("verticle: parse framework config: %w", err)
	}

	if err := obs.Init(svc.Name(), fc.Log.Level); err != nil {
		return fmt.Errorf("verticle: init logging: %w", err)
	}

	warnUnknownFrameworkKeys(ctx, raw, svcKey, &fc, o.modules)

	feature.Configure(fc.Feature)
	if len(fc.Feature) > 0 {
		obs.Info(ctx, "feature flags configured", "count", len(fc.Feature))
	}

	shutdownTrace, err := obs.InitTracing(ctx, svc.Name(), fc.Trace)
	if err != nil {
		return fmt.Errorf("verticle: init tracing: %w", err)
	}
	if fc.Trace.Enabled {
		obs.Info(ctx, "tracing initialized",
			"endpoint", fc.Trace.Endpoint, "sample_ratio", fc.Trace.SampleRatio)
	}

	env := &Env{
		Name:     svc.Name(),
		ConfPath: confPath,
		Metrics:  obs.NewMetrics(),
	}
	env.setServiceSection(serviceRaw)

	// Tracing flushes last (closes unwinding in reverse registration order).
	env.AddCloser(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTrace(cctx); err != nil {
			obs.Warn(cctx, "tracing shutdown", "err", err)
		}
	})

	started := false
	defer func() {
		if !started {
			for i := len(env.closers) - 1; i >= 0; i-- {
				env.closers[i]()
			}
		}
	}()

	for _, mod := range o.modules {
		secKey := strings.ToLower(mod.Section())
		var secRaw map[string]any
		if secKey != "" {
			secRaw, _ = raw[secKey].(map[string]any)
		}
		if err := mod.Init(ctx, secRaw, env); err != nil {
			return fmt.Errorf("verticle: init module %s: %w", mod.Section(), err)
		}
	}

	if err := svc.Setup(ctx, env); err != nil {
		return fmt.Errorf("verticle: setup %s: %w", svc.Name(), err)
	}
	if o.routeList != nil {
		return writeRoutes(svc, fc.HTTP, o.routeList)
	}

	srv := httpx.New(fc.HTTP,
		httpx.WithMetrics(env.Metrics),
		httpx.WithReadyCheck(makeReady(svc, env)),
	)
	srv.Handle("GET", "/version", versionHandler(svc.Name()))
	if err := svc.BuildRouter(srv); err != nil {
		return fmt.Errorf("verticle: build router %s: %w", svc.Name(), err)
	}

	for _, hook := range env.afterSetup {
		if err := hook(svc); err != nil {
			return fmt.Errorf("verticle: after-setup %s: %w", svc.Name(), err)
		}
	}

	a := app.New(svc.Name())
	a.ServeHTTP(srv)
	for _, s := range env.servers {
		a.Serve(s.name, s.addr, s.serve, s.shutdown)
	}
	for _, b := range env.blocks {
		a.Block(b.name, b.fn)
	}
	if src != nil && gen != nil {
		boot := *gen
		a.Block("config-center", func(bctx context.Context) error {
			return watchRemote(bctx, src, &boot, svc, env)
		})
	}
	a.AddDrain(func(dctx context.Context) error {
		return task.MainDrainer.Wait(dctx)
	})
	for _, c := range env.closers {
		a.AddCloser(c)
	}

	if !o.noWatch {
		stopWatch := watchConfig(ctx, confPath, svc, env)
		defer stopWatch()
	}

	started = true
	obs.Info(ctx, "service started", "name", svc.Name(), "conf", confPath)
	return a.Run(ctx)
}

func warnUnknownFrameworkKeys(ctx context.Context, raw map[string]any, svcKey string, fc *FrameworkConfig, mods []Module) {
	skip := make(map[string]struct{}, len(mods)+1)
	if svcKey != "" {
		skip[svcKey] = struct{}{}
	}
	for _, m := range mods {
		if k := strings.ToLower(m.Section()); k != "" {
			skip[k] = struct{}{}
		}
	}
	fw := make(map[string]any, len(raw))
	for k, v := range raw {
		if _, ignored := skip[k]; !ignored {
			fw[k] = v
		}
	}
	for _, key := range config.UnknownKeys(fw, fc) {
		obs.Warn(ctx, "unknown framework config key", "key", key)
	}
}

func writeRoutes(svc Service, httpCfg httpx.Config, w io.Writer) error {
	if httpCfg.Addr == "" {
		httpCfg.Addr = ":0"
	}
	srv := httpx.New(httpCfg)
	srv.Handle("GET", "/version", versionHandler(svc.Name()))
	if err := svc.BuildRouter(srv); err != nil {
		return fmt.Errorf("verticle: build router %s: %w", svc.Name(), err)
	}
	if _, err := fmt.Fprintf(w, "%s routes\n\n", svc.Name()); err != nil {
		return err
	}
	return srv.WriteRoutes(w)
}

func makeReady(svc Service, env *Env) func(context.Context) error {
	return func(ctx context.Context) error {
		for _, rc := range env.readyChecks {
			if err := rc.fn(ctx); err != nil {
				return fmt.Errorf("%s: %w", rc.name, err)
			}
		}
		if r, ok := svc.(ReadyChecker); ok {
			return r.Ready(ctx)
		}
		return nil
	}
}

func watchConfig(ctx context.Context, path string, svc Service, env *Env) (stop func()) {
	w, err := fsnotify.NewWatcher()
	if err != nil {
		obs.Warn(ctx, "config watch unavailable", "err", err)
		return func() {}
	}
	if err := w.Add(filepath.Dir(path)); err != nil {
		obs.Warn(ctx, "config watch unavailable", "err", err)
		_ = w.Close()
		return func() {}
	}

	base := filepath.Base(path)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var timer *time.Timer
		var timerCh <-chan time.Time

		reload := func() {
			raw, err := config.LoadMap(path)
			if err != nil {
				obs.Warn(ctx, "config reload failed", "err", err)
				return
			}
			section, _ := raw[strings.ToLower(svc.Name())].(map[string]any)
			env.setServiceSection(section)
			if cw, ok := svc.(ConfigWatcher); ok {
				cw.OnServiceConfigChange(section)
			}
			obs.Info(ctx, "config reloaded")
		}

		for {
			select {
			case <-ctx.Done():
				if timer != nil {
					timer.Stop()
				}
				return
			case <-timerCh:
				timerCh = nil
				reload()
			case ev, ok := <-w.Events:
				if !ok {
					if timer != nil {
						timer.Stop()
					}
					return
				}
				name := filepath.Base(ev.Name)
				if name != base && name != "..data" {
					continue
				}
				if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) == 0 {
					continue
				}
				if timer == nil {
					timer = time.NewTimer(100 * time.Millisecond)
				} else {
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					timer.Reset(100 * time.Millisecond)
				}
				timerCh = timer.C
			case err, ok := <-w.Errors:
				if !ok {
					return
				}
				obs.Warn(ctx, "config watch error", "err", err)
			}
		}
	}()

	return func() {
		_ = w.Close()
		<-done
	}
}
