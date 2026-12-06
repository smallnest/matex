// Package verticle defines the matex service abstraction: a deployment
// unit is a Service with a name, a setup phase and a router phase. Run
// drives the whole lifecycle.
//
// The name is load-bearing: it prefixes logs and metrics, and it
// selects the service-specific section of the config file (a section
// whose key equals the lowercased name).
//
// Run sequence (fail-fast on every step):
//
//  1. load config.yaml (path from WithConf / CONFIG_FILE / default),
//     overlaid by the remote config center when one is given
//     1b. remote config center (optional)  — the file's `nacos:` section or
//     WithConfig; merged over the file before decoding
//  2. obs.Init(name, level)            — logging comes first
//  3. init infra (db/redis/memcache/kafka producer/auth verifier — only
//     the sections that are configured; the rest stay nil) plus the
//     metrics registry
//  4. svc.Setup(ctx, env)              — service-specific state (runs
//     after env.Metrics exists, so services can register custom metrics)
//  5. httpx server + /healthz /readyz /metrics
//  6. svc.BuildRouter(srv)             — register routes
//  7. serve; watch the config file (and the config center, if given) and
//     notify svc of service-section changes (ConfigWatcher)
//  8. SIGINT/SIGTERM → graceful shutdown (env blocks → infra close)
//
// # Example
//
//	type DemoService struct{ hello *helloworld.Service }
//
//	func (s *DemoService) Name() string { return "demo" }
//	func (s *DemoService) Setup(ctx context.Context, env *verticle.Env) error {
//	    var cfg DemoConfig
//	    if err := env.DecodeService(&cfg); err != nil { return err }
//	    db, _ := env.DB()
//	    redis, _ := env.Redis()
//	    s.hello = helloworld.New(helloworld.Deps{DB: db, Redis: redis, ...})
//	    return nil
//	}
//	func (s *DemoService) BuildRouter(s *httpx.Server) error {
//	    h := helloworld.NewHandler(s.hello) // parameter shadowing kept simple
//	    s.Handle("GET", "/api/v1/hello/{name}", h.Greet)
//	    return nil
//	}
//
//	func main() { verticle.Run(ctx, &DemoService{}) }
package verticle

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
	rpcxclient "github.com/smallnest/rpcx/client"
	rpcxserver "github.com/smallnest/rpcx/server"
	"google.golang.org/grpc"

	"github.com/smallnest/matex/pkg/core/app"
	"github.com/smallnest/matex/pkg/core/auth"
	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/feature"
	"github.com/smallnest/matex/pkg/core/grpcx"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/kafka"
	"github.com/smallnest/matex/pkg/core/memcache"
	"github.com/smallnest/matex/pkg/core/nacos"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/redis"
	"github.com/smallnest/matex/pkg/core/rpcx"
	"github.com/smallnest/matex/pkg/core/task"
)

// Service is the deployment-unit contract.
type Service interface {
	// Name returns the service name: config section key, log prefix,
	// metrics label. Keep it stable and lowercase.
	Name() string

	// Setup initializes service state. Infra that was configured is
	// already available on env (nil when the section was absent).
	Setup(ctx context.Context, env *Env) error

	// BuildRouter registers routes on the HTTP server.
	BuildRouter(s *httpx.Server) error
}

// ConfigWatcher is the optional hot-reload hook.
type ConfigWatcher interface {
	// OnServiceConfigChange is called with the new service section
	// after the config file or the config center changed. Decode it with
	// config.ParseMap(raw, &cfg); in a config-center deployment the
	// section is already a decode of the center's doc, so a re-decode
	// reports the center's key names, not tag-level errors.
	OnServiceConfigChange(raw map[string]any)
}

// ReadyChecker is the optional readiness override. The default ready
// check pings every initialized infra client.
type ReadyChecker interface {
	Ready(ctx context.Context) error
}

// GRPCRegistrar is implemented by services that expose gRPC endpoints.
// Run creates the gRPC server (when the `grpc` section is configured)
// and calls RegisterGRPC before serving. Register your generated
// service impls here, e.g. pb.RegisterGreeterServer(s, &greeter{}).
type GRPCRegistrar interface {
	RegisterGRPC(s *grpc.Server)
}

// RPCXRegistrar is implemented by services that expose rpcx endpoints.
// Run creates the rpcx server (when the `rpcx` section is configured)
// and calls RegisterRPCX before serving, e.g.
// s.RegisterName("Greeter", &greeter{}, "").
type RPCXRegistrar interface {
	RegisterRPCX(s *rpcxserver.Server) error
}

// FrameworkConfig is the shared (non-service) part of config.yaml.
type FrameworkConfig struct {
	HTTP     httpx.Config    `json:"http"`
	GRPC     grpcx.Config    `json:"grpc" optional:""`
	RPCX     rpcx.Config     `json:"rpcx" optional:""`
	Auth     auth.Config     `json:"auth" optional:""`
	Trace    obs.TraceConfig `json:"trace" optional:""`
	Log      obs.LogConfig   `json:"log"`
	DB       db.Config       `json:"db" optional:""`
	Redis    redis.Config    `json:"redis" optional:""`
	Memcache memcache.Config `json:"memcache" optional:""`
	Kafka    kafka.Config    `json:"kafka" optional:""`
	// Nacos is the `nacos:` section: it says where the config center is,
	// so it can only come from the local file.
	Nacos nacos.Config `json:"nacos" optional:""`
	// Feature is the `feature:` section: flag name -> on/off. It feeds
	// pkg/core/feature at startup (env FEATURE_<NAME> and runtime
	// feature.Set still take precedence).
	Feature map[string]bool `json:"feature" optional:""`
}

// Env carries the initialized infrastructure and service utilities into
// Setup. The infra handles are private: a service reads them through the
// accessors — RequireDB/RequireRedis/RequireMemcache/RequireKafka fail the
// boot when the config section was absent, DB()/Redis()/Memcache()/Kafka()
// report availability with a comma-ok. The nil-check convention
// (`if env.DB != nil`) is gone; the accessors are the seam, so a future
// change cannot silently reintroduce it.
type Env struct {
	Name     string
	ConfPath string

	db       *db.DB
	redis    *redis.Client
	memcache *memcache.Client
	kafka    *kafka.Producer
	Auth     *auth.Verifier
	KafkaCfg kafka.Config
	GRPCCfg  grpcx.Config
	RPCXCfg  rpcx.Config
	Metrics  *obs.Metrics

	section envSection
	blocks  []block
	closers []func()
}

// RequireDB returns the database, failing the boot when the `db:` config
// section was absent. Call it in Setup when the service needs the DB.
func (e *Env) RequireDB() (*db.DB, error) {
	if e.db == nil {
		return nil, errors.New("verticle: db is not configured (no `db:` section in config.yaml)")
	}
	return e.db, nil
}

// DB reports the database and whether it was configured.
func (e *Env) DB() (*db.DB, bool) { return e.db, e.db != nil }

// RequireRedis returns the redis client, failing the boot when the `redis:`
// config section was absent.
func (e *Env) RequireRedis() (*redis.Client, error) {
	if e.redis == nil {
		return nil, errors.New("verticle: redis is not configured (no `redis:` section in config.yaml)")
	}
	return e.redis, nil
}

// Redis reports the redis client and whether it was configured.
func (e *Env) Redis() (*redis.Client, bool) { return e.redis, e.redis != nil }

// RequireMemcache returns the memcache client, failing the boot when the
// `memcache:` config section was absent.
func (e *Env) RequireMemcache() (*memcache.Client, error) {
	if e.memcache == nil {
		return nil, errors.New("verticle: memcache is not configured (no `memcache:` section in config.yaml)")
	}
	return e.memcache, nil
}

// Memcache reports the memcache client and whether it was configured.
func (e *Env) Memcache() (*memcache.Client, bool) { return e.memcache, e.memcache != nil }

// RequireKafka returns the kafka producer, failing the boot when the `kafka:`
// config section was absent.
func (e *Env) RequireKafka() (*kafka.Producer, error) {
	if e.kafka == nil {
		return nil, errors.New("verticle: kafka is not configured (no `kafka:` section in config.yaml)")
	}
	return e.kafka, nil
}

// Kafka reports the kafka producer and whether it was configured.
func (e *Env) Kafka() (*kafka.Producer, bool) { return e.kafka, e.kafka != nil }

type block struct {
	name string
	fn   func(ctx context.Context) error
}

// Block registers a background task for the service (e.g. a kafka
// consumer loop). See app.App.Block.
func (e *Env) Block(name string, fn func(ctx context.Context) error) {
	e.blocks = append(e.blocks, block{name: name, fn: fn})
}

// AddCloser registers cleanup for the service (reverse order at
// shutdown). Infrastructure closers are added by Run itself.
func (e *Env) AddCloser(f func()) { e.closers = append(e.closers, f) }

// DecodeService decodes the service section of config.yaml into v
// (same tag semantics as config.Load).
func (e *Env) DecodeService(v any) error {
	return config.ParseMap(e.section.get(), v)
}

// GRPCClient dials a peer gRPC service and registers the connection for
// shutdown cleanup. Call it in Setup to initialize clients; target is a
// host:port or a K8s Service DNS name. The connection is fail-fast: it
// is verified READY within grpc.dial_timeout before returning.
func (e *Env) GRPCClient(ctx context.Context, target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	timeout := e.GRPCCfg.DialTimeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := grpcx.Dial(ctx, target, opts...)
	if err != nil {
		return nil, err
	}
	e.AddCloser(func() { _ = conn.Close() })
	return conn, nil
}

// RPCXClient creates a peer-to-peer rpcx client and registers it for
// shutdown cleanup. target is "network@host:port" or "host:port" (tcp
// default). Call it in Setup to initialize clients.
func (e *Env) RPCXClient(servicePath, target string) (rpcxclient.XClient, error) {
	c, err := rpcx.PeerClient(servicePath, target)
	if err != nil {
		return nil, err
	}
	e.AddCloser(func() { _ = c.Close() })
	return c, nil
}

// RPCXClientWith creates an rpcx client with a custom discovery (etcd,
// consul, multiple-server, ...) and registers it for shutdown cleanup.
func (e *Env) RPCXClientWith(servicePath string, d rpcxclient.ServiceDiscovery) rpcxclient.XClient {
	c := rpcx.NewClient(servicePath, d)
	e.AddCloser(func() { _ = c.Close() })
	return c
}

// setServiceSection swaps the service section (called by the watcher).
func (e *Env) setServiceSection(m map[string]any) { e.section.set(m) }

type options struct {
	confPath  string
	noWatch   bool
	remote    ConfigSource
	routeList io.Writer
}

// Option customizes Run.
type Option func(*options)

// WithConf pins the config path (falls back to CONFIG_FILE env and
// then configs/config.yaml).
func WithConf(path string) Option {
	return func(o *options) {
		if path != "" {
			o.confPath = path
		}
	}
}

// WithoutConfigWatch disables the config-file hot reload.
func WithoutConfigWatch() Option { return func(o *options) { o.noWatch = true } }

// WithRouteList makes Run list the service's routes — the same router
// BuildRouter registers — and exit, without serving. Service binaries can
// define a -routes flag (RouteListFlag) and pass WithRouteList(os.Stdout)
// so `<binary> -routes` prints the active route table.
func WithRouteList(w io.Writer) Option { return func(o *options) { o.routeList = w } }

// RouteListFlag is the flag a service binary defines with flag.Bool and
// passes as WithRouteList(os.Stdout) when set: `<service> -routes`.
const RouteListFlag = "routes"

// routeList is the writer of opts.RouteList (WithRouteList).
func writeRoutes(svc Service, httpCfg httpx.Config, w io.Writer) error {
	// Setup may need infrastructure, so Run has already opened what the
	// config asked for and run Setup. A service whose Setup requires a DB
	// needs the DB configured even to list routes; that is the price of
	// listing the real router instead of a static guess.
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

// WithConfig merges a config center over the local file. Pass the value
// returned by nacos.New; a nil source means "no config center".
func WithConfig(src ConfigSource) Option {
	return func(o *options) {
		if src != nil {
			o.remote = src
		}
	}
}

// Run drives the whole service lifecycle. It blocks until shutdown.
//
// Cross-process trace propagation is automatic for every server and client
// Run wires: HTTP (via obs), gRPC (grpcx interceptors) and rpcx (a server
// plugin plus a client wrapper) all continue the caller's W3C trace context
// and are no-ops unless obs tracing is enabled.
func Run(ctx context.Context, svc Service, opts ...Option) error {
	var o options
	for _, fn := range opts {
		fn(&o)
	}
	confPath := o.confPath
	if confPath == "" {
		if env := os.Getenv("CONFIG_FILE"); env != "" {
			confPath = env
		} else {
			confPath = "configs/config.yaml"
		}
	}

	// Step 1: config. The local file is the base; a config center, when
	// given, overlays its framework keys and the service section.
	raw, err := config.LoadMap(confPath)
	if err != nil {
		return fmt.Errorf("verticle: load config: %w", err)
	}
	svcKey := strings.ToLower(svc.Name())
	var gen *remoteGen
	var gens chan remoteGen
	var stopRemote context.CancelFunc
	src := o.remote
	if src == nil {
		// The `nacos:` section lives in the file only: it says where the
		// center is, so the center cannot say it.
		var nc cfgNacos
		if err := config.ParseMap(raw, &nc); err != nil {
			return fmt.Errorf("verticle: parse nacos config: %w", err)
		}
		if nc.Nacos.ServerAddr != "" {
			c, err := nacos.New(nc.Nacos, svc.Name())
			if err != nil {
				return fmt.Errorf("verticle: config center: %w", err)
			}
			src = c
		}
	}
	var serviceRaw map[string]any
	if src != nil {
		var err error
		if gen, gens, stopRemote, err = seed(src); err != nil {
			return fmt.Errorf("verticle: config center: %w", err)
		}
		raw = remoteOverlay(raw, gen, svcKey)
	}
	serviceRaw, _ = raw[svcKey].(map[string]any)
	if gen != nil && gen.svc != nil {
		// A service DataID owns the section: it is not a framework section
		// and never reaches the framework decode below.
		serviceRaw = gen.svc
	}
	var fc FrameworkConfig
	if err := config.ParseMap(raw, &fc); err != nil {
		return fmt.Errorf("verticle: parse framework config: %w", err)
	}

	// Step 2: logging first
	if err := obs.Init(svc.Name(), fc.Log.Level); err != nil {
		return fmt.Errorf("verticle: init logging: %w", err)
	}

	// Unknown framework keys are typos that would otherwise be silently
	// ignored while the deployment believes it changed something. Warn
	// (not fail): a newer key in front of an older binary must not break it.
	fw := make(map[string]any, len(raw))
	for k, v := range raw {
		if k != strings.ToLower(svc.Name()) {
			fw[k] = v
		}
	}
	for _, key := range config.UnknownKeys(fw, &fc) {
		obs.Warn(ctx, "unknown framework config key", "key", key)
	}

	// Feature flags, before any component can read them.
	feature.Configure(fc.Feature)
	if len(fc.Feature) > 0 {
		obs.Info(ctx, "feature flags configured", "count", len(fc.Feature))
	}

	// Step 2b: tracing, before any component can produce a span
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
		KafkaCfg: fc.Kafka,
		GRPCCfg:  fc.GRPC,
		RPCXCfg:  fc.RPCX,
	}
	env.setServiceSection(serviceRaw)
	// Metrics exist before Setup so services can register custom
	// collectors there (env.Metrics.Counter/Gauge/Histogram).
	env.Metrics = obs.NewMetrics()

	// Step 3: infrastructure (fail-fast; only configured sections)
	if fc.DB.DSN != "" {
		p, err := db.Open(ctx, fc.DB)
		if err != nil {
			return fmt.Errorf("verticle: init db: %w", err)
		}
		env.db = p
		obs.Info(ctx, "db initialized")
	}
	if fc.Redis.Addr != "" {
		rc, err := redis.Open(fc.Redis)
		if err != nil {
			return fmt.Errorf("verticle: init redis: %w", err)
		}
		env.redis = rc
		obs.Info(ctx, "redis initialized", "addr", fc.Redis.Addr)
	}
	if len(fc.Memcache.Addrs) > 0 {
		env.memcache = memcache.Open(fc.Memcache)
		obs.Info(ctx, "memcache initialized", "addrs", fc.Memcache.Addrs)
	}
	if len(fc.Kafka.Brokers) > 0 {
		p, err := kafka.NewProducer(fc.Kafka)
		if err != nil {
			return fmt.Errorf("verticle: init kafka: %w", err)
		}
		env.kafka = p
		obs.Info(ctx, "kafka producer initialized", "brokers", fc.Kafka.Brokers)
	}
	// Auth is built when either verification mode is configured; services
	// opt in by using env.Auth.Middleware() in BuildRouter.
	if fc.Auth.Secret != "" || fc.Auth.JWKSURL != "" {
		v, err := auth.New(fc.Auth)
		if err != nil {
			return fmt.Errorf("verticle: init auth: %w", err)
		}
		env.Auth = v
		obs.Info(ctx, "auth initialized", "mode", authMode(fc.Auth))
	}

	closeInfra := func() {
		for i := len(env.closers) - 1; i >= 0; i-- {
			env.closers[i]()
		}
		if env.kafka != nil {
			env.kafka.Close()
		}
		if env.redis != nil {
			_ = env.redis.Close()
		}
		if env.db != nil {
			_ = env.db.Close()
		}
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTrace(cctx)
		if stopRemote != nil {
			stopRemote()
		}
	}

	// Step 4: service setup
	if err := svc.Setup(ctx, env); err != nil {
		closeInfra()
		return fmt.Errorf("verticle: setup %s: %w", svc.Name(), err)
	}
	if o.routeList != nil {
		defer closeInfra()
		return writeRoutes(svc, fc.HTTP, o.routeList)
	}

	// Step 5/6: http server + routes
	srv := httpx.New(fc.HTTP,
		httpx.WithMetrics(env.Metrics),
		httpx.WithLogger(slog.Default().With("service", svc.Name())),
		httpx.WithReadyCheck(makeReady(svc, env)),
	)
	// Registered before BuildRouter, so it lands outside whatever
	// middleware the service adds — introspection should not need a token.
	srv.Handle("GET", "/version", versionHandler(svc.Name()))
	if err := svc.BuildRouter(srv); err != nil {
		return fmt.Errorf("verticle: build router %s: %w", svc.Name(), err)
	}

	// Step 6b: gRPC server + registration (optional)
	// A service that registers nothing gets no listener: a port with no
	// services only invites misrouted traffic and a false sense of health.
	var grpcSrv *grpcx.Server
	if r, ok := svc.(GRPCRegistrar); ok && fc.GRPC.Addr != "" {
		grpcSrv, err = grpcx.New(fc.GRPC)
		if err != nil {
			return fmt.Errorf("verticle: init grpc: %w", err)
		}
		r.RegisterGRPC(grpcSrv.GRPC())
		obs.Info(ctx, "grpc services registered", "addr", fc.GRPC.Addr)
	} else if fc.GRPC.Addr != "" {
		obs.Warn(ctx, "grpc section configured but service does not implement GRPCRegistrar; not listening", "addr", fc.GRPC.Addr)
	}

	// Step 6c: rpcx server + registration (optional)
	// Same rule as gRPC: no registrar, no listener.
	var rpcxSrv *rpcx.Server
	if r, ok := svc.(RPCXRegistrar); ok && fc.RPCX.Addr != "" {
		rpcxSrv = rpcx.New(fc.RPCX)
		if err := r.RegisterRPCX(rpcxSrv.RPCX()); err != nil {
			return fmt.Errorf("verticle: register rpcx %s: %w", svc.Name(), err)
		}
		obs.Info(ctx, "rpcx services registered", "addr", rpcxSrv.Addr())
	} else if fc.RPCX.Addr != "" {
		obs.Warn(ctx, "rpcx section configured but service does not implement RPCXRegistrar; not listening", "addr", fc.RPCX.Addr)
	}

	// Step 7: run
	a := app.New(svc.Name())

	// Tracing shuts down last so the final span batch still flushes —
	// closers unwind in reverse registration order.
	a.AddCloser(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTrace(cctx); err != nil {
			obs.Warn(cctx, "tracing shutdown", "err", err)
		}
	})

	a.ServeHTTP(srv)
	if grpcSrv != nil {
		a.Serve("grpc", fc.GRPC.Addr, grpcSrv.Serve, grpcSrv.Shutdown)
	}
	if rpcxSrv != nil {
		a.Serve("rpcx", rpcxSrv.Addr(), rpcxSrv.Serve, rpcxSrv.Shutdown)
	}
	for _, b := range env.blocks {
		a.Block(b.name, b.fn)
	}
	// Work started from requests with task.Background (and async event
	// listeners) finishes here, after the servers stopped and before any
	// closer shuts the infrastructure it uses. Work that outlasts the
	// drain is lost — Background is not durable, queues are.
	a.AddDrain(func(ctx context.Context) error {
		return task.MainDrainer.Wait(ctx)
	})
	// infrastructure closers first (outermost), then service closers:
	// shutdown unwinds in reverse, so services close before infra.
	if env.kafka != nil {
		a.AddCloser(env.kafka.Close)
	}
	if env.redis != nil {
		a.AddCloser(func() { _ = env.redis.Close() })
	}
	if env.db != nil {
		a.AddCloser(func() { _ = env.db.Close() })
	}
	for _, c := range env.closers {
		a.AddCloser(c)
	}

	if !o.noWatch {
		stopWatch := watchConfig(ctx, confPath, svc, env)
		defer stopWatch()
	}
	if gen != nil {
		// The source's subscription outlives the first-fetch budget; it
		// now ends with the process.
		boot := *gen
		go applyRemoteLive(ctx, gens, &boot, svc, env)
		go func() {
			<-ctx.Done()
			stopRemote()
		}()
	}

	obs.Info(ctx, "service started", "name", svc.Name(), "conf", confPath)
	return a.Run(ctx)
}

// authMode names the configured verification mode for logs.
func authMode(cfg auth.Config) string {
	if cfg.JWKSURL != "" {
		return "jwks"
	}
	return "hmac"
}

// makeReady builds the readiness check: pings initialized infra, then
// defers to the service's ReadyChecker if implemented.
func makeReady(svc Service, env *Env) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		if env.db != nil {
			if err := env.db.Ping(ctx); err != nil {
				return fmt.Errorf("db: %w", err)
			}
		}
		if env.redis != nil {
			if err := env.redis.Ping(ctx); err != nil {
				return fmt.Errorf("redis: %w", err)
			}
		}
		// memcache has no ping; an unread key proves the server answers.
		if env.memcache != nil {
			if _, _, err := memcache.GetJSON[struct{}](env.memcache, "matex:readyz"); err != nil {
				return fmt.Errorf("memcache: %w", err)
			}
		}
		if rc, ok := svc.(ReadyChecker); ok {
			return rc.Ready(ctx)
		}
		return nil
	}
}

// watchConfig reloads the config file on changes and notifies the
// service. The 100ms debounce absorbs editors' write-then-rename
// sequences (editors commonly write a temp file and rename it).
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
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-w.Events:
				if !ok {
					return
				}
				if filepath.Base(ev.Name) != base {
					continue
				}
				if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) == 0 {
					continue
				}
				time.Sleep(100 * time.Millisecond)
				raw, err := config.LoadMap(path)
				if err != nil {
					obs.Warn(ctx, "config reload failed", "err", err)
					continue
				}
				section, _ := raw[strings.ToLower(svc.Name())].(map[string]any)
				env.setServiceSection(section)
				if cw, ok := svc.(ConfigWatcher); ok {
					cw.OnServiceConfigChange(section)
				}
				obs.Info(ctx, "config reloaded")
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
