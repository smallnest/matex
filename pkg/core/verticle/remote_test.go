package verticle

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

type gen = [2]map[string]any

type fakeSource struct {
	fw, svc map[string]any
	err     error
	push    chan gen
	watches atomic.Int32
	timeout time.Duration
}

func newFakeSource(fw, svc map[string]any) *fakeSource {
	return &fakeSource{fw: fw, svc: svc, push: make(chan gen, 4)}
}

func (f *fakeSource) Timeout() time.Duration { return f.timeout }

func (f *fakeSource) Load(ctx context.Context) (map[string]any, map[string]any, error) {
	if f.err != nil {
		return nil, nil, f.err
	}
	return f.fw, f.svc, nil
}

func (f *fakeSource) Watch(ctx context.Context, onChange func(fw, svc map[string]any)) error {
	f.watches.Add(1)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case g := <-f.push:
			onChange(g[0], g[1])
		}
	}
}

type fakeFactoryModule struct {
	section string
	src     ConfigSource
}

func (m fakeFactoryModule) Section() string { return m.section }
func (m fakeFactoryModule) Init(context.Context, map[string]any, *Env) error {
	return nil
}
func (m fakeFactoryModule) BuildSource(map[string]any, string) (ConfigSource, error) {
	return m.src, nil
}

type reloadService struct {
	fakeService
	greeting atomic.Value
	reloads  chan string
}

func (s *reloadService) Setup(ctx context.Context, env *Env) error {
	if err := s.fakeService.Setup(ctx, env); err != nil {
		return err
	}
	if s.reloads == nil {
		return nil
	}
	var cfg struct {
		Greeting string `json:"greeting" default:"file"`
	}
	if err := env.DecodeService(&cfg); err != nil {
		return err
	}
	s.greeting.Store(cfg.Greeting)
	return nil
}

func (s *reloadService) OnServiceConfigChange(raw map[string]any) {
	g, _ := raw["greeting"].(string)
	s.greeting.Store(g)
	select {
	case s.reloads <- g:
	default:
	}
}

func startRun(t *testing.T, svc *reloadService, conf string, opts ...Option) {
	t.Helper()
	prevLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prevLogger) })
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- Run(ctx, svc, append([]Option{WithConf(conf), WithoutConfigWatch()}, opts...)...) }()
	t.Cleanup(func() {
		cancel()
		if err := <-errCh; err != nil {
			t.Errorf("Run returned %v", err)
		}
	})
	deadline := time.Now().Add(10 * time.Second)
	for svc.router.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("Run never built the router")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func warnConf(t *testing.T) string {
	t.Helper()
	return writeConf(t, "http:\n  addr: \""+freeAddr(t)+"\"\nlog:\n  level: warn\nsvc:\n  greeting: from-file\n")
}

func TestRunUsesConfigCenterServiceSection(t *testing.T) {
	svc := &reloadService{reloads: make(chan string, 4)}
	svc.name = "svc"
	src := newFakeSource(map[string]any{"log": map[string]any{"level": "warn"}}, map[string]any{"greeting": "from-center"})

	startRun(t, svc, warnConf(t), WithConfig(src))

	if got := svc.greeting.Load(); got != "from-center" {
		t.Fatalf("boot greeting = %v, want the center's value", got)
	}
	deadline := time.Now().Add(2 * time.Second)
	for src.watches.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := src.watches.Load(); n != 1 {
		t.Fatalf("source watched %d times, want 1", n)
	}
}

func TestRunAppliesCenterServiceChangesLive(t *testing.T) {
	svc := &reloadService{reloads: make(chan string, 4)}
	svc.name = "svc"
	src := newFakeSource(map[string]any{}, map[string]any{"greeting": "v1"})

	startRun(t, svc, warnConf(t), WithConfig(src))

	src.push <- gen{map[string]any{}, map[string]any{"greeting": "v2"}}
	deadline := time.Now().Add(5 * time.Second)
	for svc.greeting.Load() != "v2" {
		if time.Now().After(deadline) {
			t.Fatalf("greeting = %v, the service section change never reached the service", svc.greeting.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRunKeepsFileSectionWithoutServiceData(t *testing.T) {
	svc := &reloadService{reloads: make(chan string, 4)}
	svc.name = "svc"
	src := newFakeSource(map[string]any{"log": map[string]any{"level": "warn"}}, nil)

	startRun(t, svc, warnConf(t), WithConfig(src))

	if got := svc.greeting.Load(); got != "from-file" {
		t.Fatalf("greeting = %v, want the file's value", got)
	}
}

func TestRunFailsWhenConfigCenterFails(t *testing.T) {
	svc := &reloadService{reloads: make(chan string, 1)}
	svc.name = "svc"
	src := &fakeSource{err: errors.New("unauthorized")}

	prevLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prevLogger) })

	err := Run(context.Background(), svc, WithConf(warnConf(t)), WithoutConfigWatch(), WithConfig(src))
	if err == nil {
		t.Fatal("Run succeeded with a failing config center")
	}
}

type blockingTimeoutSource struct{ d time.Duration }

func (b blockingTimeoutSource) Timeout() time.Duration { return b.d }
func (blockingTimeoutSource) Load(ctx context.Context) (map[string]any, map[string]any, error) {
	<-ctx.Done()
	return nil, nil, ctx.Err()
}
func (blockingTimeoutSource) Watch(context.Context, func(fw, svc map[string]any)) error {
	return nil
}

func TestRunHonorsConfigSourceTimeoutViaModuleFactory(t *testing.T) {
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })

	svc := &reloadService{reloads: make(chan string, 1)}
	svc.name = "svc"
	mod := fakeFactoryModule{section: "customcenter", src: blockingTimeoutSource{d: 100 * time.Millisecond}}

	start := time.Now()
	err := Run(context.Background(), svc, WithConf(warnConf(t)), WithoutConfigWatch(), With(mod))
	if err == nil {
		t.Fatal("Run succeeded when config source timed out")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("boot timeout was not honored: %v", time.Since(start))
	}
}
