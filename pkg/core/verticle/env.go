package verticle

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"

	"github.com/smallnest/matex/pkg/core/config"
	"github.com/smallnest/matex/pkg/core/obs"
)

// Module plugs an optional infrastructure component into verticle.Run.
// Each driver/transport package provides a Module() constructor so services
// only link the dependencies they actually import.
type Module interface {
	Section() string
	Init(ctx context.Context, raw map[string]any, env *Env) error
}

type block struct {
	name string
	fn   func(context.Context) error
}

type serverSpec struct {
	name     string
	addr     string
	serve    func() error
	shutdown func(context.Context) error
}

type readySpec struct {
	name string
	fn   func(context.Context) error
}

// Env carries initialized framework utilities, typed module handles, and
// lifecycle registrations into Service.Setup.
type Env struct {
	Name     string
	ConfPath string
	Metrics  *obs.Metrics

	mu          sync.Mutex
	values      map[reflect.Type]any
	section     atomic.Pointer[map[string]any]
	servers     []serverSpec
	readyChecks []readySpec
	afterSetup  []func(Service) error
	blocks      []block
	closers     []func()
}

// Provide stores an infrastructure handle of type T on env.
func Provide[T any](env *Env, val T) {
	if env == nil {
		return
	}
	t := reflect.TypeFor[T]()
	env.mu.Lock()
	if env.values == nil {
		env.values = make(map[reflect.Type]any)
	}
	env.values[t] = val
	env.mu.Unlock()
}

// From retrieves a handle of type T previously registered on env.
func From[T any](env *Env) (T, bool) {
	var zero T
	if env == nil {
		return zero, false
	}
	t := reflect.TypeFor[T]()
	env.mu.Lock()
	raw, ok := env.values[t]
	env.mu.Unlock()
	if !ok {
		return zero, false
	}
	v, ok := raw.(T)
	return v, ok
}

// Require retrieves a handle of type T from env or fails startup if absent.
func Require[T any](env *Env) (T, error) {
	v, ok := From[T](env)
	if !ok {
		var zero T
		return zero, fmt.Errorf("verticle: %s is not configured", reflect.TypeFor[T]())
	}
	return v, nil
}

// DecodeService decodes the service's section of configuration into v.
func (e *Env) DecodeService(v any) error {
	var sec map[string]any
	if p := e.section.Load(); p != nil && *p != nil {
		sec = *p
	}
	return config.ParseMap(sec, v)
}

func (e *Env) setServiceSection(m map[string]any) {
	cp := m
	e.section.Store(&cp)
}

// Block registers a background worker managed by the service lifecycle.
func (e *Env) Block(name string, fn func(context.Context) error) {
	e.blocks = append(e.blocks, block{name: name, fn: fn})
}

// Serve registers an auxiliary server (e.g. gRPC or rpcx) managed alongside HTTP.
func (e *Env) Serve(name, addr string, serve func() error, shutdown func(context.Context) error) {
	e.servers = append(e.servers, serverSpec{name: name, addr: addr, serve: serve, shutdown: shutdown})
}

// AddReadyCheck appends a dependency health check evaluated on GET /readyz.
func (e *Env) AddReadyCheck(name string, fn func(context.Context) error) {
	e.readyChecks = append(e.readyChecks, readySpec{name: name, fn: fn})
}

// OnAfterSetup registers a hook invoked after Service.Setup when serving starts.
func (e *Env) OnAfterSetup(fn func(Service) error) {
	e.afterSetup = append(e.afterSetup, fn)
}

// AddCloser appends a cleanup hook run in reverse order on shutdown or setup failure.
func (e *Env) AddCloser(fn func()) {
	if fn != nil {
		e.closers = append(e.closers, fn)
	}
}
