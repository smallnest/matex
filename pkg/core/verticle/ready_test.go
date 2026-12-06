package verticle

import (
	"context"
	"errors"
	"testing"
)

type readyCheckService struct{ Service }

type failingReadyService struct {
	Service
	err error
}

func (f *failingReadyService) Ready(context.Context) error { return f.err }

func TestReadyChecksEveryRegisteredDependency(t *testing.T) {
	svc := &readyCheckService{}

	t.Run("nothing configured", func(t *testing.T) {
		if err := makeReady(svc, &Env{})(t.Context()); err != nil {
			t.Fatalf("ready without checks: %v", err)
		}
	})

	t.Run("all checks pass", func(t *testing.T) {
		env := &Env{}
		env.AddReadyCheck("db", func(context.Context) error { return nil })
		env.AddReadyCheck("redis", func(context.Context) error { return nil })
		if err := makeReady(svc, env)(t.Context()); err != nil {
			t.Fatalf("ready with healthy checks: %v", err)
		}
	})

	t.Run("failing dependency fails readyz", func(t *testing.T) {
		env := &Env{}
		env.AddReadyCheck("db", func(context.Context) error { return nil })
		env.AddReadyCheck("memcache", func(context.Context) error { return errors.New("connection refused") })
		if err := makeReady(svc, env)(t.Context()); err == nil {
			t.Fatal("ready must fail when dependency fails")
		}
	})

	t.Run("ReadyChecker override runs after module checks", func(t *testing.T) {
		env := &Env{}
		env.AddReadyCheck("db", func(context.Context) error { return nil })
		if err := makeReady(&failingReadyService{err: errors.New("not warm")}, env)(t.Context()); err == nil {
			t.Fatal("custom ReadyChecker failure was ignored")
		}
	})
}
