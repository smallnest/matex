// Package app runs servers, background blocks, and ordered graceful shutdown.
//
// Shutdown contract:
//  1. Cancel the lifecycle context so servers and blocks stop cleanly;
//  2. Shut down all registered servers concurrently (10s shared budget);
//  3. Run registered drain hooks in order (errors logged, non-fatal);
//  4. Wait for background blocks to exit (up to remaining/10s budget);
//  5. Run closers (DB/Redis/etc.) in reverse registration order.
package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/obs"
)

const shutdownTimeout = 10 * time.Second

type block struct {
	name string
	fn   func(context.Context) error
}

type server struct {
	name     string
	addr     string
	serve    func() error
	shutdown func(context.Context) error
}

// App coordinates HTTP/RPC servers, worker blocks, drain hooks, and closers.
type App struct {
	name    string
	servers []server
	blocks  []block
	drains  []func(context.Context) error
	closers []func()
}

// New constructs an App with the given service name for lifecycle logs.
func New(name string) *App { return &App{name: name} }

// Serve registers a server with paired start and graceful-shutdown functions.
func (a *App) Serve(name, addr string, serve func() error, shutdown func(context.Context) error) {
	a.servers = append(a.servers, server{name: name, addr: addr, serve: serve, shutdown: shutdown})
}

// ServeHTTP registers an *httpx.Server on the App lifecycle.
func (a *App) ServeHTTP(s *httpx.Server) {
	a.Serve("http", s.Addr(), func() error {
		err := s.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}, s.Shutdown)
}

// Block registers a long-running background task (worker, consumer, cron).
func (a *App) Block(name string, fn func(ctx context.Context) error) {
	a.blocks = append(a.blocks, block{name: name, fn: fn})
}

// AddDrain registers a hook executed after servers stop accepting traffic and before blocks exit.
func (a *App) AddDrain(f func(context.Context) error) { a.drains = append(a.drains, f) }

// AddCloser registers a cleanup function executed last in reverse registration order.
func (a *App) AddCloser(f func()) { a.closers = append(a.closers, f) }

// Run starts all servers and blocks and waits for cancellation, OS signal, or fatal error.
func (a *App) Run(ctx context.Context) error {
	sigCtx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	runCtx, cancel := context.WithCancel(sigCtx)
	defer cancel()

	errCh := make(chan error, len(a.servers)+len(a.blocks))
	var wg sync.WaitGroup

	for _, srv := range a.servers {
		obs.Info(runCtx, "server starting", "service", a.name, "server", srv.name, "addr", srv.addr)
		wg.Go(func() {
			if err := srv.serve(); err != nil {
				errCh <- fmt.Errorf("server %s: %w", srv.name, err)
			}
		})
	}

	for _, b := range a.blocks {
		wg.Go(func() {
			if err := b.fn(runCtx); err != nil && !errors.Is(err, context.Canceled) {
				errCh <- fmt.Errorf("block %s: %w", b.name, err)
			}
		})
	}

	var runErr error
	select {
	case <-sigCtx.Done():
		obs.Info(ctx, "shutdown signal received", "service", a.name)
	case err := <-errCh:
		runErr = err
		obs.Error(ctx, "fatal component error", "service", a.name, "err", err)
	}

	// Cancel runCtx immediately so sibling blocks stop without waiting for timeout.
	cancel()
	stop()
	a.shutdown(&wg)
	return runErr
}

func (a *App) shutdown(wg *sync.WaitGroup) {
	shutCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	var srvWG sync.WaitGroup
	for _, srv := range a.servers {
		if srv.shutdown == nil {
			continue
		}
		srvWG.Go(func() {
			if err := srv.shutdown(shutCtx); err != nil {
				obs.Error(shutCtx, "server shutdown failed", "service", a.name, "server", srv.name, "err", err)
			}
		})
	}
	srvWG.Wait()

	for _, d := range a.drains {
		if err := d(shutCtx); err != nil {
			obs.Error(shutCtx, "drain hook failed", "service", a.name, "err", err)
		}
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-shutCtx.Done():
		obs.Warn(shutCtx, "shutdown timed out waiting for background blocks", "service", a.name)
	}

	for i := len(a.closers) - 1; i >= 0; i-- {
		a.closers[i]()
	}
}
