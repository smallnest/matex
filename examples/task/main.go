// Command task shows the dashboard problem: three independent lookups that
// cost the slowest one instead of their sum, with the request's context —
// trace, deadline, cancellation — flowing into every lookup.
//
//	task.Run(ctx, lookups...)   // wait for all, first error cancels the rest
//	task.Go(ctx, lookup)        // start now, collect later with Wait
//	task.Background(ctx, fn)    // nobody waits; the server drains it at shutdown
//
// Each lookup stands in for a database call; the example needs no
// infrastructure: the lookups sleep for a fixed time to make the shape visible.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/task"
	"github.com/smallnest/matex/pkg/core/verticle"
)

// latency stands in for a database or an RPC.
const latency = 80 * time.Millisecond

type summary struct {
	Users  int   `json:"users"`
	Orders int   `json:"orders"`
	Team   int   `json:"team"`
	TookMS int64 `json:"took_ms"`
}

// countUsers and friends are the lookups; each takes the request context
// so it is cancelled when the handler's budget runs out.
func countUsers(ctx context.Context) (int, error) {
	return 1_204, task.Sleep(ctx, latency)
}

func countOrders(ctx context.Context) (int, error) {
	return 18_391, task.Sleep(ctx, latency)
}

func countTeam(ctx context.Context) (int, error) {
	return 12, task.Sleep(ctx, latency)
}

// load runs the three lookups concurrently.
func load(ctx context.Context) (summary, error) {
	var out summary
	start := time.Now()
	err := task.Run(ctx,
		func(ctx context.Context) (err error) { out.Users, err = countUsers(ctx); return },
		func(ctx context.Context) (err error) { out.Orders, err = countOrders(ctx); return },
		func(ctx context.Context) (err error) { out.Team, err = countTeam(ctx); return },
	)
	out.TookMS = time.Since(start).Milliseconds()
	return out, err
}

// auditor records login events. It is slow (a remote log sink) and must
// not delay the response, so it runs with Background.
type auditor struct {
	mu      sync.Mutex
	entries []string
}

func (a *auditor) record(ctx context.Context, who string) {
	task.Background(ctx, func(ctx context.Context) error {
		time.Sleep(50 * time.Millisecond) // the remote sink
		a.mu.Lock()
		a.entries = append(a.entries, who)
		a.mu.Unlock()
		return nil
	})
}

type taskService struct{ audit auditor }

func (s *taskService) Name() string { return "task" }

func (s *taskService) Setup(context.Context, *verticle.Env) error { return nil }

func (s *taskService) BuildRouter(srv *httpx.Server) error {
	srv.Handle("GET", "/api/v1/dashboard", func(ctx context.Context, _ *http.Request) (any, error) {
		return load(ctx)
	})
	srv.Handle("GET", "/api/v1/dashboard/sequential", func(ctx context.Context, _ *http.Request) (any, error) {
		// The same data, one lookup after another: three times as slow.
		start := time.Now()
		users, err := countUsers(ctx)
		if err != nil {
			return nil, err
		}
		orders, err := countOrders(ctx)
		if err != nil {
			return nil, err
		}
		team, err := countTeam(ctx)
		if err != nil {
			return nil, err
		}
		return summary{Users: users, Orders: orders, Team: team, TookMS: time.Since(start).Milliseconds()}, nil
	})
	srv.Handle("POST", "/api/v1/login", func(ctx context.Context, r *http.Request) (any, error) {
		s.audit.record(ctx, r.URL.Query().Get("user"))
		return map[string]string{"status": "logged in"}, nil
	})
	return nil
}

func main() {
	conf := flag.String("conf", "examples/task/config.yaml", "config file")
	flag.Parse()

	if err := verticle.Run(context.Background(), &taskService{}, verticle.WithConf(*conf)); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
