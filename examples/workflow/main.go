// Command workflow demonstrates durable workflows (pkg/core/workflow).
//
// A run is a series of steps. Each step's result is written to the
// database as it finishes. If the process stops in the middle of a run,
// the next process continues from the first step without a result: the
// steps before it return their saved values and do not run again.
//
//	go run ./examples/workflow
//
//	curl -X POST localhost:8088/api/v1/orders/42/checkout
//	# {"run_id":"...","status":"completed","charges":1,"shipments":1,"steps":[...]}
//
//	curl -X POST 'localhost:8088/api/v1/orders/7/checkout?fail=1'
//	# charge fails on its first attempt, retries after retry_backoff,
//	# succeeds: charges=2, shipments=1.
//
//	curl -X POST 'localhost:8088/api/v1/orders/9/checkout?fail=5'
//	# charge runs out of tries; the run fails and "refund" runs.
//
//	curl localhost:8088/api/v1/runs
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/verticle"
	"github.com/smallnest/matex/pkg/core/workflow"
)

type workflowConfig struct {
	PollInterval time.Duration `json:"poll_interval" default:"1s"`
	RetryBackoff time.Duration `json:"retry_backoff" default:"10s"`
}

type workflowService struct {
	cfg      workflowConfig
	runner   *workflow.Runner
	payments *payments
	stop     context.CancelFunc
}

func (s *workflowService) Name() string { return "workflowdemo" }

func (s *workflowService) Setup(ctx context.Context, env *verticle.Env) error {
	if err := env.DecodeService(&s.cfg); err != nil {
		return err
	}
	d, err := db.Require(env)
	if err != nil {
		return err
	}
	// Production would ship this DDL as a migration; a demo creates it.
	if err := workflow.NewDBStore(d).CreateTables(ctx); err != nil {
		return err
	}
	s.payments = &payments{
		db:        d,
		charges:   map[int64]int{},
		shipments: map[int64]int{},
	}
	return s.start(ctx)
}

// start builds the runner. Tests call it again on a fresh runner over the
// same database: that is what a restarted process does.
func (s *workflowService) start(ctx context.Context) error {
	wake := make(chan struct{}, 1)
	var r *workflow.Runner
	r, err := workflow.New(workflow.Config{
		Store:        workflow.NewDBStore(s.payments.db),
		PollInterval: s.cfg.PollInterval,
		Concurrency:  2,
		Notify: func(context.Context, string) {
			select {
			case wake <- struct{}{}:
			default:
			}
		},
	})
	if err != nil {
		return err
	}
	if err := r.Register(&Checkout{}); err != nil {
		return err
	}
	s.runner = r
	// The runner polls whenever a run is due again (a sleep, a retry), so
	// it lives with the service, not with one Start or one wake-up.
	rctx, cancel := context.WithCancel(withPayments(context.Background(), s.payments))
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = r.Run(rctx)
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-rctx.Done():
				return
			case <-wake:
				_, _ = r.RunOnce(rctx)
			}
		}
	}()
	s.stop = func() {
		cancel()
		wg.Wait()
	}
	return nil
}

func (s *workflowService) BuildRouter(srv *httpx.Server) error {
	srv.Handle("POST", "/api/v1/orders/{id}/checkout", s.checkout)
	srv.Handle("GET", "/api/v1/runs", s.runs)
	return nil
}

type checkoutResult struct {
	*workflow.Info
	Charges   int `json:"charges"`
	Shipments int `json:"shipments"`
}

func (s *workflowService) checkout(ctx context.Context, r *http.Request) (any, error) {
	orderID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		return nil, errs.Invalid(40001, "invalid order id")
	}
	fail, _ := strconv.Atoi(r.URL.Query().Get("fail"))
	res, err := s.runner.Start(ctx, &Checkout{OrderID: orderID, FailFirst: fail, Backoff: s.cfg.RetryBackoff})
	if err != nil {
		return nil, err
	}
	// Start returns once the run is stored; the runner advances it on its
	// next poll. Budget generously: the first query on a loaded box can take
	// hundreds of milliseconds, and this wait is a deadline rather than a
	// delay, so headroom costs nothing in the fast path. The request context
	// still bounds the wait.
	info, err := s.wait(ctx, res.ID, max(4*s.cfg.RetryBackoff+5*s.cfg.PollInterval, 10*time.Second))
	if err != nil {
		return nil, err
	}
	out := &checkoutResult{Info: info, Charges: s.payments.count(s.payments.charges, orderID), Shipments: s.payments.count(s.payments.shipments, orderID)}
	if info.Status != workflow.Completed {
		return nil, errs.Internal(50001, "run %s %s: %s", info.ID, info.Status, info.Error)
	}
	return out, nil
}

func (s *workflowService) runs(ctx context.Context, _ *http.Request) (any, error) {
	return s.runner.List(ctx, workflow.Filter{})
}

// wait polls until the run ends. PollInterval bounds the latency.
func (s *workflowService) wait(ctx context.Context, id string, d time.Duration) (*workflow.Info, error) {
	deadline := time.Now().Add(d)
	for {
		info, err := s.runner.Info(ctx, id)
		if err != nil {
			return nil, err
		}
		if info.Status.Ended() {
			return info, nil
		}
		if time.Now().After(deadline) {
			return nil, errors.New("workflow: run did not finish in time")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// payments stands in for a gateway and a warehouse. It counts calls per
// order, so a test can prove a replayed step did not repeat its effect.
type payments struct {
	db        *db.DB
	mu        sync.Mutex
	charges   map[int64]int
	shipments map[int64]int
}

func (p *payments) count(m map[int64]int, orderID int64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return m[orderID]
}

func (p *payments) record(m map[int64]int, orderID int64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	m[orderID]++
	return m[orderID]
}

func (p *payments) charge(orderID int64, failFirst int) (int, error) {
	n := p.record(p.charges, orderID)
	if n <= failFirst {
		return n, fmt.Errorf("gateway declined attempt %d", n)
	}
	return n, nil
}

// Checkout is the run input. FailFirst and Backoff are test knobs kept in
// the input so they are part of the journal's view of the run.
type Checkout struct {
	OrderID   int64         `json:"order_id"`
	FailFirst int           `json:"fail_first,omitempty"`
	Backoff   time.Duration `json:"backoff,omitempty"`
}

func (*Checkout) WorkflowName() string { return "checkout" }

// Handle runs again from the top on every advance. Rules: call only
// Step/Do/Sleep/Wait; branch only on their results or fields of w; keep
// effects inside steps. Code between steps runs again.
func (w *Checkout) Handle(run *workflow.Run) error {
	total, err := run.Step("price", func(context.Context) (int64, error) {
		return w.OrderID*100 + 50, nil
	})
	if err != nil {
		return err
	}
	// Steps run with the context the runner was advanced with, not the
	// one Start saw, so effects are read where they are used.
	receipt, err := run.Step("charge", func(ctx context.Context) (string, error) {
		p := paymentsOf(ctx)
		if _, err := p.charge(w.OrderID, w.FailFirst); err != nil {
			return "", err
		}
		return fmt.Sprintf("rcpt-%d-%d", w.OrderID, total), nil
	}, workflow.Tries(3), workflow.Backoff(w.Backoff))
	if err != nil {
		// A compensation step: it journals too, so a failed run replays
		// to the same journal every time.
		_ = run.Do("refund", func(context.Context) error { return nil })
		return err
	}
	run.SetAttribute("receipt", receipt)
	run.SetAttribute("effect", "charge")
	return run.Do("ship", func(ctx context.Context) error {
		p := paymentsOf(ctx)
		p.record(p.shipments, w.OrderID)
		return nil
	})
}

type paymentsKey struct{}

// withPayments makes the effects visible to steps through the context the
// runner is advanced with. A step reads them where it runs.
func withPayments(ctx context.Context, p *payments) context.Context {
	return context.WithValue(ctx, paymentsKey{}, p)
}

func paymentsOf(ctx context.Context) *payments {
	p, _ := ctx.Value(paymentsKey{}).(*payments)
	if p == nil {
		panic("workflow example: effects are not in the run context")
	}
	return p
}

func main() {
	conf := flag.String("conf", "examples/workflow/config.yaml", "config file")
	flag.Parse()

	if err := verticle.Run(context.Background(), &workflowService{}, verticle.WithConf(*conf), verticle.With(db.Module())); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
