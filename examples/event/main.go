// Command event demonstrates events and listeners (pkg/core/event): the
// handler that places an order knows nothing about the receipt, the
// analytics counter or the audit entry.
//
//	go run ./examples/event
//
//	curl -X POST localhost:8089/api/v1/orders -d '{"id":1,"total":99}'
//	# 200 with the order; the audit listener has already run, the slow
//	# receipt and analytics listeners run in the background
//
//	curl localhost:8089/api/v1/stats
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/smallnest/matex/pkg/core/event"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/verticle"
)

type eventConfig struct {
	ReceiptDelay time.Duration `json:"receipt_delay" default:"50ms"`
	Fail         bool          `json:"fail"` // demo: make the async listener fail
}

// OrderPlaced is the event. Events are plain values; listeners receive
// copies, so put the facts in, not pointers into the handler's state.
type OrderPlaced struct {
	ID    int64  `json:"id"`
	Total int64  `json:"total"`
	Buyer string `json:"buyer"`
}

// Auditable is implemented by events that deserve an audit entry. A
// listener for Auditable receives every such event, whatever its type.
type Auditable interface {
	AuditEntry() (action string, resource string)
}

func (e OrderPlaced) AuditEntry() (string, string) { return "order.place", strconv.FormatInt(e.ID, 10) }

type eventService struct {
	cfg   eventConfig
	bus   *event.Bus
	stats *stats
}

func (s *eventService) Name() string { return "eventdemo" }

func (s *eventService) Setup(_ context.Context, env *verticle.Env) error {
	if err := env.DecodeService(&s.cfg); err != nil {
		return err
	}
	s.stats = &stats{}
	s.wire()
	return nil
}

// wire subscribes the listeners. Setup does this once per process.
func (s *eventService) wire() {
	s.bus = event.New()
	// Synchronous: Dispatch returns its error to the handler.
	s.bus.On(s.stats.record)
	// Async: Dispatch returns first; the error goes to the log. Suited to
	// slow effects that must not fail the request.
	s.bus.On(s.sendReceipt, event.Async())
	// By interface: every Auditable event, whatever its concrete type.
	s.bus.On(s.audit)
}

func (s *eventService) BuildRouter(srv *httpx.Server) error {
	srv.Handle("POST", "/api/v1/orders", s.placeOrder)
	srv.Handle("GET", "/api/v1/stats", s.statsView)
	return nil
}

func (s *eventService) placeOrder(ctx context.Context, r *http.Request) (any, error) {
	var o OrderPlaced
	if err := jsonx.Decode(r.Body, &o); err != nil {
		return nil, err
	}
	// The order row would be written here, inside db.WithTx; the dispatch
	// then runs after COMMIT and is dropped on ROLLBACK.
	if err := s.bus.Dispatch(ctx, o); err != nil {
		return nil, err
	}
	return o, nil
}

func (s *eventService) statsView(context.Context, *http.Request) (any, error) {
	return s.stats.snapshot(), nil
}

type stats struct {
	orders   atomic.Int64
	receipts atomic.Int64
	total    atomic.Int64
}

// record is the synchronous listener: it runs before Dispatch returns.
func (s *stats) record(_ context.Context, e OrderPlaced) error {
	s.orders.Add(1)
	s.total.Add(e.Total)
	return nil
}

func (s *stats) snapshot() map[string]int64 {
	return map[string]int64{"orders": s.orders.Load(), "receipts": s.receipts.Load(), "total": s.total.Load()}
}

func (s *eventService) sendReceipt(ctx context.Context, e OrderPlaced) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(s.cfg.ReceiptDelay):
	}
	if s.cfg.Fail {
		return errors.New("receipt service unavailable")
	}
	s.stats.receipts.Add(1)
	obs.Info(ctx, "receipt sent", "order", e.ID, "buyer", e.Buyer)
	return nil
}

func (s *eventService) audit(ctx context.Context, a Auditable) error {
	action, resource := a.AuditEntry()
	obs.Info(ctx, "audit", "action", action, "resource", resource)
	return nil
}

func main() {
	conf := flag.String("conf", "examples/event/config.yaml", "config file")
	flag.Parse()

	if err := verticle.Run(context.Background(), &eventService{}, verticle.WithConf(*conf)); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
