// Command queue demonstrates a database-backed job queue (pkg/core/queue).
//
// A job is a value with a Handle method. Dispatch writes it to the jobs
// table; a worker claims rows with an atomic UPDATE, so any number of
// processes may run the same queue without running a job twice. A failed
// job retries with backoff, then moves to failed_jobs.
//
//	go run ./examples/queue
//
//	curl -X POST 'localhost:8090/api/v1/reports?orders=5'   # dispatch 5 jobs
//	curl localhost:8090/api/v1/stats                        # done count grows
//	curl -X POST 'localhost:8090/api/v1/reports?orders=1&fail=1'
//	# the job fails once, retries after 1s, succeeds
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/queue"
	"github.com/smallnest/matex/pkg/core/verticle"
)

type queueConfig struct {
	WorkerConcurrency int           `json:"worker_concurrency" default:"4"`
	PollInterval      time.Duration `json:"poll_interval" default:"200ms"`
	RetryBackoff      time.Duration `json:"retry_backoff" default:"1s"`
}

// registerOnce makes Setup safe to call again (tests build one service per
// test); queue.Register itself panics on a second registration.
var registerOnce sync.Once

// RegisterJob registers the job type. It is called once, before any queue
// runs, because the job read back from JSON is checked for its Handle
// method as it is constructed.
func RegisterJob() { queue.Register[Report]("Report") }

// hdl is the process-wide state jobs read. The worker creates jobs by type
// from the database, so a job's methods cannot reach the service: they read
// this value instead. Per-dispatch state belongs in the job's own fields
// (see FailFirst).
var (
	hdlMu sync.RWMutex
	hdl   *handler
)

func setHandler(h *handler) {
	hdlMu.Lock()
	defer hdlMu.Unlock()
	hdl = h
}

func currentHandler() *handler {
	hdlMu.RLock()
	defer hdlMu.RUnlock()
	return hdl
}

type handler struct {
	stats    *stats
	mu       sync.Mutex
	attempts map[int64]int
}

func (h *handler) seen(orderID int64) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.attempts[orderID]++
	return h.attempts[orderID]
}

type queueService struct {
	cfg   queueConfig
	q     *queue.Queue
	stats *stats
}

func (s *queueService) Name() string { return "queuedemo" }

func (s *queueService) Setup(ctx context.Context, env *verticle.Env) error {
	if err := env.DecodeService(&s.cfg); err != nil {
		return err
	}
	d, err := db.Require(env)
	if err != nil {
		return err
	}
	// CreateTables once per database; production ships the DDL as a migration.
	s.q = queue.New(d)
	if err := s.q.CreateTables(ctx); err != nil {
		return err
	}
	s.stats = &stats{}
	registerOnce.Do(RegisterJob)
	// Jobs are created by their type from the database, so they cannot
	// reach the service's state. Report reads it via currentHandler.
	setHandler(&handler{stats: s.stats, attempts: map[int64]int{}})
	// The worker runs in this process. A separate binary may run it
	// instead, or in addition: claims are atomic across processes.
	env.Block("worker", func(ctx context.Context) error {
		return s.q.Work(ctx, queue.WorkerOptions{
			Queues:      []string{queue.DefaultQueue},
			Concurrency: s.cfg.WorkerConcurrency,
			Sleep:       s.cfg.PollInterval,
		})
	})
	return nil
}

func (s *queueService) BuildRouter(srv *httpx.Server) error {
	srv.Handle("POST", "/api/v1/reports", s.enqueue)
	srv.Handle("GET", "/api/v1/stats", s.view)
	return nil
}

func (s *queueService) enqueue(ctx context.Context, r *http.Request) (any, error) {
	n, err := strconv.Atoi(r.URL.Query().Get("orders"))
	if err != nil || n < 0 {
		return nil, errs.Invalid(40001, "invalid orders parameter")
	}
	fail, _ := strconv.Atoi(r.URL.Query().Get("fail"))
	var ids []string
	for i := range n {
		id, err := s.q.Dispatch(ctx, &Report{OrderID: int64(i + 1), FailFirst: fail, Backoff: s.cfg.RetryBackoff})
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return map[string]any{"dispatched": ids}, nil
}

func (s *queueService) view(ctx context.Context, _ *http.Request) (any, error) {
	return map[string]int64{
		"done":    s.stats.done.Load(),
		"failed":  s.stats.failed.Load(),
		"pending": s.stats.pending(ctx, s.q),
	}, nil
}

type stats struct {
	done   atomic.Int64
	failed atomic.Int64
}

func (s *stats) pending(ctx context.Context, q *queue.Queue) int64 {
	n, _ := q.Count(ctx, queue.DefaultQueue, queue.StatusPending)
	return n
}

// Report is the job: input fields, a stable name, and the work.
type Report struct {
	OrderID   int64         `json:"order_id"`
	FailFirst int           `json:"fail_first,omitempty"`
	Backoff   time.Duration `json:"backoff,omitempty"`
}

func (Report) JobName() string { return "Report" }

// JobOptions declares the retry policy on the job itself, so it applies to
// rows already in the table. A DispatchOption overrides it.
func (j Report) JobOptions() queue.Options {
	return queue.Options{Tries: 3, Backoff: []time.Duration{j.Backoff}}
}

func (j Report) Handle(ctx context.Context) error {
	h := currentHandler()
	attempts := h.seen(j.OrderID)
	if attempts <= j.FailFirst {
		return fmt.Errorf("report generator overloaded (attempt %d)", attempts)
	}
	h.stats.done.Add(1)
	obs.Info(ctx, "report done", "order", j.OrderID)
	return nil
}

// Failed is called once when a job runs out of tries.
func (j *Report) Failed(ctx context.Context, err error) error {
	currentHandler().stats.failed.Add(1)
	obs.Error(ctx, "report failed", "order", j.OrderID, "err", err)
	return nil
}

func main() {
	conf := flag.String("conf", "examples/queue/config.yaml", "config file")
	flag.Parse()

	if err := verticle.Run(context.Background(), &queueService{}, verticle.WithConf(*conf), verticle.With(db.Module())); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
