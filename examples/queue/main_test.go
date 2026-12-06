package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/dbtest"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/queue"
)

func newService(t *testing.T) (*queueService, http.Handler) {
	t.Helper()
	registerOnce.Do(RegisterJob)
	d := dbtest.Start(t)
	svc := &queueService{cfg: queueConfig{WorkerConcurrency: 4, PollInterval: 5 * time.Millisecond, RetryBackoff: 20 * time.Millisecond}, stats: &stats{}}
	svc.q = queue.New(d)
	if err := svc.q.CreateTables(context.Background()); err != nil {
		t.Fatalf("create tables: %v", err)
	}
	setHandler(&handler{stats: svc.stats, attempts: map[int64]int{}})
	srv := httpx.New(httpx.Config{Timeout: 3 * time.Second})
	if err := svc.BuildRouter(srv); err != nil {
		t.Fatalf("router: %v", err)
	}
	return svc, srv.Handler()
}

// drain runs the worker until n jobs are done (or the deadline passes),
// so tests do not depend on the worker loop's timing.
func drain(t *testing.T, svc *queueService, n int64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var done int64
	for time.Now().Before(deadline) {
		if _, err := svc.q.RunOnce(context.Background(), queue.WorkerOptions{Queues: []string{queue.DefaultQueue}, Once: true}); err != nil {
			t.Fatalf("worker: %v", err)
		}
		done = svc.stats.done.Load()
		if done >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("done = %d, want %d", done, n)
}

func dispatch(t *testing.T, h http.Handler, query string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/reports"+query, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("dispatch %s: %d %s", query, rec.Code, rec.Body)
	}
}

func TestJobsRunAndTheQueueEmpties(t *testing.T) {
	svc, h := newService(t)
	dispatch(t, h, "?orders=3")
	drain(t, svc, 3)
	n, err := svc.q.Count(context.Background(), queue.DefaultQueue, queue.StatusPending)
	if err != nil || n != 0 {
		t.Fatalf("pending = %d, %v; want 0", n, err)
	}
	if svc.stats.failed.Load() != 0 {
		t.Fatalf("failed = %d", svc.stats.failed.Load())
	}
}

func TestRetryWithBackoffThenSuccess(t *testing.T) {
	svc, h := newService(t)
	dispatch(t, h, "?orders=1&fail=1")
	drain(t, svc, 1)
	if got := svc.stats.failed.Load(); got != 0 {
		t.Fatalf("failed = %d; the retry should have succeeded", got)
	}
}

func TestExhaustedJobGoesToFailedJobs(t *testing.T) {
	svc, h := newService(t)
	dispatch(t, h, "?orders=1&fail=5")
	// Wait on the row, not on the Failed hook: the hook runs after the row
	// is recorded.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && failedCount(svc) == 0 {
		if _, err := svc.q.RunOnce(context.Background(), queue.WorkerOptions{Once: true}); err != nil {
			t.Fatalf("worker: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	failed, err := svc.q.Failed(context.Background(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(failed) != 1 {
		t.Fatalf("failed_jobs = %d, want 1", len(failed))
	}
}

func failedCount(svc *queueService) int {
	failed, err := svc.q.Failed(context.Background(), 10)
	if err != nil {
		return 0
	}
	return len(failed)
}

func TestOrdersThreeWithFailOneUsesDistinctOrderIDs(t *testing.T) {
	svc, h := newService(t)
	dispatch(t, h, "?orders=3&fail=1")
	drain(t, svc, 3)

	cur := currentHandler()
	cur.mu.Lock()
	defer cur.mu.Unlock()
	for id := int64(1); id <= 3; id++ {
		if got := cur.attempts[id]; got != 2 {
			t.Fatalf("order %d attempts = %d, want 2", id, got)
		}
	}
}

func TestInvalidOrdersReturns400(t *testing.T) {
	_, h := newService(t)
	for _, query := range []string{"?orders=abc", "?orders=-1"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/reports"+query, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400", query, rec.Code)
		}
	}
}

func TestStatsEndpoint(t *testing.T) {
	svc, h := newService(t)
	dispatch(t, h, "?orders=2")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/stats", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("stats status = %d: %s", rec.Code, rec.Body.String())
	}
	var got struct {
		Data map[string]int64 `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if got.Data["pending"] != 2 {
		t.Fatalf("pending = %d, want 2", got.Data["pending"])
	}

	drain(t, svc, 2)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/stats", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("stats status = %d", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if got.Data["done"] != 2 || got.Data["pending"] != 0 {
		t.Fatalf("stats = %+v, want done=2 pending=0", got.Data)
	}
}
