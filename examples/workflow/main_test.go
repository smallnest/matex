package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/dbtest"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/workflow"
)

// newService builds the example on a fresh SQLite database with a fast
// poll interval, so a run ends within the test.
func newService(t *testing.T) (*workflowService, http.Handler) {
	t.Helper()
	d := dbtest.Start(t)
	ctx := context.Background()
	if err := workflow.NewDBStore(d).CreateTables(ctx); err != nil {
		t.Fatalf("create tables: %v", err)
	}
	svc := &workflowService{cfg: workflowConfig{PollInterval: 10 * time.Millisecond, RetryBackoff: 30 * time.Millisecond}}
	svc.payments = &payments{db: d, charges: map[int64]int{}, shipments: map[int64]int{}}
	if err := svc.start(ctx); err != nil {
		t.Fatalf("start runner: %v", err)
	}
	t.Cleanup(svc.stop)
	srv := httpx.New(httpx.Config{Timeout: 10 * time.Second})
	if err := svc.BuildRouter(srv); err != nil {
		t.Fatalf("build router: %v", err)
	}
	return svc, srv.Handler()
}

func checkout(t *testing.T, h http.Handler, path string) (*checkoutResult, error) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, nil))
	var envelope struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data *checkoutResult `json:"data"`
	}
	if err := jsonx.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode %s: %v", rec.Body.String(), err)
	}
	if envelope.Code != 0 || envelope.Data == nil {
		return nil, &apiError{code: envelope.Code, msg: envelope.Msg}
	}
	return envelope.Data, nil
}

type apiError struct {
	code int
	msg  string
}

func (e *apiError) Error() string { return e.msg }

func TestSuccessfulRunRecordsEveryStepOnce(t *testing.T) {
	_, h := newService(t)
	out, err := checkout(t, h, "/api/v1/orders/42/checkout")
	if err != nil {
		t.Fatalf("checkout: %v", err)
	}
	if out.Status != workflow.Completed {
		t.Fatalf("status = %s, want completed", out.Status)
	}
	if len(out.Steps) != 3 {
		t.Fatalf("steps = %d, want price, charge, ship", len(out.Steps))
	}
	if out.Charges != 1 || out.Shipments != 1 {
		t.Fatalf("charges, shipments = %d, %d; want 1, 1", out.Charges, out.Shipments)
	}
	if got := out.Attributes["receipt"]; got != "rcpt-42-4250" {
		t.Fatalf("receipt attribute = %q", got)
	}
}

func TestRetriedStepReplaysEarlierSteps(t *testing.T) {
	_, h := newService(t)
	out, err := checkout(t, h, "/api/v1/orders/7/checkout?fail=1")
	if err != nil {
		t.Fatalf("checkout: %v", err)
	}
	if out.Status != workflow.Completed {
		t.Fatalf("status = %s, want completed", out.Status)
	}
	// charge ran twice; price ran once (its result came from the journal)
	// and ship once.
	if out.Charges != 2 || out.Shipments != 1 {
		t.Fatalf("charges, shipments = %d, %d; want 2, 1 (price must not rerun)", out.Charges, out.Shipments)
	}
	for _, s := range out.Steps {
		if s.Name == "price" && s.Tries != 1 {
			t.Fatalf("price tries = %d, want 1", s.Tries)
		}
		if s.Name == "charge" && s.Tries < 2 {
			t.Fatalf("charge tries = %d, want >= 2", s.Tries)
		}
	}
}

func TestExhaustedRunFailsAndRunsCompensation(t *testing.T) {
	svc, h := newService(t)
	_, err := checkout(t, h, "/api/v1/orders/9/checkout?fail=5")
	if err == nil {
		t.Fatal("checkout succeeded, want the run to fail")
	}
	runs, lerr := svc.runner.List(t.Context(), workflow.Filter{Status: workflow.Failed})
	if lerr != nil || len(runs) != 1 {
		t.Fatalf("failed runs = %+v, %v; want 1", runs, lerr)
	}
	var sawRefund bool
	for _, s := range runs[0].Steps {
		if s.Name == "refund" && s.Status == workflow.StepDone {
			sawRefund = true
		}
	}
	if !sawRefund {
		t.Fatalf("refund compensation step not completed: steps = %+v", runs[0].Steps)
	}
}
