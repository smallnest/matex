package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/task"
)

func TestDashboardCostsTheSlowestLookup(t *testing.T) {
	start := time.Now()
	s, err := load(context.Background())
	elapsed := time.Since(start)

	if err != nil {
		t.Fatal(err)
	}
	if s.Users != 1_204 || s.Orders != 18_391 || s.Team != 12 {
		t.Fatalf("summary = %+v", s)
	}
	// Three lookups of 80ms, run together: closer to 80ms than to 240ms.
	if elapsed > 2*latency {
		t.Fatalf("loads ran sequentially: %s", elapsed)
	}
}

func TestBackgroundOutlivesTheRequest(t *testing.T) {
	var audit auditor
	ctx, cancel := context.WithCancel(context.Background())

	audit.record(ctx, "alice")
	cancel() // the response is sent; the slow sink must still finish

	if err := task.MainDrainer.WaitFor(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	audit.mu.Lock()
	defer audit.mu.Unlock()
	if len(audit.entries) != 1 || audit.entries[0] != "alice" {
		t.Fatalf("entries = %v", audit.entries)
	}
}

func TestFirstErrorIsReturned(t *testing.T) {
	boom := errors.New("boom")
	err := task.Run(context.Background(),
		func(context.Context) error { return boom },
		func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	)
	if !errors.Is(err, boom) {
		t.Fatalf("Run = %v, want %v", err, boom)
	}
}
