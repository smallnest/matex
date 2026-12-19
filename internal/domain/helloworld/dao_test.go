package helloworld

import (
	"errors"
	"sync"
	"testing"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/dbtest"
)

func TestDAOCounter(t *testing.T) {
	pool := dbtest.Start(t)
	dao := NewDAO(pool)
	ctx := t.Context()

	c1, err := dao.IncrementGreet(ctx, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if c1 != 1 {
		t.Fatalf("first increment: %d", c1)
	}
	c2, err := dao.IncrementGreet(ctx, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if c2 != 2 {
		t.Fatalf("second increment: %d", c2)
	}

	st, err := dao.Stat(ctx, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if st.Count != 2 || st.Name != "alice" {
		t.Fatalf("stat: %+v", st)
	}

	if _, err := dao.Stat(ctx, "nobody"); !errors.Is(err, db.ErrNoRow) {
		t.Fatalf("expected ErrNoRow, got %v", err)
	}
}

func TestDAOCounterConcurrentFirstInsert(t *testing.T) {
	dao := NewDAO(dbtest.Start(t))
	ctx := t.Context()
	const workers = 32

	start := make(chan struct{})
	errsCh := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			<-start
			if _, err := dao.IncrementGreet(ctx, "bob"); err != nil {
				errsCh <- err
			}
		})
	}
	close(start)
	wg.Wait()
	close(errsCh)
	for err := range errsCh {
		t.Errorf("IncrementGreet: %v", err)
	}

	st, err := dao.Stat(ctx, "bob")
	if err != nil {
		t.Fatal(err)
	}
	if st.Count != workers {
		t.Fatalf("count = %d, want %d", st.Count, workers)
	}
}
