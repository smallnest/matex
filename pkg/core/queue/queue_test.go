package queue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/dbtest"
)

// ---- fixtures -----------------------------------------------------------

type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func setup(t *testing.T) (*Queue, *testClock) {
	t.Helper()
	q := New(dbtest.Start(t))
	// After the wall clock, so After(wall time) is always in the past.
	clock := &testClock{t: time.Now().Add(24 * time.Hour)}
	q.Now = clock.Now
	if err := q.CreateTables(t.Context()); err != nil {
		t.Fatal(err)
	}
	return q, clock
}

var (
	attempts  sync.Map // job id -> attempts seen
	failures  sync.Map // job id -> terminal errors seen by Failed
	problems  sync.Map // job id, unit -> what the job should do
	completed sync.Map // job id -> count of successes
)

func resetFixtures() {
	attempts = sync.Map{}
	failures = sync.Map{}
	problems = sync.Map{}
	completed = sync.Map{}
}

type problem struct {
	err   error
	panic bool
	sleep time.Duration
	block bool // wait for ctx cancellation
}

func (p problem) do(ctx context.Context) error {
	switch {
	case p.panic:
		panic("kaboom")
	case p.block:
		<-ctx.Done()
		return ctx.Err()
	case p.sleep > 0:
		time.Sleep(p.sleep)
		return nil
	}
	return p.err
}

func count(sm *sync.Map, key string) int {
	v, ok := sm.Load(key)
	if !ok {
		return 0
	}
	return v.(int)
}

func incr(sm *sync.Map, key string) int {
	for {
		v, _ := sm.LoadOrStore(key, 0)
		if sm.CompareAndSwap(key, v, v.(int)+1) {
			return v.(int) + 1
		}
	}
}

// Unit is the job most tests dispatch: one unit of work, behaviour set in
// problems.
type Unit struct {
	ID int `json:"id"`
}

func (Unit) JobName() string { return "queue.Unit" }

func (u Unit) Handle(ctx context.Context) error {
	k := unitKey(u.ID)
	incr(&attempts, k)
	p, _ := problems.Load(k)
	if p != nil {
		return p.(problem).do(ctx)
	}
	incr(&completed, k)
	return nil
}

func unitKey(id int) string { return "unit:" + itoa(id) }

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

// Flaky fails its first FailTimes attempts with ErrFlaky.
type Flaky struct {
	Times int `json:"times"`
}

func (Flaky) JobName() string { return "queue.Flaky" }
func (f Flaky) Handle(ctx context.Context) error {
	k := unitKey(f.Times)
	if incr(&attempts, k) <= f.Times {
		return errors.New("flaky")
	}
	incr(&completed, k)
	return nil
}

var errBoom = errors.New("boom")

// Failing always errors unless FailTimes is -1 (then it succeeds). It
// records failures in the Failed method.
type Failing struct {
	ID int `json:"id"`
}

func (Failing) JobName() string { return "queue.Failing" }
func (f Failing) Handle(ctx context.Context) error {
	incr(&attempts, "failing:"+itoa(f.ID))
	return errBoom
}
func (f Failing) Failed(ctx context.Context, err error) error {
	k := "failing:" + itoa(f.ID)
	failures.Store(k, err)
	return errors.New("the Failed hook's own error must be logged, not fatal")
}

func init() {
	Register[Unit]("queue.Unit")
	Register[Flaky]("queue.Flaky")
	Register[Failing]("queue.Failing")
}

// ---- dispatch -----------------------------------------------------------

func TestDispatchStoresWithoutRunning(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)

	id, err := q.Dispatch(t.Context(), Unit{ID: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(id) != 32 {
		t.Fatalf("id %q, want 32 hex characters", id)
	}
	n, err := q.Count(t.Context(), DefaultQueue, StatusPending)
	if err != nil || n != 1 {
		t.Fatalf("pending = %d, %v; want 1", n, err)
	}
	if count(&attempts, unitKey(1)) != 0 {
		t.Fatal("Dispatch ran the job")
	}
}

func TestDispatchRequiresAJobName(t *testing.T) {
	q, _ := setup(t)
	_, err := q.Dispatch(t.Context(), unnamed{})
	if err == nil || !strings.Contains(err.Error(), "JobName") {
		t.Fatalf("err = %v, want a missing name error", err)
	}
}

type unnamed struct{}

func (unnamed) Handle(context.Context) error { return nil }

func TestDispatchManyKeepsOrder(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	ids, err := q.DispatchMany(t.Context(), []Job{Unit{ID: 1}, Unit{ID: 2}})
	if err != nil || len(ids) != 2 {
		t.Fatalf("ids = %v, %v", ids, err)
	}
	if _, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil {
		t.Fatal(err)
	}
	if count(&completed, unitKey(1)) != 1 || count(&completed, unitKey(2)) != 1 {
		t.Fatal("DispatchMany jobs did not run")
	}
}

func TestDispatchInsideTxIsAtomicWithCaller(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)

	var id string
	err := q.db.WithTx(t.Context(), func(ctx context.Context, tx *db.Tx) error {
		var err error
		id, err = q.Dispatch(ctx, Unit{ID: 1})
		if err != nil {
			return err
		}
		n, err := db.QueryScalar[int64](ctx, tx, `SELECT COUNT(*) FROM jobs`)
		if err != nil {
			return err
		}
		if n != 1 {
			t.Fatalf("inside the tx %d rows are visible, want the dispatched row", n)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := q.Count(t.Context(), DefaultQueue, StatusPending); n != 1 {
		t.Fatalf("after commit there are %d pending jobs, want 1", n)
	}

	err = q.db.WithTx(t.Context(), func(ctx context.Context, tx *db.Tx) error {
		if _, err := q.Dispatch(ctx, Unit{ID: 2}); err != nil {
			return err
		}
		n, err := db.QueryScalar[int64](ctx, tx, `SELECT COUNT(*) FROM jobs`)
		if err != nil {
			return err
		}
		if n != 2 {
			t.Fatalf("inside the tx %d rows are visible, want the committed and transactional rows", n)
		}
		return errBoom
	})
	if !errors.Is(err, errBoom) {
		t.Fatalf("err = %v", err)
	}
	if n, _ := q.Count(t.Context(), DefaultQueue, StatusPending); n != 1 {
		t.Fatalf("a rolled-back dispatch left %d pending jobs, want 1", n)
	}
	_ = id
}

func TestDispatchAfterRollbackDropsEveryJob(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	err := q.db.WithTx(t.Context(), func(ctx context.Context, tx *db.Tx) error {
		if _, err := q.DispatchMany(ctx, []Job{Unit{ID: 1}, Unit{ID: 2}}); err != nil {
			return err
		}
		return errBoom
	})
	if !errors.Is(err, errBoom) {
		t.Fatal(err)
	}
	if n, _ := q.Count(t.Context(), DefaultQueue, StatusPending); n != 0 {
		t.Fatalf("%d pending after rollback", n)
	}
}

func TestDispatchInsideTxReturnsWriteError(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	if q.db.Driver() != db.SQLite {
		t.Skip("uses a SQLite trigger to reject inserts")
	}
	if _, err := q.db.Exec(t.Context(),
		`CREATE TRIGGER reject_jobs BEFORE INSERT ON jobs BEGIN SELECT RAISE(ABORT, 'jobs rejected'); END`); err != nil {
		t.Fatal(err)
	}

	err := q.db.WithTx(t.Context(), func(ctx context.Context, tx *db.Tx) error {
		_, err := q.Dispatch(ctx, Unit{ID: 1})
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "jobs rejected") {
		t.Fatalf("err = %v, want the insert failure propagated to the caller", err)
	}
	if n, _ := q.Count(t.Context(), DefaultQueue, StatusPending); n != 0 {
		t.Fatalf("rolled-back dispatch left %d pending jobs", n)
	}
}

func TestDelayedJobWaitsForAvailableAt(t *testing.T) {
	resetFixtures()
	q, clock := setup(t)
	if _, err := q.Dispatch(t.Context(), Unit{ID: 1}, Delay(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 0 {
		t.Fatalf("ran %d delayed jobs before they were due (%v)", n, err)
	}
	clock.Advance(59 * time.Second)
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{}); n != 0 {
		t.Fatal("job ran one second early")
	}
	clock.Advance(time.Second)
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{}); n != 1 {
		t.Fatal("job did not run at available_at")
	}

	at := clock.Now().Add(time.Hour)
	if _, err := q.Dispatch(t.Context(), Unit{ID: 2}, After(at)); err != nil {
		t.Fatal(err)
	}
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{}); n != 0 {
		t.Fatal("After job ran early")
	}
}

func TestQueueRouting(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	if _, err := q.Dispatch(t.Context(), Unit{ID: 1}, OnQueue("high")); err != nil {
		t.Fatal(err)
	}
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{Queues: []string{"default"}}); n != 0 {
		t.Fatal("a worker on default ran a high-queue job")
	}
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{Queues: []string{"default", "high"}}); n != 1 {
		t.Fatal("a worker on high did not run the job")
	}
}

// ---- retries ------------------------------------------------------------

func TestRetriesWithBackoffUntilTriesRunOut(t *testing.T) {
	resetFixtures()
	q, clock := setup(t)
	if _, err := q.Dispatch(t.Context(), Failing{ID: 1}, OnTries(3), OnBackoff(10*time.Second, 20*time.Second)); err != nil {
		t.Fatal(err)
	}

	if n, _ := q.RunOnce(t.Context(), WorkerOptions{}); n != 1 {
		t.Fatal("first attempt did not run")
	}
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{}); n != 0 {
		t.Fatal("retried before its backoff elapsed")
	}
	if got, _ := q.Count(t.Context(), DefaultQueue, StatusPending); got != 1 {
		t.Fatalf("pending = %d, want the job waiting to retry", got)
	}

	clock.Advance(10 * time.Second)
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{}); n != 1 {
		t.Fatal("second attempt did not run after its backoff")
	}
	clock.Advance(19 * time.Second)
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{}); n != 0 {
		t.Fatal("third attempt ran before the second backoff")
	}
	clock.Advance(time.Second)
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{}); n != 1 {
		t.Fatal("third attempt did not run")
	}
	if got := count(&attempts, "failing:1"); got != 3 {
		t.Fatalf("attempts = %d, want 3", got)
	}

	failed, err := q.Failed(t.Context(), 10)
	if err != nil || len(failed) != 1 {
		t.Fatalf("failed = %v, %v; want 1", failed, err)
	}
	if failed[0].Attempts != 3 || failed[0].Name != "queue.Failing" || !strings.Contains(failed[0].Exception, "boom") {
		t.Fatalf("failed job = %+v", failed[0])
	}
	if e, ok := failures.Load("failing:1"); !ok || !errors.Is(e.(error), errBoom) {
		t.Fatal("Failed hook did not receive the final error")
	}
	if n, _ := q.Count(t.Context(), DefaultQueue, StatusPending); n != 0 {
		t.Fatal("failed job still pending")
	}
}

func TestDefaultTriesIsOne(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	if _, err := q.Dispatch(t.Context(), Failing{ID: 1}); err != nil {
		t.Fatal(err)
	}
	_, _ = q.RunOnce(t.Context(), WorkerOptions{})
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{}); n != 0 {
		t.Fatal("a job without OnTries was retried")
	}
	if count(&attempts, "failing:1") != 1 {
		t.Fatal("want exactly one attempt")
	}
}

func TestMaxExceptionsStopsRetries(t *testing.T) {
	resetFixtures()
	q, clock := setup(t)
	if _, err := q.Dispatch(t.Context(), Failing{ID: 7}, OnTries(10), OnBackoff(0), OnMaxExceptions(2)); err != nil {
		t.Fatal(err)
	}
	for range 12 {
		if _, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil {
			t.Fatal(err)
		}
		clock.Advance(10 * time.Second)
	}
	if got := count(&attempts, "failing:7"); got != 2 {
		t.Fatalf("attempts = %d, want 2 (MaxExceptions)", got)
	}
	if failed, _ := q.Failed(t.Context(), 10); len(failed) != 1 {
		t.Fatal("job did not go to failed_jobs")
	}
}

func TestEventuallySucceeds(t *testing.T) {
	resetFixtures()
	q, clock := setup(t)
	if _, err := q.Dispatch(t.Context(), Flaky{Times: 2}, OnTries(3), OnBackoff(time.Second)); err != nil {
		t.Fatal(err)
	}
	for range 12 {
		if _, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil {
			t.Fatal(err)
		}
		clock.Advance(10 * time.Second)
	}
	if count(&completed, unitKey(2)) != 1 {
		t.Fatal("flaky job never succeeded")
	}
	if failed, _ := q.Failed(t.Context(), 10); len(failed) != 0 {
		t.Fatal("a job that eventually succeeded was recorded as failed")
	}
}

func TestPanicIsAFailureNotACrash(t *testing.T) {
	resetFixtures()
	q, clock := setup(t)
	// The simulated clock only moves when Advanced, so the retry is due
	// at once.
	id, err := q.Dispatch(t.Context(), Unit{ID: 5}, OnTries(2), OnBackoff(0))
	if err != nil {
		t.Fatal(err)
	}
	problems.Store(unitKey(5), problem{panic: true})
	for range 12 {
		if _, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil {
			t.Fatal(err)
		}
		clock.Advance(time.Second)
	}
	failed, _ := q.Failed(t.Context(), 10)
	if len(failed) != 1 || failed[0].JobID != id {
		t.Fatalf("failed = %+v", failed)
	}
	if !strings.Contains(failed[0].Exception, "kaboom") || !strings.Contains(failed[0].Exception, "goroutine") {
		t.Fatalf("exception lacks the panic value or stack:\n%s", failed[0].Exception)
	}
}

func TestTimeoutCancelsAndFailsTheJob(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	if _, err := q.Dispatch(t.Context(), Unit{ID: 9}, OnTimeout(20*time.Millisecond), OnTries(2), OnBackoff(0)); err != nil {
		t.Fatal(err)
	}
	problems.Store(unitKey(9), problem{block: true})

	start := time.Now()
	// The retry has no backoff, so the same pass drains it too: the
	// timeout cut each attempt, not the pass.
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 2 {
		t.Fatalf("RunOnce = %d, %v; want both attempts (no backoff)", n, err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("RunOnce took %v; the timeout did not cut the job", d)
	}
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 0 {
		t.Fatalf("RunOnce after both attempts = %d, %v; want nothing left", n, err)
	}

	failed, _ := q.Failed(t.Context(), 10)
	if len(failed) != 1 || !strings.Contains(failed[0].Exception, "timed out") {
		t.Fatalf("failed = %+v, want a timeout", failed)
	}
}

// ---- claiming -----------------------------------------------------------

func TestConcurrentWorkersRunEachJobExactlyOnce(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	const jobs, workers = 60, 3
	var run sync.Map
	moved := make(chan struct{})
	if _, err := q.DispatchMany(t.Context(), units(jobs)); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var claimed atomic.Int64
	var errs []error
	var mu sync.Mutex
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n, err := q.RunOnceWith(t.Context(), WorkerOptions{}, func(j ReservedJob, err error) {
					claimed.Add(1)
					if _, dup := run.LoadOrStore(j.ID, true); dup {
						mu.Lock()
						errs = append(errs, errors.New("job "+j.ID+" ran twice"))
						mu.Unlock()
					}
				})
				if err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
				if n == 0 {
					return
				}
			}
		}()
	}
	go func() {
		// The jobs do not move time; this only proves the workers stop
		// on an empty queue.
		for {
			if claimed.Load() == jobs {
				close(moved)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	select {
	case <-moved:
	case <-time.After(10 * time.Second):
		t.Fatal("workers did not finish 60 jobs")
	}
	wg.Wait()
	if len(errs) > 0 {
		t.Fatalf("%d errors, first: %v", len(errs), errs[0])
	}
	for i := range jobs {
		if got := count(&completed, unitKey(i)); got != 1 {
			t.Fatalf("unit %d ran %d times", i, got)
		}
	}
	if n, _ := q.Count(t.Context(), DefaultQueue, StatusPending); n != 0 {
		t.Fatalf("%d jobs left", n)
	}
}

func units(n int) []Job {
	out := make([]Job, n)
	for i := range out {
		out[i] = Unit{ID: i}
	}
	return out
}

func TestWorkRunsUntilCancelled(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		_ = q.Work(ctx, WorkerOptions{Sleep: time.Millisecond, Concurrency: 2})
		close(done)
	}()
	if _, err := q.DispatchMany(t.Context(), units(5)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		// Workers claim rows before they finish them, so wait for the
		// jobs to be done, not for pending to reach zero.
		n, _ := q.Count(t.Context(), DefaultQueue, StatusPending)
		r, _ := q.Count(t.Context(), DefaultQueue, StatusReserved)
		if n+r == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Work did not drain the queue")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Work did not return after cancel")
	}
	for i := range 5 {
		if count(&completed, unitKey(i)) != 1 {
			t.Fatalf("unit %d ran %d times", i, count(&completed, unitKey(i)))
		}
	}
}

func TestWorkKeepsRunningAfterAFailingJob(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = q.Work(ctx, WorkerOptions{Sleep: time.Millisecond})
	}()
	// Stop the worker and wait for it before the test ends: a still-running
	// goroutine races the SQLite TempDir cleanup and leaves files behind.
	defer func() {
		cancel()
		<-done
	}()
	for _, j := range []Job{Failing{ID: 1}, Unit{ID: 2}} {
		if _, err := q.Dispatch(t.Context(), j); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for count(&completed, unitKey(2)) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("Work stopped after a failing job")
		}
		time.Sleep(time.Millisecond)
	}
}

// ---- failed jobs --------------------------------------------------------

func TestFailedRetryForgetPrune(t *testing.T) {
	resetFixtures()
	q, clock := setup(t)
	if _, err := q.Dispatch(t.Context(), Failing{ID: 1}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Hour) // so the two failures below are an hour apart
	if _, err := q.Dispatch(t.Context(), Failing{ID: 2}); err != nil {
		t.Fatal(err)
	}
	_, _ = q.RunOnce(t.Context(), WorkerOptions{})
	failed, err := q.Failed(t.Context(), 10)
	if err != nil || len(failed) != 2 {
		t.Fatalf("failed = %d, %v", len(failed), err)
	}

	// Retry the newer one: it runs again, this time failing again.
	oldest, newest := failed[1], failed[0] // newest first
	if err := q.RetryFailed(t.Context(), newest.ID); err != nil {
		t.Fatal(err)
	}
	if n, _ := q.Count(t.Context(), DefaultQueue, StatusPending); n != 1 {
		t.Fatalf("pending after retry = %d, want 1", n)
	}
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 1 {
		t.Fatalf("RunOnce = %d, %v", n, err)
	}
	if count(&attempts, "failing:2") != 2 {
		t.Fatal("retried job did not run")
	}
	failed, _ = q.Failed(t.Context(), 10)
	if len(failed) != 2 {
		t.Fatalf("after the retry ran and failed again, %d failed rows, want 2", len(failed))
	}
	newest = failed[0]

	if err := q.ForgetFailed(t.Context(), newest.ID); err != nil {
		t.Fatal(err)
	}
	if err := q.ForgetFailed(t.Context(), newest.ID); err == nil {
		t.Fatal("ForgetFailed of a missing id succeeded")
	}

	if _, err := q.Dispatch(t.Context(), Failing{ID: 3}); err != nil {
		t.Fatal(err)
	}
	// One attempt: Tries defaults to 1.
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 1 {
		t.Fatalf("RunOnce = %d, %v; want 1 attempt", n, err)
	}
	clock.Advance(2 * time.Hour)
	n, err := q.PruneFailed(t.Context(), time.Hour)
	// The first job, the retried one and job 3 all failed at t+1h, so
	// they are 2h old now; the oldest (t+0) went earlier, via ForgetFailed.
	if err != nil || n != 2 {
		t.Fatalf("PruneFailed = %d, %v; want 2 (all but the forgotten oldest %s)", n, err, oldest.ID)
	}
}

func TestRetryFailedOfUnknownID(t *testing.T) {
	q, _ := setup(t)
	if err := q.RetryFailed(t.Context(), "missing"); err == nil {
		t.Fatal("RetryFailed of a missing id succeeded")
	}
}

// ---- batches ------------------------------------------------------------

func TestBatchSuccessRunsOnSuccessOnce(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	b, err := q.Batch(t.Context(), []Job{Unit{ID: 1}, Unit{ID: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Add(Unit{ID: 3}); err != nil {
		t.Fatal(err)
	}
	var success, failure, finally atomic.Int32
	b.OnSuccess(func(context.Context, *Batch) error { success.Add(1); return errors.New("ignored") })
	b.OnFailure(func(context.Context, *Batch) error { failure.Add(1); return nil })
	b.OnFinally(func(context.Context, *Batch) error { finally.Add(1); return nil })
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if b.Pending() != 3 || b.Total != 3 {
		t.Fatalf("pending/total = %d/%d, want 3/3", b.Pending(), b.Total)
	}

	_, _ = q.RunOnce(t.Context(), WorkerOptions{Once: true})
	got, _ := q.FindBatch(t.Context(), b.ID)
	if got.Pending() != 2 {
		t.Fatalf("pending after one job = %d, want 2", got.Pending())
	}
	for {
		n, err := q.RunOnce(t.Context(), WorkerOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	got, err = q.FindBatch(t.Context(), b.ID)
	if err != nil || !got.Done() || got.Pending() != 0 || got.Failed != 0 {
		t.Fatalf("finished batch = %+v, %v", got, err)
	}
	if success.Load() != 1 || failure.Load() != 0 || finally.Load() != 1 {
		t.Fatalf("hooks: success=%d failure=%d finally=%d, want 1/0/1", success.Load(), failure.Load(), finally.Load())
	}
}

func TestBatchFailureRunsOnFailureOnce(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	b, _ := q.Batch(t.Context(), []Job{Unit{ID: 1}, Failing{ID: 1}})
	var success, failure, finally atomic.Int32
	b.OnSuccess(func(context.Context, *Batch) error { success.Add(1); return nil })
	b.OnFailure(func(context.Context, *Batch) error { failure.Add(1); return nil })
	b.OnFinally(func(context.Context, *Batch) error { finally.Add(1); return nil })
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	for {
		n, _ := q.RunOnce(t.Context(), WorkerOptions{})
		if n == 0 {
			break
		}
	}
	got, _ := q.FindBatch(t.Context(), b.ID)
	if got.Failed != 1 || !got.Done() {
		t.Fatalf("batch = %+v, want 1 failed and done", got)
	}
	if success.Load() != 0 || failure.Load() != 1 || finally.Load() != 1 {
		t.Fatalf("hooks: success=%d failure=%d finally=%d, want 0/1/1", success.Load(), failure.Load(), finally.Load())
	}
}

func TestBatchCancelRemovesPendingJobs(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	b, _ := q.Batch(t.Context(), []Job{Unit{ID: 1}, Unit{ID: 2}, Unit{ID: 3}})
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{Once: true}); n != 1 {
		t.Fatalf("%d jobs ran in a Once pass, want 1", n)
	}
	if err := b.Cancel(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if n, _ := q.RunOnce(t.Context(), WorkerOptions{}); n != 0 {
		t.Fatalf("%d jobs from a cancelled batch ran", n)
	}
	if b.Pending() != 0 || !b.Done() {
		t.Fatalf("cancelled batch pending=%d done=%v", b.Pending(), b.Done())
	}
	got, _ := q.FindBatch(t.Context(), b.ID)
	if !got.Cancelled || got.Pending() != 0 {
		t.Fatalf("stored batch = %+v", got)
	}
}

func TestBatchDispatchInsideTxRunsAfterCommit(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	b, _ := q.Batch(t.Context(), []Job{Unit{ID: 1}})
	var ran atomic.Int32
	b.OnSuccess(func(context.Context, *Batch) error { ran.Add(1); return nil })
	if err := q.db.WithTx(t.Context(), func(ctx context.Context, tx *db.Tx) error {
		return b.Dispatch(ctx, q)
	}); err != nil {
		t.Fatal(err)
	}
	if n, _ := q.Count(t.Context(), DefaultQueue, StatusPending); n != 1 {
		t.Fatalf("batch dispatched inside a committed tx: %d pending, want 1", n)
	}
	_, _ = q.RunOnce(t.Context(), WorkerOptions{})
	if ran.Load() != 1 {
		t.Fatal("OnSuccess did not run after the batch finished")
	}
}

func TestBatchSettlementFailureRollsBackAndRecovers(t *testing.T) {
	resetFixtures()
	q, clock := setup(t)
	if q.db.Driver() != db.SQLite {
		t.Skip("uses a SQLite trigger to fail batch settlement")
	}
	b, _ := q.Batch(t.Context(), []Job{Unit{ID: 1}})
	var hooks atomic.Int32
	b.OnSuccess(func(context.Context, *Batch) error { hooks.Add(1); return nil })
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if _, err := q.db.Exec(t.Context(),
		`CREATE TRIGGER fail_settle BEFORE UPDATE ON job_batches BEGIN SELECT RAISE(ABORT, 'settle failed'); END`); err != nil {
		t.Fatal(err)
	}

	if _, err := q.RunOnce(t.Context(), WorkerOptions{}); err == nil {
		t.Fatal("RunOnce succeeded while batch settlement failed")
	}
	got, err := q.FindBatch(t.Context(), b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Pending() != 1 || got.Done() {
		t.Fatalf("after failed settlement: batch = %+v, want pending=1 done=false", got)
	}
	if hooks.Load() != 0 {
		t.Fatal("batch hooks ran for a rolled-back settlement")
	}
	jobs, err := q.db.QueryScalar[int64](t.Context(), `SELECT COUNT(*) FROM jobs`)
	if err != nil || jobs != 1 {
		t.Fatalf("jobs = %d, %v; want the failed completion rolled back", jobs, err)
	}

	if _, err := q.db.Exec(t.Context(), `DROP TRIGGER fail_settle`); err != nil {
		t.Fatal(err)
	}
	clock.Advance(31 * time.Second)
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 1 {
		t.Fatalf("RunOnce after recovery = %d, %v; want 1", n, err)
	}
	got, err = q.FindBatch(t.Context(), b.ID)
	if err != nil || got.Pending() != 0 || !got.Done() || hooks.Load() != 1 {
		t.Fatalf("after recovery: batch = %+v, hooks=%d, err=%v", got, hooks.Load(), err)
	}
}

func TestFailedJobSettlementFailureRollsBackAndRecovers(t *testing.T) {
	resetFixtures()
	q, clock := setup(t)
	if q.db.Driver() != db.SQLite {
		t.Skip("uses a SQLite trigger to fail batch settlement")
	}
	b, _ := q.Batch(t.Context(), []Job{Failing{ID: 1}})
	var hooks atomic.Int32
	b.OnFailure(func(context.Context, *Batch) error { hooks.Add(1); return nil })
	if err := b.Dispatch(t.Context(), q, OnTries(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := q.db.Exec(t.Context(),
		`CREATE TRIGGER fail_settle BEFORE UPDATE ON job_batches BEGIN SELECT RAISE(ABORT, 'settle failed'); END`); err != nil {
		t.Fatal(err)
	}

	if _, err := q.RunOnce(t.Context(), WorkerOptions{}); err == nil {
		t.Fatal("RunOnce succeeded while failed-job settlement failed")
	}
	got, err := q.FindBatch(t.Context(), b.ID)
	if err != nil || got.Pending() != 1 || got.Failed != 0 || got.Done() {
		t.Fatalf("after failed settlement: batch = %+v, err=%v", got, err)
	}
	failed, err := q.db.QueryScalar[int64](t.Context(), `SELECT COUNT(*) FROM failed_jobs`)
	if err != nil || failed != 0 {
		t.Fatalf("failed_jobs = %d, %v; want the failure record rolled back", failed, err)
	}
	if hooks.Load() != 0 {
		t.Fatal("batch hooks ran for a rolled-back settlement")
	}

	if _, err := q.db.Exec(t.Context(), `DROP TRIGGER fail_settle`); err != nil {
		t.Fatal(err)
	}
	clock.Advance(31 * time.Second)
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 1 {
		t.Fatalf("RunOnce after recovery = %d, %v; want 1", n, err)
	}
	got, err = q.FindBatch(t.Context(), b.ID)
	if err != nil || got.Pending() != 0 || got.Failed != 1 || !got.Done() || hooks.Load() != 1 {
		t.Fatalf("after recovery: batch = %+v, hooks=%d, err=%v", got, hooks.Load(), err)
	}
}

func TestInsertPlacesEveryValueInItsColumn(t *testing.T) {
	// The INSERT is positional; this catches a column shifted by one, which
	// SQL accepts silently when the types happen to fit. Each column is
	// read alone: the db scanner matches field names case-insensitively,
	// so created_at and available_at would both land in one struct field.
	resetFixtures()
	q, clock := setup(t)
	until := clock.Now().Add(time.Hour)
	id, err := q.Dispatch(t.Context(), Unit{ID: 1}, OnQueue("q1"), After(until), OnTries(4),
		OnBackoff(2*time.Second, 3*time.Second), OnTimeout(time.Minute), OnMaxExceptions(3))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		col  string
		want any
	}{
		{"id", id},
		{"queue", "q1"},
		{"name", "queue.Unit"},
		{"payload", `{"id":1}`},
		{"status", "pending"},
		{"available_at", until.UnixNano()},
		{"created_at", clock.Now().UnixNano()},
		{"timeout", int64(time.Minute)},
		{"tries", int64(4)},
		{"backoff", "2000000000,3000000000"},
		{"max_exceptions", int64(3)},
	} {
		got, err := q.db.QueryScalar[any](t.Context(), `SELECT `+c.col+` FROM jobs`)
		if err != nil {
			t.Fatalf("%s: %v", c.col, err)
		}
		if fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("%s = %v, want %v", c.col, got, c.want)
		}
	}
}

// NOTE: Options are stored as jobs columns, not in the JSON payload, so a
// payload round-trip test for Options does not apply. Do not add it back.

func TestWithTxJoinsBatch(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	b, _ := q.Batch(t.Context(), []Job{Unit{ID: 1}, Unit{ID: 2}, Unit{ID: 3}})
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if err := q.db.WithTx(t.Context(), func(ctx context.Context, tx *db.Tx) error {
		_, err := q.DispatchMany(ctx, []Job{Unit{ID: 2}, Unit{ID: 3}, Unit{ID: 2}, Unit{ID: 3}},
			OnQueue(DefaultQueue), InBatch(b.ID))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	got, err := q.FindBatch(t.Context(), b.ID)
	if err != nil || got.Total != 7 || got.Pending() != 7 {
		t.Fatalf("batch = %+v, %v; want 7 jobs, all pending (4 added through WithTx)", got, err)
	}
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 7 {
		t.Fatalf("RunOnce = %d, %v; want 7", n, err)
	}
	got, _ = q.FindBatch(t.Context(), b.ID)
	if got.Pending() != 0 || !got.Done() {
		t.Fatalf("batch = %+v, want done", got)
	}
}

type ptrRegisteredJob struct {
	Value string `json:"value"`
}

func (ptrRegisteredJob) JobName() string { return "queue.ptrRegisteredJob" }
func (j *ptrRegisteredJob) Handle(context.Context) error {
	ptrJobSeen.Store(j.Value)
	return nil
}

var ptrJobSeen atomic.Value

type orderJob struct {
	Seq int `json:"seq"`
}

func (orderJob) JobName() string { return "queue.orderJob" }
func (j orderJob) Handle(context.Context) error {
	orderMu.Lock()
	orderSeen = append(orderSeen, j.Seq)
	orderMu.Unlock()
	return nil
}

var (
	orderMu   sync.Mutex
	orderSeen []int
)

type slowBatchJob struct {
	Started chan struct{}
	Release chan struct{}
}

type slowStolenJob struct {
	Key string `json:"key"`
}

func (slowStolenJob) JobName() string { return "queue.slowStolenJob" }

var (
	stolenGateMu sync.Mutex
	stolenGates  = map[string]slowBatchJob{}
)

func (j slowStolenJob) Handle(ctx context.Context) error {
	stolenGateMu.Lock()
	g, ok := stolenGates[j.Key]
	if ok {
		delete(stolenGates, j.Key)
	}
	stolenGateMu.Unlock()
	if ok {
		close(g.Started)
		<-g.Release
	}
	return nil
}

func init() {
	Register[*ptrRegisteredJob]("queue.ptrRegisteredJob")
	Register[orderJob]("queue.orderJob")
	Register[slowStolenJob]("queue.slowStolenJob")
}

func TestRegisterPointerJob(t *testing.T) {
	q, _ := setup(t)
	ptrJobSeen.Store("")
	if _, err := q.Dispatch(t.Context(), &ptrRegisteredJob{Value: "ok"}); err != nil {
		t.Fatal(err)
	}
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 1 {
		t.Fatalf("RunOnce = %d, %v", n, err)
	}
	if ptrJobSeen.Load() != "ok" {
		t.Fatalf("seen = %v, want ok", ptrJobSeen.Load())
	}
}

func TestDispatchInBatchDoesNotSettleEarly(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	b, _ := q.Batch(t.Context(), []Job{Unit{ID: 1}})
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Dispatch(t.Context(), Unit{ID: 2}, InBatch(b.ID)); err != nil {
		t.Fatal(err)
	}
	if err := q.db.WithTx(t.Context(), func(ctx context.Context, tx *db.Tx) error {
		_, err := q.Dispatch(ctx, Unit{ID: 3}, InBatch(b.ID))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	got, err := q.FindBatch(t.Context(), b.ID)
	if err != nil || got.Total != 3 || got.Pending() != 3 || got.Done() {
		t.Fatalf("before run: batch = %+v, err=%v; want Total=3 Pending=3 Done=false", got, err)
	}
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 3 {
		t.Fatalf("RunOnce = %d, %v", n, err)
	}
	got, _ = q.FindBatch(t.Context(), b.ID)
	if got.Pending() != 0 || !got.Done() {
		t.Fatalf("after run: batch = %+v, want done", got)
	}
}

func TestRetryFailedPreservesPolicyAndBatchID(t *testing.T) {
	resetFixtures()
	q, clock := setup(t)
	b, _ := q.Batch(t.Context(), nil)
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Dispatch(t.Context(), Failing{ID: 99}, InBatch(b.ID),
		OnTries(2), OnBackoff(15*time.Millisecond), OnTimeout(2*time.Second), OnMaxExceptions(2)); err != nil {
		t.Fatal(err)
	}
	if _, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	if _, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil {
		t.Fatal(err)
	}
	failed, err := q.Failed(t.Context(), 10)
	if err != nil || len(failed) != 1 {
		t.Fatalf("failed = %+v, %v", failed, err)
	}
	if err := q.RetryFailed(t.Context(), failed[0].ID); err != nil {
		t.Fatal(err)
	}
	row, err := q.db.QueryOne[dueRow](t.Context(),
		`SELECT id, queue, name, payload, attempts, timeout, tries, backoff, max_exceptions, batch_id FROM jobs WHERE id = ?`,
		failed[0].JobID)
	if err != nil {
		t.Fatal(err)
	}
	if deref(row.BatchID) != b.ID || row.Tries != 2 || row.Timeout != int64(2*time.Second) || row.MaxExceptions != 2 || row.Backoff != "15000000" {
		t.Fatalf("restored row = %+v, want batch=%s tries=2 timeout=2s maxEx=2 backoff=15000000", row, b.ID)
	}
}

func TestBatchHookQueriesDBWithoutDeadlock(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	b, _ := q.Batch(t.Context(), []Job{Unit{ID: 10}})
	var seenDone bool
	b.OnSuccess(func(ctx context.Context, finished *Batch) error {
		loaded, err := q.FindBatch(ctx, finished.ID)
		if err != nil {
			return err
		}
		seenDone = loaded.Done()
		return nil
	})
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if _, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil {
		t.Fatal(err)
	}
	if !seenDone {
		t.Fatal("OnSuccess hook did not observe finished batch via DB")
	}
}

func TestEmptyBatchRunsSuccessAndFinally(t *testing.T) {
	q, _ := setup(t)
	b, _ := q.Batch(t.Context(), nil)
	var log []string
	b.OnSuccess(func(context.Context, *Batch) error {
		log = append(log, "success")
		return nil
	})
	b.OnFinally(func(context.Context, *Batch) error {
		log = append(log, "finally")
		return nil
	})
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if !b.Done() {
		t.Fatal("empty batch should be Done immediately")
	}
	if !slices.Equal(log, []string{"success", "finally"}) {
		t.Fatalf("hooks = %v, want [success finally]", log)
	}
}

func TestWorkStopOnErrorReturnsError(t *testing.T) {
	q, _ := setup(t)
	if _, err := q.db.Exec(t.Context(), `DROP TABLE jobs`); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	err := q.Work(ctx, WorkerOptions{Concurrency: 2, Sleep: 5 * time.Millisecond, StopOnError: true})
	if err == nil {
		t.Fatal("expected Work to return error when StopOnError is true")
	}
}

func TestRunOnceClaimsOnePerQueue(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	for i := 1; i <= 2; i++ {
		if _, err := q.Dispatch(t.Context(), Unit{ID: i}, OnQueue("alpha")); err != nil {
			t.Fatal(err)
		}
		if _, err := q.Dispatch(t.Context(), Unit{ID: 10 + i}, OnQueue("beta")); err != nil {
			t.Fatal(err)
		}
	}
	n, err := q.RunOnce(t.Context(), WorkerOptions{Queues: []string{"alpha", "beta"}, Once: true})
	if err != nil || n != 2 {
		t.Fatalf("RunOnce(Once:true) = %d, %v; want 2 (1 per queue)", n, err)
	}
	aPend, _ := q.Count(t.Context(), "alpha", StatusPending)
	bPend, _ := q.Count(t.Context(), "beta", StatusPending)
	if aPend != 1 || bPend != 1 {
		t.Fatalf("remaining pending alpha=%d beta=%d, want 1 and 1", aPend, bPend)
	}
}

func TestStolenLeaseDoesNotDoubleSettleBatch(t *testing.T) {
	resetFixtures()
	q, clock := setup(t)
	q.Lease = 100 * time.Millisecond

	key := "stolen-1"
	started := make(chan struct{})
	release := make(chan struct{})
	stolenGateMu.Lock()
	stolenGates[key] = slowBatchJob{Started: started, Release: release}
	stolenGateMu.Unlock()

	b, _ := q.Batch(t.Context(), []Job{slowStolenJob{Key: key}, Unit{ID: 77}})
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}

	// Worker 1 claims only the first job and blocks before returning.
	errCh := make(chan error, 1)
	go func() {
		_, err := q.RunOnce(t.Context(), WorkerOptions{Once: true})
		errCh <- err
	}()
	<-started

	// Expire worker 1's lease so worker 2 steals job 1 AND runs job 2.
	clock.Advance(2 * time.Second)
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 2 {
		t.Fatalf("worker 2 RunOnce = %d, %v; want 2", n, err)
	}

	// Unblock worker 1; its stale attempt must not delete or settle again.
	close(release)
	if err := <-errCh; err != nil {
		t.Fatalf("worker 1 err: %v", err)
	}
	got, err := q.FindBatch(t.Context(), b.ID)
	if err != nil || got.Pending() != 0 || !got.Done() {
		t.Fatalf("batch = %+v, %v", got, err)
	}
}

func TestDispatchManyPreservesStrictOrder(t *testing.T) {
	q, _ := setup(t)
	orderMu.Lock()
	orderSeen = nil
	orderMu.Unlock()

	var jobs []Job
	for i := 1; i <= 5; i++ {
		jobs = append(jobs, orderJob{Seq: i})
	}
	if _, err := q.DispatchMany(t.Context(), jobs); err != nil {
		t.Fatal(err)
	}
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 5 {
		t.Fatalf("RunOnce = %d, %v", n, err)
	}
	orderMu.Lock()
	got := slices.Clone(orderSeen)
	orderMu.Unlock()
	if !slices.Equal(got, []int{1, 2, 3, 4, 5}) {
		t.Fatalf("order = %v, want [1 2 3 4 5]", got)
	}
}

type shutdownBlockJob struct {
	Key string `json:"key"`
}

var shutdownStarted sync.Map

func (shutdownBlockJob) JobName() string { return "queue.shutdownBlockJob" }

func (j shutdownBlockJob) Handle(ctx context.Context) error {
	if ch, ok := shutdownStarted.LoadAndDelete(j.Key); ok {
		close(ch.(chan struct{}))
	}
	<-ctx.Done()
	return ctx.Err()
}

func init() {
	Register[shutdownBlockJob]("queue.shutdownBlockJob")
}

func TestShutdownReleasesJobWithoutConsumingAttempt(t *testing.T) {
	q, _ := setup(t)
	started := make(chan struct{})
	shutdownStarted.Store("shut-1", started)

	jobID, err := q.Dispatch(t.Context(), shutdownBlockJob{Key: "shut-1"}, OnTries(1))
	if err != nil {
		t.Fatal(err)
	}

	wctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- q.Work(wctx, WorkerOptions{Sleep: time.Millisecond})
	}()
	<-started
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Work returned %v after cancel", err)
	}

	type rowState struct {
		Status   string `db:"status"`
		Attempts int    `db:"attempts"`
	}
	row, err := q.db.QueryOne[rowState](t.Context(), `SELECT status, attempts FROM jobs WHERE id = ?`, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Status != string(StatusPending) || row.Attempts != 0 {
		t.Fatalf("after shutdown row = %+v, want pending with attempts=0", row)
	}
	failed, err := q.Failed(t.Context(), 10)
	if err != nil || len(failed) != 0 {
		t.Fatalf("failed_jobs = %+v, %v; want empty", failed, err)
	}
}

func TestRetryFailedRestoresBatchCounters(t *testing.T) {
	resetFixtures()
	q, _ := setup(t)
	problems.Store(unitKey(88), problem{err: errBoom})

	var hookFailed bool
	b, _ := q.Batch(t.Context(), []Job{Unit{ID: 88}})
	b.OnFailure(func(context.Context, *Batch) error {
		hookFailed = true
		return nil
	})
	if err := b.Dispatch(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if _, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil {
		t.Fatal(err)
	}
	got, err := q.FindBatch(t.Context(), b.ID)
	if err != nil || got.Pending() != 0 || got.Failed != 1 || !got.Done() || !hookFailed {
		t.Fatalf("after fail: batch = %+v, err=%v, hookFailed=%v", got, err, hookFailed)
	}

	failed, err := q.Failed(t.Context(), 10)
	if err != nil || len(failed) != 1 {
		t.Fatalf("failed = %+v, %v", failed, err)
	}
	if err := q.RetryFailed(t.Context(), failed[0].ID); err != nil {
		t.Fatal(err)
	}
	got, err = q.FindBatch(t.Context(), b.ID)
	if err != nil || got.Pending() != 1 || got.Failed != 0 || got.Done() {
		t.Fatalf("after retry: batch = %+v, %v; want pending=1 failed=0 done=false", got, err)
	}

	problems.Delete(unitKey(88))
	if n, err := q.RunOnce(t.Context(), WorkerOptions{}); err != nil || n != 1 {
		t.Fatalf("RunOnce after retry = %d, %v", n, err)
	}
	got, err = q.FindBatch(t.Context(), b.ID)
	if err != nil || got.Pending() != 0 || got.Failed != 0 || !got.Done() {
		t.Fatalf("after completion: batch = %+v, err=%v", got, err)
	}
}

func BenchmarkQueueDispatchClaim(b *testing.B) {
	d := dbtest.Start(b)
	q := New(d)
	if err := q.CreateTables(b.Context()); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := q.Dispatch(b.Context(), Unit{ID: 1}); err != nil {
			b.Fatal(err)
		}
		if _, err := q.RunOnce(b.Context(), WorkerOptions{Once: true}); err != nil {
			b.Fatal(err)
		}
	}
}
