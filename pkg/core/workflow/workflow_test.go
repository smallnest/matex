package workflow

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/smallnest/matex/pkg/core/dbtest"
	"github.com/smallnest/matex/pkg/core/jsonx"
)

// clock is a fake cfg.Now that tests move by hand.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)} }

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// storeFactory creates the stores a test table runs against.
type storeFactory struct {
	name string
	new  func(t *testing.T) Store
}

func newTestStore(tb testing.TB) *DBStore {
	tb.Helper()
	s := NewDBStore(dbtest.Start(tb))
	if err := s.CreateTables(context.Background()); err != nil {
		tb.Fatal(err)
	}
	return s
}

func stores(t *testing.T) []storeFactory {
	t.Helper()
	return []storeFactory{
		{"db", func(t *testing.T) Store { return newTestStore(t) }},
	}
}

// harness bundles a store, a fake clock, and a runner.
type harness struct {
	t     *testing.T
	store Store
	clock *clock
	r     *Runner
}

func newHarness(t *testing.T, store Store) *harness {
	t.Helper()
	c := newClock()
	r, err := New(Config{Store: store, Now: c.Now})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {}) // keeps t.Helper usage explicit; no goroutines are owned here
	return &harness{t: t, store: store, clock: c, r: r}
}

// step advances due runs until none is due at the current fake time, and
// returns how many advances ran.
func (h *harness) step() int {
	h.t.Helper()
	total := 0
	for range 100 {
		n, err := h.r.RunOnce(context.Background())
		if err != nil {
			h.t.Fatalf("RunOnce: %v", err)
		}
		if n == 0 {

			return total
		}
		total += n
	}
	h.t.Fatalf("runs kept advancing >100 times; probably an endless loop")
	return total
}

func (h *harness) info(id string) *Info {
	h.t.Helper()
	in, err := h.r.Info(context.Background(), id)
	if err != nil {
		h.t.Fatalf("Info(%s): %v", id, err)
	}
	return in
}

func (h *harness) start(w any, opts ...StartOption) string {
	h.t.Helper()
	res, err := h.r.Start(context.Background(), w, opts...)
	if err != nil {
		h.t.Fatalf("Start: %v", err)
	}
	return res.ID
}

func requireStatus(t *testing.T, in *Info, want Status) {
	t.Helper()
	if in.Status != want {
		t.Fatalf("status = %s, want %s (error %q)", in.Status, want, in.Error)
	}
}

func requireStep(t *testing.T, in *Info, name string, want Status) {
	t.Helper()
	for _, s := range in.Steps {
		if s.Name == name {
			if s.Status != want {
				t.Fatalf("step %q status = %s, want %s (step error %q)", name, s.Status, want, s.Error)
			}
			return
		}
	}
	t.Fatalf("step %q not in journal %+v", name, in.Steps)
}

// effects counts how often each named effect ran.
type effects struct {
	mu sync.Mutex
	m  map[string]int
}

func (e *effects) add(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.m == nil {
		e.m = map[string]int{}
	}
	e.m[name]++
}

func (e *effects) get(name string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.m[name]
}

// testState stores non-JSON test handles (counters, effect logs, dynamic test
// knobs) keyed by a JSON-serializable Tag, because the runner rebuilds workflow
// structs from their stored JSON input on every advance.
var (
	testStateSeq atomic.Int64
	testStates   sync.Map
)

func bindState[T any](t *testing.T, v T) string {
	t.Helper()
	tag := fmt.Sprintf("s-%d", testStateSeq.Add(1))
	testStates.Store(tag, v)
	t.Cleanup(func() { testStates.Delete(tag) })
	return tag
}

func loadState[T any](tag string) T {
	v, ok := testStates.Load(tag)
	if !ok {
		panic("workflow test: missing state for tag " + tag)
	}
	return v.(T)
}

// onboard is the doc example: a step, a sleep, a value step, a final step.
type onboard struct {
	UserID int64  `json:"user_id"`
	Tag    string `json:"tag"`
}

type onboardState struct {
	calls atomic.Int64
	fx    *effects
}

func (o onboard) WorkflowName() string { return "test.onboard" }

func (o onboard) Handle(run *Run) error {
	st := loadState[*onboardState](o.Tag)
	st.calls.Add(1)
	if err := run.Do("welcome", func(context.Context) error { st.fx.add("welcome"); return nil }); err != nil {
		return err
	}
	run.SetAttribute("phase", "waiting")
	if err := run.Sleep(3 * 24 * time.Hour); err != nil {
		return err
	}
	run.SetAttribute("phase", "checking")
	n, err := run.Step("projects", func(context.Context) (int, error) {
		st.fx.add("projects")
		return 0, nil
	})
	if err != nil || n > 0 {
		return err
	}
	run.SetAttribute("phase", "done")
	return run.Do("tips", func(context.Context) error { st.fx.add("tips"); return nil })
}

type plain struct {
	Tag string `json:"tag"`
}

func (p plain) Handle(run *Run) error {
	fx := loadState[*effects](p.Tag)
	return run.Do("only", func(context.Context) error { fx.add("only"); return nil })
}

func TestLifecycle(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			st := &onboardState{fx: &effects{}}
			w := onboard{UserID: 7, Tag: bindState(t, st)}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w)

			// First advance: welcome runs, the run sleeps for three days.
			if n := h.step(); n != 1 {
				t.Fatalf("advances = %d, want 1", n)
			}
			in := h.info(id)
			requireStatus(t, in, Sleeping)
			if in.WaitingOn != "sleep 1" {
				t.Fatalf("WaitingOn = %q, want sleep 1", in.WaitingOn)
			}
			if got := in.Attributes["phase"]; got != "waiting" {
				t.Fatalf("phase = %q, want waiting", got)
			}
			if want := h.clock.Now().Add(3 * 24 * time.Hour); !in.DueAt.Equal(want) && in.DueAt.Sub(want).Abs() > time.Second {
				t.Fatalf("DueAt = %v, want about %v", in.DueAt, want)
			}

			// Not due yet.
			h.clock.Advance(3*24*time.Hour - time.Minute)
			if n := h.step(); n != 0 {
				t.Fatalf("advances before the wake time = %d, want 0", n)
			}

			// Due: replay returns the welcome result without rerunning it.
			h.clock.Advance(time.Minute)
			if n := h.step(); n != 1 {
				t.Fatalf("advances at the wake time = %d, want 1", n)
			}
			in = h.info(id)
			requireStatus(t, in, Completed)
			if len(in.Output) != 0 {
				t.Fatalf("output = %s, want empty", in.Output)
			}
			if got := in.Attributes["phase"]; got != "done" {
				t.Fatalf("phase = %q, want done", got)
			}
			for _, name := range []string{"welcome", "projects", "tips"} {
				if got := st.fx.get(name); got != 1 {
					t.Errorf("%s ran %d times, want 1", name, got)
				}
			}
			if got := st.calls.Load(); got != 2 {
				t.Errorf("Handle calls = %d, want 2", got)
			}
			requireStep(t, in, "welcome", StepDone)
			requireStep(t, in, "projects", StepDone)
		})
	}
}

func TestStepValuesRoundTripJSON(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			var calls atomic.Int64
			w := &valueFlow{Tag: bindState(t, &calls)}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w)
			h.step()
			h.clock.Advance(time.Hour)
			h.step()
			in := h.info(id)
			requireStatus(t, in, Completed)
			var sumOut string
			for _, s := range in.Steps {
				if s.Name == "sum" {
					sumOut = s.Output
				}
			}
			var out struct {
				Total int `json:"total"`
			}
			if err := jsonx.Unmarshal([]byte(sumOut), &out); err != nil || out.Total != 30 {
				t.Fatalf("sum output = %q (%v), want total 30", sumOut, err)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("value step ran %d times, want 1", got)
			}
		})
	}
}

// valueFlow steps through a sleep so the second advance must decode the
// recorded value from JSON.
type valueFlow struct {
	Tag string `json:"tag"`
}

type total struct {
	N int `json:"n"`
}

func (v *valueFlow) Handle(run *Run) error {
	calls := loadState[*atomic.Int64](v.Tag)
	a, err := run.Step("a", func(context.Context) (total, error) {
		calls.Add(1)
		return total{N: 10}, nil
	})
	if err != nil {
		return err
	}
	if err := run.Sleep(time.Hour); err != nil {
		return err
	}
	b, err := run.Step("b", func(context.Context) (total, error) { return total{N: 20}, nil })
	if err != nil {
		return err
	}
	type sum struct {
		Total int `json:"total"`
	}
	s, err := run.Step("sum", func(context.Context) (sum, error) { return sum{Total: a.N + b.N}, nil })
	if err != nil {
		return err
	}
	_ = s
	return nil
}

func TestDuplicateNameFails(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	w := &dupFlow{}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	id := h.start(w)
	h.step()
	in := h.info(id)
	requireStatus(t, in, Failed)
	if in.Error == "" {
		t.Fatal("no error recorded for a duplicated step name")
	}
}

type dupFlow struct{}

func (*dupFlow) Handle(run *Run) error {
	if err := run.Do("x", func(context.Context) error { return nil }); err != nil {
		return err
	}
	return run.Do("x", func(context.Context) error { return nil })
}

func TestSleepDurationChangeFailsReplay(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	var dur atomic.Int64
	dur.Store(int64(45 * time.Minute))
	w := &sleepFlow{Tag: bindState(t, &dur)}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	id := h.start(w)
	h.step()
	requireStatus(t, h.info(id), Sleeping)
	dur.Store(int64(2 * time.Hour)) // the same sleep index, another length
	h.clock.Advance(time.Hour)
	h.step()
	in := h.info(id)
	requireStatus(t, in, Failed)
	if in.Error == "" {
		t.Fatal("no error for a changed sleep")
	}
}

type sleepFlow struct {
	Tag string        `json:"tag"`
	D   time.Duration // optional fixed duration when Tag is empty
}

func zzSleepHandle(run *Run, d time.Duration) error { return run.Sleep(d) }

func (s *sleepFlow) Handle(run *Run) error {
	if s.Tag != "" {
		dur := loadState[*atomic.Int64](s.Tag)
		return zzSleepHandle(run, time.Duration(dur.Load()))
	}
	return zzSleepHandle(run, s.D)
}

func TestWaitAndResume(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			w := &approval{}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w)
			h.step()
			in := h.info(id)
			requireStatus(t, in, Waiting)
			if in.WaitingOn != "decision" {
				t.Fatalf("WaitingOn = %q, want decision", in.WaitingOn)
			}

			ctx := context.Background()
			if err := h.r.Resume(ctx, id, "other", "no"); err == nil {
				t.Fatal("Resume for an unknown wait succeeded")
			}
			if err := h.r.Resume(ctx, "missing-run", "decision", "approved"); err == nil {
				t.Fatal("Resume for a missing run succeeded")
			}
			if err := h.r.Resume(ctx, id, "decision", "approved"); err != nil {
				t.Fatal(err)
			}
			if n := h.step(); n != 1 {
				t.Fatalf("advances after resume = %d, want 1", n)
			}
			in = h.info(id)
			requireStatus(t, in, Completed)
			if got := in.Attributes["decision"]; got != "approved" {
				t.Fatalf("decision attribute = %q", got)
			}

			// Resuming a finished run is an error.
			if err := h.r.Resume(ctx, id, "decision", "approved"); err == nil {
				t.Fatal("Resume on a completed run succeeded")
			}
		})
	}
}

type approval struct{}

func (*approval) Handle(run *Run) error {
	d, err := run.Wait[string]("decision")
	if err != nil {
		return err
	}
	run.SetAttribute("decision", d)
	return run.Do("pay", func(context.Context) error { return nil })
}

func TestEarlyResumeIsDeliveredWhenWaitBegins(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			w := &lateWait{}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w)
			h.step() // stops at the sleep
			requireStatus(t, h.info(id), Sleeping)

			// The resume arrives before the run reaches the wait.
			if err := h.r.Resume(context.Background(), id, "answer", 42); err != nil {
				t.Fatal(err)
			}
			h.clock.Advance(time.Hour)
			if n := h.step(); n == 0 {
				t.Fatal("run did not advance after the resume")
			}
			in := h.info(id)
			requireStatus(t, in, Completed)
			if got := in.Attributes["answer"]; got != "42" {
				t.Fatalf("answer = %q, want 42", got)
			}
		})
	}
}

type lateWait struct{}

func (*lateWait) Handle(run *Run) error {
	if err := run.Sleep(time.Hour); err != nil {
		return err
	}
	n, err := run.Wait[int]("answer")
	if err != nil {
		return err
	}
	run.SetAttribute("answer", fmt.Sprint(n))
	return nil
}

func TestResumeBackoffIsRejected(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	var runs atomic.Int64
	w := &retryFlow{Tag: bindState(t, &runs)}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	id := h.start(w)
	h.step()
	if got := runs.Load(); got != 1 {
		t.Fatalf("runs = %d, want 1", got)
	}
	if err := h.r.Resume(context.Background(), id, "flaky", 1); err == nil {
		t.Fatal("Resume on a retry backoff succeeded")
	}
}

// retryFlow fails its step on its first MaxFail attempts (default 2).
type retryFlow struct {
	Tag     string `json:"tag"`
	MaxFail int    `json:"max_fail,omitempty"`
}

func (w *retryFlow) Handle(run *Run) error {
	runs := loadState[*atomic.Int64](w.Tag)
	limit := w.MaxFail
	if limit <= 0 {
		limit = 2
	}
	return run.Do("flaky", func(context.Context) error {
		if int(runs.Add(1)) <= limit {
			return errors.New("not yet")
		}
		return nil
	})
}

func TestRetriesWithBackoff(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			var runs atomic.Int64
			w := &retryFlow{Tag: bindState(t, &runs)} // fails twice, succeeds on the third try
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w)
			h.step()
			if got := runs.Load(); got != 1 {
				t.Fatalf("attempts = %d, want 1", got)
			}
			in := h.info(id)
			requireStatus(t, in, Sleeping) // between two attempts
			requireStep(t, in, "flaky", StepPending)

			h.clock.Advance(10*time.Second - time.Millisecond) // default first backoff is 10s
			if n := h.step(); n != 0 {
				t.Fatalf("advanced before the backoff ended (%d)", n)
			}
			h.clock.Advance(time.Millisecond)
			h.step()
			if got := runs.Load(); got != 2 {
				t.Fatalf("attempts = %d, want 2", got)
			}
			h.clock.Advance(time.Minute) // default second backoff is 1m
			h.step()
			if got := runs.Load(); got != 3 {
				t.Fatalf("attempts = %d, want 3", got)
			}
			requireStatus(t, h.info(id), Completed)
		})
	}
}

func TestRetriesExhaustedFailsRun(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			var runs atomic.Int64
			w := &retryFlow{Tag: bindState(t, &runs), MaxFail: 3}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w)
			for range 3 {
				h.step()
				h.clock.Advance(time.Hour)
			}
			in := h.info(id)
			requireStatus(t, in, Failed)
			if got := runs.Load(); got != 3 {
				t.Fatalf("attempts = %d, want 3", got)
			}
			requireStep(t, in, "flaky", StepFailed)
			if in.Error == "" {
				t.Fatal("no error recorded")
			}
		})
	}
}

func TestPanicIsAFailedAttempt(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	w := &panicFlow{}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	id := h.start(w)
	h.step()
	in := h.info(id)
	requireStatus(t, in, Sleeping)
	requireStep(t, in, "boom", StepPending)
}

type panicFlow struct{}

func (*panicFlow) Handle(run *Run) error {
	return run.Do("boom", func(context.Context) error { panic("kaput") })
}

func TestStepFailureIsReplayedDeterministically(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	var compensated atomic.Int64
	w := &compensate{Tag: bindState(t, &compensated)}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	id := h.start(w)
	for range 3 { // exhaust "charge" tries
		h.step()
		h.clock.Advance(time.Hour)
	}
	in := h.info(id)
	requireStatus(t, in, Completed)
	if got := compensated.Load(); got != 1 {
		t.Fatalf("compensation ran %d times, want 1", got)
	}
	requireStep(t, in, "charge", StepFailed)
	requireStep(t, in, "refund", StepDone)
}

type compensate struct {
	Tag string `json:"tag"`
}

func (c *compensate) Handle(run *Run) error {
	compensated := loadState[*atomic.Int64](c.Tag)
	_, err := run.Step("charge", func(context.Context) (bool, error) { return false, errors.New("card declined") }, Tries(3))
	if err != nil {
		var sf *StepFailedError
		if !errors.As(err, &sf) {
			return err
		}
		return run.Do("refund", func(context.Context) error {
			compensated.Add(1)
			return nil
		})
	}
	return nil
}

func TestStartOnce(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			w := plain{Tag: bindState(t, &effects{})}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			first, err := h.r.StartOnce(ctx, "k1", w)
			if err != nil {
				t.Fatal(err)
			}
			second, err := h.r.StartOnce(ctx, "k1", w)
			if err != nil {
				t.Fatal(err)
			}
			if first.ID != second.ID || first.Outcome != StartedNew || second.Outcome != StartedExisting {
				t.Fatalf("got %+v then %+v", first, second)
			}
			h.step()
			requireStatus(t, h.info(first.ID), Completed)

			third, err := h.r.StartOnce(ctx, "k1", w)
			if err != nil {
				t.Fatal(err)
			}
			if third.Outcome != StartedNew || third.ID == first.ID {
				t.Fatalf("finished run still holds its key: %+v", third)
			}
		})
	}
}

func TestPurgeWhenFinished(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			w := &bigOutput{}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w, PurgeWhenFinished(), Attribute("tenant", "acme"))
			h.step()
			in := h.info(id)
			requireStatus(t, in, Completed)
			if !in.Purged || in.Input != nil || in.Output != nil {
				t.Fatalf("purged run kept data: purged=%v input=%s output=%s", in.Purged, in.Input, in.Output)
			}
			if in.Attributes["tenant"] != "acme" {
				t.Fatalf("attributes lost: %v", in.Attributes)
			}
			requireStep(t, in, "secret", StepDone)
			for _, s := range in.Steps {
				if s.Output != "" {
					t.Fatalf("purged run kept step output %q", s.Output)
				}
			}
		})
	}
}

type bigOutput struct{}

func (*bigOutput) Handle(run *Run) error {
	_, err := run.Step("secret", func(context.Context) (string, error) { return "4111-1111", nil })
	if err != nil {
		return err
	}
	return nil
}

func TestCancel(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			w := &sleepFlow{D: 45 * time.Minute}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w)
			h.step()
			requireStatus(t, h.info(id), Sleeping)
			ok, err := h.r.Cancel(context.Background(), id)
			if err != nil || !ok {
				t.Fatalf("Cancel = %v, %v", ok, err)
			}
			in := h.info(id)
			requireStatus(t, in, Cancelled)
			if in.Error != "cancelled" {
				t.Fatalf("reason = %q", in.Error)
			}
			h.clock.Advance(2 * time.Hour)
			if n := h.step(); n != 0 {
				t.Fatalf("cancelled run advanced %d times", n)
			}
			if ok, _ := h.r.Cancel(context.Background(), id); ok {
				t.Fatal("second Cancel reported true")
			}
		})
	}
}

func TestPrune(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			w := plain{Tag: bindState(t, &effects{})}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w)
			h.step()
			requireStatus(t, h.info(id), Completed)

			finished := h.clock.Now()
			n, err := h.r.Prune(context.Background(), finished.Add(-time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			if n != 0 {
				t.Fatalf("pruned %d runs finished after the cutoff", n)
			}
			n, err = h.r.Prune(context.Background(), finished.Add(time.Hour))
			if err != nil || n != 1 {
				t.Fatalf("Prune = %d, %v; want 1", n, err)
			}
			if _, err := h.r.Info(context.Background(), id); err == nil {
				t.Fatal("pruned run still found")
			}
		})
	}
}

func TestInfoAndList(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	w := plain{Tag: bindState(t, &effects{})}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	var runs atomic.Int64
	want := &retryFlow{Tag: bindState(t, &runs)}
	if err := h.r.Register(want); err != nil {
		t.Fatal(err)
	}
	id := h.start(w, Attribute("tenant", "acme"))
	rid := h.start(want, Attribute("tenant", "beta"))
	h.step()

	in := h.info(id)
	if in.Workflow != defaultName(reflect.TypeOf(plain{})) {
		t.Fatalf("workflow = %q", in.Workflow)
	}
	if len(in.Steps) != 1 || in.Steps[0].Name != "only" || in.Steps[0].Tries != 1 {
		t.Fatalf("steps = %+v", in.Steps)
	}
	all, err := h.r.List(context.Background(), Filter{})
	if err != nil || len(all) != 2 {
		t.Fatalf("List all = %d, %v", len(all), err)
	}
	sleeping, err := h.r.List(context.Background(), Filter{Status: Sleeping})
	if err != nil || len(sleeping) != 1 || sleeping[0].ID != rid {
		t.Fatalf("List sleeping = %+v, %v", sleeping, err)
	}
	acme, err := h.r.List(context.Background(), Filter{Attributes: map[string]string{"tenant": "acme"}})
	if err != nil || len(acme) != 1 || acme[0].ID != id {
		t.Fatalf("List by attribute = %+v, %v", acme, err)
	}
	failed := h.info(rid)
	requireStatus(t, failed, Sleeping)
	if failed.Step != "flaky" || failed.Steps[0].Tries != 1 {
		t.Fatalf("Info = %+v", failed)
	}
}

func TestConcurrentWorkersAdvanceEachRunOnce(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			store := f.new(t)
			c := newClock()
			const workers = 4
			// Each worker process registers its own workflows; a run is
			// advanced by whichever process claims it.
			runners := make([]*Runner, workers)
			var runs atomic.Int64
			w := &countedSteps{Tag: bindState(t, &runs)}
			for i := range runners {
				r, err := New(Config{Store: store, Now: c.Now})
				if err != nil {
					t.Fatal(err)
				}
				if err := r.Register(w); err != nil {
					t.Fatal(err)
				}
				runners[i] = r
			}
			const n = 50
			var ids []string
			for range n {
				res, err := runners[0].Start(context.Background(), w)
				if err != nil {
					t.Fatal(err)
				}
				ids = append(ids, res.ID)
			}

			// runRound advances every due run once, from all workers at
			// the same time. A run needs two rounds with the clock past
			// its one-hour sleep between them.
			runRound := func() {
				var wg sync.WaitGroup
				for _, r := range runners {
					wg.Add(1)
					go func() {
						defer wg.Done()
						if _, err := r.RunOnce(context.Background()); err != nil {
							t.Error(err)
						}
					}()
				}
				wg.Wait()
			}
			// Each round advances each run once: a worker that finds the
			// run claimed passes it by, and only another RunOnce call has
			// to pick it up.
			runRound()
			c.Advance(time.Hour)
			runRound()
			for _, id := range ids {
				in, err := runners[0].Info(context.Background(), id)
				if err != nil || in.Status != Completed {
					t.Fatalf("run %s: %v %v", id, in, err)
				}
			}
			if got := runs.Load(); got != 2*n {
				t.Fatalf("steps ran %d times, want %d", got, 2*n)
			}
		})
	}
}

// countedSteps has two effects across a sleep, so each run takes two
// advances and a double claim would double-count.
type countedSteps struct {
	Tag string `json:"tag"`
}

func (c *countedSteps) Handle(run *Run) error {
	runs := loadState[*atomic.Int64](c.Tag)
	if err := run.Do("one", func(context.Context) error { runs.Add(1); return nil }); err != nil {
		return err
	}
	if err := run.Sleep(time.Hour); err != nil {
		return err
	}
	return run.Do("two", func(context.Context) error { runs.Add(1); return nil })
}

func TestUnknownWorkflowFails(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	w := plain{Tag: bindState(t, &effects{})}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	id := h.start(w)
	headless, err := New(Config{Store: h.store, Now: h.clock.Now}) // same store, nothing registered
	if err != nil {
		t.Fatal(err)
	}
	if _, err := headless.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	in := h.info(id)
	requireStatus(t, in, Failed)
}

func TestStepTimeout(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	w := &slowStep{}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	id := h.start(w)
	h.step()
	in := h.info(id)
	requireStatus(t, in, Sleeping)
	requireStep(t, in, "slow", StepPending)
	if in.Steps[0].Error == "" {
		t.Fatal("no error recorded for the timed-out attempt")
	}
}

type slowStep struct{}

func (*slowStep) Handle(run *Run) error {
	return run.Do("slow", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}, Timeout(20*time.Millisecond))
}

func TestLeaseFencingRejectsStaleWorker(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			store := f.new(t)
			c := newClock()
			now := c.Now()
			id := runID(now)
			if _, _, err := store.Create(t.Context(), NewRun{RunRecord: RunRecord{
				ID: id, Workflow: "w", Status: Pending, Input: "{}", CreatedAt: now, UpdatedAt: now, DueAt: now,
			}}); err != nil {
				t.Fatal(err)
			}
			c1, err := store.Claim(t.Context(), id, now, now.Add(leaseDuration))
			if err != nil || c1.Kind != Claimed {
				t.Fatalf("claim 1 = %+v, %v", c1, err)
			}
			// Advance past c1's lease so worker 2 steals it.
			c.Advance(leaseDuration + time.Second)
			now2 := c.Now()
			c2, err := store.Claim(t.Context(), id, now2, now2.Add(leaseDuration))
			if err != nil || c2.Kind != Claimed {
				t.Fatalf("claim 2 = %+v, %v", c2, err)
			}
			if c1.LeaseToken == c2.LeaseToken {
				t.Fatal("expected distinct immutable lease tokens")
			}
			err = store.Record(t.Context(), id, c1.LeaseToken, now2, Entry{
				Kind: KindStep, Idx: 0, Name: "stale", Status: StepDone, CreatedAt: now2, FinishedAt: now2,
			})
			if !errors.Is(err, ErrLeaseLost) {
				t.Fatalf("stale Record err = %v, want ErrLeaseLost", err)
			}
			if err := store.Renew(t.Context(), id, c1.LeaseToken, now2.Add(leaseDuration), now2); !errors.Is(err, ErrLeaseLost) {
				t.Fatalf("stale Renew err = %v, want ErrLeaseLost", err)
			}
			if ok, err := store.Release(t.Context(), id, c1.LeaseToken, Outcome{Status: Completed, Output: "null"}, time.Time{}, now2); err != nil || ok {
				t.Fatalf("stale Release = %v, %v; want false", ok, err)
			}
		})
	}
}

func TestRenewMathRenewsBeforeExpiry(t *testing.T) {
	store := newTestStore(t)
	c := newClock()
	r, err := New(Config{Store: store, Now: c.Now})
	if err != nil {
		t.Fatal(err)
	}
	id := runID(c.Now())
	if _, _, err := store.Create(t.Context(), NewRun{RunRecord: RunRecord{
		ID: id, Workflow: "w", Status: Pending, Input: "{}", CreatedAt: c.Now(), UpdatedAt: c.Now(), DueAt: c.Now(),
	}}); err != nil {
		t.Fatal(err)
	}
	initialUntil := c.Now().Add(leaseDuration)
	cl, err := store.Claim(t.Context(), id, c.Now(), initialUntil)
	if err != nil || cl.Kind != Claimed {
		t.Fatal(err)
	}
	// Trigger condition is now.After(lt.Add(-leaseDuration / 3)):
	// after 2/3 of leaseDuration + 1ns, lease should renew BEFORE expiry.
	beforeWindow := initialUntil.Add(-leaseDuration/3 - time.Second)
	if beforeWindow.After(initialUntil.Add(-leaseDuration / 3)) {
		t.Fatal("beforeWindow unexpectedly inside renewal window")
	}
	c.Advance(2*leaseDuration/3 + time.Millisecond)
	if !c.Now().After(initialUntil.Add(-leaseDuration / 3)) {
		t.Fatal("clock past 2/3 leaseDuration should enter renewal window before expiry")
	}
	if err := r.store.Renew(t.Context(), id, cl.LeaseToken, c.Now().Add(leaseDuration), c.Now()); err != nil {
		t.Fatalf("Renew failed: %v", err)
	}
}

func TestConcurrentStartOnceCreatesOnlyOneRun(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			w := plain{Tag: bindState(t, &effects{})}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			const workers = 8
			ids := make([]string, workers)
			outcomes := make([]StartOutcome, workers)
			var wg sync.WaitGroup
			for i := range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					res, err := h.r.StartOnce(t.Context(), "unique-order-1", w)
					if err != nil {
						t.Error(err)
						return
					}
					ids[i] = res.ID
					outcomes[i] = res.Outcome
				}()
			}
			wg.Wait()
			newCount := 0
			for i := range workers {
				if ids[i] != ids[0] {
					t.Fatalf("worker %d id = %s, want %s", i, ids[i], ids[0])
				}
				if outcomes[i] == StartedNew {
					newCount++
				}
			}
			if newCount != 1 {
				t.Fatalf("StartedNew count = %d, want 1", newCount)
			}
		})
	}
}

type suspendFlow struct {
	Tag string `json:"tag"`
}

func (s *suspendFlow) Handle(run *Run) error {
	fx := loadState[*effects](s.Tag)
	if err := run.Do("before", func(context.Context) error { fx.add("before"); return nil }); err != nil {
		return err
	}
	if err := run.Suspend(); err != nil {
		return err
	}
	return run.Do("after", func(context.Context) error { fx.add("after"); return nil })
}

func TestSuspendGateAndResume(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			fx := &effects{}
			w := &suspendFlow{Tag: bindState(t, fx)}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w)
			h.step()
			in := h.info(id)
			requireStatus(t, in, Waiting)
			if in.WaitingOn == "" {
				t.Fatal("expected WaitingOn gate name")
			}
			if fx.get("before") != 1 || fx.get("after") != 0 {
				t.Fatalf("fx before=%d after=%d", fx.get("before"), fx.get("after"))
			}
			if err := h.r.Resume(t.Context(), id, in.WaitingOn, nil); err != nil {
				t.Fatal(err)
			}
			h.step()
			requireStatus(t, h.info(id), Completed)
			if fx.get("after") != 1 {
				t.Fatalf("after = %d, want 1", fx.get("after"))
			}
		})
	}
}

func TestStepPendingBackoffPreventsEarlyRun(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	var runs atomic.Int64
	w := &retryFlow{Tag: bindState(t, &runs)}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	id := h.start(w)
	h.step()
	if got := runs.Load(); got != 1 {
		t.Fatalf("runs = %d, want 1", got)
	}
	// Resume of the retrying step itself must be rejected while it is in backoff.
	if err := h.r.Resume(t.Context(), id, "flaky", "x"); err == nil {
		t.Fatal("expected resume of retrying step to fail")
	}
	// Manually force Status to Pending with DueAt=now on DBStore to simulate spurious wake.
	if _, err := h.store.(*DBStore).db.Exec(t.Context(),
		"UPDATE workflow_runs SET status = 'pending', due_at = ? WHERE id = ?",
		h.clock.Now().UnixNano(), id); err != nil {
		t.Fatal(err)
	}

	h.step()
	if got := runs.Load(); got != 1 {
		t.Fatalf("step ran early during StepPending backoff (%d times, want 1)", got)
	}
	requireStatus(t, h.info(id), Sleeping)
}

type configTimeoutFlow struct{}

func (*configTimeoutFlow) Handle(run *Run) error {
	return run.Do("hang", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}, Tries(1))
}

func TestConfigStepTimeoutAndWorkerCancelDoesNotBurnTry(t *testing.T) {
	store := newTestStore(t)
	c := newClock()
	r, err := New(Config{Store: store, Now: c.Now, StepTimeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Register(&configTimeoutFlow{}); err != nil {
		t.Fatal(err)
	}
	res, err := r.Start(t.Context(), &configTimeoutFlow{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	in, err := r.Info(t.Context(), res.ID)
	if err != nil {
		t.Fatal(err)
	}
	requireStatus(t, in, Failed)
	requireStep(t, in, "hang", StepFailed)

	// Worker cancellation must NOT burn a try.
	started := make(chan struct{})
	r2, _ := New(Config{Store: newTestStore(t), Now: c.Now})
	_ = r2.Register(&workerCancelFlow{})
	tag := bindState(t, started)
	res2, err := r2.Start(t.Context(), &workerCancelFlow{Tag: tag})
	if err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := r2.RunOnce(wctx)
		done <- err
	}()
	<-started
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	in2, _ := r2.Info(t.Context(), res2.ID)
	if in2.Steps[0].Tries != 0 {
		t.Fatalf("worker cancel burned attempt: tries = %d, want 0", in2.Steps[0].Tries)
	}
}

type workerCancelFlow struct {
	Tag string `json:"tag"`
}

func (f *workerCancelFlow) Handle(run *Run) error {
	return run.Do("waitcancel", func(ctx context.Context) error {
		close(loadState[chan struct{}](f.Tag))
		<-ctx.Done()
		return ctx.Err()
	}, Tries(2))
}

type emptyBackoffFlow struct {
	Tag string `json:"tag"`
}

func (f *emptyBackoffFlow) Handle(run *Run) error {
	n := loadState[*atomic.Int64](f.Tag)
	return run.Do("emptybo", func(context.Context) error {
		if n.Add(1) == 1 {
			return errors.New("once")
		}
		return nil
	}, Backoff())
}

func TestEmptyBackoffDoesNotPanic(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	var n atomic.Int64
	w := &emptyBackoffFlow{Tag: bindState(t, &n)}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	id := h.start(w)
	h.step()
	requireStatus(t, h.info(id), Completed)
	if n.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", n.Load())
	}
}

type reorderFlow struct {
	Tag string `json:"tag"`
}

func (f *reorderFlow) Handle(run *Run) error {
	flip := loadState[*atomic.Bool](f.Tag)
	if !flip.Load() {
		if err := run.Do("a", func(context.Context) error { return nil }); err != nil {
			return err
		}
		return run.Sleep(time.Minute)
	}
	return run.Do("b", func(context.Context) error { return nil })
}

func TestPositionalReplayMismatchFailsWithReplayError(t *testing.T) {
	h := newHarness(t, newTestStore(t))
	var flip atomic.Bool
	w := &reorderFlow{Tag: bindState(t, &flip)}
	if err := h.r.Register(w); err != nil {
		t.Fatal(err)
	}
	id := h.start(w)
	h.step()
	flip.Store(true)
	h.clock.Advance(time.Minute)
	h.step()
	in := h.info(id)
	requireStatus(t, in, Failed)
	if !strings.Contains(in.Error, "replay mismatch") {
		t.Fatalf("error = %q, want replay mismatch", in.Error)
	}
}

type emptyWaitFlow struct {
	Tag string `json:"tag"`
}

func (f *emptyWaitFlow) Handle(run *Run) error {
	v, err := run.Wait[string]("note")
	if err != nil {
		return err
	}
	loadState[*atomic.Value](f.Tag).Store(v)
	return nil
}

func TestEmptyStringResumePayloadDelivered(t *testing.T) {
	for _, f := range stores(t) {
		t.Run(f.name, func(t *testing.T) {
			h := newHarness(t, f.new(t))
			var got atomic.Value
			got.Store("unset")
			w := &emptyWaitFlow{Tag: bindState(t, &got)}
			if err := h.r.Register(w); err != nil {
				t.Fatal(err)
			}
			id := h.start(w)
			h.step()
			requireStatus(t, h.info(id), Waiting)
			if err := h.r.Resume(t.Context(), id, "note", ""); err != nil {
				t.Fatal(err)
			}
			h.step()
			requireStatus(t, h.info(id), Completed)
			if got.Load() != "" {
				t.Fatalf("got = %q, want empty string", got.Load())
			}
		})
	}
}

func TestListAttributeFilterExactAndTypedNilRegister(t *testing.T) {
	s := NewDBStore(dbtest.Start(t))
	if err := s.CreateTables(t.Context()); err != nil {
		t.Fatal(err)
	}
	h := newHarness(t, s)
	if err := h.r.Register((*approval)(nil)); err != nil {
		t.Fatalf("Register typed nil failed: %v", err)
	}
	h.start(&approval{}, Attribute("env", "production"))
	h.start(&approval{}, Attribute("env", "prod"))
	h.step()
	got, err := h.r.List(t.Context(), Filter{Attributes: map[string]string{"env": "prod"}})
	if err != nil || len(got) != 1 || got[0].Attributes["env"] != "prod" {
		t.Fatalf("List exact attr = %+v, %v", got, err)
	}
}

type valueNamedFlow struct{}

func (valueNamedFlow) WorkflowName() string { return "custom.value.flow" }
func (valueNamedFlow) Handle(*Run) error    { return nil }

func TestRegisterTypedNilValueReceiverNamed(t *testing.T) {
	s := newTestStore(t)
	r, err := New(Config{Store: s})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Register((*valueNamedFlow)(nil)); err != nil {
		t.Fatalf("Register((*valueNamedFlow)(nil)) failed: %v", err)
	}
	res, err := r.Start(t.Context(), valueNamedFlow{})
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if n, err := r.RunOnce(t.Context()); err != nil || n != 1 {
		t.Fatalf("RunOnce = %d, %v", n, err)
	}
	in, err := r.Info(t.Context(), res.ID)
	if err != nil || in.Status != Completed || in.Workflow != "custom.value.flow" {
		t.Fatalf("Info = %+v, %v", in, err)
	}
}

type leaseCancelFlow struct {
	Tag string
}

func (leaseCancelFlow) Handle(run *Run) error {
	started, done := lookupLeasePair(run.ID())
	if started != nil {
		close(started)
	}
	<-run.Context().Done()
	if done != nil {
		close(done)
	}
	return run.Context().Err()
}

var (
	leasePairsMu sync.Mutex
	leasePairs   = map[string][2]chan struct{}{}
)

func bindLeasePair(id string) (started, done chan struct{}) {
	started, done = make(chan struct{}), make(chan struct{})
	leasePairsMu.Lock()
	leasePairs[id] = [2]chan struct{}{started, done}
	leasePairsMu.Unlock()
	return started, done
}

func lookupLeasePair(id string) (started, done chan struct{}) {
	leasePairsMu.Lock()
	p := leasePairs[id]
	leasePairsMu.Unlock()
	return p[0], p[1]
}

func TestLeaseLossCancelsStepContext(t *testing.T) {
	s := newTestStore(t)
	c := newClock()
	r, err := New(Config{Store: s, Now: c.Now})
	if err != nil {
		t.Fatal(err)
	}
	r.renewInterval = 2 * time.Millisecond
	if err := r.Register(&leaseCancelFlow{}); err != nil {
		t.Fatal(err)
	}
	res, err := r.Start(t.Context(), &leaseCancelFlow{})
	if err != nil {
		t.Fatal(err)
	}
	started, ctxClosed := bindLeasePair(res.ID)

	advDone := make(chan error, 1)
	go func() {
		_, err := r.RunOnce(t.Context())
		advDone <- err
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("workflow did not start")
	}

	if _, err := s.db.Exec(t.Context(), `UPDATE workflow_runs SET lease_token = 'stolen' WHERE id = ?`, res.ID); err != nil {
		t.Fatal(err)
	}
	c.Advance(2*leaseDuration/3 + time.Millisecond)

	select {
	case <-ctxClosed:
	case <-time.After(3 * time.Second):
		t.Fatal("step context was not cancelled after lease loss")
	}
	if err := <-advDone; err != nil {
		t.Fatalf("RunOnce err = %v", err)
	}
}

type benchListFlow struct{ I int }

func (benchListFlow) WorkflowName() string { return "bench.list.flow" }
func (b benchListFlow) Handle(run *Run) error {
	for i := range 5 {
		if err := run.Do(fmt.Sprintf("s%d", i), func(context.Context) error { return nil }); err != nil {
			return err
		}
	}
	return nil
}

func BenchmarkWorkflowList(b *testing.B) {
	s := newTestStore(b)
	r, err := New(Config{Store: s})
	if err != nil {
		b.Fatal(err)
	}
	if err := r.Register(benchListFlow{}); err != nil {
		b.Fatal(err)
	}
	for i := range 20 {
		if _, err := r.Start(b.Context(), benchListFlow{I: i}); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := r.RunOnce(b.Context()); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := r.List(b.Context(), Filter{}); err != nil {
			b.Fatal(err)
		}
	}
}
