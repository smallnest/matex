package workflow

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"sync"
	"time"

	coreclock "github.com/smallnest/matex/pkg/core/clock"
	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/obs"
)

// Workflow is the interface a workflow value must satisfy.
type Workflow interface {
	Handle(run *Run) error
}

// Named optionally overrides the stored workflow type name.
type Named interface {
	WorkflowName() string
}

// Config configures a Runner.
type Config struct {
	Store        Store
	Now          func() time.Time
	PollInterval time.Duration
	Concurrency  int
	Notify       func(ctx context.Context, runID string)
	StepTimeout  time.Duration
}

type regType struct {
	typ   reflect.Type
	isPtr bool
}

// Runner registers workflows, starts runs, and advances due runs.
type Runner struct {
	store         Store
	nowFn         func() time.Time
	poll          time.Duration
	concurrency   int
	notify        func(context.Context, string)
	stepTimeout   time.Duration
	renewInterval time.Duration

	mu     sync.Mutex
	types  map[string]regType
	active map[string]struct{}
}

// New returns a Runner. Register every workflow type before starting runs.
func New(cfg Config) (*Runner, error) {
	if cfg.Store == nil {
		return nil, errors.New("workflow: Config.Store is required")
	}
	poll := cfg.PollInterval
	if poll <= 0 {
		poll = time.Second
	}
	conc := cfg.Concurrency
	if conc <= 0 {
		conc = 1
	}
	return &Runner{
		store:         cfg.Store,
		nowFn:         cfg.Now,
		poll:          poll,
		concurrency:   conc,
		notify:        cfg.Notify,
		stepTimeout:   cfg.StepTimeout,
		renewInterval: leaseDuration / 6,
		types:         map[string]regType{},
		active:        map[string]struct{}{},
	}, nil
}

func (r *Runner) now(ctx context.Context) time.Time {
	if r.nowFn != nil {
		return r.nowFn()
	}
	return coreclock.Now(ctx)
}

// Register adds one workflow type. Typed nil pointers such as (*Order)(nil) are allowed.
func (r *Runner) Register(w any) error {
	if w == nil {
		return errors.New("workflow: Register nil")
	}
	if _, ok := w.(Workflow); !ok {
		return fmt.Errorf("workflow: %T must implement Handle(*workflow.Run) error", w)
	}
	name := workflowName(w)
	if name == "" {
		return fmt.Errorf("workflow: %T has empty WorkflowName", w)
	}
	rt := reflect.TypeOf(w)
	entry := regType{typ: rt, isPtr: rt.Kind() == reflect.Pointer}
	if entry.isPtr {
		entry.typ = rt.Elem()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.types[name]; dup {
		return fmt.Errorf("workflow: %q already registered", name)
	}
	r.types[name] = entry
	return nil
}

func (r *Runner) newWorkflow(name, input string) (Workflow, error) {
	r.mu.Lock()
	reg, ok := r.types[name]
	r.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("workflow: %q is not registered", name)
	}
	ptr := reflect.New(reg.typ)
	if input != "" {
		if err := decodeJSONInto(input, ptr.Interface()); err != nil {
			return nil, fmt.Errorf("workflow: decode %s input: %w", name, err)
		}
	}
	if reg.isPtr {
		return ptr.Interface().(Workflow), nil
	}
	return ptr.Elem().Interface().(Workflow), nil
}

func workflowName(w any) string {
	if rv := reflect.ValueOf(w); rv.Kind() == reflect.Pointer && rv.IsNil() {
		w = reflect.New(rv.Type().Elem()).Interface()
	}
	if n, ok := w.(Named); ok {
		return n.WorkflowName()
	}
	return defaultName(reflect.TypeOf(w))
}

func defaultName(t reflect.Type) string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.PkgPath() == "" {
		return t.Name()
	}
	return t.PkgPath() + "." + t.Name()
}

// StartOption configures a new run.
type StartOption func(*startOptions)

type startOptions struct {
	attrs map[string]string
	delay time.Duration
	purge bool
}

// Attribute sets a label at start; Run.SetAttribute changes it later.
func Attribute(k, v string) StartOption {
	return func(o *startOptions) {
		if o.attrs == nil {
			o.attrs = map[string]string{}
		}
		o.attrs[k] = v
	}
}

// OnDelay delays the run's first advance by d.
func OnDelay(d time.Duration) StartOption { return func(o *startOptions) { o.delay = d } }

// PurgeWhenFinished deletes input, step outputs, and output when the run ends.
func PurgeWhenFinished() StartOption { return func(o *startOptions) { o.purge = true } }

// StartOutcome tells StartOnce whether it created a run or returned an active one.
type StartOutcome string

const (
	StartedNew      StartOutcome = "started"
	StartedExisting StartOutcome = "existing"
)

// StartResult is returned by Start and StartOnce.
type StartResult struct {
	ID      string
	Outcome StartOutcome
}

// Start stores a new run of w and makes it due.
func (r *Runner) Start(ctx context.Context, w any, opts ...StartOption) (StartResult, error) {
	return r.start(ctx, "", w, opts)
}

// StartOnce starts a run only when no unfinished run holds key.
func (r *Runner) StartOnce(ctx context.Context, key string, w any, opts ...StartOption) (StartResult, error) {
	if key == "" {
		return StartResult{}, errs.Invalid(40001, "workflow: StartOnce with empty key")
	}
	return r.start(ctx, key, w, opts)
}

func (r *Runner) start(ctx context.Context, key string, w any, opts []StartOption) (StartResult, error) {
	if w == nil {
		return StartResult{}, errs.Invalid(40001, "workflow: nil workflow")
	}
	rv := reflect.ValueOf(w)
	if rv.Kind() == reflect.Pointer && rv.IsNil() {
		return StartResult{}, errs.Invalid(40001, "workflow: nil %T", w)
	}
	if _, ok := w.(Workflow); !ok {
		return StartResult{}, errs.Invalid(40001, "workflow: %T must implement Workflow", w)
	}
	name := workflowName(w)
	r.mu.Lock()
	_, registered := r.types[name]
	r.mu.Unlock()
	if !registered {
		return StartResult{}, errs.Invalid(40001, "workflow: %q is not registered", name)
	}

	input, err := encodeJSON(w)
	if err != nil {
		return StartResult{}, errs.Invalid(40001, "workflow: encode %T: %v", w, err)
	}

	var o startOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	now := r.now(ctx)
	dueAt := now
	if o.delay > 0 {
		dueAt = now.Add(o.delay)
	}
	id := runID(now)
	rec := NewRun{RunRecord: RunRecord{
		ID:         id,
		Workflow:   name,
		Status:     Pending,
		Input:      input,
		Key:        key,
		DueAt:      dueAt,
		Attributes: cloneAttrs(o.attrs),
		Purge:      o.purge,
		CreatedAt:  now,
		UpdatedAt:  now,
	}}
	storedID, existing, err := r.store.Create(ctx, rec)
	if err != nil {
		return StartResult{}, err
	}
	if existing {
		return StartResult{ID: storedID, Outcome: StartedExisting}, nil
	}
	if r.notify != nil && o.delay <= 0 {
		r.notify(ctx, storedID)
	}
	return StartResult{ID: storedID, Outcome: StartedNew}, nil
}

// Resume delivers value to wait name in runID and schedules an advance.
func (r *Runner) Resume(ctx context.Context, runID, name string, value any) error {
	raw, err := encodeJSON(value)
	if err != nil {
		return errs.Invalid(40001, "workflow: encode resume value: %v", err)
	}
	ok, err := r.store.Resume(ctx, runID, name, raw, r.now(ctx))
	if err != nil {
		return err
	}
	if !ok {
		return errs.NotFound(40401, "workflow: run %s has no active wait %q", runID, name)
	}
	if r.notify != nil {
		r.notify(ctx, runID)
	}
	return nil
}

// Cancel stops an unfinished run.
func (r *Runner) Cancel(ctx context.Context, runID string) (bool, error) {
	return r.store.Cancel(ctx, runID, "cancelled", r.now(ctx))
}

// Info returns the status, journal, attributes, and output of a run.
func (r *Runner) Info(ctx context.Context, runID string) (*Info, error) {
	rec, err := r.store.Find(ctx, runID)
	if err != nil {
		return nil, err
	}
	entries, err := r.store.Entries(ctx, runID)
	if err != nil {
		return nil, err
	}
	in := buildInfo(*rec, entries)
	return &in, nil
}

// List returns the runs f selects, newest first.
func (r *Runner) List(ctx context.Context, f Filter) ([]Info, error) {
	recs, err := r.store.List(ctx, f)
	if err != nil {
		return nil, err
	}
	if len(recs) == 0 {
		return nil, nil
	}
	ids := make([]string, len(recs))
	for i, rec := range recs {
		ids[i] = rec.ID
	}
	entriesByID, err := r.store.EntriesFor(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make([]Info, len(recs))
	for i, rec := range recs {
		out[i] = buildInfo(rec, entriesByID[rec.ID])
	}
	return out, nil
}

// Prune deletes finished runs that finished before before.
func (r *Runner) Prune(ctx context.Context, before time.Time) (int, error) {
	return r.store.Prune(ctx, before)
}

// Run polls every PollInterval until ctx is cancelled, waits for active advances,
// and returns ctx.Err().
func (r *Runner) Run(ctx context.Context) error {
	for {
		if _, err := r.RunOnce(ctx); err != nil && ctx.Err() == nil {
			obs.Error(ctx, "workflow: poll failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.poll):
		}
	}
}

// RunOnce claims and advances every due run once.
func (r *Runner) RunOnce(ctx context.Context) (int, error) {
	due, err := r.store.ListDue(ctx, r.now(ctx))
	if err != nil {
		return 0, err
	}
	if len(due) == 0 {
		return 0, nil
	}
	sem := make(chan struct{}, r.concurrency)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		advanced int
		firstErr error
	)
	for _, id := range due {
		if ctx.Err() != nil {
			break
		}
		if !r.tryMarkActive(id) {
			continue
		}
		sem <- struct{}{}
		wg.Add(1)
		id := id
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			defer r.unmarkActive(id)
			ok, err := r.advance(ctx, id)
			mu.Lock()
			if ok {
				advanced++
			}
			if err != nil && firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	return advanced, firstErr
}

func (r *Runner) tryMarkActive(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.active[id]; ok {
		return false
	}
	r.active[id] = struct{}{}
	return true
}

func (r *Runner) unmarkActive(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.active, id)
}

func (r *Runner) advance(ctx context.Context, id string) (bool, error) {
	now := r.now(ctx)
	claim, err := r.store.Claim(ctx, id, now, now.Add(leaseDuration))
	if err != nil || claim.Kind != Claimed {
		return false, err
	}

	stepCtx, cancelStep := context.WithCancel(ctx)
	defer cancelStep()

	rctx, stopRenew := context.WithCancel(ctx)
	renewDone := make(chan struct{})
	go r.renewLoop(rctx, id, claim.LeaseToken, now.Add(leaseDuration), cancelStep, renewDone)
	defer func() {
		stopRenew()
		<-renewDone
	}()

	w, err := r.newWorkflow(claim.Run.Workflow, claim.Run.Input)
	if err != nil {
		relCtx, relCancel := detachOnCancel(ctx)
		defer relCancel()
		_, rerr := r.store.Release(relCtx, id, claim.LeaseToken, Outcome{
			Status: Failed,
			Error:  err.Error(),
		}, time.Time{}, r.now(relCtx))
		return true, rerr
	}

	run := newRun(stepCtx, r.store, func() time.Time { return r.now(stepCtx) }, claim, r.stepTimeout)
	var (
		suspended *suspendSignal
		handleErr error
	)
	func() {
		defer func() {
			if p := recover(); p != nil {
				if sig, ok := p.(suspendSignal); ok {
					suspended = &sig
					return
				}
				handleErr = fmt.Errorf("workflow %s panicked: %v\n%s", claim.Run.Workflow, p, debug.Stack())
			}
		}()
		handleErr = w.Handle(run)
	}()

	stopRenew()
	<-renewDone

	if run.abortErr != nil {
		if errors.Is(run.abortErr, ErrLeaseLost) {
			return true, nil
		}
		return true, run.abortErr
	}

	var outcome Outcome
	var dueAt time.Time
	switch {
	case suspended != nil:
		outcome = Outcome{
			Status:     suspended.status,
			WaitName:   suspended.waitName,
			Attributes: run.attributes(),
		}
		dueAt = suspended.dueAt
	case handleErr != nil:
		outcome = Outcome{
			Status:     Failed,
			Error:      handleErr.Error(),
			Attributes: run.attributes(),
		}
	default:
		outcome = Outcome{
			Status:     Completed,
			Attributes: run.attributes(),
		}
	}

	relCtx, relCancel := detachOnCancel(ctx)
	defer relCancel()
	_, err = r.store.Release(relCtx, id, claim.LeaseToken, outcome, dueAt, r.now(relCtx))
	return true, err
}

func detachOnCancel(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx.Err() == nil {
		return ctx, func() {}
	}
	return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
}

func (r *Runner) renewLoop(ctx context.Context, id, token string, initialUntil time.Time, onLeaseLost context.CancelFunc, done chan<- struct{}) {
	defer close(done)
	interval := r.renewInterval
	if interval <= 0 {
		interval = leaseDuration / 6
	}
	t := time.NewTicker(interval)
	defer t.Stop()

	lt := initialUntil
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			now := r.now(ctx)
			// Renew once at most 1/3 of leaseDuration remains before lt.
			if !now.After(lt.Add(-leaseDuration / 3)) {
				continue
			}
			nextUntil := now.Add(leaseDuration)
			if err := r.store.Renew(ctx, id, token, nextUntil, now); err != nil {
				if onLeaseLost != nil {
					onLeaseLost()
				}
				return
			}
			lt = nextUntil
		}
	}
}
