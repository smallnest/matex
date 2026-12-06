package workflow

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/jsonx"
)

var defaultBackoff = []time.Duration{10 * time.Second, time.Minute}

// StepOption configures retries and timeouts of one step.
type StepOption func(*stepOptions)

type stepOptions struct {
	tries      int
	backoff    []time.Duration
	backoffSet bool
	timeout    time.Duration
}

// Tries sets how many times a step may run before it fails for good (default 3).
func Tries(n int) StepOption { return func(o *stepOptions) { o.tries = n } }

// Backoff sets the wait before each retry in order; the last value repeats.
// The default is 10s, then 1m. An empty list retries immediately.
func Backoff(ds ...time.Duration) StepOption {
	return func(o *stepOptions) {
		o.backoffSet = true
		o.backoff = append([]time.Duration(nil), ds...)
	}
}

// Timeout caps one attempt of a step; the attempt fails when it runs longer.
func Timeout(d time.Duration) StepOption { return func(o *stepOptions) { o.timeout = d } }

func resolveStepOptions(opts []StepOption, runnerTimeout time.Duration) (tries int, backoff []time.Duration, timeout time.Duration) {
	o := stepOptions{tries: 3, backoff: defaultBackoff}
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	if o.tries <= 0 {
		o.tries = 3
	}
	if o.backoffSet && len(o.backoff) == 0 {
		o.backoff = []time.Duration{0}
	} else if len(o.backoff) == 0 {
		o.backoff = defaultBackoff
	}
	timeout = o.timeout
	if timeout <= 0 {
		timeout = runnerTimeout
	}
	return o.tries, o.backoff, timeout
}

func backoffDelay(backoff []time.Duration, attempt int) time.Duration {
	if len(backoff) == 0 {
		return 0
	}
	idx := attempt - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(backoff) {
		idx = len(backoff) - 1
	}
	return max(backoff[idx], 0)
}

// StepFailedError is returned by Step and Do for a step that failed for good.
// It is replayed on every later advance, so compensation paths stay deterministic.
type StepFailedError struct {
	Name string
	Err  string
}

func (e *StepFailedError) Error() string {
	return fmt.Sprintf("workflow: step %q failed: %s", e.Name, e.Err)
}

// ReplayError means Handle no longer matches the journal.
type ReplayError struct {
	Workflow string
	Msg      string
}

func (e *ReplayError) Error() string {
	return fmt.Sprintf("workflow %s: replay mismatch: %s", e.Workflow, e.Msg)
}

var errStepTimeout = errors.New("workflow: step timed out")

type suspendSignal struct {
	status   Status
	dueAt    time.Time
	waitName string
}

// Run drives one workflow advance. Steps and Do/Sleep/Wait/Suspend record into
// the run's journal and unwind Handle via suspendSignal when waiting or sleeping.
type Run struct {
	ctx         context.Context
	store       Store
	now         func() time.Time
	rec         RunRecord
	entries     []Entry
	leaseToken  string
	stepTimeout time.Duration

	cursor    int
	seenNames map[string]bool

	attrMu sync.Mutex
	attrs  map[string]string

	abortErr error
}

func newRun(ctx context.Context, store Store, now func() time.Time, claim Claim, stepTimeout time.Duration) *Run {
	return &Run{
		ctx:         ctx,
		store:       store,
		now:         now,
		rec:         claim.Run,
		entries:     claim.Entries,
		leaseToken:  claim.LeaseToken,
		stepTimeout: stepTimeout,
		seenNames:   map[string]bool{},
		attrs:       cloneAttrs(claim.Run.Attributes),
	}
}

// ID returns the run's stable identifier.
func (r *Run) ID() string { return r.rec.ID }

// Context returns the context passed to the runner for this advance.
func (r *Run) Context() context.Context { return r.ctx }

// StartedAt returns when the run was started.
func (r *Run) StartedAt() time.Time { return r.rec.CreatedAt }

// Attribute returns a label set with SetAttribute or StartOption Attribute.
func (r *Run) Attribute(name string) string {
	r.attrMu.Lock()
	defer r.attrMu.Unlock()
	return r.attrs[name]
}

// SetAttribute sets a label visible in Info once the advance finishes.
func (r *Run) SetAttribute(name, value string) {
	r.attrMu.Lock()
	defer r.attrMu.Unlock()
	r.attrs[name] = value
}

func (r *Run) attributes() map[string]string {
	r.attrMu.Lock()
	defer r.attrMu.Unlock()
	return cloneAttrs(r.attrs)
}

// Do runs fn once like Step, for a step that returns only an error.
func (r *Run) Do(name string, fn func(ctx context.Context) error, opts ...StepOption) error {
	_, err := execStep(r, name, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, fn(ctx)
	}, opts...)
	return err
}

// Step runs fn once, records its JSON return value under name, and replays it
// on subsequent advances without re-running fn.
func (r *Run) Step[T any](name string, fn func(ctx context.Context) (T, error), opts ...StepOption) (T, error) {
	return execStep(r, name, fn, opts...)
}

// execStep is the single shared implementation for Step and Do.
func execStep[T any](r *Run, name string, fn func(ctx context.Context) (T, error), opts ...StepOption) (T, error) {
	var zero T
	idx := r.cursor
	r.cursor++

	if r.seenNames[name] {
		return zero, r.replayFail(fmt.Sprintf("duplicate step name %q", name))
	}
	r.seenNames[name] = true

	key := stepTypeKey[T]()
	tries, backoff, timeout := resolveStepOptions(opts, r.stepTimeout)

	var existing *Entry
	if idx < len(r.entries) {
		e := r.entries[idx]
		if e.Kind != KindStep || e.Name != name || (e.Key != "" && e.Key != key) {
			return zero, r.replayFail(fmt.Sprintf("entry %d was %s %q (%s), got step %q (%s)", idx, e.Kind, e.Name, e.Key, name, key))
		}
		switch e.Status {
		case StepDone:
			val, err := decodeJSON[T](e.Output)
			if err != nil {
				return zero, r.replayFail(fmt.Sprintf("decode step %q: %v", name, err))
			}
			return val, nil
		case StepFailed:
			return zero, &StepFailedError{Name: name, Err: e.Error}
		case StepPending:
			if !e.NextTryAt.IsZero() && e.NextTryAt.After(r.now()) {
				panic(suspendSignal{status: Sleeping, dueAt: e.NextTryAt})
			}
			existing = &e
		}
	}

	attempt := 1
	createdAt := r.now()
	if existing != nil {
		attempt = existing.Tries + 1
		createdAt = existing.CreatedAt
	} else {
		e := Entry{
			Kind: KindStep, Idx: idx, Name: name, Key: key,
			Status: StepPending, Tries: 0, CreatedAt: createdAt,
		}
		if err := r.store.Record(r.ctx, r.rec.ID, r.leaseToken, createdAt, e); err != nil {
			r.abortErr = err
			panic(suspendSignal{})
		}
		r.upsertLocal(e)
	}

	val, stepErr, workerCanceled := runAttempt(r.ctx, timeout, fn)
	now := r.now()
	if workerCanceled {
		// Worker was cancelled (shutdown): do not burn an attempt try.
		if existing != nil {
			panic(suspendSignal{status: Sleeping, dueAt: now})
		}
		e := Entry{
			Kind: KindStep, Idx: idx, Name: name, Key: key,
			Status: StepPending, Tries: 0, NextTryAt: now, CreatedAt: createdAt,
		}
		if err := r.store.Record(r.ctx, r.rec.ID, r.leaseToken, now, e); err != nil {
			r.abortErr = err
			panic(suspendSignal{})
		}
		panic(suspendSignal{status: Sleeping, dueAt: now})
	}

	if stepErr == nil {
		raw, err := encodeJSON(val)
		if err != nil {
			failEntry := Entry{
				Kind: KindStep, Idx: idx, Name: name, Key: key,
				Status: StepFailed, Tries: attempt, Error: err.Error(),
				CreatedAt: createdAt, FinishedAt: now,
			}
			_ = r.store.Record(r.ctx, r.rec.ID, r.leaseToken, now, failEntry)
			return zero, &StepFailedError{Name: name, Err: err.Error()}
		}
		doneEntry := Entry{
			Kind: KindStep, Idx: idx, Name: name, Key: key,
			Status: StepDone, Tries: attempt, Output: raw,
			CreatedAt: createdAt, FinishedAt: now,
		}
		if err := r.store.Record(r.ctx, r.rec.ID, r.leaseToken, now, doneEntry); err != nil {
			r.abortErr = err
			panic(suspendSignal{})
		}
		r.upsertLocal(doneEntry)
		return val, nil
	}

	if attempt >= tries {
		failEntry := Entry{
			Kind: KindStep, Idx: idx, Name: name, Key: key,
			Status: StepFailed, Tries: attempt, Error: stepErr.Error(),
			CreatedAt: createdAt, FinishedAt: now,
		}
		if err := r.store.Record(r.ctx, r.rec.ID, r.leaseToken, now, failEntry); err != nil {
			r.abortErr = err
			panic(suspendSignal{})
		}
		r.upsertLocal(failEntry)
		return zero, &StepFailedError{Name: name, Err: stepErr.Error()}
	}

	delay := backoffDelay(backoff, attempt)
	nextTry := now.Add(delay)
	pendEntry := Entry{
		Kind: KindStep, Idx: idx, Name: name, Key: key,
		Status: StepPending, Tries: attempt, Error: stepErr.Error(),
		WakeAt: nextTry, NextTryAt: nextTry, CreatedAt: createdAt,
	}
	if err := r.store.Record(r.ctx, r.rec.ID, r.leaseToken, now, pendEntry); err != nil {
		r.abortErr = err
		panic(suspendSignal{})
	}
	panic(suspendSignal{status: Sleeping, dueAt: nextTry})
}

func runAttempt[T any](parent context.Context, timeout time.Duration, fn func(context.Context) (T, error)) (val T, err error, workerCanceled bool) {
	ctx := parent
	cancel := func() {}
	if timeout > 0 {
		ctx, cancel = context.WithTimeoutCause(parent, timeout, errStepTimeout)
	}
	defer cancel()

	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	val, err = fn(ctx)
	if err != nil && parent.Err() != nil && !errors.Is(context.Cause(ctx), errStepTimeout) {
		return val, err, true
	}
	return val, err, false
}

// Sleep suspends the run for d without holding a worker.
func (r *Run) Sleep(d time.Duration) error {
	if d < 0 {
		d = 0
	}
	idx := r.cursor
	r.cursor++
	name := fmt.Sprintf("sleep %d", idx)
	key := d.String()
	now := r.now()

	if idx < len(r.entries) {
		e := r.entries[idx]
		if e.Kind != KindSleep || e.Key != key {
			return r.replayFail(fmt.Sprintf("entry %d was %s (%s), got sleep (%s)", idx, e.Kind, e.Key, key))
		}
		if !e.WakeAt.After(now) {
			if e.Status != StepDone {
				e.Status = StepDone
				e.FinishedAt = now
				_ = r.store.Record(r.ctx, r.rec.ID, r.leaseToken, now, e)
				r.upsertLocal(e)
			}
			return nil
		}
		panic(suspendSignal{status: Sleeping, dueAt: e.WakeAt})
	}

	wakeAt := now.Add(d)
	e := Entry{
		Kind: KindSleep, Idx: idx, Name: name, Key: key,
		WakeAt: wakeAt, Status: StepSleep, CreatedAt: now,
	}
	if err := r.store.Record(r.ctx, r.rec.ID, r.leaseToken, now, e); err != nil {
		r.abortErr = err
		panic(suspendSignal{})
	}
	panic(suspendSignal{status: Sleeping, dueAt: wakeAt})
}

// Wait suspends the run until Runner.Resume delivers a value under name.
func (r *Run) Wait[T any](name string) (T, error) {
	return execWait[T](r, name)
}

func execWait[T any](r *Run, name string) (T, error) {
	var zero T
	idx := r.cursor
	r.cursor++

	if r.seenNames[name] {
		return zero, r.replayFail(fmt.Sprintf("duplicate wait name %q", name))
	}
	r.seenNames[name] = true

	key := stepTypeKey[T]()
	if idx < len(r.entries) {
		e := r.entries[idx]
		if e.Kind != KindWait || e.Name != name {
			return zero, r.replayFail(fmt.Sprintf("entry %d was %s %q, got wait %q", idx, e.Kind, e.Name, name))
		}
		if e.Status == StepDone {
			if e.Key != "" && e.Key != key {
				return zero, r.replayFail(fmt.Sprintf("wait %q type changed (%s vs %s)", name, e.Key, key))
			}
			val, err := decodeJSON[T](e.Output)
			if err != nil {
				return zero, r.replayFail(fmt.Sprintf("decode wait %q: %v", name, err))
			}
			return val, nil
		}
	}

	now := r.now()
	raw, ok, err := r.store.Wait(r.ctx, r.rec.ID, r.leaseToken, WaitRow{
		Idx: idx, Name: name, Kind: KindWait,
	}, now)
	if err != nil {
		r.abortErr = err
		panic(suspendSignal{})
	}
	if !ok {
		panic(suspendSignal{status: Waiting, waitName: name})
	}

	val, decErr := decodeJSON[T](raw)
	if decErr != nil {
		return zero, r.replayFail(fmt.Sprintf("decode wait %q: %v", name, decErr))
	}
	doneEntry := Entry{
		Kind: KindWait, Idx: idx, Name: name, Key: key,
		Status: StepDone, Output: raw, CreatedAt: now, FinishedAt: now,
	}
	_ = r.store.Record(r.ctx, r.rec.ID, r.leaseToken, now, doneEntry)
	r.upsertLocal(doneEntry)
	return val, nil
}

// Suspend pauses Handle now, leaving the run Waiting on a positional gate name
// visible in Info.WaitingOn. Resuming that gate advances past Suspend.
func (r *Run) Suspend() error {
	idx := r.cursor
	r.cursor++
	name := fmt.Sprintf("suspend:%d", idx)

	if idx < len(r.entries) {
		e := r.entries[idx]
		if e.Kind != KindWait || e.Name != name {
			return r.replayFail(fmt.Sprintf("entry %d was %s %q, got suspend %q", idx, e.Kind, e.Name, name))
		}
		if e.Status == StepDone {
			return nil
		}
	}

	now := r.now()
	_, ok, err := r.store.Wait(r.ctx, r.rec.ID, r.leaseToken, WaitRow{
		Idx: idx, Name: name, Kind: KindWait,
	}, now)
	if err != nil {
		r.abortErr = err
		panic(suspendSignal{})
	}
	if !ok {
		panic(suspendSignal{status: Waiting, waitName: name})
	}
	return nil
}

func (r *Run) upsertLocal(e Entry) {
	for i := range r.entries {
		if r.entries[i].Idx == e.Idx {
			r.entries[i] = e
			return
		}
	}
	r.entries = append(r.entries, e)
}

func (r *Run) replayFail(msg string) error {
	return &ReplayError{Workflow: r.rec.Workflow, Msg: msg}
}

func stepTypeKey[T any]() string {
	t := reflect.TypeFor[T]()
	if t == nil {
		return "any"
	}
	return t.String()
}

func encodeJSON(v any) (string, error) {
	b, err := jsonx.Marshal(v, jsonx.Duration)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func decodeJSON[T any](s string) (T, error) {
	var zero T
	if s == "" {
		return zero, nil
	}
	var out T
	if err := jsonx.Unmarshal([]byte(s), &out, jsonx.Duration); err != nil {
		return zero, err
	}
	return out, nil
}

func decodeJSONInto(s string, dst any) error {
	if s == "" {
		return nil
	}
	return jsonx.Unmarshal([]byte(s), dst, jsonx.Duration)
}
