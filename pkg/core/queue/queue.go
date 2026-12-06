// Package queue runs jobs in the background, stored in the database the
// application already has. A job is a Go value whose exported fields are
// its input and whose Handle method is its work:
//
//	type SendMail struct {
//		UserID int64 `json:"user_id"`
//	}
//
//	func (SendMail) JobName() string { return "SendMail" }
//	func (j SendMail) Handle(ctx context.Context) error { return mail.Send(ctx, j.UserID) }
//
//	q := queue.New(env.RequireDB())
//	if err := q.CreateTables(ctx); err != nil { ... } // once; or ship the DDL as a migration
//	if _, err := q.Dispatch(ctx, SendMail{UserID: 7}); err != nil { ... }
//
// A worker process (often the same binary) runs them:
//
//	go q.Work(ctx, queue.WorkerOptions{Queues: []string{"default"}, Concurrency: 4})
//
// The worker claims rows with an atomic UPDATE, so any number of processes
// may run the same queues without running a job twice. A failed attempt is
// retried with backoff, up to the job's Options.Tries; then it goes to
// failed_jobs, where it can be inspected, retried or forgotten. Dispatch
// inside db.WithTx waits for the commit (db.AfterCommit) and is dropped on
// rollback.
//
// It is modelled on go.laravel.com/queue's database driver (MIT), reduced
// to what matex needs: one database, no debounce, middleware or chains.
//
// Storage: job and batch IDs are 32 hex characters (a version 7 UUID's 128
// bits without dashes, so they sort by dispatch time), generated in Go —
// no identity column, so the DDL is the same on PostgreSQL, MySQL and
// SQLite. Timestamps and durations are INTEGER Unix nanoseconds; the job
// payload is JSON text. A row in jobs has status "pending" (waiting, maybe
// for available_at) or "reserved" (claimed by a worker). A job that
// succeeds is deleted; a job that runs out of tries is copied to
// failed_jobs (status "failed") and deleted.
package queue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/jsonx"
)

// Queue dispatches and runs jobs against one database. It is safe for
// concurrent use.
type Queue struct {
	db *db.DB

	// Lease is how long a claimed job stays hidden from other workers
	// before it is assumed abandoned (crashed worker) and may be claimed
	// again. Each attempt extends its own claim to Timeout + Lease, so a
	// job slower than Lease is not stolen while it runs. Zero means
	// DefaultLease.
	Lease time.Duration
	// Now is the clock. Tests replace it to advance time without
	// sleeping. Nil means time.Now.
	Now func() time.Time
}

// DefaultLease is the claim lease when Queue.Lease is zero.
const DefaultLease = 30 * time.Second

// New returns a Queue over d.
func New(d *db.DB) *Queue {
	return &Queue{db: d}
}

func (q *Queue) now() time.Time {
	if q.Now != nil {
		return q.Now()
	}
	return time.Now()
}

func (q *Queue) lease() time.Duration {
	if q.Lease > 0 {
		return q.Lease
	}
	return DefaultLease
}

// DispatchOption adjusts one dispatch. The job's Options
// (Optioner.JobOptions) are the base; DispatchOptions override them.
type DispatchOption func(*dispatchSpec)

type dispatchSpec struct {
	queue      string
	delay      time.Duration
	delayUntil time.Time
	tries      int
	backoff    []time.Duration
	timeout    time.Duration
	maxExcs    int
	batchID    string
}

// OnQueue names the queue the job is pushed to.
func OnQueue(name string) DispatchOption { return func(s *dispatchSpec) { s.queue = name } }

// Delay makes the job available d from now.
func Delay(d time.Duration) DispatchOption { return func(s *dispatchSpec) { s.delay = d } }

// After makes the job available at t; a past time means now.
func After(t time.Time) DispatchOption {
	return func(s *dispatchSpec) { s.delayUntil = t }
}

// OnTries sets the maximum attempts.
func OnTries(n int) DispatchOption { return func(s *dispatchSpec) { s.tries = n } }

// OnBackoff sets the wait before each retry; the last entry repeats.
func OnBackoff(ds ...time.Duration) DispatchOption {
	return func(s *dispatchSpec) { s.backoff = ds }
}

// OnTimeout bounds each attempt.
func OnTimeout(d time.Duration) DispatchOption { return func(s *dispatchSpec) { s.timeout = d } }

// OnMaxExceptions fails the job for good once n attempts returned an
// error, even if tries remain.
func OnMaxExceptions(n int) DispatchOption { return func(s *dispatchSpec) { s.maxExcs = n } }

// InBatch adds the job to an existing batch. Its outcome counts toward
// that batch just as a job dispatched through [Queue.Batch] does.
func InBatch(id string) DispatchOption { return func(s *dispatchSpec) { s.batchID = id } }

// jobOptions reads the policy a job declares for itself.
func jobOptions(j Job) Options {
	if o, ok := j.(Optioner); ok {
		return o.JobOptions()
	}
	return Options{}
}

// jobName returns the stable name of j. A job must be named, so a row is
// still understandable (and failed_jobs still useful) when the type no
// longer exists.
func jobName(j Job) (string, error) {
	if n, ok := j.(Named); ok {
		if name := n.JobName(); name != "" {
			return name, nil
		}
		return "", errs.Invalid(40001, "queue: %T: empty JobName", j)
	}
	return "", errs.Invalid(40001, "queue: %T must implement JobName() string", j)
}

// prepare encodes one job row.
func prepare(j Job, opts []DispatchOption) (spec dispatchSpec, payload string, err error) {
	if j == nil {
		return spec, "", errs.Invalid(40001, "queue: nil job")
	}
	rv := reflect.ValueOf(j)
	if rv.Kind() == reflect.Pointer && rv.IsNil() {
		return spec, "", errs.Invalid(40001, "queue: nil job %T", j)
	}
	o := jobOptions(j)
	for _, opt := range opts {
		opt(&spec)
	}
	if spec.queue == "" {
		spec.queue = o.Queue
	}
	if spec.queue == "" {
		spec.queue = DefaultQueue
	}
	if spec.tries <= 0 {
		spec.tries = o.Tries
	}
	if spec.tries <= 0 {
		spec.tries = DefaultTries
	}
	if len(spec.backoff) == 0 {
		spec.backoff = o.Backoff
	}
	if len(spec.backoff) == 0 {
		spec.backoff = []time.Duration{DefaultBackoff}
	}
	if spec.timeout == 0 {
		spec.timeout = o.Timeout
	}
	if spec.maxExcs == 0 {
		spec.maxExcs = o.MaxExceptions
	}
	b, err := jsonx.Marshal(j, jsonx.Duration)
	if err != nil {
		return spec, "", errs.Invalid(40001, "queue: encode %T: %v", j, err)
	}
	return spec, string(b), nil
}

// insertSQL is the one INSERT every dispatch path uses. The column order
// matches insertArg.values (a test asserts it); the literal columns
// (attempts, reserved_at, status, expires_at) come after the parameters so
// Column = ? holds for every ?.
const insertSQL = `INSERT INTO jobs
	(id, queue, name, payload, available_at, created_at, timeout, tries, backoff, max_exceptions, batch_id,
	 attempts, reserved_at, status, expires_at)
	VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, 'pending', NULL)`

type insertArg struct {
	id, queue, name, payload string
	availableAt, createdAt   int64
	timeout                  int64
	tries                    int
	backoff                  string
	maxExcs                  int
	batchID                  string // "" stores NULL
}

func (a insertArg) values() []any {
	var batch any
	if a.batchID != "" {
		batch = a.batchID
	}
	return []any{a.id, a.queue, a.name, a.payload, a.availableAt, a.createdAt, a.timeout, a.tries, a.backoff, a.maxExcs, batch}
}

func (a insertArg) exec(ctx context.Context, d db.Querier) error {
	_, err := db.Exec(ctx, d, insertSQL, a.values()...)
	return err
}

func nanos(d time.Duration) int64 { return int64(d) }

// backoffArg encodes the backoff list as a column of comma-separated
// nanoseconds. It must never be empty: an empty column reads back as "no
// list", i.e. the default backoff, and OnBackoff(0) (retry at once) would
// silently become a 5s wait.
func backoffArg(ds []time.Duration) string {
	parts := make([]string, len(ds))
	for i, d := range ds {
		parts[i] = strconv.FormatInt(int64(d), 10)
	}
	return strings.Join(parts, ",")
}

func parseBackoff(s string) ([]time.Duration, error) {
	if s == "" {
		return nil, nil
	}
	parts := strings.Split(s, ",")
	out := make([]time.Duration, len(parts))
	for i, p := range parts {
		n, err := strconv.ParseInt(p, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("queue: bad backoff %q", s)
		}
		out[i] = time.Duration(n)
	}
	return out, nil
}

// Dispatch stores job for a worker to run and returns its ID. Nothing runs
// now. Inside a transaction — db.WithTx, or [WithTx] when the dispatch adds
// jobs to a batch — the insert is deferred with db.AfterCommit: it happens
// only if the transaction commits, and the ID is valid from the start. If
// the insert then fails, the error is logged (the committed data cannot be
// undone) and the job never becomes runnable.
func (q *Queue) Dispatch(ctx context.Context, job Job, opts ...DispatchOption) (string, error) {
	ids, err := q.dispatch(ctx, []Job{job}, opts)
	if err != nil {
		return "", err
	}
	return ids[0], nil
}

// DispatchMany stores jobs in order and returns their IDs in the same
// order. All or none are inserted: outside a transaction they share one;
// inside one, each is deferred and a rolled-back transaction stores none.
func (q *Queue) DispatchMany(ctx context.Context, jobs []Job, opts ...DispatchOption) ([]string, error) {
	return q.dispatch(ctx, jobs, opts)
}

func (q *Queue) dispatch(ctx context.Context, jobs []Job, opts []DispatchOption) ([]string, error) {
	if len(jobs) == 0 {
		return []string{}, nil
	}
	now := q.now()
	args := make([]insertArg, len(jobs))
	for i, j := range jobs {
		spec, payload, err := prepare(j, opts)
		if err != nil {
			return nil, err
		}
		name, err := jobName(j)
		if err != nil {
			return nil, err
		}
		avail := availableAt(now, spec.delay, spec.delayUntil)
		args[i] = insertArg{
			id: newID(now), queue: spec.queue, name: name, payload: payload,
			availableAt: avail, createdAt: now.UnixNano(), timeout: nanos(spec.timeout),
			tries: spec.tries, backoff: backoffArg(spec.backoff), maxExcs: spec.maxExcs,
			batchID: spec.batchID,
		}
	}
	ids := make([]string, len(args))
	for i, a := range args {
		ids[i] = a.id
	}
	counts := map[string]int{}
	for _, a := range args {
		if a.batchID != "" {
			counts[a.batchID]++
		}
	}

	if db.InTx(ctx) {
		// Pre-check batches only when the caller passed *db.Tx via queue.WithTx;
		// querying q.db while a transaction holds the sole SQLite connection would deadlock.
		if tx := currentTx(ctx); tx != nil {
			for id := range counts {
				n, err := db.QueryScalar[int64](ctx, tx, `SELECT COUNT(*) FROM job_batches WHERE id = ?`, id)
				if err != nil {
					return nil, wrap("dispatch", err)
				}
				if n == 0 {
					return nil, errs.NotFound(40401, "queue: batch %s not found", id)
				}
			}
		}
		if err := db.AfterCommit(ctx, func(ctx context.Context) error {
			return wrap("dispatch", q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
				for _, a := range args {
					if err := a.exec(ctx, tx); err != nil {
						return err
					}
				}
				for id, n := range counts {
					if err := addToBatch(ctx, tx, id, n); err != nil {
						return err
					}
				}
				return nil
			}))
		}); err != nil {
			return nil, wrap("dispatch", err)
		}
		return ids, nil
	}

	err := q.withTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		for _, a := range args {
			if err := a.exec(ctx, tx); err != nil {
				return err
			}
		}
		for id, n := range counts {
			if err := addToBatch(ctx, tx, id, n); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, wrap("dispatch", err)
	}
	return ids, nil
}

// addToBatch counts n more jobs in a batch. A missing batch fails the
// dispatch: a job that can never finish its batch would be lost silently.
func addToBatch(ctx context.Context, tx *db.Tx, id string, n int) error {
	res, err := tx.Exec(ctx, `UPDATE job_batches SET total = total + ?, pending = pending + ? WHERE id = ?`, n, n, id)
	if err != nil {
		return err
	}
	if k, err := res.RowsAffected(); err == nil && k == 0 {
		return errs.NotFound(40401, "queue: batch %s not found", id)
	}
	return nil
}

// availableAt is now+delay, or until when that is later. Negative delays
// mean now: a retry or a clock without a wall-clock epoch must not store a
// row that is never due.
func availableAt(now time.Time, delay time.Duration, until time.Time) int64 {
	if delay < 0 {
		delay = 0
	}
	at := now.Add(delay)
	if until.After(at) {
		at = until
	}
	return at.UnixNano()
}

var newIDSeq atomic.Uint64

// newID returns 32 lowercase hex characters: a monotonic version 7 UUID (time
// and sequence ordered) without dashes.
func newID(now time.Time) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	ms := uint64(now.UnixMilli())
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	seq := newIDSeq.Add(1)
	b[6] = 0x70 | byte((seq>>24)&0x0f)
	b[7] = byte((seq >> 16) & 0xff)
	b[8] = 0x80 | byte((seq>>10)&0x3f)
	b[9] = byte((seq >> 2) & 0xff)
	b[10] = (byte(seq&0x03) << 6) | (b[10] & 0x3f)
	return hex.EncodeToString(b[:])
}

// wrap turns a store error into an errs kind the HTTP layer understands.
func wrap(op string, err error) error {
	if err == nil {
		return nil
	}
	var e *errs.Error
	if errors.As(err, &e) {
		return err
	}
	if errors.Is(err, db.ErrNoRow) {
		return errs.NotFound(40401, "queue: %s: not found", op)
	}
	return fmt.Errorf("queue: %s: %w", op, err)
}
