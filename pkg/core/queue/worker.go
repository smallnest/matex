package queue

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/obs"
)

// WorkerOptions configures Work and RunOnce.
type WorkerOptions struct {
	// Queues are polled in order; the first queue with a due job wins.
	// Empty means []string{DefaultQueue}.
	Queues []string
	// Concurrency is how many jobs one Work call runs at once. Zero means 1.
	Concurrency int
	// Sleep is the pause after a pass that found nothing. Zero means 1s.
	Sleep time.Duration
	// StopOnError makes Work return when claiming or settling a job fails
	// (the database is down, for instance). By default such an error is
	// logged and the worker keeps polling: a job's own error never stops
	// it.
	StopOnError bool
	// Once makes RunOnce claim at most one job per listed queue instead
	// of draining them.
	Once bool
}

func (o WorkerOptions) queues() []string {
	if len(o.Queues) == 0 {
		return []string{DefaultQueue}
	}
	return o.Queues
}

func (o WorkerOptions) sleep() time.Duration {
	if o.Sleep <= 0 {
		return time.Second
	}
	return o.Sleep
}

// Work runs jobs claimed from opts.Queues until ctx is cancelled, then
// returns nil. On cancellation jobs in progress get their contexts
// cancelled and Work waits for them; a job that ignores its context keeps
// Work waiting, so give work on the queue a timeout to bound that.
func (q *Queue) Work(ctx context.Context, opts WorkerOptions) error {
	n := opts.Concurrency
	if n <= 0 {
		n = 1
	}
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		errOnce  sync.Once
		firstErr error
	)
	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := q.loop(wctx, opts); err != nil {
				recordErr(err)
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func (q *Queue) loop(ctx context.Context, opts WorkerOptions) error {
	for ctx.Err() == nil {
		job, err := q.claim(ctx, opts.queues())
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			obs.Error(ctx, "queue: claim failed", "err", err)
			if opts.StopOnError {
				return err
			}
		}
		if job == nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(opts.sleep()):
			}
			continue
		}
		if err := q.settleJob(ctx, *job); err != nil {
			obs.Error(ctx, "queue: settle failed", "id", job.ID, "name", job.Name, "err", err)
			if opts.StopOnError {
				return err
			}
		}
	}
	return nil
}

// RunOnce makes one pass over opts.Queues and returns how many jobs it
// finished. Unless opts.Once is set, it drains the queues: it claims until
// nothing is due, so a job released for retry with no backoff runs again in
// the same call (until its tries run out). A job that was left to retry counts as finished: it
// was processed, just not successfully. opts.Concurrency is ignored.
func (q *Queue) RunOnce(ctx context.Context, opts WorkerOptions) (int, error) {
	n := 0
	_, err := q.RunOnceWith(ctx, opts, func(ReservedJob, error) { n++ })
	return n, err
}

// RunOnceWith is RunOnce and reports each finished job and its outcome
// (the attempt's error, or nil on success for every attempt) in completion
// order.
func (q *Queue) RunOnceWith(ctx context.Context, opts WorkerOptions, done func(ReservedJob, error)) (int, error) {
	n := 0
	if opts.Once {
		now := q.now()
		for _, qname := range opts.queues() {
			job, err := q.claimFrom(ctx, qname, now)
			if err != nil {
				return n, err
			}
			if job == nil {
				continue
			}
			attemptErr, settleErr := q.attempt(ctx, *job)
			if settleErr != nil {
				return n, settleErr
			}
			n++
			if done != nil {
				done(*job, attemptErr)
			}
		}
		return n, nil
	}
	for {
		job, err := q.claim(ctx, opts.queues())
		if err != nil {
			return n, err
		}
		if job == nil {
			return n, nil
		}
		attemptErr, settleErr := q.attempt(ctx, *job)
		if settleErr != nil {
			return n, settleErr
		}
		n++
		if done != nil {
			done(*job, attemptErr)
		}
	}
}

// dueRow is the row fields a claim needs.
// dueRow matches claimRowSQL; see failedRow on db tags.
type dueRow struct {
	ID            string  `db:"id"`
	Queue         string  `db:"queue"`
	Name          string  `db:"name"`
	Payload       string  `db:"payload"`
	Attempts      int     `db:"attempts"`
	Timeout       int64   `db:"timeout"`
	Tries         int     `db:"tries"`
	Backoff       string  `db:"backoff"`
	MaxExceptions int     `db:"max_exceptions"`
	BatchID       *string `db:"batch_id"`
}

// claim returns one due job from the first queue that has one, with
// Attempts already incremented, or nil. The SELECT names the row and the
// UPDATE re-checks every condition, so when several workers pick the same
// row only the first UPDATE matches.
func (q *Queue) claim(ctx context.Context, queues []string) (*ReservedJob, error) {
	now := q.now()
	for _, name := range queues {
		row, err := q.claimFrom(ctx, name, now)
		if err != nil || row != nil {
			return row, err
		}
	}
	return nil, nil
}

// claimSQL finds the oldest due row; FOR UPDATE SKIP LOCKED lets concurrent
// PostgreSQL and MySQL workers skip already-locked rows instead of stalling or
// colliding. SQLite has no FOR UPDATE and serializes writers cleanly.
const claimSQL = `SELECT id, queue, attempts FROM jobs
	WHERE queue = ? AND available_at <= ? AND (expires_at IS NULL OR expires_at <= ?)
	ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED`

const claimSQLite = `SELECT id, queue, attempts FROM jobs
	WHERE queue = ? AND available_at <= ? AND (expires_at IS NULL OR expires_at <= ?)
	ORDER BY available_at, id LIMIT 1`

const claimRowSQL = `SELECT id, queue, name, payload, attempts, timeout, tries, backoff, max_exceptions, batch_id
	FROM jobs WHERE id = ? AND queue = ? AND attempts = ?`

func (q *Queue) claimFrom(ctx context.Context, queue string, now time.Time) (*ReservedJob, error) {
	sel := claimSQL
	if q.db.Driver() == db.SQLite {
		sel = claimSQLite
	}
	const maxClaimRetries = 5
	for range maxClaimRetries {
		var (
			job       *ReservedJob
			contended bool
		)
		err := q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
			cand, err := tx.QueryOne[struct {
				ID       string
				Attempts int
			}](ctx, sel, queue, now.UnixNano(), now.UnixNano())
			if errors.Is(err, db.ErrNoRow) {
				return nil
			}
			if err != nil {
				return err
			}
			res, err := tx.Exec(ctx, `UPDATE jobs SET attempts = attempts + 1, reserved_at = ?, expires_at = ?, status = 'reserved'
				WHERE id = ? AND attempts = ? AND available_at <= ? AND (expires_at IS NULL OR expires_at <= ?)`,
				now.UnixNano(), now.Add(q.lease()).UnixNano(), cand.ID, cand.Attempts, now.UnixNano(), now.UnixNano())
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil || n == 0 {
				contended = true
				return nil
			}
			r, err := tx.QueryOne[dueRow](ctx, claimRowSQL, cand.ID, queue, cand.Attempts+1)
			if errors.Is(err, db.ErrNoRow) {
				return fmt.Errorf("queue: job %s vanished after its claim", cand.ID)
			}
			if err != nil {
				return err
			}
			job = &ReservedJob{ID: r.ID, Name: r.Name, Queue: r.Queue, Attempts: r.Attempts, Status: StatusReserved}
			return nil
		})
		if err != nil {
			return nil, wrap("claim", err)
		}
		if contended {
			continue
		}
		return job, nil
	}
	return nil, nil
}

// attempt runs one claimed job and records its outcome. attemptErr is the
// error Handle returned (nil on success); err is a failure to record the
// outcome, which the caller logs.
func (q *Queue) attempt(ctx context.Context, job ReservedJob) (attemptErr, err error) {
	row, err := q.db.QueryOne[dueRow](ctx, claimRowSQL, job.ID, job.Queue, job.Attempts)
	if err != nil {
		return nil, wrap("load", err)
	}
	timeout := time.Duration(row.Timeout)
	backoff, err := parseBackoff(row.Backoff)
	if err != nil {
		return nil, err
	}
	opts := Options{Queue: row.Queue, Tries: row.Tries, Backoff: backoff, Timeout: timeout, MaxExceptions: row.MaxExceptions}

	// Extend the lease to cover the timeout, then a whole lease more: a
	// long attempt is never stolen, and a worker that dies mid-attempt
	// leaves the job claimable again after Lease.
	if timeout > 0 {
		if _, err := q.db.Exec(ctx, `UPDATE jobs SET expires_at = ? WHERE id = ? AND attempts = ?`,
			q.now().Add(timeout+q.lease()).UnixNano(), job.ID, job.Attempts); err != nil {
			return nil, wrap("extend claim", err)
		}
	}

	attemptErr = q.run(ctx, row.Name, jsonx.Value(row.Payload), opts)

	if attemptErr == nil {
		res, err := q.db.Exec(ctx, `DELETE FROM jobs WHERE id = ? AND attempts = ?`, job.ID, job.Attempts)
		if err != nil {
			return nil, wrap("complete", err)
		}
		if n, err := res.RowsAffected(); err == nil && n > 0 {
			q.settleBatch(ctx, deref(row.BatchID), "")
		}
		return nil, nil
	}

	if job.Attempts >= opts.Tries || opts.maxExceptionsReached(job.Attempts) {
		failed, err := q.fail(ctx, *row, job.Attempts, attemptErr)
		if err != nil {
			return attemptErr, err
		}
		if failed {
			q.runFailed(ctx, row.Name, jsonx.Value(row.Payload), opts, attemptErr)
			q.settleBatch(ctx, deref(row.BatchID), job.ID)
		}
		return attemptErr, nil
	}

	next := q.now().Add(max(opts.backoffFor(job.Attempts), 0))
	if _, err := q.db.Exec(ctx, `UPDATE jobs SET available_at = ?, status = 'pending', expires_at = NULL
		WHERE id = ? AND attempts = ?`, next.UnixNano(), job.ID, job.Attempts); err != nil {
		return attemptErr, wrap("release", err)
	}
	obs.Warn(ctx, "queue: job failed, will retry", "id", job.ID, "name", row.Name, "attempt", job.Attempts, "of", opts.Tries, "retry_at", next, "err", attemptErr)
	return attemptErr, nil
}

// settleJob is the Work loop's version of attempt: same steps, errors
// returned for the loop to act on.
func (q *Queue) settleJob(ctx context.Context, job ReservedJob) error {
	_, err := q.attempt(ctx, job)
	return err
}

// run resolves the job by name, decodes it and calls Handle, recovering a
// panic into an error.
func (q *Queue) run(ctx context.Context, name string, payload jsonx.Value, opts Options) error {
	job, err := q.resolve(name, payload)
	if err != nil {
		return err
	}
	ctx, cancel := withAttemptContext(ctx, opts.Timeout)
	defer cancel()
	if err := safeCall(ctx, func(ctx context.Context) error { return job.Handle(ctx) }); err != nil {
		return attemptError(ctx, err)
	}
	return nil
}

// runFailed calls the job's Failed method, if it has one.
func (q *Queue) runFailed(ctx context.Context, name string, payload jsonx.Value, opts Options, cause error) {
	job, err := q.resolve(name, payload)
	if err != nil {
		return
	}
	f, ok := job.(Failer)
	if !ok {
		return
	}
	// The failure must be recorded even when the worker is shutting down
	// or the attempt's deadline has passed, while preserving trace context.
	ctx, cancel := withAttemptContext(context.WithoutCancel(ctx), opts.Timeout)
	defer cancel()
	if err := safeCall(ctx, func(ctx context.Context) error { return f.Failed(ctx, cause) }); err != nil {
		obs.Error(ctx, "queue: Failed hook failed", "job", name, "err", err)
	}
}

var lastFailedID atomic.Int64

func nextFailedID(now time.Time) int64 {
	cand := max(now.UnixNano(), 1)
	for {
		prev := lastFailedID.Load()
		next := cand
		if prev >= next {
			next = prev + 1
		}
		if lastFailedID.CompareAndSwap(prev, next) {
			return next
		}
	}
}

// fail moves the row to failed_jobs and deletes it, in one transaction.
// failed is false when the row no longer belonged to this attempt.
func (q *Queue) fail(ctx context.Context, row dueRow, attempts int, cause error) (failed bool, err error) {
	exception := cause.Error()
	var pe *PanicError
	if errors.As(cause, &pe) {
		exception = fmt.Sprintf("%s\n\n%s", pe.Error(), pe.Stack)
	}
	err = q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		// Only if this attempt still owns the row: a worker whose claim
		// was stolen must not fail a job another worker is running.
		res, err := tx.Exec(ctx, `DELETE FROM jobs WHERE id = ? AND attempts = ?`, row.ID, attempts)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return nil
		}
		failed = true
		now := q.now()
		id := nextFailedID(now)
		_, err = tx.Exec(ctx, `INSERT INTO failed_jobs (id, job_id, queue, name, payload, exception, attempts, failed_at, batch_id, timeout, tries, backoff, max_exceptions)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			id, row.ID, row.Queue, row.Name, row.Payload, exception, attempts, now.UnixNano(),
			row.BatchID, row.Timeout, row.Tries, row.Backoff, row.MaxExceptions)
		return err
	})
	if err != nil {
		return false, wrap("record failure", err)
	}
	if failed {
		obs.Error(ctx, "queue: job failed permanently", "id", row.ID, "name", row.Name, "queue", row.Queue, "attempts", attempts, "err", cause)
	}
	return failed, nil
}

// withAttemptContext bounds ctx by timeout; the cancel function is a
// no-op when the timeout is zero.
func withAttemptContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeoutCause(ctx, timeout, &TimeoutError{Timeout: timeout})
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// safeCall runs fn and turns a panic into a *PanicError.
// attemptError is the error recorded for a failed attempt. A job that
// fails because its context ended is recorded as the context's own cause
// (a *TimeoutError for an expired timeout), which says more than the
// context's generic error.
func attemptError(ctx context.Context, err error) error {
	c := context.Cause(ctx)
	if c != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) &&
		!errors.Is(c, context.Canceled) {
		return c
	}
	return err
}

func safeCall(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = &PanicError{Value: p, Stack: debug.Stack()}
		}
	}()
	return fn(ctx)
}
