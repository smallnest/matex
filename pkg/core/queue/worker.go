package queue

import (
	"context"
	"errors"
	"runtime/debug"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/id"
	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/obs"
)

// WorkerOptions configures queue polling, concurrency, and lifecycle.
type WorkerOptions struct {
	Queues      []string
	Concurrency int
	Sleep       time.Duration
	Once        bool
	StopOnError bool
}

func (o WorkerOptions) queues() []string {
	if len(o.Queues) == 0 {
		return []string{DefaultQueue}
	}
	return o.Queues
}

func (o WorkerOptions) sleep() time.Duration {
	if o.Sleep > 0 {
		return o.Sleep
	}
	return 250 * time.Millisecond
}

// Work polls configured queues across Concurrency workers until ctx cancels or a
// fatal store error occurs with StopOnError set.
func (q *Queue) Work(ctx context.Context, opts WorkerOptions) error {
	n := opts.Concurrency
	if n <= 0 {
		n = 1
	}
	if n == 1 {
		return q.loop(ctx, opts)
	}
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := q.loop(wctx, opts); err != nil && !errors.Is(err, context.Canceled) {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func (q *Queue) loop(ctx context.Context, opts WorkerOptions) error {
	sleep := opts.sleep()
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n, err := q.RunOnce(ctx, opts)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return ctx.Err()
			}
			if opts.StopOnError {
				return err
			}
			obs.Error(ctx, "queue worker poll error", "err", err)
		}
		if opts.Once {
			return err
		}
		if n > 0 {
			continue
		}
		t := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

// RunOnce claims and executes due jobs across configured queues.
func (q *Queue) RunOnce(ctx context.Context, opts WorkerOptions) (int, error) {
	return q.RunOnceWith(ctx, opts, nil)
}

// RunOnceWith runs due jobs like RunOnce and notifies done after each attempt.
func (q *Queue) RunOnceWith(ctx context.Context, opts WorkerOptions, done func(ReservedJob, error)) (int, error) {
	queues := opts.queues()
	total := 0
	for {
		claimedInPass := 0
		for _, queueName := range queues {
			if ctx.Err() != nil {
				return total, nil
			}
			row, err := q.claimFrom(ctx, queueName, q.now(ctx))
			if err != nil {
				return total, err
			}
			if row == nil {
				continue
			}
			claimedInPass++
			total++
			attemptErr, err := q.attemptRow(ctx, *row)
			if done != nil {
				done(row.toReserved(), attemptErr)
			}
			if err != nil {
				return total, err
			}
		}
		if opts.Once || claimedInPass == 0 {
			return total, nil
		}
	}
}

const dueRowCols = `id, queue, name, payload, attempts, timeout, tries, backoff, max_exceptions, batch_id`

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

func (r dueRow) options() Options {
	backoff, _ := parseBackoff(r.Backoff)
	return Options{
		Queue:         r.Queue,
		Timeout:       time.Duration(r.Timeout),
		Tries:         r.Tries,
		Backoff:       backoff,
		MaxExceptions: r.MaxExceptions,
	}
}

func (r dueRow) toReserved() ReservedJob {
	return ReservedJob{
		ID:       r.ID,
		Queue:    r.Queue,
		Name:     r.Name,
		Payload:  jsonx.Value(r.Payload),
		Attempts: r.Attempts,
		BatchID:  deref(r.BatchID),
		Options:  r.options(),
	}
}

const (
	claimPGSQL = `UPDATE jobs
		SET attempts = attempts + 1,
		    reserved_at = ?,
		    expires_at = CASE WHEN timeout > ? THEN ? + timeout ELSE ? END,
		    status = 'reserved'
		WHERE id = (
			SELECT id FROM jobs
			WHERE queue = ? AND ((status = 'pending' AND available_at <= ?) OR (status = 'reserved' AND expires_at < ?))
			ORDER BY available_at ASC, id ASC LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		RETURNING ` + dueRowCols

	claimSQLite = `UPDATE jobs
		SET attempts = attempts + 1,
		    reserved_at = ?,
		    expires_at = CASE WHEN timeout > ? THEN ? + timeout ELSE ? END,
		    status = 'reserved'
		WHERE id = (
			SELECT id FROM jobs
			WHERE queue = ? AND ((status = 'pending' AND available_at <= ?) OR (status = 'reserved' AND expires_at < ?))
			ORDER BY available_at ASC, id ASC LIMIT 1
		)
		RETURNING ` + dueRowCols

	claimMySQLSelect = `SELECT ` + dueRowCols + ` FROM jobs
		WHERE queue = ? AND ((status = 'pending' AND available_at <= ?) OR (status = 'reserved' AND expires_at < ?))
		ORDER BY available_at ASC, id ASC LIMIT 1 FOR UPDATE SKIP LOCKED`
)

func (q *Queue) claimFrom(ctx context.Context, queue string, now time.Time) (*dueRow, error) {
	nowNano := now.UnixNano()
	lease := int64(q.lease())
	leaseEnd := now.Add(q.lease()).UnixNano()

	if q.db.Driver() == db.MySQL {
		var claimed *dueRow
		err := q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
			row, err := tx.QueryOne[dueRow](ctx, claimMySQLSelect, queue, nowNano, nowNano)
			if errors.Is(err, db.ErrNoRow) {
				return nil
			}
			if err != nil {
				return err
			}
			exp := leaseEnd
			if row.Timeout > lease {
				exp = nowNano + row.Timeout
			}
			if _, err := tx.Exec(ctx,
				`UPDATE jobs SET attempts = attempts + 1, reserved_at = ?, expires_at = ?, status = 'reserved' WHERE id = ?`,
				nowNano, exp, row.ID); err != nil {
				return err
			}
			row.Attempts++
			claimed = row
			return nil
		})
		if err != nil {
			return nil, wrap("claim", err)
		}
		return claimed, nil
	}

	stmt := claimPGSQL
	if q.db.Driver() == db.SQLite {
		stmt = claimSQLite
	}
	row, err := q.db.QueryOne[dueRow](ctx, stmt, nowNano, lease, nowNano, leaseEnd, queue, nowNano, nowNano)
	if errors.Is(err, db.ErrNoRow) {
		return nil, nil
	}
	if err != nil {
		return nil, wrap("claim", err)
	}
	return row, nil
}

func (q *Queue) attemptRow(ctx context.Context, row dueRow) (attemptErr, err error) {
	opts := row.options()
	runCtx, cancel := withAttemptContext(ctx, opts.Timeout)
	defer cancel()

	attemptErr = attemptError(runCtx, q.runJob(runCtx, row.Name, jsonx.Value(row.Payload), opts))
	if attemptErr == nil {
		return nil, q.completeRow(ctx, row)
	}

	// Graceful worker shutdown (not a per-job TimeoutError) releases the row back to pending
	// without consuming one of the job's limited retry attempts.
	var te *TimeoutError
	if ctx.Err() != nil && !errors.As(attemptErr, &te) {
		sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer scancel()
		_, rerr := q.db.Exec(sctx,
			`UPDATE jobs SET status = 'pending', reserved_at = NULL, expires_at = NULL, attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END WHERE id = ? AND status = 'reserved' AND attempts = ?`,
			row.ID, row.Attempts)
		return attemptErr, wrap("release on shutdown", rerr)
	}

	retryable := (opts.Tries == 0 || row.Attempts < opts.Tries) && !opts.maxExceptionsReached(row.Attempts)
	if retryable {
		nextAt := q.now(ctx).Add(opts.backoffFor(row.Attempts)).UnixNano()
		_, rerr := q.db.Exec(ctx,
			`UPDATE jobs SET status = 'pending', available_at = ?, reserved_at = NULL, expires_at = NULL WHERE id = ? AND status = 'reserved' AND attempts = ?`,
			nextAt, row.ID, row.Attempts)
		return attemptErr, wrap("release", rerr)
	}

	failed, ferr := q.failRow(ctx, row, attemptErr)
	if ferr != nil {
		return attemptErr, ferr
	}
	if failed {
		q.runFailedHook(ctx, row.Name, jsonx.Value(row.Payload), opts, attemptErr)
	}
	return attemptErr, nil
}

func (q *Queue) completeRow(ctx context.Context, row dueRow) error {
	if ctx.Err() != nil {
		sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer scancel()
		ctx = sctx
	}
	var finished *batchRow
	err := q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		res, err := tx.Exec(ctx,
			`DELETE FROM jobs WHERE id = ? AND status = 'reserved' AND attempts = ?`,
			row.ID, row.Attempts)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		if bid := deref(row.BatchID); bid != "" {
			finished, err = q.settleBatchTx(ctx, tx, bid, "")
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return wrap("complete", err)
	}
	q.runBatchHooks(ctx, finished)
	return nil
}

func (q *Queue) runJob(ctx context.Context, name string, payload jsonx.Value, opts Options) error {
	j, err := q.resolve(name, payload)
	if err != nil {
		return err
	}
	return safeCall(ctx, j.Handle)
}

func (q *Queue) runFailedHook(ctx context.Context, name string, payload jsonx.Value, opts Options, cause error) {
	j, err := q.resolve(name, payload)
	if err != nil {
		return
	}
	f, ok := j.(Failer)
	if !ok {
		return
	}
	hctx := context.WithoutCancel(ctx)
	var cancel context.CancelFunc = func() {}
	if opts.Timeout > 0 {
		hctx, cancel = withAttemptContext(hctx, opts.Timeout)
	}
	defer cancel()
	if err := safeCall(hctx, func(c context.Context) error { return f.Failed(c, cause) }); err != nil {
		obs.Error(hctx, "queue Failed hook error", "job", name, "err", err)
	}
}

func (q *Queue) failRow(ctx context.Context, row dueRow, cause error) (bool, error) {
	now := q.now(ctx)
	exc := cause.Error()
	var pe *PanicError
	if errors.As(cause, &pe) && len(pe.Stack) > 0 {
		exc += "\n" + string(pe.Stack)
	}
	var deleted bool
	var finished *batchRow
	err := q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		res, err := tx.Exec(ctx,
			`DELETE FROM jobs WHERE id = ? AND status = 'reserved' AND attempts = ?`,
			row.ID, row.Attempts)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n == 0 {
			return err
		}
		deleted = true
		_, err = tx.Exec(ctx, `INSERT INTO failed_jobs (`+failedCols+`) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			id.NewCompactAt(now), row.ID, row.Queue, row.Name, row.Payload, exc, row.Attempts, now.UnixNano(),
			deref(row.BatchID), row.Timeout, row.Tries, row.Backoff, row.MaxExceptions)
		if err != nil {
			return err
		}
		if bid := deref(row.BatchID); bid != "" {
			finished, err = q.settleBatchTx(ctx, tx, bid, row.ID)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, wrap("fail", err)
	}
	if deleted {
		q.runBatchHooks(ctx, finished)
	}
	return deleted, nil
}

func withAttemptContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeoutCause(ctx, timeout, &TimeoutError{Timeout: timeout})
}

func attemptError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil && errors.Is(err, ctx.Err()) {
		return cause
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
