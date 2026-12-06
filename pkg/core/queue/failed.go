package queue

import (
	"context"
	"errors"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/errs"
)

// failedRow is a row of failed_jobs as loaded.
// Row structs carry db tags: the db scanner maps a column to a field by
// lowercased name only, so "failed_at" does not reach FailedAt without one.
type failedRow struct {
	ID            int64   `db:"id"`
	JobID         string  `db:"job_id"`
	Queue         string  `db:"queue"`
	Name          string  `db:"name"`
	Payload       string  `db:"payload"`
	Exception     string  `db:"exception"`
	Attempts      int     `db:"attempts"`
	FailedAt      int64   `db:"failed_at"`
	BatchID       *string `db:"batch_id"`
	Timeout       int64   `db:"timeout"`
	Tries         int     `db:"tries"`
	Backoff       string  `db:"backoff"`
	MaxExceptions int     `db:"max_exceptions"`
}

func (r failedRow) toFailed() FailedJob {
	return FailedJob{
		ID: r.ID, JobID: r.JobID, Queue: r.Queue, Name: r.Name, Payload: r.Payload,
		Exception: r.Exception, Attempts: r.Attempts, FailedAt: time.Unix(0, r.FailedAt),
	}
}

const failedCols = `id, job_id, queue, name, payload, exception, attempts, failed_at, batch_id, timeout, tries, backoff, max_exceptions`

// Failed returns the most recent failed jobs, newest first. limit <= 0
// means 100.
func (q *Queue) Failed(ctx context.Context, limit int) ([]FailedJob, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := q.db.QueryAll[failedRow](ctx, `SELECT `+failedCols+` FROM failed_jobs ORDER BY failed_at DESC, id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, wrap("list failed", err)
	}
	out := make([]FailedJob, len(rows))
	for i, r := range rows {
		out[i] = r.toFailed()
	}
	return out, nil
}

// RetryFailed puts failed job id back on its queue with its attempts
// reset and its policy kept; the row keeps its ID, so its outcome still
// counts toward its batch. It returns an error when the job is not in
// failed_jobs or its type is not registered in this process.
func (q *Queue) RetryFailed(ctx context.Context, id int64) error {
	err := q.withTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		r, err := tx.QueryOne[failedRow](ctx, `SELECT `+failedCols+` FROM failed_jobs WHERE id = ?`, id)
		if errors.Is(err, db.ErrNoRow) {
			return errs.NotFound(40401, "queue: failed job %d not found", id)
		}
		if err != nil {
			return err
		}
		if _, ok := lookupJob(r.Name); !ok {
			return errs.NotFound(40402, "queue: job type %q is not registered in this process (queue.Register)", r.Name)
		}
		res, err := tx.Exec(ctx, `DELETE FROM failed_jobs WHERE id = ?`, id)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return errs.NotFound(40401, "queue: failed job %d not found", id)
		}
		now := q.now()
		tries := r.Tries
		if tries <= 0 {
			tries = DefaultTries
		}
		backoff := r.Backoff
		if backoff == "" {
			backoff = backoffArg([]time.Duration{DefaultBackoff})
		}
		var batch any
		if r.BatchID != nil && *r.BatchID != "" {
			batch = *r.BatchID
		}
		_, err = tx.Exec(ctx, insertSQL, r.JobID, r.Queue, r.Name, r.Payload, now.UnixNano(), now.UnixNano(),
			r.Timeout, tries, backoff, r.MaxExceptions, batch)
		return err
	})
	return wrap("retry failed", err)
}

// ForgetFailed deletes failed job id.
func (q *Queue) ForgetFailed(ctx context.Context, id int64) error {
	res, err := q.db.Exec(ctx, `DELETE FROM failed_jobs WHERE id = ?`, id)
	if err != nil {
		return wrap("forget failed", err)
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return errs.NotFound(40401, "queue: failed job %d not found", id)
	}
	return nil
}

// PruneFailed deletes failed jobs that failed more than olderThan ago and
// returns how many were deleted.
func (q *Queue) PruneFailed(ctx context.Context, olderThan time.Duration) (int, error) {
	res, err := q.db.Exec(ctx, `DELETE FROM failed_jobs WHERE failed_at < ?`, q.now().Add(-olderThan).UnixNano())
	if err != nil {
		return 0, wrap("prune failed", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, wrap("prune failed", err)
	}
	return int(n), nil
}

// Count returns how many jobs on queue have status. Only StatusPending
// and StatusReserved match rows that exist.
func (q *Queue) Count(ctx context.Context, queue string, status Status) (int64, error) {
	n, err := q.count(ctx, queue, status)
	return n, wrap("count", err)
}
