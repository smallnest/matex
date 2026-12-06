package queue

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/obs"
)

// Batch is a group of jobs whose completion is tracked. When every job has
// finished — succeeded or failed — the batch's hooks run once, in the
// worker that recorded the last outcome. A batch is built and then
// dispatched:
//
//	b, err := q.Batch(ctx, []queue.Job{a, b, c}, queue.OnQueue("mails"))
//	if err != nil { ... }
//	b.Name = "welcome"
//	b.OnSuccess(func(ctx context.Context, b *queue.Batch) error { return mark(ctx) })
//	b.OnFailure(func(ctx context.Context, b *queue.Batch) error { return warn(ctx, b.Failed) })
//	err = b.Dispatch(ctx, q)
//
// The table counts jobs; the hook functions live in this process, so a
// batch dispatched inside db.WithTx must be dispatched again after the
// commit (hooks cannot be stored). Callbacks run with a detached context
// that is cancelled when the worker does not finish within DefaultLease.
type Batch struct {
	// ID names the batch; [InBatch] adds jobs to it. A job added after
	// Dispatch but completed before the batch's own jobs can make the
	// batch finish early.
	ID string
	// Name is a label for humans.
	Name string
	// Total is the number of jobs stored by Dispatch.
	Total int
	// Failed is the number of jobs that failed for good.
	Failed int
	// Cancelled reports whether Cancel ran.
	Cancelled bool

	pending    int
	finishedAt *time.Time
	dispatched bool
	opts       []DispatchOption
	members    []batchJob
	hooks      *batchHooks
}

type batchJob struct {
	job  Job
	opts []DispatchOption
}

type batchHooks struct {
	success, failure, finally []func(context.Context, *Batch) error
}

// Pending is the number of jobs not finished yet. A cancelled batch has
// none: its remaining jobs were removed.
func (b *Batch) Pending() int {
	if b.Cancelled {
		return 0
	}
	return b.pending
}

// Done reports whether all jobs finished or the batch was cancelled.
func (b *Batch) Done() bool { return b.finishedAt != nil || b.Cancelled }

// OnSuccess registers hooks that run once when every job succeeded. Call
// it before Dispatch.
func (b *Batch) OnSuccess(fn ...func(context.Context, *Batch) error) *Batch {
	b.hooks.success = append(b.hooks.success, fn...)
	return b
}

// OnFailure registers hooks that run once when at least one job failed for
// good. Call it before Dispatch.
func (b *Batch) OnFailure(fn ...func(context.Context, *Batch) error) *Batch {
	b.hooks.failure = append(b.hooks.failure, fn...)
	return b
}

// OnFinally registers hooks that run once, after OnSuccess or OnFailure.
// Call it before Dispatch.
func (b *Batch) OnFinally(fn ...func(context.Context, *Batch) error) *Batch {
	b.hooks.finally = append(b.hooks.finally, fn...)
	return b
}

// Batch starts a batch of jobs. Nothing is stored until
// (*Batch).Dispatch; opts apply to every job, and Add's options override
// them per job.
func (q *Queue) Batch(ctx context.Context, jobs []Job, opts ...DispatchOption) (*Batch, error) {
	b := &Batch{ID: newID(q.now()), opts: opts, hooks: newBatchHooks()}
	for _, j := range jobs {
		b.members = append(b.members, batchJob{job: j})
	}
	return b, nil
}

// Add appends a job to a batch that has not been dispatched.
func (b *Batch) Add(job Job, opts ...DispatchOption) error {
	if b.dispatched {
		return errors.New("queue: batch already dispatched")
	}
	b.members = append(b.members, batchJob{job: job, opts: opts})
	return nil
}

// Dispatch stores the batch and its jobs, all or nothing, and marks the
// batch ready. Jobs are not run until a worker claims them.
func (b *Batch) Dispatch(ctx context.Context, q *Queue, opts ...DispatchOption) error {
	if b.dispatched {
		return errors.New("queue: batch already dispatched")
	}
	now := q.now()
	args := make([]insertArg, len(b.members))
	for i, m := range b.members {
		name, err := jobName(m.job)
		if err != nil {
			return err
		}
		combined := make([]DispatchOption, 0, len(b.opts)+len(opts)+len(m.opts))
		combined = append(combined, b.opts...)
		combined = append(combined, opts...)
		combined = append(combined, m.opts...)
		spec, payload, err := prepare(m.job, combined)
		if err != nil {
			return err
		}
		if spec.batchID != "" && spec.batchID != b.ID {
			return errs.Invalid(40001, "queue: a batch job cannot belong to another batch (%s)", spec.batchID)
		}
		avail := availableAt(now, spec.delay, spec.delayUntil)
		args[i] = insertArg{
			id: newID(now), queue: spec.queue, name: name, payload: payload,
			availableAt: avail, createdAt: now.UnixNano(), timeout: nanos(spec.timeout),
			tries: spec.tries, backoff: backoffArg(spec.backoff), maxExcs: spec.maxExcs,
			batchID: b.ID,
		}
	}
	var finishedAt *int64
	if len(args) == 0 {
		ts := now.UnixNano()
		finishedAt = &ts
	}
	write := func(ctx context.Context, tx *db.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO job_batches (id, name, total, pending, failed, cancelled, finished_at, created_at)
			VALUES (?, ?, ?, ?, 0, FALSE, ?, ?)`, b.ID, b.Name, len(args), len(args), finishedAt, now.UnixNano())
		if err != nil {
			return err
		}
		for _, a := range args {
			if err := a.exec(ctx, tx); err != nil {
				return err
			}
		}
		return nil
	}
	// Inside a transaction the rows join it (through a savepoint), so they
	// appear only if it commits. A second DB.WithTx would need a second
	// connection, and a single-connection pool (SQLite) would wait on
	// itself.
	if err := q.withTx(ctx, write); err != nil {
		return wrap("dispatch batch", err)
	}
	b.dispatched = true
	b.Total = len(args)
	b.pending = len(args)
	if len(args) == 0 {
		fin := now
		b.finishedAt = &fin
		if db.InTx(ctx) {
			if err := db.AfterCommit(ctx, func(hctx context.Context) error {
				q.callHooks(context.WithoutCancel(hctx), b)
				return nil
			}); err != nil {
				return wrap("dispatch batch", err)
			}
		} else {
			q.callHooks(context.WithoutCancel(ctx), b)
		}
		return nil
	}
	if db.InTx(ctx) {
		if err := db.AfterCommit(ctx, func(context.Context) error {
			storeHooks(b.ID, b.hooks)
			return nil
		}); err != nil {
			return wrap("dispatch batch", err)
		}
	} else {
		storeHooks(b.ID, b.hooks)
	}
	return nil
}

// withTx runs fn in a transaction that joins the caller's open queue
// transaction when there is one. Use it instead of q.db.WithTx for writes
// made on behalf of a caller inside db.WithTx (see (*Batch).Dispatch).
func (q *Queue) withTx(ctx context.Context, fn func(context.Context, *db.Tx) error) error {
	if tx := currentTx(ctx); tx != nil {
		return tx.WithTx(ctx, fn)
	}
	return q.db.WithTx(ctx, fn)
}

type txKey struct{}

// WithTx is db.WithTx for code that then calls queue methods in the same
// transaction (Batch.Dispatch, for instance): the open *db.Tx travels in
// the context, so those methods join it instead of asking a pool of one
// connection for another. It nests like db.(*Tx).WithTx.
func WithTx(ctx context.Context, q *db.DB, fn func(ctx context.Context, tx *db.Tx) error) error {
	return q.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		return fn(context.WithValue(ctx, txKey{}, tx), tx)
	})
}

func currentTx(ctx context.Context) *db.Tx {
	tx, _ := ctx.Value(txKey{}).(*db.Tx)
	return tx
}

// Cancel removes the batch's unfinished jobs so no worker runs them, and
// marks the batch cancelled. Jobs running right now are not stopped; their
// outcome is ignored.
func (b *Batch) Cancel(ctx context.Context, q *Queue) error {
	err := q.withTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM jobs WHERE batch_id = ?`, b.ID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE job_batches SET cancelled = TRUE, pending = 0 WHERE id = ?`, b.ID)
		return err
	})
	if err != nil {
		return wrap("cancel batch", err)
	}
	if db.InTx(ctx) {
		if err := db.AfterCommit(ctx, func(context.Context) error {
			deleteHooks(b.ID)
			return nil
		}); err != nil {
			return wrap("cancel batch", err)
		}
	} else {
		deleteHooks(b.ID)
	}
	b.Cancelled = true
	b.pending = 0
	return nil
}

// FindBatch loads a batch's counters.
func (q *Queue) FindBatch(ctx context.Context, id string) (*Batch, error) {
	r, err := q.db.QueryOne[batchRow](ctx,
		`SELECT id, name, total, pending, failed, cancelled, finished_at, created_at FROM job_batches WHERE id = ?`, id)
	if errors.Is(err, db.ErrNoRow) {
		return nil, errs.NotFound(40401, "queue: batch not found")
	}
	if err != nil {
		return nil, wrap("find batch", err)
	}
	return r.toBatch(), nil
}

// CancelBatch removes the unfinished jobs of batch id, by ID alone.
func (q *Queue) CancelBatch(ctx context.Context, id string) error {
	if _, err := q.FindBatch(ctx, id); err != nil {
		return err
	}
	b := &Batch{ID: id}
	return b.Cancel(ctx, q)
}

// settleBatch records one job's success ("") or failure (its id) in its
// batch. The last outcome finishes the batch; the transition is a
// conditional UPDATE, so only one worker sees it finish and runs the hooks.
func (q *Queue) settleBatch(ctx context.Context, batchID, failedJobID string) {
	if batchID == "" {
		return
	}
	var finished *Batch
	err := q.withTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		failed := 0
		if failedJobID != "" {
			failed = 1
		}
		res, err := tx.Exec(ctx, `UPDATE job_batches SET pending = pending - 1, failed = failed + ?
			WHERE id = ? AND pending > 0 AND cancelled = FALSE`, failed, batchID)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return nil
		}
		res, err = tx.Exec(ctx, `UPDATE job_batches SET finished_at = ? WHERE id = ? AND pending = 0 AND finished_at IS NULL`,
			q.now().UnixNano(), batchID)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return nil
		}
		r, err := tx.QueryOne[batchRow](ctx,
			`SELECT id, name, total, pending, failed, cancelled, finished_at, created_at FROM job_batches WHERE id = ?`, batchID)
		if err != nil {
			return err
		}
		b := r.toBatch()
		if exists(batchID) {
			b.hooks = newBatchHooks()
			q.takeHooks(batchID, b.hooks)
		}
		if b.pending == 0 {
			finished = b
		}
		return nil
	})
	if err != nil {
		obs.Error(ctx, "queue: batch update failed", "batch", batchID, "err", err)
		return
	}
	if finished != nil {
		q.callHooks(context.WithoutCancel(ctx), finished)
	}
}

// callHooks runs a finished batch's hooks: failure hooks if any job
// failed, otherwise success hooks, then finally hooks.
func (q *Queue) callHooks(ctx context.Context, b *Batch) {
	if b.hooks == nil {
		return
	}
	h := b.hooks
	if b.Failed > 0 {
		runBatchHooks(ctx, b, "OnFailure", h.failure)
	} else {
		runBatchHooks(ctx, b, "OnSuccess", h.success)
	}
	runBatchHooks(ctx, b, "OnFinally", h.finally)
}

func runBatchHooks(ctx context.Context, b *Batch, kind string, fns []func(context.Context, *Batch) error) {
	// Hooks run on a detached context, so bound them: a stuck hook must
	// not hold a worker slot forever.
	for _, fn := range fns {
		ctx, cancel := context.WithTimeout(ctx, DefaultLease)
		if err := safeCall(ctx, func(ctx context.Context) error { return fn(ctx, b) }); err != nil {
			obs.Error(ctx, "queue: batch hook failed", "hook", kind, "batch", b.ID, "err", err)
		}
		cancel()
	}
}

// batchHookTable keeps hooks by batch ID for the process that dispatched
// the batch, whichever goroutine finishes it. Another process has none.
var batchHookTable struct {
	mu   sync.Mutex
	byID map[string]*batchHooks
}

func newBatchHooks() *batchHooks { return &batchHooks{} }

func storeHooks(batchID string, h *batchHooks) {
	batchHookTable.mu.Lock()
	defer batchHookTable.mu.Unlock()
	if batchHookTable.byID == nil {
		batchHookTable.byID = map[string]*batchHooks{}
	}
	batchHookTable.byID[batchID] = h
}

func deleteHooks(batchID string) {
	batchHookTable.mu.Lock()
	defer batchHookTable.mu.Unlock()
	delete(batchHookTable.byID, batchID)
}

// takeHooks moves batchID's hooks into dst and forgets them, so a second
// finishing worker (after a retried batch) cannot run them again.
func (q *Queue) takeHooks(batchID string, dst *batchHooks) {
	batchHookTable.mu.Lock()
	defer batchHookTable.mu.Unlock()
	if h, ok := batchHookTable.byID[batchID]; ok {
		*dst = *h
		delete(batchHookTable.byID, batchID)
	}
}

func exists(id string) bool {
	batchHookTable.mu.Lock()
	defer batchHookTable.mu.Unlock()
	_, ok := batchHookTable.byID[id]
	return ok
}
