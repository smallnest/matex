package queue

import (
	"context"
	"sync"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/id"
	"github.com/smallnest/matex/pkg/core/obs"
)

const maxBatchHooks = 4096

// Batch tracks a group of dispatched jobs as a single logical unit.
type Batch struct {
	ID         string
	Name       string
	Total      int
	Pending    func() int
	Failed     int
	Cancelled  bool
	CreatedAt  time.Time
	FinishedAt *time.Time

	jobs    []Job
	jobOpts [][]DispatchOption
	pending int
	hooks   *batchHooks
}

type batchHooks struct {
	mu        sync.Mutex
	onSuccess []func(context.Context, *Batch) error
	onFailure []func(context.Context, *Batch) error
	onFinally []func(context.Context, *Batch) error
}

func (b *Batch) Done() bool {
	return b.FinishedAt != nil || b.Cancelled
}

func (b *Batch) HasFailures() bool {
	return b.Failed > 0
}

// OnSuccess registers hooks invoked once when every batch job succeeds.
func (b *Batch) OnSuccess(fn ...func(context.Context, *Batch) error) *Batch {
	if b.hooks != nil {
		b.hooks.mu.Lock()
		b.hooks.onSuccess = append(b.hooks.onSuccess, fn...)
		b.hooks.mu.Unlock()
	}
	return b
}

// OnFailure registers hooks invoked when the batch finishes with one or more failures.
func (b *Batch) OnFailure(fn ...func(context.Context, *Batch) error) *Batch {
	if b.hooks != nil {
		b.hooks.mu.Lock()
		b.hooks.onFailure = append(b.hooks.onFailure, fn...)
		b.hooks.mu.Unlock()
	}
	return b
}

// OnFinally registers hooks always invoked when the batch finishes.
func (b *Batch) OnFinally(fn ...func(context.Context, *Batch) error) *Batch {
	if b.hooks != nil {
		b.hooks.mu.Lock()
		b.hooks.onFinally = append(b.hooks.onFinally, fn...)
		b.hooks.mu.Unlock()
	}
	return b
}

// BatchOption configures a new Batch.
type BatchOption func(*Batch)

// WithBatchName sets the human-readable batch name.
func WithBatchName(name string) BatchOption { return func(b *Batch) { b.Name = name } }

// Batch creates an unsent Batch builder initialized with jobs.
func (q *Queue) Batch(ctx context.Context, jobs []Job, opts ...DispatchOption) (*Batch, error) {
	now := q.now(ctx)
	b := &Batch{
		ID:        id.NewCompactAt(now),
		CreatedAt: now,
		hooks:     &batchHooks{},
	}
	b.Pending = func() int { return b.pending }
	for _, j := range jobs {
		if err := b.Add(j, opts...); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// Add appends a job to the batch before Dispatch.
func (b *Batch) Add(job Job, opts ...DispatchOption) error {
	if _, err := jobName(job); err != nil {
		return err
	}
	b.jobs = append(b.jobs, job)
	b.jobOpts = append(b.jobOpts, append([]DispatchOption(nil), opts...))
	b.Total++
	b.pending++
	return nil
}

// Dispatch persists the batch and all queued jobs atomically. Empty batches
// finish immediately and fire success + finally hooks.
func (b *Batch) Dispatch(ctx context.Context, q *Queue, opts ...DispatchOption) error {
	now := q.now(ctx)
	created := now.UnixNano()
	var finished *int64
	if len(b.jobs) == 0 {
		t := now
		b.FinishedAt = &t
		finished = &created
	}

	b.Total = len(b.jobs)
	b.pending = len(b.jobs)

	rows := make([]insertArg, len(b.jobs))
	for i, j := range b.jobs {
		perJob := make([]DispatchOption, 0, len(opts)+len(b.jobOpts[i])+1)
		perJob = append(perJob, opts...)
		perJob = append(perJob, b.jobOpts[i]...)
		perJob = append(perJob, InBatch(b.ID))
		spec, name, payload, err := prepare(j, perJob)
		if err != nil {
			return err
		}
		rows[i] = insertArg{
			id:          id.NewCompactAt(now),
			queue:       spec.queue,
			name:        name,
			payload:     payload,
			availableAt: availableAt(now, spec.delay, spec.after),
			createdAt:   created,
			timeout:     int64(spec.timeout),
			tries:       spec.tries,
			backoff:     backoffArg(spec.backoff),
			maxExcs:     spec.maxExcs,
			batchID:     b.ID,
		}
	}

	err := q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		if _, err := tx.Exec(ctx,
			`INSERT INTO job_batches (id, name, total, pending, failed, cancelled, created_at, finished_at) VALUES (?,?,?,?,0,FALSE,?,?)`,
			b.ID, b.Name, b.Total, b.pending, created, finished); err != nil {
			return err
		}
		return execInsertRows(ctx, tx, rows)
	})
	if err != nil {
		return wrap("dispatch batch", err)
	}
	if len(rows) == 0 {
		if db.InTx(ctx) {
			if err := db.AfterCommit(ctx, func(hctx context.Context) error {
				q.callHooks(context.WithoutCancel(hctx), b)
				return nil
			}); err != nil {
				return wrap("dispatch batch", err)
			}
			return nil
		}
		q.callHooks(context.WithoutCancel(ctx), b)
		return nil
	}
	if db.InTx(ctx) {
		if err := db.AfterCommit(ctx, func(context.Context) error {
			storeHooks(b.ID, b.hooks)
			return nil
		}); err != nil {
			return wrap("dispatch batch", err)
		}
		return nil
	}
	storeHooks(b.ID, b.hooks)
	return nil
}

// Cancel marks the batch as cancelled and drops remaining jobs.
func (b *Batch) Cancel(ctx context.Context, q *Queue) error {
	if err := q.CancelBatch(ctx, b.ID); err != nil {
		return err
	}
	b.Cancelled = true
	b.pending = 0
	return nil
}

type batchRow struct {
	ID         string `db:"id"`
	Name       string `db:"name"`
	Total      int    `db:"total"`
	Pending    int    `db:"pending"`
	Failed     int    `db:"failed"`
	Cancelled  bool   `db:"cancelled"`
	CreatedAt  int64  `db:"created_at"`
	FinishedAt *int64 `db:"finished_at"`
}

func (r batchRow) toBatch() *Batch {
	b := &Batch{
		ID:        r.ID,
		Name:      r.Name,
		Total:     r.Total,
		Failed:    r.Failed,
		Cancelled: r.Cancelled,
		CreatedAt: time.Unix(0, r.CreatedAt),
		pending:   r.Pending,
		hooks:     &batchHooks{},
	}
	b.Pending = func() int { return b.pending }
	if r.FinishedAt != nil {
		t := time.Unix(0, *r.FinishedAt)
		b.FinishedAt = &t
	}
	return b
}

// FindBatch fetches batch metadata by ID.
func (q *Queue) FindBatch(ctx context.Context, id string) (*Batch, error) {
	r, err := db.QueryOne[batchRow](ctx, q.querier(ctx),
		`SELECT id, name, total, pending, failed, cancelled, created_at, finished_at FROM job_batches WHERE id = ?`, id)
	if err != nil {
		return nil, wrap("find batch", err)
	}
	return r.toBatch(), nil
}

// CancelBatch cancels a batch and deletes any jobs belonging to it.
func (q *Queue) CancelBatch(ctx context.Context, id string) error {
	now := q.now(ctx).UnixNano()
	err := q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM jobs WHERE batch_id = ?`, id); err != nil {
			return err
		}
		res, err := tx.Exec(ctx,
			`UPDATE job_batches SET cancelled = TRUE, pending = 0, finished_at = COALESCE(finished_at, ?) WHERE id = ?`,
			now, id)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return db.ErrNoRow
		}
		return nil
	})
	if err != nil {
		return wrap("cancel batch", err)
	}
	if db.InTx(ctx) {
		if err := db.AfterCommit(ctx, func(context.Context) error {
			deleteHooks(id)
			return nil
		}); err != nil {
			return wrap("cancel batch", err)
		}
		return nil
	}
	deleteHooks(id)
	return nil
}

func (q *Queue) settleBatchTx(ctx context.Context, tx *db.Tx, batchID, failedJobID string) (*batchRow, error) {
	failedInc := 0
	if failedJobID != "" {
		failedInc = 1
	}
	now := q.now(ctx).UnixNano()

	// finished_at MUST precede pending decrement so MySQL left-to-right SET evaluation sees prior pending == 1.
	res, err := tx.Exec(ctx,
		`UPDATE job_batches
		 SET finished_at = CASE WHEN pending = 1 THEN ? ELSE finished_at END,
		     pending = pending - 1,
		     failed = failed + ?
		 WHERE id = ? AND pending > 0 AND cancelled = FALSE`,
		now, failedInc, batchID)
	if err != nil {
		return nil, err
	}
	aff, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if aff == 0 {
		return nil, nil
	}

	r, err := tx.QueryOne[batchRow](ctx,
		`SELECT id, name, total, pending, failed, cancelled, created_at, finished_at FROM job_batches WHERE id = ?`,
		batchID)
	if err != nil {
		return nil, err
	}
	if r.FinishedAt == nil {
		return nil, nil
	}
	return r, nil
}

func (q *Queue) runBatchHooks(ctx context.Context, r *batchRow) {
	if r == nil {
		return
	}
	if ctx.Err() != nil {
		hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		ctx = hctx
	}
	b := r.toBatch()
	if !takeHooks(r.ID, b.hooks) {
		return
	}
	q.callHooks(ctx, b)
}

func (q *Queue) callHooks(ctx context.Context, b *Batch) {
	b.hooks.mu.Lock()
	success := b.hooks.onSuccess
	failure := b.hooks.onFailure
	finally := b.hooks.onFinally
	b.hooks.mu.Unlock()

	if len(success)+len(failure)+len(finally) == 0 {
		return
	}
	if !b.HasFailures() {
		runBatchHooks(ctx, b, "OnSuccess", success)
	} else {
		runBatchHooks(ctx, b, "OnFailure", failure)
	}
	runBatchHooks(ctx, b, "OnFinally", finally)
}

func runBatchHooks(ctx context.Context, b *Batch, kind string, fns []func(context.Context, *Batch) error) {
	for _, fn := range fns {
		if fn == nil {
			continue
		}
		if err := safeCall(ctx, func(c context.Context) error { return fn(c, b) }); err != nil {
			obs.Error(ctx, "queue batch hook error", "batch_id", b.ID, "hook", kind, "err", err)
		}
	}
}

var batchHookTable = struct {
	mu    sync.Mutex
	m     map[string]*batchHooks
	order []string
}{
	m: map[string]*batchHooks{},
}

func storeHooks(batchID string, h *batchHooks) {
	if h == nil {
		return
	}
	h.mu.Lock()
	empty := len(h.onSuccess) == 0 && len(h.onFailure) == 0 && len(h.onFinally) == 0
	h.mu.Unlock()
	if empty {
		return
	}

	batchHookTable.mu.Lock()
	defer batchHookTable.mu.Unlock()
	if _, exists := batchHookTable.m[batchID]; !exists {
		for len(batchHookTable.m) >= maxBatchHooks && len(batchHookTable.order) > 0 {
			oldest := batchHookTable.order[0]
			batchHookTable.order = batchHookTable.order[1:]
			delete(batchHookTable.m, oldest)
		}
		batchHookTable.order = append(batchHookTable.order, batchID)
	}
	batchHookTable.m[batchID] = h
}

func deleteHooks(batchID string) {
	batchHookTable.mu.Lock()
	delete(batchHookTable.m, batchID)
	batchHookTable.mu.Unlock()
}

func takeHooks(batchID string, dst *batchHooks) bool {
	batchHookTable.mu.Lock()
	src, ok := batchHookTable.m[batchID]
	if ok {
		delete(batchHookTable.m, batchID)
	}
	batchHookTable.mu.Unlock()
	if !ok {
		return false
	}
	src.mu.Lock()
	defer src.mu.Unlock()
	dst.mu.Lock()
	dst.onSuccess = src.onSuccess
	dst.onFailure = src.onFailure
	dst.onFinally = src.onFinally
	dst.mu.Unlock()
	return true
}
