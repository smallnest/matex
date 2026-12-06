// Package queue provides a database-backed job queue and batch coordinator.
package queue

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/smallnest/matex/pkg/core/clock"
	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/id"
	"github.com/smallnest/matex/pkg/core/jsonx"
)

const (
	// DefaultQueue is the queue name used when no explicit queue is configured.
	DefaultQueue = "default"
	// DefaultLease bounds how long a worker may hold a claimed row before expiry.
	DefaultLease = 30 * time.Second

	chunkSize = 64
)

var (
	// ErrUnknownJob reports that no job type was registered under the row's name.
	ErrUnknownJob = errors.New("queue: unknown job type")
	// ErrBatchCancelled is returned when adding jobs to a cancelled batch.
	ErrBatchCancelled = errors.New("queue: batch is cancelled")
)

// Status describes a row's execution state in jobs.
type Status string

const (
	StatusPending  Status = "pending"
	StatusReserved Status = "reserved"
	StatusFailed   Status = "failed"
)

// Job is a unit of background work persisted as JSON in the jobs table.
type Job interface {
	Handle(context.Context) error
}

// Named supplies a stable job name independent of Go package or type renames.
type Named interface {
	JobName() string
}

// Optioner supplies default dispatch options for a job type.
type Optioner interface {
	JobOptions() Options
}

// Failer is invoked when a job exhausts retries or exceeds MaxExceptions.
type Failer interface {
	Failed(context.Context, error) error
}

// Options configures routing, delay, retries, timeout, and failure limits.
type Options struct {
	Queue         string
	Delay         time.Duration
	After         time.Time
	Tries         int
	Backoff       []time.Duration
	Timeout       time.Duration
	MaxExceptions int
}

func (o Options) backoffFor(attempt int) time.Duration {
	if len(o.Backoff) == 0 {
		return 0
	}
	idx := attempt - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(o.Backoff) {
		idx = len(o.Backoff) - 1
	}
	if d := o.Backoff[idx]; d > 0 {
		return d
	}
	return 0
}

func (o Options) maxExceptionsReached(attempt int) bool {
	return o.MaxExceptions > 0 && attempt >= o.MaxExceptions
}

// TimeoutError is the context cause attached when a job exceeds Options.Timeout.
type TimeoutError struct{ Timeout time.Duration }

func (e *TimeoutError) Error() string { return "queue: job timed out after " + e.Timeout.String() }

// TimeoutErrorOf reports whether ctx was cancelled due to a job attempt timeout.
func TimeoutErrorOf(ctx context.Context) (*TimeoutError, bool) {
	var e *TimeoutError
	if ctx == nil {
		return nil, false
	}
	ok := errors.As(context.Cause(ctx), &e)
	return e, ok
}

// PanicError captures a panic value and stack recovered from a job or batch hook.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string { return fmt.Sprintf("queue: panic: %v", e.Value) }

func (e *PanicError) Unwrap() error {
	if err, ok := e.Value.(error); ok {
		return err
	}
	return nil
}

// ReservedJob describes a job claimed by a worker for RunOnceWith observation.
type ReservedJob struct {
	ID       string
	Queue    string
	Name     string
	Payload  jsonx.Value
	Attempts int
	BatchID  string
	Options  Options
}

// FailedJob represents a row stored in failed_jobs.
type FailedJob struct {
	ID        string
	JobID     string
	Queue     string
	Name      string
	Payload   jsonx.Value
	Exception string
	Attempts  int
	FailedAt  time.Time
	BatchID   string
	Options   Options
}

type jobEntry struct {
	elem  reflect.Type
	isPtr bool
}

var (
	registryMu   sync.RWMutex
	registryMap  = map[string]jobEntry{}
	registryFast atomic.Bool
)

// Register binds a stable name to job type T so workers can reconstruct it.
func Register[T Job](name string) {
	if name == "" {
		panic("queue: Register requires non-empty name")
	}
	t := reflect.TypeFor[T]()
	isPtr := t.Kind() == reflect.Pointer
	elem := t
	if isPtr {
		elem = t.Elem()
	}
	if elem.Kind() == reflect.Interface {
		panic("queue: Register cannot register interface type")
	}

	registryMu.Lock()
	defer registryMu.Unlock()
	if _, exists := registryMap[name]; exists {
		panic("queue: job type already registered: " + name)
	}
	registryMap[name] = jobEntry{elem: elem, isPtr: isPtr}
	registryFast.Store(true)
}

func lookupJob(name string) (jobEntry, bool) {
	if !registryFast.Load() {
		return jobEntry{}, false
	}
	registryMu.RLock()
	e, ok := registryMap[name]
	registryMu.RUnlock()
	return e, ok
}

func (q *Queue) resolve(name string, payload jsonx.Value) (Job, error) {
	entry, ok := lookupJob(name)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownJob, name)
	}
	ptr := reflect.New(entry.elem)
	if len(payload) > 0 {
		if err := jsonx.Unmarshal(payload, ptr.Interface(), jsonx.Duration); err != nil {
			return nil, fmt.Errorf("queue: unmarshal %s: %w", name, err)
		}
	}
	if entry.isPtr {
		return ptr.Interface().(Job), nil
	}
	return ptr.Elem().Interface().(Job), nil
}

// Queue manages job persistence, workers, failed rows, and batches.
type Queue struct {
	db    *db.DB
	Now   func() time.Time
	Lease time.Duration
}

// New constructs a Queue backed by d.
func New(d *db.DB) *Queue {
	return &Queue{db: d, Lease: DefaultLease}
}

func (q *Queue) now(ctx context.Context) time.Time {
	if q.Now != nil {
		return q.Now()
	}
	return clock.Now(ctx)
}

func (q *Queue) lease() time.Duration {
	if q.Lease > 0 {
		return q.Lease
	}
	return DefaultLease
}

func (q *Queue) querier(ctx context.Context) db.Querier {
	if tx, ok := db.TxFrom(ctx); ok {
		return tx
	}
	return q.db
}

var queueTables = []string{
	`CREATE TABLE IF NOT EXISTS jobs (
		id VARCHAR(32) PRIMARY KEY,
		queue VARCHAR(64) NOT NULL,
		name VARCHAR(128) NOT NULL,
		payload TEXT NOT NULL,
		available_at BIGINT NOT NULL,
		created_at BIGINT NOT NULL,
		timeout BIGINT NOT NULL,
		tries INT NOT NULL,
		backoff TEXT NOT NULL,
		max_exceptions INT NOT NULL,
		batch_id VARCHAR(32) NOT NULL DEFAULT '',
		attempts INT NOT NULL DEFAULT 0,
		reserved_at BIGINT,
		status VARCHAR(16) NOT NULL DEFAULT 'pending',
		expires_at BIGINT
	)`,
	`CREATE TABLE IF NOT EXISTS failed_jobs (
		id VARCHAR(32) PRIMARY KEY,
		job_id VARCHAR(32) NOT NULL,
		queue VARCHAR(64) NOT NULL,
		name VARCHAR(128) NOT NULL,
		payload TEXT NOT NULL,
		exception TEXT NOT NULL,
		attempts INT NOT NULL,
		failed_at BIGINT NOT NULL,
		batch_id VARCHAR(32) NOT NULL DEFAULT '',
		timeout BIGINT NOT NULL,
		tries INT NOT NULL,
		backoff TEXT NOT NULL,
		max_exceptions INT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS job_batches (
		id VARCHAR(32) PRIMARY KEY,
		name VARCHAR(128) NOT NULL,
		total INT NOT NULL,
		pending INT NOT NULL,
		failed INT NOT NULL,
		cancelled BOOLEAN NOT NULL DEFAULT FALSE,
		created_at BIGINT NOT NULL,
		finished_at BIGINT
	)`,
}

var queueIndexSpecs = []struct {
	name  string
	table string
	cols  string
}{
	{name: "idx_jobs_claim", table: "jobs", cols: "(queue, status, available_at)"},
	{name: "idx_jobs_expires", table: "jobs", cols: "(status, expires_at)"},
	{name: "idx_jobs_batch", table: "jobs", cols: "(batch_id)"},
	{name: "idx_failed_jobs_failed_at", table: "failed_jobs", cols: "(failed_at)"},
}

// CreateTables creates queue tables and indexes if absent.
func (q *Queue) CreateTables(ctx context.Context) error {
	prefix := "CREATE INDEX IF NOT EXISTS "
	if q.db.Driver() == db.MySQL {
		prefix = "CREATE INDEX "
	}
	idxs := make([]db.IndexDDL, len(queueIndexSpecs))
	for i, s := range queueIndexSpecs {
		idxs[i] = db.IndexDDL{
			Name:  s.name,
			Table: s.table,
			DDL:   prefix + s.name + " ON " + s.table + " " + s.cols,
		}
	}
	return db.EnsureSchema(ctx, q.db, queueTables, idxs)
}

// DispatchOption overrides a job's default dispatch options.
type DispatchOption func(*dispatchSpec)

type dispatchSpec struct {
	queue   string
	delay   time.Duration
	after   time.Time
	tries   int
	backoff []time.Duration
	timeout time.Duration
	maxExcs int
	batchID string
}

func OnQueue(name string) DispatchOption           { return func(s *dispatchSpec) { s.queue = name } }
func Delay(d time.Duration) DispatchOption         { return func(s *dispatchSpec) { s.delay = d } }
func After(t time.Time) DispatchOption             { return func(s *dispatchSpec) { s.after = t } }
func OnTries(n int) DispatchOption                 { return func(s *dispatchSpec) { s.tries = n } }
func OnBackoff(ds ...time.Duration) DispatchOption { return func(s *dispatchSpec) { s.backoff = ds } }
func OnTimeout(d time.Duration) DispatchOption     { return func(s *dispatchSpec) { s.timeout = d } }
func OnMaxExceptions(n int) DispatchOption         { return func(s *dispatchSpec) { s.maxExcs = n } }
func InBatch(id string) DispatchOption             { return func(s *dispatchSpec) { s.batchID = id } }

func jobOptions(j Job) Options {
	var opts Options
	if o, ok := j.(Optioner); ok {
		opts = o.JobOptions()
	}
	if opts.Queue == "" {
		opts.Queue = DefaultQueue
	}
	if opts.Tries <= 0 {
		opts.Tries = 1
	}
	return opts
}

func jobName(j Job) (string, error) {
	if j == nil {
		return "", errors.New("queue: job is nil")
	}
	n, ok := j.(Named)
	if !ok || n.JobName() == "" {
		return "", fmt.Errorf("queue: %T does not implement JobName", j)
	}
	return n.JobName(), nil
}

func prepare(j Job, opts []DispatchOption) (spec dispatchSpec, name, payload string, err error) {
	name, err = jobName(j)
	if err != nil {
		return spec, "", "", err
	}
	base := jobOptions(j)
	spec = dispatchSpec{
		queue:   base.Queue,
		delay:   base.Delay,
		after:   base.After,
		tries:   base.Tries,
		backoff: base.Backoff,
		timeout: base.Timeout,
		maxExcs: base.MaxExceptions,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&spec)
		}
	}
	if spec.queue == "" {
		spec.queue = DefaultQueue
	}
	if spec.tries <= 0 {
		spec.tries = 1
	}
	raw, err := jsonx.Marshal(j, jsonx.Duration)
	if err != nil {
		return spec, "", "", fmt.Errorf("queue: marshal %s: %w", name, err)
	}
	return spec, name, string(raw), nil
}

const insertRowCols = `(id, queue, name, payload, available_at, created_at, timeout, tries, backoff, max_exceptions, batch_id, attempts, reserved_at, status, expires_at)`

type insertArg struct {
	id          string
	queue       string
	name        string
	payload     string
	availableAt int64
	createdAt   int64
	timeout     int64
	tries       int
	backoff     string
	maxExcs     int
	batchID     string
}

func (a insertArg) appendValues(dst []any) []any {
	return append(dst,
		a.id, a.queue, a.name, a.payload,
		a.availableAt, a.createdAt, a.timeout, a.tries, a.backoff, a.maxExcs,
		a.batchID, 0, nil, string(StatusPending), nil,
	)
}

func execInsertRows(ctx context.Context, d db.Querier, rows []insertArg) error {
	for start := 0; start < len(rows); start += chunkSize {
		end := min(start+chunkSize, len(rows))
		batch := rows[start:end]
		var sb strings.Builder
		sb.WriteString(`INSERT INTO jobs `)
		sb.WriteString(insertRowCols)
		sb.WriteString(` VALUES `)
		args := make([]any, 0, len(batch)*15)
		for i, r := range batch {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
			args = r.appendValues(args)
		}
		if _, err := db.Exec(ctx, d, sb.String(), args...); err != nil {
			return err
		}
	}
	return nil
}

func backoffArg(ds []time.Duration) string {
	if len(ds) == 0 {
		return ""
	}
	var sb strings.Builder
	for i, d := range ds {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(strconv.FormatInt(int64(d), 10))
	}
	return sb.String()
}

func parseBackoff(s string) ([]time.Duration, error) {
	if s == "" {
		return nil, nil
	}
	parts := strings.Split(s, ",")
	out := make([]time.Duration, 0, len(parts))
	for _, p := range parts {
		n, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
		if err != nil {
			return nil, err
		}
		out = append(out, time.Duration(n))
	}
	return out, nil
}

func availableAt(now time.Time, delay time.Duration, until time.Time) int64 {
	if !until.IsZero() {
		return until.UnixNano()
	}
	if delay > 0 {
		return now.Add(delay).UnixNano()
	}
	return now.UnixNano()
}

// Dispatch stores a single job for asynchronous execution.
func (q *Queue) Dispatch(ctx context.Context, job Job, opts ...DispatchOption) (string, error) {
	ids, err := q.dispatch(ctx, []Job{job}, opts)
	if err != nil {
		return "", err
	}
	return ids[0], nil
}

// DispatchMany inserts jobs atomically while preserving submission order.
func (q *Queue) DispatchMany(ctx context.Context, jobs []Job, opts ...DispatchOption) ([]string, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	return q.dispatch(ctx, jobs, opts)
}

func (q *Queue) dispatch(ctx context.Context, jobs []Job, opts []DispatchOption) ([]string, error) {
	now := q.now(ctx)
	created := now.UnixNano()
	rows := make([]insertArg, len(jobs))
	ids := make([]string, len(jobs))
	batchCounts := map[string]int{}

	for i, j := range jobs {
		spec, name, payload, err := prepare(j, opts)
		if err != nil {
			return nil, err
		}
		jobID := id.NewCompactAt(now)
		ids[i] = jobID
		if spec.batchID != "" {
			batchCounts[spec.batchID]++
		}
		rows[i] = insertArg{
			id:          jobID,
			queue:       spec.queue,
			name:        name,
			payload:     payload,
			availableAt: availableAt(now, spec.delay, spec.after),
			createdAt:   created,
			timeout:     int64(spec.timeout),
			tries:       spec.tries,
			backoff:     backoffArg(spec.backoff),
			maxExcs:     spec.maxExcs,
			batchID:     spec.batchID,
		}
	}

	write := func(ctx context.Context, d db.Querier) error {
		for batchID, count := range batchCounts {
			if err := addToBatch(ctx, d, batchID, count); err != nil {
				return err
			}
		}
		return execInsertRows(ctx, d, rows)
	}

	if db.InTx(ctx) {
		if tx, ok := db.TxFrom(ctx); ok {
			for batchID := range batchCounts {
				cancelled, err := db.QueryScalar[bool](ctx, tx, `SELECT cancelled FROM job_batches WHERE id = ?`, batchID)
				if errors.Is(err, db.ErrNoRow) {
					return nil, errs.NotFound(40401, "queue: batch %s not found", batchID)
				}
				if err != nil {
					return nil, wrap("dispatch", err)
				}
				if cancelled {
					return nil, ErrBatchCancelled
				}
			}
		}
		if err := db.AfterCommit(ctx, func(ctx context.Context) error {
			return wrap("dispatch", q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
				return write(ctx, tx)
			}))
		}); err != nil {
			return nil, wrap("dispatch", err)
		}
		return ids, nil
	}

	if len(rows) == 1 && len(batchCounts) == 0 {
		if err := write(ctx, q.db); err != nil {
			return nil, wrap("dispatch", err)
		}
		return ids, nil
	}
	if err := q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		return write(ctx, tx)
	}); err != nil {
		return nil, wrap("dispatch", err)
	}
	return ids, nil
}

func addToBatch(ctx context.Context, d db.Querier, batchID string, n int) error {
	res, err := db.Exec(ctx, d,
		`UPDATE job_batches SET total = total + ?, pending = pending + ?, finished_at = NULL WHERE id = ? AND cancelled = FALSE`,
		n, n, batchID)
	if err != nil {
		return err
	}
	aff, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if aff > 0 {
		return nil
	}
	cancelled, err := db.QueryScalar[bool](ctx, d, `SELECT cancelled FROM job_batches WHERE id = ?`, batchID)
	if errors.Is(err, db.ErrNoRow) {
		return errs.NotFound(40401, "queue: batch %s not found", batchID)
	}
	if err != nil {
		return err
	}
	if cancelled {
		return ErrBatchCancelled
	}
	return fmt.Errorf("queue: batch %q unavailable", batchID)
}

const failedCols = `id, job_id, queue, name, payload, exception, attempts, failed_at, batch_id, timeout, tries, backoff, max_exceptions`

type failedRow struct {
	ID            string `db:"id"`
	JobID         string `db:"job_id"`
	Queue         string `db:"queue"`
	Name          string `db:"name"`
	Payload       string `db:"payload"`
	Exception     string `db:"exception"`
	Attempts      int    `db:"attempts"`
	FailedAt      int64  `db:"failed_at"`
	BatchID       string `db:"batch_id"`
	Timeout       int64  `db:"timeout"`
	Tries         int    `db:"tries"`
	Backoff       string `db:"backoff"`
	MaxExceptions int    `db:"max_exceptions"`
}

func (r failedRow) toFailed() FailedJob {
	backoff, _ := parseBackoff(r.Backoff)
	return FailedJob{
		ID:        r.ID,
		JobID:     r.JobID,
		Queue:     r.Queue,
		Name:      r.Name,
		Payload:   jsonx.Value(r.Payload),
		Exception: r.Exception,
		Attempts:  r.Attempts,
		FailedAt:  time.Unix(0, r.FailedAt),
		BatchID:   r.BatchID,
		Options: Options{
			Queue:         r.Queue,
			Timeout:       time.Duration(r.Timeout),
			Tries:         r.Tries,
			Backoff:       backoff,
			MaxExceptions: r.MaxExceptions,
		},
	}
}

// Count returns the number of jobs in queue matching status (empty counts all).
func (q *Queue) Count(ctx context.Context, queue string, status Status) (int64, error) {
	if queue == "" && status == "" {
		return db.QueryScalar[int64](ctx, q.querier(ctx), `SELECT COUNT(*) FROM jobs`)
	}
	var clauses []string
	var args []any
	if queue != "" {
		clauses = append(clauses, "queue = ?")
		args = append(args, queue)
	}
	if status != "" {
		clauses = append(clauses, "status = ?")
		args = append(args, string(status))
	}
	return db.QueryScalar[int64](ctx, q.querier(ctx), `SELECT COUNT(*) FROM jobs WHERE `+strings.Join(clauses, " AND "), args...)
}

// Failed lists failed jobs ordered newest first.
func (q *Queue) Failed(ctx context.Context, limit int) ([]FailedJob, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := db.QueryAll[failedRow](ctx, q.querier(ctx),
		`SELECT `+failedCols+` FROM failed_jobs ORDER BY failed_at DESC, id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, wrap("failed", err)
	}
	out := make([]FailedJob, len(rows))
	for i, r := range rows {
		out[i] = r.toFailed()
	}
	return out, nil
}

// RetryFailed moves failed job id back onto its queue with attempts reset to zero.
func (q *Queue) RetryFailed(ctx context.Context, id string) error {
	now := q.now(ctx).UnixNano()
	return q.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		r, err := tx.QueryOne[failedRow](ctx, `SELECT `+failedCols+` FROM failed_jobs WHERE id = ?`, id)
		if err != nil {
			return wrap("retry failed", err)
		}
		if _, ok := lookupJob(r.Name); !ok {
			return fmt.Errorf("%w: %s", ErrUnknownJob, r.Name)
		}
		res, err := tx.Exec(ctx, `DELETE FROM failed_jobs WHERE id = ?`, id)
		if err != nil {
			return wrap("retry failed", err)
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			if err != nil {
				return wrap("retry failed", err)
			}
			return db.ErrNoRow
		}
		if r.BatchID != "" {
			res, err := tx.Exec(ctx,
				`UPDATE job_batches SET pending = pending + 1, failed = CASE WHEN failed > 0 THEN failed - 1 ELSE 0 END, finished_at = NULL WHERE id = ? AND cancelled = FALSE`,
				r.BatchID)
			if err != nil {
				return wrap("retry failed batch", err)
			}
			if aff, _ := res.RowsAffected(); aff == 0 {
				cancelled, cerr := tx.QueryScalar[bool](ctx, `SELECT cancelled FROM job_batches WHERE id = ?`, r.BatchID)
				if cerr == nil && cancelled {
					return ErrBatchCancelled
				}
			}
		}
		return execInsertRows(ctx, tx, []insertArg{{
			id:          r.JobID,
			queue:       r.Queue,
			name:        r.Name,
			payload:     r.Payload,
			availableAt: now,
			createdAt:   now,
			timeout:     r.Timeout,
			tries:       r.Tries,
			backoff:     r.Backoff,
			maxExcs:     r.MaxExceptions,
			batchID:     r.BatchID,
		}})
	})
}

// ForgetFailed deletes a failed job record by ID.
func (q *Queue) ForgetFailed(ctx context.Context, id string) error {
	res, err := q.db.Exec(ctx, `DELETE FROM failed_jobs WHERE id = ?`, id)
	if err != nil {
		return wrap("forget failed", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return wrap("forget failed", err)
	}
	if n == 0 {
		return db.ErrNoRow
	}
	return nil
}

// PruneFailed deletes failed_jobs entries older than olderThan and returns deleted count.
func (q *Queue) PruneFailed(ctx context.Context, olderThan time.Duration) (int, error) {
	cutoff := q.now(ctx).Add(-olderThan).UnixNano()
	res, err := q.db.Exec(ctx, `DELETE FROM failed_jobs WHERE failed_at < ?`, cutoff)
	if err != nil {
		return 0, wrap("prune failed", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, wrap("prune failed", err)
	}
	return int(n), nil
}

func wrap(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("queue: %s: %w", op, err)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
