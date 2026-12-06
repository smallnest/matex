package workflow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/jsonx"
)

// DBStore keeps workflow runs across three tables: workflow_runs,
// workflow_steps, and workflow_resumes. Timestamps are stored as BIGINT Unix
// nanoseconds (NULL for zero time) so one DDL works across Postgres, MySQL,
// and SQLite without driver-specific identity columns.
type DBStore struct {
	db *db.DB
}

// NewDBStore returns a Store backed by d. Call CreateTables once before starting runs.
func NewDBStore(d *db.DB) *DBStore {
	return &DBStore{db: d}
}

var dbTableDDLs = []string{
	`CREATE TABLE IF NOT EXISTS workflow_runs (
		id VARCHAR(64) NOT NULL PRIMARY KEY,
		workflow VARCHAR(255) NOT NULL,
		status VARCHAR(32) NOT NULL,
		input TEXT NOT NULL,
		output TEXT NOT NULL,
		error TEXT NOT NULL,
		run_key VARCHAR(255) NULL UNIQUE,
		due_at BIGINT NULL,
		locked_till BIGINT NULL,
		lease_token VARCHAR(64) NULL,
		attributes TEXT NOT NULL,
		purge BOOLEAN NOT NULL DEFAULT FALSE,
		purged BOOLEAN NOT NULL DEFAULT FALSE,
		created_at BIGINT NOT NULL,
		updated_at BIGINT NOT NULL,
		finished_at BIGINT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS workflow_steps (
		run_id VARCHAR(64) NOT NULL,
		idx INTEGER NOT NULL,
		kind VARCHAR(16) NOT NULL,
		name VARCHAR(255) NOT NULL,
		step_key VARCHAR(255) NOT NULL,
		status VARCHAR(32) NOT NULL,
		tries INTEGER NOT NULL DEFAULT 0,
		output TEXT NOT NULL,
		error TEXT NOT NULL,
		wake_at BIGINT NULL,
		next_try_at BIGINT NULL,
		created_at BIGINT NOT NULL,
		finished_at BIGINT NULL,
		PRIMARY KEY (run_id, idx)
	)`,
	`CREATE TABLE IF NOT EXISTS workflow_resumes (
		id VARCHAR(64) NOT NULL PRIMARY KEY,
		run_id VARCHAR(64) NOT NULL,
		name VARCHAR(255) NOT NULL,
		val TEXT NOT NULL,
		created_at BIGINT NOT NULL
	)`,
}

var dbIndexSpecs = []struct {
	name  string
	table string
	cols  string
}{
	{name: "idx_workflow_runs_due", table: "workflow_runs", cols: "(status, due_at)"},
	{name: "idx_workflow_runs_finished", table: "workflow_runs", cols: "(status, finished_at)"},
	{name: "idx_workflow_resumes_lookup", table: "workflow_resumes", cols: "(run_id, name, created_at, id)"},
}

// CreateTables creates the workflow tables and indexes if they do not exist.
func (s *DBStore) CreateTables(ctx context.Context) error {
	prefix := "CREATE INDEX IF NOT EXISTS "
	if s.db.Driver() == db.MySQL {
		prefix = "CREATE INDEX "
	}
	idxs := make([]db.IndexDDL, len(dbIndexSpecs))
	for i, sp := range dbIndexSpecs {
		idxs[i] = db.IndexDDL{
			Name:  sp.name,
			Table: sp.table,
			DDL:   prefix + sp.name + " ON " + sp.table + " " + sp.cols,
		}
	}
	return wrapStoreErr("create tables", db.EnsureSchema(ctx, s.db, dbTableDDLs, idxs))
}

func (s *DBStore) forUpdate() string {
	if s.db.Driver() != db.SQLite {
		return " FOR UPDATE"
	}
	return ""
}

type runRow struct {
	ID         string  `db:"id"`
	Workflow   string  `db:"workflow"`
	Status     string  `db:"status"`
	Input      string  `db:"input"`
	Output     string  `db:"output"`
	Error      string  `db:"error"`
	RunKey     *string `db:"run_key"`
	DueAt      *int64  `db:"due_at"`
	LockedTill *int64  `db:"locked_till"`
	LeaseToken *string `db:"lease_token"`
	Attributes string  `db:"attributes"`
	Purge      bool    `db:"purge"`
	Purged     bool    `db:"purged"`
	CreatedAt  int64   `db:"created_at"`
	UpdatedAt  int64   `db:"updated_at"`
	FinishedAt *int64  `db:"finished_at"`
}

const runSelectCols = `id, workflow, status, input, output, error, run_key, due_at, locked_till, lease_token, attributes, purge, purged, created_at, updated_at, finished_at`

func (r runRow) toRecord() RunRecord {
	rec := RunRecord{
		ID:         r.ID,
		Workflow:   r.Workflow,
		Status:     Status(r.Status),
		Input:      r.Input,
		Output:     r.Output,
		Error:      r.Error,
		DueAt:      fromNanoPtr(r.DueAt),
		LockedTill: fromNanoPtr(r.LockedTill),
		Purge:      r.Purge,
		Purged:     r.Purged,
		CreatedAt:  time.Unix(0, r.CreatedAt).UTC(),
		UpdatedAt:  time.Unix(0, r.UpdatedAt).UTC(),
		FinishedAt: fromNanoPtr(r.FinishedAt),
		Attributes: decodeAttrs(r.Attributes),
	}
	if r.RunKey != nil {
		rec.Key = *r.RunKey
	}
	if r.LeaseToken != nil {
		rec.LeaseToken = *r.LeaseToken
	}
	return rec
}

type stepRow struct {
	RunID      string `db:"run_id"`
	Idx        int    `db:"idx"`
	Kind       string `db:"kind"`
	Name       string `db:"name"`
	StepKey    string `db:"step_key"`
	Status     string `db:"status"`
	Tries      int    `db:"tries"`
	Output     string `db:"output"`
	Error      string `db:"error"`
	WakeAt     *int64 `db:"wake_at"`
	NextTryAt  *int64 `db:"next_try_at"`
	CreatedAt  int64  `db:"created_at"`
	FinishedAt *int64 `db:"finished_at"`
}

func (r stepRow) toEntry() Entry {
	return Entry{
		Kind:       Kind(r.Kind),
		Idx:        r.Idx,
		Name:       r.Name,
		Key:        r.StepKey,
		WakeAt:     fromNanoPtr(r.WakeAt),
		Status:     Status(r.Status),
		Tries:      r.Tries,
		Output:     r.Output,
		Error:      r.Error,
		NextTryAt:  fromNanoPtr(r.NextTryAt),
		CreatedAt:  time.Unix(0, r.CreatedAt).UTC(),
		FinishedAt: fromNanoPtr(r.FinishedAt),
	}
}

func toNanoPtr(t time.Time) *int64 {
	if t.IsZero() {
		return nil
	}
	v := t.UnixNano()
	return &v
}

func fromNanoPtr(p *int64) time.Time {
	if p == nil {
		return time.Time{}
	}
	return time.Unix(0, *p).UTC()
}

func nullableStr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func encodeAttrs(m map[string]string) string {
	if len(m) == 0 {
		return "{}"
	}
	b, _ := jsonx.Marshal(m)
	return string(b)
}

func decodeAttrs(s string) map[string]string {
	if s == "" || s == "{}" {
		return map[string]string{}
	}
	m := map[string]string{}
	if err := jsonx.Unmarshal([]byte(s), &m); err != nil {
		return map[string]string{}
	}
	return m
}

func (s *DBStore) Create(ctx context.Context, run NewRun) (string, bool, error) {
	rec := run.RunRecord
	if rec.Status == "" {
		rec.Status = Pending
	}
	var runKey *string
	if rec.Key != "" && !rec.Status.Ended() {
		runKey = &rec.Key
	}

	var (
		outID    string
		existing bool
	)
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		outID = rec.ID
		existing = false
		if runKey != nil {
			id, err := tx.QueryScalar[string](ctx, `SELECT id FROM workflow_runs WHERE run_key = ?`, *runKey)
			if err == nil {
				outID = id
				existing = true
				return nil
			}
			if !errors.Is(err, db.ErrNoRow) {
				return err
			}
		}
		_, err := tx.Exec(ctx, `INSERT INTO workflow_runs
			(id, workflow, status, input, output, error, run_key, due_at, locked_till, lease_token, attributes, purge, purged, created_at, updated_at, finished_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?, ?, ?, ?, ?)`,
			rec.ID, rec.Workflow, string(rec.Status), rec.Input, rec.Output, rec.Error, runKey,
			toNanoPtr(rec.DueAt), encodeAttrs(rec.Attributes),
			rec.Purge, rec.Purged, rec.CreatedAt.UnixNano(), rec.UpdatedAt.UnixNano(), toNanoPtr(rec.FinishedAt))
		return err
	})
	if err != nil && runKey != nil {
		// Handle concurrent StartOnce inserting the same UNIQUE run_key between SELECT and INSERT.
		if id, qerr := db.QueryScalar[string](ctx, s.db, `SELECT id FROM workflow_runs WHERE run_key = ?`, *runKey); qerr == nil {
			return id, true, nil
		}
	}
	if err != nil {
		return "", false, wrapStoreErr("create", err)
	}
	return outID, existing, nil
}

func (s *DBStore) Claim(ctx context.Context, id string, now, lockedTill time.Time) (Claim, error) {
	nowNano := now.UnixNano()
	lockNano := lockedTill.UnixNano()
	tok := newToken()

	var out Claim
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		res, err := tx.Exec(ctx, `UPDATE workflow_runs
			SET status = ?, lease_token = ?, locked_till = ?, updated_at = ?
			WHERE id = ? AND status NOT IN ('completed', 'failed', 'cancelled')
			AND (
				(status IN ('pending', 'sleeping') AND (due_at IS NULL OR due_at <= ?) AND (locked_till IS NULL OR locked_till <= ?))
				OR (status = 'waiting' AND due_at IS NOT NULL AND due_at <= ? AND (locked_till IS NULL OR locked_till <= ?))
				OR (status = 'running' AND locked_till IS NOT NULL AND locked_till <= ?)
			)`,
			string(Running), tok, lockNano, nowNano, id,
			nowNano, nowNano, nowNano, nowNano, nowNano)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			r, ferr := tx.QueryOne[runRow](ctx, `SELECT `+runSelectCols+` FROM workflow_runs WHERE id = ?`, id)
			if errors.Is(ferr, db.ErrNoRow) || (ferr == nil && Status(r.Status).Ended()) {
				out = Claim{Kind: Ended}
				return nil
			}
			if ferr != nil {
				return ferr
			}
			out = Claim{Kind: NotDue}
			return nil
		}
		r, err := tx.QueryOne[runRow](ctx, `SELECT `+runSelectCols+` FROM workflow_runs WHERE id = ?`, id)
		if err != nil {
			return err
		}
		steps, err := loadEntriesTx(ctx, tx, id)
		if err != nil {
			return err
		}
		out = Claim{
			Kind:       Claimed,
			LeaseToken: tok,
			Run:        r.toRecord(),
			Entries:    steps,
		}
		return nil
	})
	if err != nil {
		return Claim{}, wrapStoreErr("claim", err)
	}
	return out, nil
}

func loadEntriesTx(ctx context.Context, q db.Querier, id string) ([]Entry, error) {
	rows, err := db.QueryAll[stepRow](ctx, q,
		`SELECT run_id, idx, kind, name, step_key, status, tries, output, error, wake_at, next_try_at, created_at, finished_at
		FROM workflow_steps WHERE run_id = ? ORDER BY idx ASC`, id)
	if err != nil {
		return nil, err
	}
	out := make([]Entry, len(rows))
	for i, r := range rows {
		out[i] = r.toEntry()
	}
	return out, nil
}

type leaseOwnerRow struct {
	Status     string  `db:"status"`
	LeaseToken *string `db:"lease_token"`
	LockedTill *int64  `db:"locked_till"`
}

func checkLeaseState(ctx context.Context, q db.Querier, id, leaseToken string, nowNano int64) error {
	row, err := db.QueryOne[leaseOwnerRow](ctx, q, `SELECT status, lease_token, locked_till FROM workflow_runs WHERE id = ?`, id)
	if err != nil {
		return ErrLeaseLost
	}
	if Status(row.Status).Ended() || row.LeaseToken == nil || *row.LeaseToken != leaseToken || (row.LockedTill != nil && *row.LockedTill <= nowNano) {
		return ErrLeaseLost
	}
	return nil
}

func (s *DBStore) checkLeaseTx(ctx context.Context, tx *db.Tx, id, leaseToken string, now time.Time) error {
	if leaseToken == "" {
		return ErrLeaseLost
	}
	nowNano := now.UnixNano()
	res, err := tx.Exec(ctx,
		`UPDATE workflow_runs SET updated_at = ?
		 WHERE id = ? AND lease_token = ? AND (locked_till IS NULL OR locked_till > ?) AND status NOT IN ('completed', 'failed', 'cancelled')`,
		nowNano, id, leaseToken, nowNano)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	if s.db.Driver() == db.MySQL {
		return checkLeaseState(ctx, tx, id, leaseToken, nowNano)
	}
	return ErrLeaseLost
}

func (s *DBStore) upsertStepTx(ctx context.Context, tx *db.Tx, id string, e Entry) error {
	const vals = `(run_id, idx, kind, name, step_key, status, tries, output, error, wake_at, next_try_at, created_at, finished_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	const setCols = `kind = VALUES(kind), name = VALUES(name), step_key = VALUES(step_key), status = VALUES(status), tries = VALUES(tries), output = VALUES(output), error = VALUES(error), wake_at = VALUES(wake_at), next_try_at = VALUES(next_try_at), finished_at = VALUES(finished_at)`
	stmt := `INSERT INTO workflow_steps ` + vals + ` ON CONFLICT (run_id, idx) DO UPDATE SET
		kind = excluded.kind, name = excluded.name, step_key = excluded.step_key, status = excluded.status, tries = excluded.tries, output = excluded.output, error = excluded.error, wake_at = excluded.wake_at, next_try_at = excluded.next_try_at, finished_at = excluded.finished_at`
	if s.db.Driver() == db.MySQL {
		stmt = `INSERT INTO workflow_steps ` + vals + ` ON DUPLICATE KEY UPDATE ` + setCols
	}
	_, err := tx.Exec(ctx, stmt,
		id, e.Idx, string(e.Kind), e.Name, e.Key, string(e.Status), e.Tries, e.Output, e.Error,
		toNanoPtr(e.WakeAt), toNanoPtr(e.NextTryAt), e.CreatedAt.UnixNano(), toNanoPtr(e.FinishedAt))
	return err
}

func (s *DBStore) Record(ctx context.Context, id, leaseToken string, now time.Time, e Entry) error {
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		if err := s.checkLeaseTx(ctx, tx, id, leaseToken, now); err != nil {
			return err
		}
		return s.upsertStepTx(ctx, tx, id, e)
	})
	if errors.Is(err, ErrLeaseLost) {
		return ErrLeaseLost
	}
	return wrapStoreErr("record", err)
}

func (s *DBStore) Wait(ctx context.Context, id, leaseToken string, w WaitRow, now time.Time) (string, bool, error) {
	var (
		val string
		ok  bool
	)
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		val = ""
		ok = false
		if err := s.checkLeaseTx(ctx, tx, id, leaseToken, now); err != nil {
			return err
		}
		resRow, err := tx.QueryOne[struct {
			ID  string `db:"id"`
			Val string `db:"val"`
		}](ctx, `SELECT id, val FROM workflow_resumes WHERE run_id = ? AND name = ? ORDER BY created_at ASC, id ASC LIMIT 1`, id, w.Name)
		if err != nil && !errors.Is(err, db.ErrNoRow) {
			return err
		}
		if err == nil {
			if _, err := tx.Exec(ctx, `DELETE FROM workflow_resumes WHERE id = ?`, resRow.ID); err != nil {
				return err
			}
			if err := s.upsertStepTx(ctx, tx, id, Entry{
				Kind: w.Kind, Idx: w.Idx, Name: w.Name,
				Status: StepDone, Output: resRow.Val,
				CreatedAt: now, FinishedAt: now,
			}); err != nil {
				return err
			}
			val = resRow.Val
			ok = true
			return nil
		}
		return s.upsertStepTx(ctx, tx, id, Entry{
			Kind: w.Kind, Idx: w.Idx, Name: w.Name,
			Status: StepWaiting, CreatedAt: now,
		})
	})
	if errors.Is(err, ErrLeaseLost) {
		return "", false, ErrLeaseLost
	}
	if err != nil {
		return "", false, wrapStoreErr("wait", err)
	}
	return val, ok, nil
}

func (s *DBStore) Resume(ctx context.Context, id, name, value string, now time.Time) (bool, error) {
	var accepted bool
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		accepted = false
		statusStr, err := tx.QueryScalar[string](ctx, `SELECT status FROM workflow_runs WHERE id = ?`+s.forUpdate(), id)
		if errors.Is(err, db.ErrNoRow) || (err == nil && Status(statusStr).Ended()) {
			return nil
		}
		if err != nil {
			return err
		}
		rows, err := db.QueryAll[struct {
			Kind   string `db:"kind"`
			Name   string `db:"name"`
			Status string `db:"status"`
		}](ctx, tx, `SELECT kind, name, status FROM workflow_steps WHERE run_id = ? ORDER BY idx ASC`, id)
		if err != nil {
			return err
		}
		var openWait string
		for _, r := range rows {
			if Status(r.Status) == StepWaiting && Kind(r.Kind) == KindWait {
				openWait = r.Name
			}
			if r.Name == name && !(Kind(r.Kind) == KindWait && Status(r.Status) == StepWaiting) {
				return nil
			}
		}
		if openWait != "" && openWait != name {
			return nil
		}
		if _, err := tx.Exec(ctx, `INSERT INTO workflow_resumes (id, run_id, name, val, created_at) VALUES (?, ?, ?, ?, ?)`,
			newToken(), id, name, value, now.UnixNano()); err != nil {
			return err
		}
		if Status(statusStr) == Waiting && openWait == name {
			if _, err := tx.Exec(ctx, `UPDATE workflow_runs SET due_at = ?, updated_at = ? WHERE id = ?`,
				now.UnixNano(), now.UnixNano(), id); err != nil {
				return err
			}
		}
		accepted = true
		return nil
	})
	if err != nil {
		return false, wrapStoreErr("resume", err)
	}
	return accepted, nil
}

func (s *DBStore) Renew(ctx context.Context, id, leaseToken string, until, now time.Time) error {
	if leaseToken == "" {
		return ErrLeaseLost
	}
	nowNano := now.UnixNano()
	res, err := s.db.Exec(ctx,
		`UPDATE workflow_runs SET locked_till = ?, updated_at = ?
		 WHERE id = ? AND lease_token = ? AND (locked_till IS NULL OR locked_till > ?) AND status NOT IN ('completed', 'failed', 'cancelled')`,
		until.UnixNano(), nowNano, id, leaseToken, nowNano)
	if err != nil {
		return wrapStoreErr("renew", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return wrapStoreErr("renew", err)
	}
	if n > 0 {
		return nil
	}
	if s.db.Driver() == db.MySQL {
		return checkLeaseState(ctx, s.db, id, leaseToken, nowNano)
	}
	return ErrLeaseLost
}

func (s *DBStore) Release(ctx context.Context, id, leaseToken string, o Outcome, dueAt, now time.Time) (bool, error) {
	if leaseToken == "" {
		return false, nil
	}
	nowNano := now.UnixNano()
	var updated bool
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		updated = false
		r, err := tx.QueryOne[runRow](ctx, `SELECT `+runSelectCols+` FROM workflow_runs WHERE id = ?`+s.forUpdate(), id)
		if errors.Is(err, db.ErrNoRow) {
			return nil
		}
		if err != nil {
			return err
		}
		rec := r.toRecord()
		if rec.Status.Ended() || rec.LeaseToken != leaseToken || (!rec.LockedTill.IsZero() && !rec.LockedTill.After(now)) {
			return nil
		}
		attrs := rec.Attributes
		if o.Attributes != nil {
			attrs = o.Attributes
		}

		if o.Status.Ended() {
			rec.endRun(o, now)
			res, err := tx.Exec(ctx, `UPDATE workflow_runs
				SET status = ?, input = ?, output = ?, error = ?, run_key = NULL, due_at = NULL, locked_till = NULL, lease_token = NULL,
				    attributes = ?, purged = ?, finished_at = ?, updated_at = ?
				WHERE id = ? AND lease_token = ? AND (locked_till IS NULL OR locked_till > ?)`,
				string(rec.Status), rec.Input, rec.Output, rec.Error, encodeAttrs(attrs), rec.Purged,
				nowNano, nowNano, id, leaseToken, nowNano)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil || n == 0 {
				return err
			}
			if rec.Purge {
				if _, err := tx.Exec(ctx, `UPDATE workflow_steps SET output = '' WHERE run_id = ?`, id); err != nil {
					return err
				}
			}
			updated = true
			return nil
		}

		if o.Status == Waiting && o.WaitName != "" {
			cnt, err := tx.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM workflow_resumes WHERE run_id = ? AND name = ?`, id, o.WaitName)
			if err != nil {
				return err
			}
			if cnt > 0 {
				dueAt = now
			}
		}

		res, err := tx.Exec(ctx, `UPDATE workflow_runs
			SET status = ?, due_at = ?, locked_till = NULL, lease_token = NULL, attributes = ?, updated_at = ?
			WHERE id = ? AND lease_token = ? AND (locked_till IS NULL OR locked_till > ?)`,
			string(o.Status), toNanoPtr(dueAt), encodeAttrs(attrs), nowNano, id, leaseToken, nowNano)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err == nil && n > 0 {
			updated = true
		}
		return err
	})
	if err != nil {
		return false, wrapStoreErr("release", err)
	}
	return updated, nil
}

func (s *DBStore) Find(ctx context.Context, id string) (*RunRecord, error) {
	r, err := s.db.QueryOne[runRow](ctx, `SELECT `+runSelectCols+` FROM workflow_runs WHERE id = ?`, id)
	if errors.Is(err, db.ErrNoRow) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, wrapStoreErr("find", err)
	}
	rec := r.toRecord()
	return &rec, nil
}

func (s *DBStore) Entries(ctx context.Context, id string) ([]Entry, error) {
	if _, err := s.db.QueryScalar[string](ctx, `SELECT id FROM workflow_runs WHERE id = ?`, id); errors.Is(err, db.ErrNoRow) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, wrapStoreErr("entries", err)
	}
	entries, err := loadEntriesTx(ctx, s.db, id)
	if err != nil {
		return nil, wrapStoreErr("entries", err)
	}
	return entries, nil
}

func (s *DBStore) EntriesFor(ctx context.Context, runIDs []string) (map[string][]Entry, error) {
	out := make(map[string][]Entry, len(runIDs))
	if len(runIDs) == 0 {
		return out, nil
	}
	const chunk = 128
	for start := 0; start < len(runIDs); start += chunk {
		end := min(start+chunk, len(runIDs))
		ids := runIDs[start:end]
		args := make([]any, len(ids))
		var sb strings.Builder
		for i, id := range ids {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args[i] = id
		}
		rows, err := s.db.QueryAll[stepRow](ctx,
			`SELECT run_id, idx, kind, name, step_key, status, tries, output, error, wake_at, next_try_at, created_at, finished_at
			 FROM workflow_steps WHERE run_id IN (`+sb.String()+`) ORDER BY run_id, idx ASC`, args...)
		if err != nil {
			return nil, wrapStoreErr("entries for", err)
		}
		for _, r := range rows {
			out[r.RunID] = append(out[r.RunID], r.toEntry())
		}
	}
	return out, nil
}

func (s *DBStore) List(ctx context.Context, f Filter) ([]RunRecord, error) {
	var (
		where []string
		args  []any
	)
	if f.Status != "" {
		where = append(where, `status = ?`)
		args = append(args, string(f.Status))
	}
	if f.Workflow != "" {
		where = append(where, `workflow = ?`)
		args = append(args, f.Workflow)
	}
	q := `SELECT ` + runSelectCols + ` FROM workflow_runs`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, ` AND `)
	}
	q += ` ORDER BY created_at DESC, id DESC`
	if f.Limit > 0 && len(f.Attributes) == 0 {
		q += fmt.Sprintf(` LIMIT %d`, f.Limit)
	}
	rows, err := s.db.QueryAll[runRow](ctx, q, args...)
	if err != nil {
		return nil, wrapStoreErr("list", err)
	}
	out := make([]RunRecord, 0, len(rows))
	for _, r := range rows {
		rec := r.toRecord()
		if !f.matched(&rec) {
			continue
		}
		out = append(out, rec)
		if f.Limit > 0 && len(out) >= f.Limit {
			break
		}
	}
	return out, nil
}

func (s *DBStore) ListDue(ctx context.Context, now time.Time) ([]string, error) {
	nowNano := now.UnixNano()
	rows, err := s.db.QueryAll[struct {
		ID string `db:"id"`
	}](ctx, `SELECT id FROM workflow_runs
		WHERE status NOT IN ('completed', 'failed', 'cancelled')
		AND (
			(status IN ('pending', 'sleeping') AND (due_at IS NULL OR due_at <= ?) AND (locked_till IS NULL OR locked_till <= ?))
			OR (status = 'waiting' AND due_at IS NOT NULL AND due_at <= ? AND (locked_till IS NULL OR locked_till <= ?))
			OR (status = 'running' AND locked_till IS NOT NULL AND locked_till <= ?)
		)
		ORDER BY created_at ASC, id ASC LIMIT 512`,
		nowNano, nowNano, nowNano, nowNano, nowNano)
	if err != nil {
		return nil, wrapStoreErr("list due", err)
	}
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.ID
	}
	return out, nil
}

func (s *DBStore) Cancel(ctx context.Context, id, reason string, now time.Time) (bool, error) {
	var cancelled bool
	err := s.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		cancelled = false
		r, err := tx.QueryOne[runRow](ctx, `SELECT `+runSelectCols+` FROM workflow_runs WHERE id = ?`, id)
		if errors.Is(err, db.ErrNoRow) || (err == nil && Status(r.Status).Ended()) {
			return nil
		}
		if err != nil {
			return err
		}
		var (
			sqlStmt string
			args    []any
		)
		if r.Purge {
			sqlStmt = `UPDATE workflow_runs SET status = ?, error = ?, input = '', output = '', purged = ?, run_key = NULL, due_at = NULL, locked_till = NULL, lease_token = NULL, finished_at = ?, updated_at = ?
				WHERE id = ? AND status NOT IN ('completed', 'failed', 'cancelled')`
			args = []any{string(Cancelled), reason, true, now.UnixNano(), now.UnixNano(), id}
		} else {
			sqlStmt = `UPDATE workflow_runs SET status = ?, error = ?, run_key = NULL, due_at = NULL, locked_till = NULL, lease_token = NULL, finished_at = ?, updated_at = ?
				WHERE id = ? AND status NOT IN ('completed', 'failed', 'cancelled')`
			args = []any{string(Cancelled), reason, now.UnixNano(), now.UnixNano(), id}
		}
		res, err := tx.Exec(ctx, sqlStmt, args...)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n == 0 {
			return err
		}
		if r.Purge {
			if _, err := tx.Exec(ctx, `UPDATE workflow_steps SET output = '' WHERE run_id = ?`, id); err != nil {
				return err
			}
		}
		cancelled = true
		return nil
	})
	if err != nil {
		return false, wrapStoreErr("cancel", err)
	}
	return cancelled, nil
}

func (s *DBStore) Prune(ctx context.Context, before time.Time) (int, error) {
	const batchLimit = 500
	beforeNano := before.UnixNano()
	const endedWhere = `status IN ('completed', 'failed', 'cancelled') AND finished_at IS NOT NULL AND finished_at < ?`
	total := 0
	for {
		var batchCount int
		err := s.db.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
			batchCount = 0
			rows, err := tx.QueryAll[struct {
				ID string `db:"id"`
			}](ctx, `SELECT id FROM workflow_runs WHERE `+endedWhere+` LIMIT ?`, beforeNano, batchLimit)
			if err != nil {
				return err
			}
			if len(rows) == 0 {
				return nil
			}
			var ph strings.Builder
			args := make([]any, len(rows))
			for i, r := range rows {
				if i > 0 {
					ph.WriteByte(',')
				}
				ph.WriteByte('?')
				args[i] = r.ID
			}
			inClause := `(` + ph.String() + `)`
			if _, err := tx.Exec(ctx, `DELETE FROM workflow_resumes WHERE run_id IN `+inClause, args...); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM workflow_steps WHERE run_id IN `+inClause, args...); err != nil {
				return err
			}
			res, err := tx.Exec(ctx, `DELETE FROM workflow_runs WHERE id IN `+inClause, args...)
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err == nil {
				batchCount = int(n)
			}
			return nil
		})
		if err != nil {
			return total, wrapStoreErr("prune", err)
		}
		total += batchCount
		if batchCount < batchLimit {
			break
		}
	}
	return total, nil
}
