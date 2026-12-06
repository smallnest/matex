package queue

import (
	"context"
	"fmt"

	"github.com/smallnest/matex/pkg/core/db"
)

// DDL is the queue's schema, written so the same statements run on
// PostgreSQL, MySQL (InnoDB) and SQLite:
//
//	jobs           id VARCHAR(32) PK, queue VARCHAR(64), name VARCHAR(255),
//	               payload TEXT, attempts INT, reserved_at BIGINT NULL,
//	               available_at BIGINT, status VARCHAR(16), created_at BIGINT,
//	               timeout BIGINT, tries INT, backoff VARCHAR(255),
//	               max_exceptions INT, expires_at BIGINT NULL (claim lease), batch_id VARCHAR(32) NULL
//	failed_jobs    id INTEGER PK (assigned in Go: max+1), job_id VARCHAR(32), queue, name,
//	               payload TEXT, exception TEXT, attempts INT, failed_at BIGINT
//	job_batches    id VARCHAR(32) PK, name VARCHAR(255), total INT, pending INT,
//	               failed INT, cancelled BOOLEAN, finished_at BIGINT NULL, created_at BIGINT
//
// Numbers are INTEGER or BIGINT, never BIGSERIAL/AUTOINCREMENT: no
// dialect-specific identity syntax is needed. Keep the tables in sync with
// this list when adding a column.
var tableDDLs = []string{
	`CREATE TABLE IF NOT EXISTS jobs (
		id VARCHAR(32) NOT NULL PRIMARY KEY,
		queue VARCHAR(64) NOT NULL,
		name VARCHAR(255) NOT NULL,
		payload TEXT NOT NULL,
		attempts INTEGER NOT NULL DEFAULT 0,
		reserved_at BIGINT NULL,
		available_at BIGINT NOT NULL,
		status VARCHAR(16) NOT NULL,
		created_at BIGINT NOT NULL,
		timeout BIGINT NOT NULL DEFAULT 0,
		tries INTEGER NOT NULL DEFAULT 1,
		backoff VARCHAR(255) NOT NULL DEFAULT '',
		max_exceptions INTEGER NOT NULL DEFAULT 0,
		expires_at BIGINT NULL,
		batch_id VARCHAR(32) NULL
	)`,
	`CREATE TABLE IF NOT EXISTS failed_jobs (
		id BIGINT NOT NULL PRIMARY KEY,
		job_id VARCHAR(32) NOT NULL,
		queue VARCHAR(64) NOT NULL,
		name VARCHAR(255) NOT NULL,
		payload TEXT NOT NULL,
		exception TEXT NOT NULL,
		attempts INTEGER NOT NULL DEFAULT 0,
		failed_at BIGINT NOT NULL,
		batch_id VARCHAR(32) NULL,
		timeout BIGINT NOT NULL DEFAULT 0,
		tries INTEGER NOT NULL DEFAULT 1,
		backoff VARCHAR(255) NOT NULL DEFAULT '',
		max_exceptions INTEGER NOT NULL DEFAULT 0
	)`,
	`CREATE TABLE IF NOT EXISTS job_batches (
		id VARCHAR(32) NOT NULL PRIMARY KEY,
		name VARCHAR(255) NOT NULL DEFAULT '',
		total INTEGER NOT NULL DEFAULT 0,
		pending INTEGER NOT NULL DEFAULT 0,
		failed INTEGER NOT NULL DEFAULT 0,
		cancelled BOOLEAN NOT NULL DEFAULT FALSE,
		finished_at BIGINT NULL,
		created_at BIGINT NOT NULL
	)`,
}

type indexDDL struct {
	name  string
	table string
	cols  string
}

var indexDDLs = []indexDDL{
	{name: "idx_jobs_claim", table: "jobs", cols: "(queue, available_at, id)"},
	{name: "idx_jobs_batch", table: "jobs", cols: "(batch_id)"},
	{name: "idx_failed_jobs_failed_at", table: "failed_jobs", cols: "(failed_at)"},
}

var DDL = append(append([]string{}, tableDDLs...),
	`CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs (queue, available_at, id)`,
	`CREATE INDEX IF NOT EXISTS idx_jobs_batch ON jobs (batch_id)`,
	`CREATE INDEX IF NOT EXISTS idx_failed_jobs_failed_at ON failed_jobs (failed_at)`,
)

// CreateTables creates the queue's tables and indexes if they do not exist.
// It is idempotent; a service usually runs it at startup where the
// migrations directory is not available.
func (q *Queue) CreateTables(ctx context.Context) error {
	for _, stmt := range tableDDLs {
		if _, err := q.db.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("queue: create tables: %w", err)
		}
	}
	for _, idx := range indexDDLs {
		if q.db.Driver() == db.MySQL {
			n, err := db.QueryScalar[int64](ctx, q.db,
				`SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ?`,
				idx.table, idx.name)
			if err != nil {
				return fmt.Errorf("queue: check index %s: %w", idx.name, err)
			}
			if n > 0 {
				continue
			}
			stmt := fmt.Sprintf("CREATE INDEX %s ON %s %s", idx.name, idx.table, idx.cols)
			if _, err := q.db.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("queue: create index %s: %w", idx.name, err)
			}
			continue
		}
		stmt := fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s %s", idx.name, idx.table, idx.cols)
		if _, err := q.db.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("queue: create index %s: %w", idx.name, err)
		}
	}
	return nil
}
