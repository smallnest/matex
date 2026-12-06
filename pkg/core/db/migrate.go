package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const migrationLockKey = 0x6d61746578 // "matex"

// IndexDDL describes a secondary index created by EnsureSchema.
type IndexDDL struct {
	Name  string
	Table string
	DDL   string
}

// EnsureSchema executes CREATE TABLE IF NOT EXISTS statements and ensures all
// listed indexes exist across SQLite, PostgreSQL, and MySQL.
func EnsureSchema(ctx context.Context, d *DB, tables []string, indexes []IndexDDL) error {
	for _, ddl := range tables {
		if _, err := d.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("db: ensure table: %w", err)
		}
	}
	for _, idx := range indexes {
		if d.Driver() == MySQL {
			cnt, err := d.QueryScalar[int64](ctx,
				`SELECT COUNT(*) FROM information_schema.statistics
				  WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ?`,
				idx.Table, idx.Name,
			)
			if err != nil {
				return fmt.Errorf("db: check index %s: %w", idx.Name, err)
			}
			if cnt > 0 {
				continue
			}
		}
		if _, err := d.Exec(ctx, idx.DDL); err != nil {
			if code := mysqlDuplicateIndex(err); code {
				continue
			}
			return fmt.Errorf("db: ensure index %s: %w", idx.Name, err)
		}
	}
	return nil
}

func mysqlDuplicateIndex(err error) bool {
	return err != nil && strings.Contains(err.Error(), "1061")
}

// ApplyMigrations runs pending *.sql files in dir in lexical filename order,
// recording applied versions in schema_migrations.
func (d *DB) ApplyMigrations(ctx context.Context, dir string) error {
	const create = `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    VARCHAR(255) PRIMARY KEY,
		applied_at VARCHAR(64)  NOT NULL
	)`
	if _, err := d.Exec(ctx, create); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	release, locked, err := d.lockMigrations(ctx)
	if err != nil {
		return err
	}
	if locked {
		defer release()
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read migrations dir %s: %w", dir, err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			names = append(names, e.Name())
		}
	}
	slices.Sort(names)

	for _, name := range names {
		n, err := d.QueryScalar[int64](ctx,
			`SELECT COUNT(*) FROM schema_migrations WHERE version = ?`, name)
		if err != nil {
			return fmt.Errorf("check migration %s: %w", name, err)
		}
		if n > 0 {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}
		if err := d.applyFile(ctx, name, string(b)); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) lockMigrations(ctx context.Context) (release func(), ok bool, err error) {
	if d.driver != Postgres {
		return nil, false, nil
	}
	c, err := d.sql.Conn(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("migration lock conn: %w", err)
	}
	lockSQL := rebind(d.driver, `SELECT pg_advisory_lock(?)`)
	unlockSQL := rebind(d.driver, `SELECT pg_advisory_unlock(?)`)
	if _, err := c.ExecContext(ctx, lockSQL, migrationLockKey); err != nil {
		_ = c.Close()
		return nil, false, fmt.Errorf("acquire migration lock: %w", err)
	}
	return func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = c.ExecContext(unlockCtx, unlockSQL, migrationLockKey)
		_ = c.Close()
	}, true, nil
}

func (d *DB) applyFile(ctx context.Context, name, body string) error {
	return d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		for _, stmt := range splitSQL(body) {
			if _, err := tx.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("apply %s: %w", name, err)
			}
		}
		_, err := tx.Exec(ctx,
			`INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)`,
			name, time.Now().UTC().Format(time.RFC3339))
		if err != nil {
			return fmt.Errorf("record %s: %w", name, err)
		}
		return nil
	})
}

func splitSQL(body string) []string {
	var out []string
	start := 0
	for i := 0; i < len(body); {
		switch ch := body[i]; {
		case ch == '\'':
			i = skipQuoted(body, i+1, '\'')
		case ch == '"':
			i = skipQuoted(body, i+1, '"')
		case ch == '$':
			if end, ok := skipDollarQuoted(body, i); ok {
				i = end
			} else {
				i++
			}
		case ch == '-' && i+1 < len(body) && body[i+1] == '-':
			if nl := strings.IndexByte(body[i+2:], '\n'); nl >= 0 {
				i = i + 2 + nl + 1
			} else {
				i = len(body)
			}
		case ch == '/' && i+1 < len(body) && body[i+1] == '*':
			i = skipBlockComment(body, i+2)
		case ch == ';':
			if s := strings.TrimSpace(body[start:i]); s != "" {
				out = append(out, s)
			}
			i++
			start = i
		default:
			i++
		}
	}
	if s := strings.TrimSpace(body[start:]); s != "" {
		out = append(out, s)
	}
	return out
}
