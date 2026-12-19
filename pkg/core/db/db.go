// Package db wraps database/sql with driver selection, ?/$N rebinding,
// migrations, context-propagated transactions, savepoints, slow-query logging,
// and direct reflection-cached scanning.
package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"strings"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/obs"
)

// Driver identifies a supported SQL backend.
type Driver string

const (
	Postgres Driver = "postgres"
	MySQL    Driver = "mysql"
	SQLite   Driver = "sqlite"
)

func (d Driver) driverName() (string, error) {
	switch d {
	case Postgres:
		return "pgx", nil
	case MySQL:
		return "mysql", nil
	case SQLite:
		return "sqlite", nil
	default:
		return "", fmt.Errorf("db: unknown driver %q (want postgres|mysql|sqlite)", d)
	}
}

// ErrNoRow is returned by QueryOne / QueryScalar when a query yields zero rows.
var ErrNoRow = errors.New("db: no row")

// Result aliases sql.Result so domain DAOs never import database/sql just for Exec.
type Result = sql.Result

const (
	defaultMaxOpenConns = 16
	defaultMaxIdleConns = 4
	defaultConnMaxLife  = 30 * time.Minute
	defaultSlowQuery    = 200 * time.Millisecond
)

// Config configures the SQL connection pool.
type Config struct {
	Driver          Driver        `json:"driver" default:"postgres"`
	DSN             string        `json:"dsn" env:"DB_DSN"`
	MaxOpenConns    int           `json:"max_open_conns" default:"16"`
	MaxIdleConns    int           `json:"max_idle_conns" default:"4"`
	ConnMaxLifetime time.Duration `json:"conn_max_lifetime" default:"30m"`
	SlowQuery       time.Duration `json:"slow_query" default:"200ms"`
}

// DB wraps a *sql.DB pool with driver awareness and transaction helpers.
type DB struct {
	sql    *sql.DB
	driver Driver
	slow   time.Duration
}

// Open opens and pings a SQL pool configured by cfg.
func Open(ctx context.Context, cfg Config) (*DB, error) {
	if cfg.DSN == "" {
		return nil, errors.New("db: empty dsn")
	}
	drv, err := cfg.Driver.driverName()
	if err != nil {
		return nil, err
	}
	dsn := cfg.DSN
	if cfg.Driver == SQLite {
		dsn = withSQLitePragmas(dsn)
	}
	raw, err := sql.Open(drv, dsn)
	if err != nil {
		return nil, fmt.Errorf("db: open %s: %w", cfg.Driver, err)
	}

	maxOpen := cfg.MaxOpenConns
	if maxOpen <= 0 {
		maxOpen = defaultMaxOpenConns
	}
	maxIdle := cfg.MaxIdleConns
	if maxIdle <= 0 {
		maxIdle = defaultMaxIdleConns
	}
	if cfg.Driver == SQLite {
		// In-memory SQLite creates independent databases per pool connection,
		// and file SQLite supports only one writer; default/zero config uses 1.
		if strings.Contains(cfg.DSN, ":memory:") || cfg.MaxOpenConns <= 0 || cfg.MaxOpenConns == defaultMaxOpenConns {
			maxOpen = 1
			maxIdle = 1
		}
	}
	life := cfg.ConnMaxLifetime
	if life <= 0 {
		life = defaultConnMaxLife
	}
	slow := cfg.SlowQuery
	if slow <= 0 {
		slow = defaultSlowQuery
	}

	raw.SetMaxOpenConns(maxOpen)
	raw.SetMaxIdleConns(maxIdle)
	raw.SetConnMaxLifetime(life)

	if err := raw.PingContext(ctx); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("db: ping %s: %w", cfg.Driver, err)
	}

	return &DB{sql: raw, driver: cfg.Driver, slow: slow}, nil
}

func withSQLitePragmas(dsn string) string {
	query := ""
	if i := strings.IndexByte(dsn, '?'); i >= 0 {
		query = dsn[i+1:]
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return dsn
	}
	hasPragma := func(name string) bool {
		for _, pragma := range values["_pragma"] {
			if strings.HasPrefix(strings.ToLower(strings.TrimSpace(pragma)), name) {
				return true
			}
		}
		return false
	}
	var added []string
	if !hasPragma("foreign_keys") {
		added = append(added, "_pragma=foreign_keys(1)")
	}
	if !hasPragma("busy_timeout") {
		added = append(added, "_pragma=busy_timeout(5000)")
	}
	if len(added) == 0 {
		return dsn
	}
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	if strings.HasSuffix(dsn, "?") || strings.HasSuffix(dsn, "&") {
		sep = ""
	}
	return dsn + sep + strings.Join(added, "&")
}

// Driver returns the active backend driver.
func (d *DB) Driver() Driver { return d.driver }

// SQL exposes the underlying *sql.DB for specialized integration.
func (d *DB) SQL() *sql.DB { return d.sql }

// Ping verifies database connectivity.
func (d *DB) Ping(ctx context.Context) error { return d.sql.PingContext(ctx) }

// Close closes the underlying pool.
func (d *DB) Close() error { return d.sql.Close() }

func (d *DB) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return d.conn().exec(ctx, query, args...)
}

func (d *DB) QueryAll[T any](ctx context.Context, query string, args ...any) ([]T, error) {
	return queryAll[T](ctx, d.conn(), query, args...)
}

func (d *DB) QueryOne[T any](ctx context.Context, query string, args ...any) (*T, error) {
	return queryOne[T](ctx, d.conn(), query, args...)
}

func (d *DB) QueryScalar[T any](ctx context.Context, query string, args ...any) (T, error) {
	return queryScalar[T](ctx, d.conn(), query, args...)
}

// WithTx runs fn inside a transaction, committing on nil error or rolling back.
// If ctx already carries an active *Tx from this same *DB, WithTx automatically
// joins it via a savepoint instead of opening a second pool connection.
func (d *DB) WithTx(ctx context.Context, fn func(ctx context.Context, tx *Tx) error) error {
	if outer, ok := TxFrom(ctx); ok && outer.db == d {
		return outer.WithTx(ctx, fn)
	}
	tx := &Tx{db: d, driver: d.driver, slow: d.slow}
	return withTx(ctx, tx, func() (txHandle, error) {
		raw, err := d.sql.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		return poolTx{raw}, nil
	}, false, fn)
}

// Tx represents an active transaction or nested savepoint.
type Tx struct {
	tx     txHandle
	db     *DB
	driver Driver
	slow   time.Duration
}

// WithTx nests a savepoint on the same underlying connection.
func (t *Tx) WithTx(ctx context.Context, fn func(ctx context.Context, tx *Tx) error) error {
	return withTx(ctx, t, func() (txHandle, error) {
		return beginSavepoint(ctx, t.tx)
	}, true, fn)
}

func (t *Tx) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return t.conn().exec(ctx, query, args...)
}

func (t *Tx) QueryAll[T any](ctx context.Context, query string, args ...any) ([]T, error) {
	return queryAll[T](ctx, t.conn(), query, args...)
}

func (t *Tx) QueryOne[T any](ctx context.Context, query string, args ...any) (*T, error) {
	return queryOne[T](ctx, t.conn(), query, args...)
}

func (t *Tx) QueryScalar[T any](ctx context.Context, query string, args ...any) (T, error) {
	return queryScalar[T](ctx, t.conn(), query, args...)
}

type executor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type conn struct {
	ex     executor
	driver Driver
	slow   time.Duration
}

// Querier is the sealed interface implemented by *DB and *Tx.
type Querier interface {
	conn() conn
}

func (d *DB) conn() conn { return conn{ex: d.sql, driver: d.driver, slow: d.slow} }
func (t *Tx) conn() conn { return conn{ex: t.tx, driver: t.driver, slow: t.slow} }

// Exec executes a statement on either *DB or *Tx.
func Exec(ctx context.Context, q Querier, query string, args ...any) (sql.Result, error) {
	return q.conn().exec(ctx, query, args...)
}

// QueryAll scans all result rows into []T on either *DB or *Tx.
func QueryAll[T any](ctx context.Context, q Querier, query string, args ...any) ([]T, error) {
	return queryAll[T](ctx, q.conn(), query, args...)
}

// QueryOne scans one result row into *T on either *DB or *Tx, returning ErrNoRow if absent.
func QueryOne[T any](ctx context.Context, q Querier, query string, args ...any) (*T, error) {
	return queryOne[T](ctx, q.conn(), query, args...)
}

// QueryScalar scans one scalar value from the first column of the first row.
func QueryScalar[T any](ctx context.Context, q Querier, query string, args ...any) (T, error) {
	return queryScalar[T](ctx, q.conn(), query, args...)
}

func (c conn) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	start := time.Now()
	res, err := c.ex.ExecContext(ctx, rebind(c.driver, query), args...)
	logSlow(ctx, "exec", start, c.slow, query, err)
	return res, wrapErr(err)
}

func queryAll[T any](ctx context.Context, c conn, query string, args ...any) ([]T, error) {
	start := time.Now()
	rows, err := c.ex.QueryContext(ctx, rebind(c.driver, query), args...)
	if err != nil {
		logSlow(ctx, "query", start, c.slow, query, err)
		return nil, wrapErr(err)
	}
	defer func() { _ = rows.Close() }()
	out, err := scanAll[T](rows)
	logSlow(ctx, "query", start, c.slow, query, err)
	return out, wrapErr(err)
}

func queryOne[T any](ctx context.Context, c conn, query string, args ...any) (*T, error) {
	start := time.Now()
	rows, err := c.ex.QueryContext(ctx, rebind(c.driver, query), args...)
	if err != nil {
		logSlow(ctx, "query_one", start, c.slow, query, err)
		return nil, wrapErr(err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			logSlow(ctx, "query_one", start, c.slow, query, err)
			return nil, wrapErr(err)
		}
		logSlow(ctx, "query_one", start, c.slow, query, nil)
		return nil, ErrNoRow
	}
	out, err := scanOne[T](rows)
	if err == nil {
		err = rows.Err()
	}
	logSlow(ctx, "query_one", start, c.slow, query, err)
	if err != nil {
		return nil, wrapErr(err)
	}
	return out, nil
}

func queryScalar[T any](ctx context.Context, c conn, query string, args ...any) (T, error) {
	var zero T
	start := time.Now()
	rows, err := c.ex.QueryContext(ctx, rebind(c.driver, query), args...)
	if err != nil {
		logSlow(ctx, "query_scalar", start, c.slow, query, err)
		return zero, wrapErr(err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			logSlow(ctx, "query_scalar", start, c.slow, query, err)
			return zero, wrapErr(err)
		}
		logSlow(ctx, "query_scalar", start, c.slow, query, nil)
		return zero, ErrNoRow
	}
	var val T
	if err := scanDirect(rows, &val, reflect.TypeFor[T]()); err != nil {
		logSlow(ctx, "query_scalar", start, c.slow, query, err)
		return zero, wrapErr(err)
	}
	if err := rows.Err(); err != nil {
		logSlow(ctx, "query_scalar", start, c.slow, query, err)
		return zero, wrapErr(err)
	}
	logSlow(ctx, "query_scalar", start, c.slow, query, nil)
	return val, nil
}

func logSlow(ctx context.Context, op string, start time.Time, slow time.Duration, query string, err error) {
	d := time.Since(start)
	if slow <= 0 || d < slow {
		return
	}
	obs.Warn(ctx, "slow query", "op", op, "duration_ms", d.Milliseconds(), "query", truncate(query, 200), "err", err)
}

func wrapErr(err error) error {
	if err == nil || errors.Is(err, ErrNoRow) || errors.Is(err, sql.ErrNoRows) {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNoRow
		}
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errs.Wrap(errs.KindUnavailable, 50300, err, "database unavailable")
	}
	if code := driverCode(err); code != "" {
		return errs.Wrap(errs.KindConflict, 40900, err, "duplicate entry")
	}
	var e *errs.Error
	if errors.As(err, &e) {
		return err
	}
	return errs.InternalWrap(50000, err, "database error")
}

func driverCode(err error) string {
	var sqlState interface{ SQLState() string }
	if errors.As(err, &sqlState) && sqlState.SQLState() == "23505" {
		return "23505"
	}
	var codeErr interface{ Code() int }
	if errors.As(err, &codeErr) {
		switch codeErr.Code() {
		case 2067:
			return "2067"
		case 1555:
			return "1555"
		}
	}
	var me *mysql.MySQLError
	if errors.As(err, &me) && me.Number == 1062 {
		return "1062"
	}
	return ""
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
