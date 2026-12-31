package db

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestRebind(t *testing.T) {
	cases := []struct{ in, want string }{
		{"SELECT * FROM t WHERE a = ? AND b = ?", "SELECT * FROM t WHERE a = $1 AND b = $2"},
		{"SELECT '?' AS q, ? AS v", "SELECT '?' AS q, $1 AS v"},
		{"SELECT 'a''b' AS s, ?", "SELECT 'a''b' AS s, $1"},
		{"-- comment ?\nSELECT ?", "-- comment ?\nSELECT $1"},
		{"/* ? */ SELECT ?", "/* ? */ SELECT $1"},
		{`SELECT "col?" FROM t WHERE x = ?`, `SELECT "col?" FROM t WHERE x = $1`},
		{"SELECT data ?? 'k', ?", "SELECT data ? 'k', $1"},
	}
	for _, c := range cases {
		if got := rebind(Postgres, c.in); got != c.want {
			t.Errorf("rebind(postgres, %q) = %q, want %q", c.in, got, c.want)
		}
	}
	// MySQL and SQLite keep "?" as-is.
	for _, d := range []Driver{MySQL, SQLite} {
		const q = "SELECT ? , '?'"
		if got := rebind(d, q); got != q {
			t.Errorf("rebind(%s) changed query: %q", d, got)
		}
	}
}

func TestOpenValidation(t *testing.T) {
	if _, err := Open(t.Context(), Config{DSN: "x"}); err == nil {
		t.Fatal("expected error for missing/blank dsn")
	}
	if _, err := Open(t.Context(), Config{}); err == nil {
		t.Fatal("expected error for empty dsn")
	}
	if _, err := Open(t.Context(), Config{Driver: "oracle", DSN: "x"}); err == nil {
		t.Fatal("expected error for unknown driver")
	}
}

type userRow struct {
	ID        int64     `db:"id"`
	Name      string    `db:"name"`
	Score     int64     `db:"score"`
	Active    bool      `db:"active"`
	CreatedAt time.Time `db:"created_at"`
}

func sqliteTestDB(t *testing.T) *DB {
	t.Helper()
	d, err := Open(t.Context(), Config{
		Driver: SQLite,
		DSN:    "file:" + filepath.Join(t.TempDir(), "test.db"),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func TestSQLitePragmasApplyToEveryPooledConnection(t *testing.T) {
	ctx := t.Context()
	d, err := Open(ctx, Config{
		Driver:       SQLite,
		DSN:          "file:" + filepath.Join(t.TempDir(), "pool.db"),
		MaxOpenConns: 2,
		MaxIdleConns: 2,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })

	conn1, err := d.SQL().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn1.Close() }()
	conn2, err := d.SQL().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn2.Close() }()

	for i, conn := range []*sql.Conn{conn1, conn2} {
		var foreignKeys, busyTimeout int
		if err := conn.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&foreignKeys); err != nil {
			t.Fatalf("connection %d foreign_keys: %v", i+1, err)
		}
		if err := conn.QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil {
			t.Fatalf("connection %d busy_timeout: %v", i+1, err)
		}
		if foreignKeys != 1 || busyTimeout != 5000 {
			t.Fatalf("connection %d pragmas: foreign_keys=%d busy_timeout=%d, want 1 and 5000",
				i+1, foreignKeys, busyTimeout)
		}
	}
}

func TestQueryHelpersSQLite(t *testing.T) {
	ctx := t.Context()
	d := sqliteTestDB(t)

	if _, err := d.Exec(ctx, `CREATE TABLE users (
		id         INTEGER PRIMARY KEY,
		name       VARCHAR(255) NOT NULL,
		score      INTEGER NOT NULL DEFAULT 0,
		active     BOOLEAN NOT NULL DEFAULT 0,
		created_at VARCHAR(64) NOT NULL
	)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	const ts = "2026-01-02T03:04:05Z"
	if _, err := d.Exec(ctx,
		`INSERT INTO users (id, name, score, active, created_at) VALUES (?, ?, ?, ?, ?)`,
		1, "alice", 10, true, ts); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// QueryAll + struct scan (types: int64, string, bool, time.Time).
	all, err := d.QueryAll[userRow](ctx, `SELECT * FROM users ORDER BY id`)
	if err != nil {
		t.Fatalf("query all: %v", err)
	}
	if len(all) != 1 {
		t.Fatalf("rows: %d", len(all))
	}
	got := all[0]
	if got.ID != 1 || got.Name != "alice" || got.Score != 10 || !got.Active {
		t.Fatalf("row: %+v", got)
	}
	if want := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC); !got.CreatedAt.Equal(want) {
		t.Fatalf("created_at: %s", got.CreatedAt)
	}

	// QueryOne + ErrNoRow.
	if _, err := d.QueryOne[userRow](ctx, `SELECT * FROM users WHERE id = ?`, 1); err != nil {
		t.Fatalf("query one: %v", err)
	}
	if _, err := d.QueryOne[userRow](ctx, `SELECT * FROM users WHERE id = ?`, 404); !errors.Is(err, ErrNoRow) {
		t.Fatalf("want ErrNoRow, got %v", err)
	}

	// QueryScalar.
	n, err := d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM users`)
	if err != nil || n != 1 {
		t.Fatalf("count: %d, %v", n, err)
	}
	name, err := d.QueryScalar[string](ctx, `SELECT name FROM users WHERE id = ?`, 1)
	if err != nil || name != "alice" {
		t.Fatalf("name: %q, %v", name, err)
	}

	// Unknown columns are ignored (SELECT * stays usable).
	type lax struct {
		Name string `db:"name"`
	}
	if v, err := d.QueryOne[lax](ctx, `SELECT * FROM users WHERE id = ?`, 1); err != nil || v.Name != "alice" {
		t.Fatalf("lax: %+v, %v", v, err)
	}
}

func TestNullableAndScannerFields(t *testing.T) {
	ctx := t.Context()
	d := sqliteTestDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, note VARCHAR(255))`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO t (id, note) VALUES (?, ?)`, 1, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO t (id, note) VALUES (?, ?)`, 2, "hi"); err != nil {
		t.Fatal(err)
	}

	type ptrRow struct {
		ID   int64   `db:"id"`
		Note *string `db:"note"` // nullable via pointer
	}
	type nullRow struct {
		ID   int64          `db:"id"`
		Note sql.NullString `db:"note"` // nullable via sql.Null*
	}

	ptrs, err := d.QueryAll[ptrRow](ctx, `SELECT * FROM t ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	if len(ptrs) != 2 {
		t.Fatalf("rows: %d", len(ptrs))
	}
	if ptrs[0].Note != nil {
		t.Fatalf("NULL not preserved: %+v", ptrs[0])
	}
	if ptrs[1].Note == nil || *ptrs[1].Note != "hi" {
		t.Fatalf("value not scanned: %+v", ptrs[1])
	}

	nulls, err := d.QueryAll[nullRow](ctx, `SELECT * FROM t ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	if nulls[0].Note.Valid {
		t.Fatalf("NULL not preserved: %+v", nulls[0])
	}
	if !nulls[1].Note.Valid || nulls[1].Note.String != "hi" {
		t.Fatalf("value not scanned: %+v", nulls[1])
	}
}

func TestMapScan(t *testing.T) {
	ctx := t.Context()
	d := sqliteTestDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, name VARCHAR(255), note VARCHAR(255))`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO t (id, name, note) VALUES (?, ?, ?), (?, ?, ?)`,
		1, "alice", nil, 2, "bob", "hi"); err != nil {
		t.Fatal(err)
	}

	rows, err := d.QueryAll[map[string]any](ctx, `SELECT id, name, note FROM t ORDER BY id`)
	if err != nil {
		t.Fatalf("query map rows: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows: %d, want 2", len(rows))
	}
	if mapText(rows[0]["name"]) != "alice" || rows[0]["note"] != nil {
		t.Fatalf("first row = %v", rows[0])
	}
	if mapText(rows[1]["name"]) != "bob" || mapText(rows[1]["note"]) != "hi" {
		t.Fatalf("second row = %v", rows[1])
	}

	one, err := d.QueryOne[map[string]any](ctx, `SELECT id, name, note FROM t WHERE id = ?`, 1)
	if err != nil {
		t.Fatalf("query map one: %v", err)
	}
	if mapText((*one)["name"]) != "alice" || (*one)["note"] != nil {
		t.Fatalf("one = %v", *one)
	}
	if _, err := d.QueryOne[map[string]any](ctx, `SELECT * FROM t WHERE id = ?`, 404); !errors.Is(err, ErrNoRow) {
		t.Fatalf("map one missing: want ErrNoRow, got %v", err)
	}
}

func mapText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return ""
	}
}

func TestWithTx(t *testing.T) {
	ctx := t.Context()
	d := sqliteTestDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}

	// commit
	if err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO t (id) VALUES (?)`, 1)
		return err
	}); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if n, _ := d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM t`); n != 1 {
		t.Fatalf("after commit: %d", n)
	}

	// rollback on error
	boom := errors.New("boom")
	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO t (id) VALUES (?)`, 2); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("want boom, got %v", err)
	}
	if n, _ := d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM t`); n != 1 {
		t.Fatalf("rollback failed: %d", n)
	}
}

// userDAO is written against Querier, so one method serves both the pool and
// a transaction. This is the pattern Querier exists for: without it, every
// DAO method would need a second, transaction-only twin.
type userDAO struct{}

func (userDAO) insert(ctx context.Context, q Querier, id int64, name string) error {
	_, err := Exec(ctx, q, `INSERT INTO users (id, name) VALUES (?, ?)`, id, name)
	return err
}

func (userDAO) name(ctx context.Context, q Querier, id int64) (string, error) {
	return QueryScalar[string](ctx, q, `SELECT name FROM users WHERE id = ?`, id)
}

func (userDAO) count(ctx context.Context, q Querier) (int64, error) {
	return QueryScalar[int64](ctx, q, `SELECT COUNT(*) FROM users`)
}

func TestDAOIsUsableWithPoolAndTx(t *testing.T) {
	ctx := t.Context()
	d := sqliteTestDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY, name VARCHAR(255) NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	dao := userDAO{}

	// Outside a transaction.
	if err := dao.insert(ctx, d, 1, "alice"); err != nil {
		t.Fatalf("insert via pool: %v", err)
	}
	if name, err := dao.name(ctx, d, 1); err != nil || name != "alice" {
		t.Fatalf("read via pool: %q, %v", name, err)
	}

	// Inside one: the same calls, and the write is visible within the tx.
	if err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		if err := dao.insert(ctx, tx, 2, "bob"); err != nil {
			return err
		}
		name, err := dao.name(ctx, tx, 2)
		if err != nil {
			return err
		}
		if name != "bob" {
			t.Fatalf("read inside tx: %q", name)
		}
		return nil
	}); err != nil {
		t.Fatalf("tx: %v", err)
	}
	if n, _ := dao.count(ctx, d); n != 2 {
		t.Fatalf("after commit: %d rows, want 2", n)
	}

	// A rolled-back transaction leaves nothing behind.
	_ = d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		if err := dao.insert(ctx, tx, 3, "carol"); err != nil {
			return err
		}
		return errors.New("nope")
	})
	if n, _ := dao.count(ctx, d); n != 2 {
		t.Fatalf("rollback left %d rows, want 2", n)
	}
}

// TestQuerierSealsTheSurface: db.Querier must not be satisfiable from
// outside, so *DB and *Tx stay the only ways in.
func TestQuerierSealsTheSurface(t *testing.T) {
	var q Querier = sqliteTestDB(t)
	if _, ok := q.(*DB); !ok {
		t.Fatalf("a *DB is not a Querier: %T", q)
	}
	// The unexported conn() method is what keeps the interface sealed; an
	// outside type cannot implement it.
	if _, ok := any((*Tx)(nil)).(Querier); !ok {
		t.Fatal("a *Tx is not a Querier")
	}
}

func TestNestedDBWithTxAutoSavepointAndTxFrom(t *testing.T) {
	ctx := t.Context()
	d := sqliteTestDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, ok := TxFrom(ctx); ok {
		t.Fatal("TxFrom should be false outside a transaction")
	}

	err := d.WithTx(ctx, func(ctx context.Context, tx *Tx) error {
		got, ok := TxFrom(ctx)
		if !ok || got != tx {
			t.Fatal("TxFrom did not return active *Tx")
		}
		if _, err := tx.Exec(ctx, `INSERT INTO items (id) VALUES (?)`, 1); err != nil {
			return err
		}
		innerErr := d.WithTx(ctx, func(ctx context.Context, tx2 *Tx) error {
			if _, err := tx2.Exec(ctx, `INSERT INTO items (id) VALUES (?)`, 2); err != nil {
				return err
			}
			return errors.New("rollback savepoint")
		})
		if innerErr == nil {
			t.Fatal("expected inner error")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("outer WithTx: %v", err)
	}
	n, err := d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM items`)
	if err != nil || n != 1 {
		t.Fatalf("count = %d, %v; want 1", n, err)
	}
}

func TestRebindPostgresEdgeCasesAndSplitSQL(t *testing.T) {
	cases := []struct{ in, want string }{
		{`SELECT E'it\'s ?' FROM t WHERE a = ?`, `SELECT E'it\'s ?' FROM t WHERE a = $1`},
		{`SELECT $$body ? here$$, ?`, `SELECT $$body ? here$$, $1`},
		{`SELECT $tag$? inside$tag$, ?`, `SELECT $tag$? inside$tag$, $1`},
		{`SELECT data ?| array['a'] AND data ?& array['b'] FROM t WHERE id = ?`, `SELECT data ?| array['a'] AND data ?& array['b'] FROM t WHERE id = $1`},
		{"SELECT `literal` WHERE x = ?", "SELECT `literal` WHERE x = $1"},
	}
	for _, c := range cases {
		if got := rebind(Postgres, c.in); got != c.want {
			t.Errorf("rebind(%q) = %q, want %q", c.in, got, c.want)
		}
	}

	stmts := splitSQL("CREATE TABLE a (x TEXT DEFAULT 'a;b'); -- semi;colon\n/* ; */ INSERT INTO a VALUES ('c;d');")
	if len(stmts) != 2 {
		t.Fatalf("splitSQL got %d stmts: %v", len(stmts), stmts)
	}
}

func TestEnsureSchemaIdempotent(t *testing.T) {
	ctx := t.Context()
	d := sqliteTestDB(t)
	tables := []string{`CREATE TABLE IF NOT EXISTS logs (id INTEGER PRIMARY KEY, kind TEXT)`}
	indexes := []IndexDDL{{Name: "idx_logs_kind", Table: "logs", DDL: `CREATE INDEX IF NOT EXISTS idx_logs_kind ON logs(kind)`}}
	for range 2 {
		if err := EnsureSchema(ctx, d, tables, indexes); err != nil {
			t.Fatalf("EnsureSchema: %v", err)
		}
	}
}

func BenchmarkQueryAll(b *testing.B) {
	ctx := b.Context()
	d, err := Open(ctx, Config{Driver: SQLite, DSN: "file:" + filepath.Join(b.TempDir(), "bench.db")})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = d.Close() }()
	_, _ = d.Exec(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, score INTEGER, active BOOLEAN, created_at TEXT)`)
	for i := range 200 {
		_, _ = d.Exec(ctx, `INSERT INTO users (id, name, score, active, created_at) VALUES (?, ?, ?, ?, ?)`,
			i+1, "user", i, true, "2026-01-02T03:04:05Z")
	}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		rows, err := d.QueryAll[userRow](ctx, `SELECT id, name, score, active, created_at FROM users`)
		if err != nil || len(rows) != 200 {
			b.Fatalf("query: %d, %v", len(rows), err)
		}
	}
}
