// Command database demonstrates pkg/core/db against all three supported
// drivers (postgres / mysql / sqlite) with one portable SQL dialect:
//
//   - CRUD with RowsAffected: INSERT / SELECT / UPDATE / DELETE
//   - common scans: struct, map[string]any, single scalar, and one-column list
//     via db tags (unknown columns ignored, NULL -> nil pointer,
//     RFC3339 string -> time.Time)
//   - WithTx: commit on nil, rollback on error, and nested savepoints
//   - a DAO written against db.Querier, so the same methods run against the
//     pool and inside a transaction
//
// It runs with zero external dependencies by default (a throwaway pure-Go
// SQLite database):
//
//	go run ./examples/database
//
// Against a real server:
//
//	go run ./examples/database -driver postgres \
//	  -dsn 'postgres://matex:matex@localhost:5432/matex?sslmode=disable'
//	go run ./examples/database -driver mysql \
//	  -dsn 'matex:matex@tcp(localhost:3306)/matex?parseTime=true'
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/smallnest/matex/pkg/core/db"
)

// schema is deliberately portable: VARCHAR(n) instead of TEXT for the
// primary key (MySQL cannot index a bare TEXT key), no AUTO_INCREMENT /
// SERIAL / IDENTITY, and timestamps as VARCHAR filled from Go.
const schema = `CREATE TABLE IF NOT EXISTS articles (
	slug       VARCHAR(64)  NOT NULL PRIMARY KEY,
	title      VARCHAR(255) NOT NULL,
	views      INTEGER      NOT NULL DEFAULT 0,
	published  BOOLEAN      NOT NULL DEFAULT FALSE,
	note       VARCHAR(255) NULL,
	updated_at VARCHAR(64)  NOT NULL
)`

// Article is a scanned row. `db` tags match column names; a column with
// no matching field is ignored, so `SELECT *` keeps working as the table
// grows.
type Article struct {
	Slug      string    `db:"slug"       json:"slug"`
	Title     string    `db:"title"      json:"title"`
	Views     int64     `db:"views"      json:"views"`
	Published bool      `db:"published"  json:"published"`
	Note      *string   `db:"note"       json:"note"` // NULL -> nil
	UpdatedAt time.Time `db:"updated_at" json:"updated_at"`
}

// articleDAO is written against db.Querier rather than *db.DB, which is what
// lets the same methods serve the pool and a transaction. An interface method
// cannot carry type parameters, so a QueryOne[T] *method* cannot live on an
// interface — the package-level helpers plus Querier are how a DAO stays
// generic *and* transaction-aware.
type articleDAO struct{}

func (articleDAO) insert(ctx context.Context, q db.Querier, a Article, now string) error {
	_, err := db.Exec(ctx, q, `INSERT INTO articles (slug, title, views, published, note, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)`, a.Slug, a.Title, a.Views, a.Published, a.Note, now)
	return err
}

func (articleDAO) bySlug(ctx context.Context, q db.Querier, slug string) (*Article, error) {
	return db.QueryOne[Article](ctx, q, `SELECT * FROM articles WHERE slug = ?`, slug)
}

func (articleDAO) updateViews(ctx context.Context, q db.Querier, slug string, delta int64, published bool) (int64, error) {
	res, err := db.Exec(ctx, q,
		`UPDATE articles SET views = views + ?, published = ? WHERE slug = ?`, delta, published, slug)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (articleDAO) delete(ctx context.Context, q db.Querier, slug string) (int64, error) {
	res, err := db.Exec(ctx, q, `DELETE FROM articles WHERE slug = ?`, slug)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (articleDAO) count(ctx context.Context, q db.Querier) (int64, error) {
	return db.QueryScalar[int64](ctx, q, `SELECT COUNT(*) FROM articles`)
}

// result is what run observed, so tests can assert on values instead of
// parsing the printed output.
type result struct {
	InitialCount   int64
	UpdateAffected int64
	First          Article
	MapOne         map[string]any
	TitleScalar    string
	SlugColumn     []string
	DeleteAffected int64
	DeleteAgain    int64
	AfterDelete    int64
	AfterCommit    int64
	AfterRollback  int64
	SavepointKept  bool
	SavepointDrop  bool
	AfterSavepoint int64
	AfterDAO       int64
	All            []Article
	MapAll         []map[string]any
}

func main() {
	driver := flag.String("driver", "sqlite", "postgres | mysql | sqlite")
	dsn := flag.String("dsn", "", "DSN (default: a throwaway SQLite file)")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dsnVal, cleanup := resolveDSN(*driver, *dsn)
	defer cleanup()

	d, err := db.Open(ctx, db.Config{Driver: db.Driver(*driver), DSN: dsnVal})
	if err != nil {
		fatal(err)
	}
	defer func() { _ = d.Close() }()

	fmt.Printf("driver = %s\n\n", d.Driver())
	if _, err := run(ctx, d, os.Stdout); err != nil {
		fatal(err)
	}
}

// run executes the demo and writes a human-readable trace to out.
func run(ctx context.Context, d *db.DB, out io.Writer) (result, error) {
	var res result
	line := func(label, format string, a ...any) {
		_, _ = fmt.Fprintf(out, "%-12s "+format+"\n", append([]any{label}, a...)...)
	}

	// 1. DDL
	if _, err := d.Exec(ctx, schema); err != nil {
		return res, fmt.Errorf("create table: %w", err)
	}
	line("schema", "OK (driver=%s)", d.Driver())

	// 2. Create. Timestamps are formatted in Go, never now()/CURRENT_TIMESTAMP.
	now := time.Now().UTC().Format(time.RFC3339)
	const insert = `INSERT INTO articles (slug, title, views, published, note, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)`
	if _, err := d.Exec(ctx, insert, "hello-matex", "Hello matex", 0, false, nil, now); err != nil {
		return res, fmt.Errorf("insert hello-matex: %w", err)
	}
	if _, err := d.Exec(ctx, insert, "second", "Second article", 2, true, "featured", now); err != nil {
		return res, fmt.Errorf("insert second: %w", err)
	}
	line("insert", "2 rows")

	// 3. Single field/scalar: count and one column from one row.
	var err error
	if res.InitialCount, err = d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM articles`); err != nil {
		return res, fmt.Errorf("count: %w", err)
	}
	line("scalar", "count=%d", res.InitialCount)

	// 4. Update a single logical row and check RowsAffected.
	dao := articleDAO{}
	if res.UpdateAffected, err = dao.updateViews(ctx, d, "hello-matex", 1, true); err != nil {
		return res, fmt.Errorf("update: %w", err)
	}
	line("update", "affected=%d (hello-matex views=1, published=true)", res.UpdateAffected)

	// 5. QueryOne into a struct and into a dynamic map.
	a, err := d.QueryOne[Article](ctx, `SELECT * FROM articles WHERE slug = ?`, "hello-matex")
	if err != nil {
		return res, fmt.Errorf("query one struct: %w", err)
	}
	res.First = *a
	note := "NULL"
	if a.Note != nil {
		note = *a.Note
	}
	line("query one", "slug=%s title=%q views=%d published=%t note=%s updated_at=%s",
		a.Slug, a.Title, a.Views, a.Published, note, a.UpdatedAt.Format(time.RFC3339))

	rowMap, err := d.QueryOne[map[string]any](ctx,
		`SELECT slug, title, views, note FROM articles WHERE slug = ?`, "hello-matex")
	if err != nil {
		return res, fmt.Errorf("query one map: %w", err)
	}
	res.MapOne = *rowMap
	line("query map", "slug=%s title=%s views=%s note=%s",
		displayValue((*rowMap)["slug"]), displayValue((*rowMap)["title"]),
		displayValue((*rowMap)["views"]), displayValue((*rowMap)["note"]))

	if res.TitleScalar, err = d.QueryScalar[string](ctx,
		`SELECT title FROM articles WHERE slug = ?`, "hello-matex"); err != nil {
		return res, fmt.Errorf("query scalar title: %w", err)
	}
	line("scalar field", "title=%q", res.TitleScalar)

	if res.SlugColumn, err = d.QueryAll[string](ctx,
		`SELECT slug FROM articles ORDER BY slug`); err != nil {
		return res, fmt.Errorf("query slug column: %w", err)
	}
	line("string column", "slugs=%s", strings.Join(res.SlugColumn, ","))

	// 6. Miss -> db.ErrNoRow.
	if _, err := d.QueryOne[Article](ctx, `SELECT * FROM articles WHERE slug = ?`, "nope"); !errors.Is(err, db.ErrNoRow) {
		return res, fmt.Errorf("want db.ErrNoRow, got %w", err)
	}
	line("no row", "errors.Is(err, db.ErrNoRow) = true")

	// 7. Delete and check RowsAffected (1 then 0 for the already-gone row).
	if _, err := d.Exec(ctx, insert, "trash", "Delete me", 0, false, nil, now); err != nil {
		return res, fmt.Errorf("insert trash: %w", err)
	}
	if res.DeleteAffected, err = dao.delete(ctx, d, "trash"); err != nil {
		return res, fmt.Errorf("delete trash: %w", err)
	}
	if res.DeleteAgain, err = dao.delete(ctx, d, "trash"); err != nil {
		return res, fmt.Errorf("delete trash again: %w", err)
	}
	if res.AfterDelete, err = dao.count(ctx, d); err != nil {
		return res, fmt.Errorf("count after delete: %w", err)
	}
	line("delete", "affected=%d then %d; count=%d",
		res.DeleteAffected, res.DeleteAgain, res.AfterDelete)

	// 8. WithTx: commits when fn returns nil.
	if err := d.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		for _, slug := range []string{"tx-a", "tx-b"} {
			if _, err := tx.Exec(ctx, insert, slug, "in tx: "+slug, 0, true, nil, now); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return res, fmt.Errorf("tx commit: %w", err)
	}
	if res.AfterCommit, err = d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM articles`); err != nil {
		return res, err
	}
	line("tx commit", "count=%d", res.AfterCommit)

	// 9. WithTx: an error means rollback — the row must not survive.
	sentinel := errors.New("business check failed")
	err = d.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		if _, err := tx.Exec(ctx, insert, "tx-c", "should not persist", 0, false, nil, now); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		return res, fmt.Errorf("want sentinel error, got %w", err)
	}
	if res.AfterRollback, err = d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM articles`); err != nil {
		return res, err
	}
	line("tx rollback", "count=%d (unchanged)", res.AfterRollback)

	// 10. Nested WithTx: the inner transaction becomes a savepoint. Its
	// rollback drops only sp-drop; the outer transaction keeps both rows.
	err = d.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		if _, err := tx.Exec(ctx, insert, "sp-keep", "outer keeps this", 0, true, nil, now); err != nil {
			return err
		}
		innerErr := d.WithTx(ctx, func(ctx context.Context, inner *db.Tx) error {
			if _, err := inner.Exec(ctx, insert, "sp-drop", "inner rolls this back", 0, false, nil, now); err != nil {
				return err
			}
			return sentinel
		})
		if !errors.Is(innerErr, sentinel) {
			return fmt.Errorf("nested savepoint: %w", innerErr)
		}
		_, err := tx.Exec(ctx, insert, "sp-keep-2", "outer also keeps this", 0, true, nil, now)
		return err
	})
	if err != nil {
		return res, fmt.Errorf("tx savepoint: %w", err)
	}
	kept, err := d.QueryOne[Article](ctx, `SELECT * FROM articles WHERE slug = ?`, "sp-keep")
	if err != nil {
		return res, fmt.Errorf("query kept savepoint row: %w", err)
	}
	res.SavepointKept = kept.Slug == "sp-keep"
	if _, err := d.QueryOne[Article](ctx, `SELECT * FROM articles WHERE slug = ?`, "sp-drop"); errors.Is(err, db.ErrNoRow) {
		res.SavepointDrop = true
	} else {
		return res, fmt.Errorf("savepoint row sp-drop was not rolled back: %w", err)
	}
	if res.AfterSavepoint, err = d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM articles`); err != nil {
		return res, err
	}
	line("savepoint", "kept=%t dropped=%t count=%d",
		res.SavepointKept, res.SavepointDrop, res.AfterSavepoint)

	// 11. One DAO, two call sites: the same methods run inside a transaction
	// and against the pool. This is what db.Querier buys — without it every
	// DAO method would need a second, transaction-only twin.
	if err := d.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
		if err := dao.insert(ctx, tx, Article{Slug: "tx-d", Title: "written via the DAO", Published: true}, now); err != nil {
			return err
		}
		row, err := dao.bySlug(ctx, tx, "tx-d")
		if err != nil {
			return err
		}
		if row.Slug != "tx-d" {
			return fmt.Errorf("dao read back slug %q", row.Slug)
		}
		return nil
	}); err != nil {
		return res, fmt.Errorf("dao in tx: %w", err)
	}
	if res.AfterDAO, err = dao.count(ctx, d); err != nil {
		return res, err
	}
	line("dao + tx", "count=%d (same DAO methods, tx and pool)", res.AfterDAO)

	// 12. QueryAll into structs and maps.
	all, err := d.QueryAll[Article](ctx, `SELECT * FROM articles ORDER BY slug`)
	if err != nil {
		return res, fmt.Errorf("query all structs: %w", err)
	}
	res.All = all
	if len(all) > 0 {
		line("query all", "%d row(s), first=%s", len(all), all[0].Slug)
	} else {
		line("query all", "0 row(s)")
	}

	mapAll, err := d.QueryAll[map[string]any](ctx, `SELECT slug, title FROM articles ORDER BY slug`)
	if err != nil {
		return res, fmt.Errorf("query all maps: %w", err)
	}
	res.MapAll = mapAll
	firstSlug := ""
	if len(mapAll) > 0 {
		firstSlug = displayValue(mapAll[0]["slug"])
	}
	line("query maps", "%d row(s), first slug=%s", len(mapAll), firstSlug)

	return res, nil
}

func displayValue(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

// resolveDSN returns the DSN plus a cleanup func. Without -dsn it makes a
// throwaway SQLite database in a temp dir (so the example needs nothing).
func resolveDSN(driver, dsn string) (string, func()) {
	if dsn != "" {
		return dsn, func() {}
	}
	if driver != string(db.SQLite) {
		fmt.Fprintf(os.Stderr, "fatal: -dsn is required for driver %q\n", driver)
		os.Exit(2)
	}
	dir, err := os.MkdirTemp("", "matex-example-database-")
	if err != nil {
		fatal(err)
	}
	return "file:" + filepath.Join(dir, "example.db"), func() { _ = os.RemoveAll(dir) }
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "fatal:", err)
	os.Exit(1)
}
