# database — 数据库（PostgreSQL / MySQL / SQLite）

`pkg/core/db` 在 `database/sql` 上做薄封装：**SQL 还是 SQL**，一个方言跑三个驱动。

示例覆盖最常用的数据库场景：

- 增删改查：`INSERT` / `QueryOne` / `QueryAll` / `UPDATE` / `DELETE`，并检查 `RowsAffected`
- 结果形态：`struct`、`map[string]any`、单字段标量、单列列表
- 数据边界：`NULL` -> `nil` 指针、时间字符串 -> `time.Time`、多余列忽略
- 事务：提交、回滚、嵌套 savepoint，以及同一份 DAO 在连接池和事务里复用

## 运行

```sh
# 零外部依赖：临时 SQLite（纯 Go，无 cgo）
go run ./examples/database

# 真库（先 make dev）
go run ./examples/database -driver postgres -dsn 'postgres://matex:matex@localhost:5432/matex?sslmode=disable'
go run ./examples/database -driver mysql    -dsn 'matex:matex@tcp(localhost:3306)/matex?parseTime=true'

go test ./examples/database        # 用 dbtest（默认 SQLite，离线可跑）
```

## 关键点

### 三个驱动，一份 SQL

| driver | DSN 示例 |
|---|---|
| `postgres`（默认） | `postgres://user:pass@host:5432/db?sslmode=disable` |
| `mysql` | `user:pass@tcp(host:3306)/db?parseTime=true` |
| `sqlite` | `file:matex.db`（或 `:memory:`） |

**SQL 里一律写 `?`**：postgres 会由 `pkg/core/db` 自动改写成 `$1..$n`。
（postgres 的 JSON 操作符 `?` 要写成 `??`，或用 `jsonb_exists`。）

### 泛型扫描

```go
type Article struct {
	Slug      string    `db:"slug"`
	Views     int64     `db:"views"`
	Note      *string   `db:"note"`       // NULL → nil
	UpdatedAt time.Time `db:"updated_at"` // RFC3339 字符串 → time.Time
}

a, err := d.QueryOne[Article](ctx, `SELECT * FROM articles WHERE slug = ?`, slug)
list, err := d.QueryAll[Article](ctx, `SELECT * FROM articles ORDER BY slug`)
n, err := d.QueryScalar[int64](ctx, `SELECT COUNT(*) FROM articles`)

// 动态列 / 临时报表：列名做 map key，NULL 保持 nil
row, err := d.QueryOne[map[string]any](ctx, `SELECT slug, title, note FROM articles WHERE slug = ?`, slug)
rows, err := d.QueryAll[map[string]any](ctx, `SELECT slug, title FROM articles ORDER BY slug`)

// 单字段 / 单列列表
title, err := d.QueryScalar[string](ctx, `SELECT title FROM articles WHERE slug = ?`, slug)
slugs, err := d.QueryAll[string](ctx, `SELECT slug FROM articles ORDER BY slug`)
```

`db` tag 匹配列名（缺省用字段名，大小写不敏感）；**多余的列直接忽略**，
所以 `SELECT *` 在表加列后不会炸。`*T` 指针和 `sql.Null*` 都支持。
`map[string]any` 保留驱动返回的原始值：NULL 是 `nil`，MySQL 文本列可能是 `[]byte`。

### 增删改查与 RowsAffected

```go
_, err := d.Exec(ctx, `INSERT INTO articles (slug, title, updated_at) VALUES (?, ?, ?)`, slug, title, now)

res, err := d.Exec(ctx, `UPDATE articles SET views = views + 1 WHERE slug = ?`, slug)
affected, _ := res.RowsAffected() // 0 表示没有匹配行

res, err = d.Exec(ctx, `DELETE FROM articles WHERE slug = ?`, slug)
affected, _ = res.RowsAffected() // 重复删除得到 0，不需要再查一次
```

### 事务

```go
err := d.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
	if _, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance - ? WHERE id = ?`, amt, from); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance + ? WHERE id = ?`, amt, to); err != nil {
		return err
	}
	return nil // nil 提交；返回 error（或 panic）自动回滚
})
```

嵌套 `WithTx` 走 savepoint：内层返回 error 只撤销内层写入，外层可以继续提交。

```go
err := d.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
	_, _ = tx.Exec(ctx, `INSERT INTO articles (...) VALUES (...)`)
	innerErr := d.WithTx(ctx, func(ctx context.Context, inner *db.Tx) error {
		_, _ = inner.Exec(ctx, `INSERT INTO articles (...) VALUES (...)`)
		return errRejected // 只回滚这段 savepoint
	})
	if !errors.Is(innerErr, errRejected) {
		return innerErr
	}
	_, err := tx.Exec(ctx, `INSERT INTO articles (...) VALUES (...)`)
	return err // 外层提交
})
```

`*db.Tx` 和 `*db.DB` 有同一组方法（Exec / QueryAll / QueryOne / QueryScalar）。

### DAO 要能进事务：写 `db.Querier`

**DAO 方法收 `db.Querier` 而不是 `*db.DB`**，同一个方法就能在池和事务里跑：

```go
type articleDAO struct{}

func (articleDAO) bySlug(ctx context.Context, q db.Querier, slug string) (*Article, error) {
	return db.QueryOne[Article](ctx, q, `SELECT * FROM articles WHERE slug = ?`, slug)
}

// 池上调用
d, _ := db.From(env)
a, err := dao.bySlug(ctx, d, "hello-matex")

// 同一个方法，事务内调用：能读到本事务自己的写
err = d.WithTx(ctx, func(ctx context.Context, tx *db.Tx) error {
	_, err := dao.bySlug(ctx, tx, "hello-matex")
	return err
})
```

为什么要有 `Querier` 这个接口：**接口的方法不能带类型参数**（类型可以有泛型方法 ——
Go 1.27 起支持；接口不行，编译器直接报 `interface method must have no type parameters`）。
所以 `QueryOne[T]` 只能是**包级函数**（`db.QueryOne[T](ctx, q, …)`），而 `q` 的类型是
`Querier`。`*DB` 和 `*Tx` 都实现它。

接口是**密封的**（方法是未导出的），所以只有 `*DB` / `*Tx` 两种实现，业务代码不会长出
第三条访问驱动的路。

不要写 `bySlug` + `bySlugTx` 两个方法 —— 那正是 `Querier` 要消灭的重复。

### 可移植写法的几条硬规矩

- 主键用 `VARCHAR(n)`，别用 `TEXT`（MySQL 不能索引裸 TEXT 主键）。
- 别依赖 `AUTO_INCREMENT` / `SERIAL` / `IDENTITY`；ID 由应用生成（如 UUID/slug）。
- 时间戳用**字符串从 Go 写入**，不要 `now()` / `CURRENT_TIMESTAMP`。
- upsert 三方言不同（`ON CONFLICT` / `ON DUPLICATE KEY` / `INSERT OR REPLACE`）：
  想跨库就先 `UPDATE`，`RowsAffected()==0` 再 `INSERT`（见 `internal/domain/helloworld/dao.go`）。
- `RETURNING` 只有 postgres/sqlite 有；MySQL 用 `LastInsertId` 或再查一次。

### 迁移

```sh
make migrate DRIVER=sqlite DSN=file:matex.db          # 默认 postgres
go run ./cmd/migrate -driver mysql -dsn '...' -dir migrations
```

`migrations/*.sql` 按**文件名序**执行，已执行的记在 `schema_migrations` 表里；
**追加新文件，不要改老文件**。
