# task — 并发任务与后台工作

`pkg/core/task` 把 handler 里"几个互不依赖的查询"变成一次并发：响应只等最慢的那个，
而不是它们的和；每段工作拿到的是**调用方的 ctx**（trace、deadline、取消都在），
panic 也会被接住变成 error，而不是一个裸 `go` 语句把进程带走。

## 运行

```sh
go run ./examples/task
time curl -s localhost:8087/api/v1/dashboard               # ~80ms：三个查询并发
time curl -s localhost:8087/api/v1/dashboard/sequential    # ~240ms：依次执行
curl -s -X POST "localhost:8087/api/v1/login?user=alice"   # 审计慢，响应不等它
go test ./examples/task
```

## 用法

| 函数 | 场景 |
|---|---|
| `task.Run(ctx, fns...)` | 并发跑全部，等全部结束；第一个错误取消其余并返回 |
| `task.Both(ctx, f1, f2)` | 两个有返回值的调用 |
| `task.First(ctx, fns...)` | 竞速：返回最先成功的结果，取消其余（双写读、多副本读） |
| `task.Timeout(ctx, d, fn)` | 给一段工作限时，超时返回 `context.DeadlineExceeded` |
| `task.Go(ctx, fn)` → `Task.Wait()` | 先启动、稍后收集 |
| `task.Group` / `Map` / `Each` | 动态数量 + 并发上限 |
| `task.Sleep(ctx, d)` | 可被取消的等待 |
| `task.Background(ctx, fn)` | 请求不等的工作；服务退出时由 verticle 排空 |

## 约定

- 每个函数只写**自己的**变量；`Run` 返回后结果可直接读，无需加锁。
- 有 I/O 的函数必须尊重 `ctx`（`QueryContext`、`http.NewRequestWithContext`），
  否则它无法被取消，`Run`/`Timeout` 只能等它自己结束。
- `Background` 只在内存里，不重试：进程崩溃就丢。必须可靠的工作用 queue（任务队列）
  或 event 的异步监听器也一样——它们最终都落到 `MainDrainer`，退出时最多等 10 秒。
- 在 `db.WithTx` 事务里调用 `Background`，工作会在**提交之后**才开始，回滚则丢弃。
