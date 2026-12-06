# event — 事件与监听器

`pkg/core/event` 让"下单成功后要做的事"从 handler 里消失。handler 只 dispatch 一个事件；
收据、统计、审计是各自的监听器，handler 不 import 它们。

## 运行

```sh
go run ./examples/event
curl -X POST localhost:8089/api/v1/orders -d '{"id":1,"total":99,"buyer":"alice"}'
curl localhost:8089/api/v1/stats    # receipts 稍后才 +1：异步监听器在后台跑
go test ./examples/event
```

## 用法

| 写法 | 何时执行 | 错误去哪 |
|---|---|---|
| `bus.On(listener)` | Dispatch 内，按订阅顺序 | 返回给 Dispatch，停止后续监听器 |
| `bus.On(listener, event.Async())` | 后台（`task.MainDrainer`） | 记日志 |
| `bus.On(func(ctx, Auditable) …)` | 事件实现了该接口时 | 同上 |

- 顺序：同步监听器先于异步的发起顺序无关——同步的都在 Dispatch 里跑完，异步的只有被调度。
- 事务：在 `db.WithTx` 里 Dispatch，监听器在 **COMMIT 之后**才跑；回滚则丢弃。
- 监听器 panic 被接住、转成 error，进程不挂。
- `Default` 是进程级总线；多个域各有一条拓扑时用 `event.New()` 作值传给领域。

## 文件

- `main.go` — 订单服务：同步统计、异步收据、按接口审计。
- `main_test.go` — 同步/异步语义、错误传播、接口匹配。
