# clock — 从上下文取时间

`pkg/core/clock` 是服务里唯一的"现在"来源：需要时间的代码读 `clock.Now(ctx)`，没有挂时钟时就是
`time.Now()`；测试挂一个 `Fake`，用手推进时间，而不是 `time.Sleep`。

## 运行

```sh
go run ./examples/clock
curl -s localhost:8086/api/v1/session   # started_at / expired / now
go test ./examples/clock
```

## 用法

```go
func (s *Session) Expired(ctx context.Context) bool {
	return clock.Now(ctx).After(s.StartedAt.Add(s.TTL))
}

// 测试：24 小时的过期判断，在微秒内跑完
fake := clock.NewFake(start)
ctx := clock.WithFake(context.Background(), fake)
fake.Advance(25 * time.Hour)   // Travel 同义
```

| 方法 | 作用 |
|---|---|
| `clock.Now(ctx)` | 取时间；无时钟时回落 `time.Now()` |
| `clock.With(ctx, c)` / `clock.From(ctx)` | 挂载 / 读取任意 `Clock` 实现 |
| `clock.NewFake(t)` | 冻结在 `t` 的假时钟 |
| `fake.Advance(d)` / `Travel(d)` / `Set(t)` | 手动推进 / 跳到某刻 |
| `fake.Freeze()` / `Unfreeze()` | 停止 / 恢复真实流逝（从当前假时刻起算） |

`Fake` 默认冻结。轮询型后台组件（worker、队列）请给它一个"跑一轮"的方法供测试直接调用——
冻结的时钟不会触发 `time.After`。

## 注意事项

- 只在做**判断**的地方用 `clock.Now(ctx)`；计时器、超时仍用 `context.WithTimeout`。
  Fake 不替换计时器，测试里想绕过真实等待，用注入的 `Now` 函数（见 queue、workflow 示例）。
- ctx 没带时钟时不会失败，也不会缓存：库代码可以安全地在裸 ctx 上调用。
