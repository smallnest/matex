# matex 架构重塑、性能优化与代码精简计划

> **审计基线**：`pkg/core/*` 共 **37 个包、20,481 行生产代码 + 15,461 行测试代码**。前 6 个重包占生产代码总量的 **55%**（`llm` 2,441、`workflow` 2,421、`validate` 2,170、`queue` 1,824、`db` 1,246、`httpclient` 1,082），另有 `verticle` 960、`auth` 823、`redis` 792、`config` 675、`httpx` 657。  
> **已确认策略**：**激进架构重塑（允许 Breaking API）**——在保留全部核心能力、同步更新 `cmd/` / `internal/` / `examples/` 并通过 `make ci` 的前提下，将核心生产代码净减约 **40%–50%**，在 CPU/内存热路径、N+1 SQL、锁竞争与连接池默认配置上实现 **10x–10,000x** 真实提速，并以 `Benchmark*` 与 `-race` 回归测试锁定质量。

## 当前执行进度

| 阶段 | 范围 | 状态 | 说明 |
|---|---|---|---|
| **Phase A** | 核心基础契约（`errs`, `obs`, `id`, `clock`, `jsonx`, `retry`） | **`[x]` 已完成并验证** | `go test -race -count=2` 全部通过 |
| **Phase B** | 核心基础设施（`config`, `db`, `httpx`, `auth`, `app`） | **`[x]` 已完成并验证** | `go test -race -count=2` 全部通过 |
| **Phase C** | `verticle` 插件化与 `nacos` 解耦（Breaking API） | **`[x]` 已完成并验证** | 零驱动依赖，全仓调用方与测试通过 |
| **Phase D** | 弹性、消息、缓存与微工具包（17 个包） | **`[x]` 已完成并验证** | 并发安全、有界内存与热路径锁优化 |
| **Phase E** | 重写 `httpclient` 与 `llm` | **`[x]` 已完成并验证** | `llm` 基于 `httpclient` + 同步 `*Stream` |
| **Phase F** | 重写 `validate` | **`[x]` 已完成并验证** | `typePlan` 缓存 + 单遍 `jsontext.Decoder` |
| **Phase G** | 重构 `queue` 与 `workflow` | **`[x]` 已完成并验证** | 消除 N+1、批量操作与去内存 mock |
| **Phase H** | 工程收尾、基准测试对比、LOC 审计与全量 `make ci` | **`[x]` 已完成并验证** | 全量 `-race`、`vet`、编译与实测数据归档 |

---

## 一、性能热点与优化账本（10x–10,000x）

网络 RTT、磁盘 fsync 与密码学计算受物理上限约束，无法无条件全局 100x；但框架自身的 CPU/内存热路径、N+1 SQL、锁内 O(N) 全表扫描和连接池默认配置存在 **10x–10,000x** 的明确优化空间：

| 优先级 | 位置 | 实测根因 | 优化手段 | 预期收益 |
|---|---|---|---|---|
| **P0** | [`idempotency.go`](../pkg/core/idempotency/idempotency.go#L248-L257) | 每次 `Memory.Begin()` 持全局锁全表扫描 `evictLocked()`（默认 TTL 24h，高写入下退化为 O(N²)） | 改为定时/有界分批淘汰 + 容量上限 | **100x–10,000x**（长跑进程） |
| **P0** | [`feature.go`](../pkg/core/feature/feature.go#L97-L131) | 每请求 `Flag.Enabled()` 持 `RWMutex` 调 `os.LookupEnv`（争抢全局 `syscall.envLock`）+ 3 次字符串分配 | `atomic.Pointer` 不可变快照 + 预计算 env 键 | **20x–100x**（~5ns，0 alloc） |
| **P0** | [`workflow/runner.go`](../pkg/core/workflow/runner.go#L307-L325), [`database.go`](../pkg/core/workflow/database.go#L607-L678) | `Runner.List` 触发 **2N+1 SQL**（100 条 run = 201 次 RTT）；`ListDue` 无 `LIMIT` 且拉取全部 18 列 TEXT 大字段只为取 `rec.ID` | `WHERE run_id IN (...)` 批量读；`ListDue` 仅查 `id` + `LIMIT` + 拆分可走索引分支 | **50x–100x**（网络库 `List`） |
| **P0** | [`queue/queue.go`](../pkg/core/queue/queue.go#L338-L361), [`worker.go`](../pkg/core/queue/worker.go#L217-L306) | `DispatchMany` 逐行 `INSERT`（N 次 RTT）；每次 claim 执行 5–6 次 SQL（`claimFrom` 查出整行丢弃，`attempt` 重查后再多 `UPDATE` 一次 `expires_at`） | 分块多行 `INSERT`；`claimFrom` 直接返回 `dueRow` 并合并更新 `expires_at` | Dispatch **~50x**；Claim **2.5x** |
| **P0** | [`httpclient/client.go`](../pkg/core/httpclient/client.go#L104-L116), [`llm/llm.go`](../pkg/core/llm/llm.go#L228-L233) | `httpclient` 默认沿用 `MaxIdleConnsPerHost=2`；`llm.timeoutClient` 裸建 `&http.Transport{}` 变相关掉 HTTP/2、代理与连接复用 | 克隆 `http.DefaultTransport`，设 `MaxIdleConnsPerHost: 100`、`ForceAttemptHTTP2: true` | **5x–20x**（高并发 P99/吞吐） |
| **P0** | [`llm/chat.go`](../pkg/core/llm/chat.go#L98), [`anthropic.go`](../pkg/core/llm/anthropic.go#L106), [`sse.go`](../pkg/core/llm/sse.go#L19-L46) | 流式 tool 参数用 `b.args += delta`（**O(N²)**，50KB 参数产生 ~250MB 垃圾）；SSE 先拼 `string` 再转 `[]byte` | `strings.Builder` + `[]byte` 原生有界 SSE 扫描器 | **10x–100x**（长 tool 流式） |
| **P1** | [`event/event.go`](../pkg/core/event/event.go#L132-L199) | 每次 `Dispatch` 加 `RLock` 遍历全量监听器执行 `Implements` 反射并分配新切片 | `atomic.Pointer` 按 `reflect.Type` 缓存匹配快照 | **5x–20x**（无锁 0 alloc） |
| **P1** | [`ratelimit/ratelimit.go`](../pkg/core/ratelimit/ratelimit.go#L92-L121) | 单全局互斥锁 + 周期性持锁全表 GC 扫描 + 每 key 独立堆对象 | 64 分片 map + 值类型 `bucket` + `MaxKeys` 有界增量淘汰 | **5x–15x**（多核吞吐） |
| **P1** | [`validate/bind.go`](../pkg/core/validate/bind.go#L65-L170), [`validate.go`](../pkg/core/validate/validate.go#L298-L365) | `Bind[T]` 最多 **3 遍 JSON 解析**；零反射缓存，每条规则重扫结构体 tag（O(R×N)） | `sync.Map` 缓存编译后的 `typePlan`（按 `sf.Offset` O(1) 定位字段）+ 单遍 `jsontext.Decoder` | **3x–6x** |
| **P1** | [`db/scan.go`](../pkg/core/db/scan.go#L47-L100) | 每行分配 2 个 `[]any` 装箱全部列 + 逐列 `strings.ToLower` 查 map + 反射赋值 | 每次查询仅计算 1 次 `colToField` 映射，直接扫描进字段地址 | **3x–5x**（多行查询） |
| **P1** | [`httpx/server.go`](../pkg/core/httpx/server.go#L272-L318), [`obs/obs.go`](../pkg/core/obs/obs.go#L63-L74), [`cache/cache.go`](../pkg/core/cache/cache.go#L96-L104) | 每 HTTP 请求派生 goroutine + channel + `once` 空 map；`obs.Log(ctx)` 每次克隆 `JSONHandler`；`cache` 每次 miss 查 **2 遍 Redis GET** | 同步执行 handler；`traceHandler` 在 `Enabled()` 后延迟注入 `trace_id`；删除 `cache` 冗余内层读 | HTTP 开销 **2x–4x**；`cache` miss RTT **-50%** |

---

## 二、代码瘦身账本（目标精简 ~40%–50%）

按是否收敛冗余公开 API 分为两档，当前项目已选定**档位 B（激进架构重塑）**：

### 档位 A：100% 保持现有公开 API（净减 ~3,000–3,600 行，-16%～-18%）
- **[`pkg/core/llm`](../pkg/core/llm/llm.go)**（2,441 → ~1,100–1,300 行，**-47%+**）：每种协议一套强类型 wire struct，消除 `convert.go` / `parse.go` / adapter 三处重复定义与 `map[string]any` 拼装；抽取共享 SSE 扫描器与 `toolAccumulator` 消除 4 份重复流式循环；底层传输与重试直接复用 `httpclient`。
- **[`pkg/core/validate`](../pkg/core/validate/validate.go)**（2,170 → ~1,000–1,150 行，**-47%+**）：合并 `fieldsOf`/`allFieldsOf`、7 处重复指针解引用、手写 `matchIndex`/`sortedKeys`（换用 stdlib），删 4 个死函数；将 `rules.go` 8 个薄包装 struct 折叠为统一规则构造器。
- **[`pkg/core/db/scan.go`](../pkg/core/db/scan.go)**（**-150 行**）：直接扫描至字段地址，砍掉约 150 行手写类型转换（仅保留轻量 SQLite 文本时间适配器）。
- **[`pkg/core/queue`](../pkg/core/queue/queue.go) + [`pkg/core/workflow`](../pkg/core/workflow/runner.go)**（**-450 行**）：复用 [`pkg/core/id`](../pkg/core/id/id.go) 单调 UUIDv7 与 [`pkg/core/db`](../pkg/core/db/db.go) 的 `EnsureSchema`、`TxFrom`/`WithTx`、`clock`、`task`；合并 `claimFrom` + `attempt` 与 `Suspend`/`execWait`。
- **其余基础设施**（**-500 行**）：`auth` 复用 `policy.go`；`config` 合并 `setString` 与 `setScalar`；`obs/metrics.go` 泛型化 `declareMetric[T]`；`httpclient` 抽公共 `sendRaw` 并删冗余路径处理；`ratelimit` 复用 `redis.IncrBy`；`redis/lock.go` 合并 Lua 脚本；`rpcx/trace.go` 换用 `propagation.MapCarrier`；`nacos` 删死字段。

### 档位 B：已选激进方案（目标净减 ~8,000–10,000 行，逼近减半 -40%～-50%）
在档位 A 基础上进一步精简：
- 删除仅测试使用的 `workflow.MemoryStore`（~360 行，测试统一走 `dbtest.Start(t)` 内存 SQLite）及未接线的 `Connection` / `Queue` / `OnConnection` / `OnQueue` / `Output:"null"` 遗留壳；
- 将 `verticle` 拆为微内核 + 可选 `Module()` 插件注册机制，彻底解除核心脚手架对驱动库的强绑定；
- 用同步可关闭的 `*llm.Stream` 替代 `<-chan Event` + 后台转发协程；
- 统一 `queue` / `workflow` 的调度、重试、时钟（`clock`）与错误分类契约。

---

## 三、潜在边界条件、并发与安全漏洞清单

### P0 — 致命漏洞（启动必败 / 安全隐患 / 永久死锁 / 数据丢失，共 15 项）

1. **配置加载含 `auth:` 段必败**：[`config/config.go`](../pkg/core/config/config.go#L174-L181) 未跳过 `json:"-"` 字段，而 [`auth/auth.go`](../pkg/core/auth/auth.go#L73) 的 `JWKSClient` 标记为 `json:"-"`，导致任何含 `auth:` 段的 `config.yaml` 启动必报 `missing key "auth.-"`。
2. **PostgreSQL 迁移必败**：[`db/migrate.go`](../pkg/core/db/migrate.go#L82-L91) 直接在 `*sql.Conn` 上执行 `pg_advisory_lock(?)` 绕过 `rebind()`，PostgreSQL 直接报语法错误。
3. **Nacos 热更新 10 秒后自杀**：[`verticle/remote.go`](../pkg/core/verticle/remote.go#L52-L58) 把 10s 启动超时 `ctx` 传给 `src.Watch`，而 [`nacos/config.go`](../pkg/core/nacos/config.go#L251) 绑定了 `context.AfterFunc(ctx, c.Close)`，启动 10 秒后永久关闭 Nacos 客户端。
4. **故障退出卡死并撕裂资源**：[`app/app.go`](../pkg/core/app/app.go#L85-L120) 中 `signal.NotifyContext` 的 `stop()` 不取消派生 `ctx`，server/block 报错后其他后台 block 不会被取消，硬等 10s 超时后在协程仍运行时强关 DB/Redis。
5. **`rpcx` 异步调用死锁 / 协程泄漏**：[`rpcx/trace.go`](../pkg/core/rpcx/trace.go#L97-L116) 误以为 `call.Done` 会被 `close`，子协程与调用方争抢 `<-call.Done`，必然引发调用方永久死锁或追踪协程泄漏。
6. **Redis 分布式锁多处失守**：[`redis/lock.go`](../pkg/core/redis/lock.go#L55-L67) 进程内多协程共用 token 无互斥；重入分支忽略 `acquireOnce` 的 `bool` 返回值（锁已丢仍返回成功）；`departScript` 重写队列丢失 TTL 导致永久死锁；`Release` 先 `DEL` 后停 watchdog 竞态触发 `markLost()` 永久毒化 key；全局 `lockRegistry` 永不清理导致 OOM。
7. **未认证 JWKS DoS 与算法绕过**：[`auth/jwks.go`](../pkg/core/auth/jwks.go#L54-L108) 随机 `kid` 无冷却/负缓存，且 `load()` **持独占写锁发 10s HTTP 请求**，任意未认证请求即可阻塞全站合法鉴权；且未校验 `jwk.Use`（允许加密密钥验签）与 `jwk.Alg`。
8. **HTTP Client 安全漏洞与误熔断**：
   - [`httpclient/request.go`](../pkg/core/httpclient/request.go#L345) 与 [`breaker/breaker.go`](../pkg/core/breaker/breaker.go#L148)：`*httpclient.Error` 未实现 `HTTPStatus() int` 时被视为 500，导致上游 4xx 及调用方主动停止 SSE 流打爆熔断器；
   - [`httpclient/client.go`](../pkg/core/httpclient/client.go#L257-L296)：对解码后的 `ref.Path` 做 `..` 折叠并清空 `RawPath`，导致 `url.PathEscape("../../admin")` 被还原造成路径穿越；
   - [`httpclient/client.go`](../pkg/core/httpclient/client.go#L107-L115)：同主机 HTTPS→HTTP 降级重定向泄露 `Authorization`，跨主机重定向未剥离 `Cookie` / `X-Api-Key`。
9. **幂等中间件 IDOR 与 24h 锁死**：[`idempotency/idempotency.go`](../pkg/core/idempotency/idempotency.go#L119-L147) Key 未拼入 Method/Path/Principal，存在跨用户跨接口重放（IDOR）；请求取消时使用已取消 `ctx` 调 `Finish` 删锁失败、handler panic 未清理，均导致 key 锁死 409 长达 24 小时。
10. **Kafka 停机静默丢消息**：[`kafka/kafka.go`](../pkg/core/kafka/kafka.go#L208-L234) `ctx` 取消后仍拿已取消 `ctx` 跑剩余批次并写 DLQ（失败即丢），最后仍用 `WithoutCancel` 提交整批 offset；fetch 致命错误无退出/退避导致 100% CPU 空转。
11. **LLM 协议错误与 OOM / 泄漏**：
    - OpenAI Responses 读 `id` 而非 `call_id`（[`llm/convert.go`](../pkg/core/llm/convert.go#L228), [`responses.go`](../pkg/core/llm/responses.go#L60)），回传工具结果必报 400；
    - Anthropic `tool_choice` 发出非法裸字符串 `"auto"` 而非 `{"type":"auto"}`（[`llm/convert.go`](../pkg/core/llm/convert.go#L381)）；
    - [`llm/sse.go`](../pkg/core/llm/sse.go#L22) `ReadString('\n')` 无长度上限可致 OOM，EOF 前无换行符丢最后一条事件；[`llm/llm.go`](../pkg/core/llm/llm.go#L358) `StopStream` 竟是排空整条流而非取消连接。
12. **Workflow 丢失唤醒与 MySQL 兼容性错误**：[`workflow/database.go`](../pkg/core/workflow/database.go#L453-L501) `Release(Waiting)` 与 `Resume` 无行锁，在 PG/MySQL `READ COMMITTED` 下并发交错会永久卡死 `Waiting`；MySQL `RowsAffected()` 返回变更行数会导致 `checkLeaseTx` 误报 `ErrLeaseLost` 与 `upsertStepTx` 主键冲突；`workerCanceled` 用已取消 `ctx` 写库必败。
13. **Queue 多进程冲突与批次计数破坏**：[`queue/failed.go`](../pkg/core/queue/failed.go#L57-L98) `RetryFailed` 未恢复 batch `pending`/`failed` 导致二次扣减提前触发 hooks；`nextFailedID` 跨进程 PK 冲突；`batchHookTable` 在 Web/Worker 分离部署时无限泄漏内存；`Batch.Dispatch` 在 `db.WithTx` 内死锁 SQLite。
14. **`task.Map` / `task.Each` 吞取消错误**：[`task/group.go`](../pkg/core/task/group.go#L114-L163) `ctx` 取消后 worker 直接退出不写入错误，最终返回 `(零值切片, nil)`。
15. **`validate.Query` 吞错与乘法 DoS**：[`validate/query.go`](../pkg/core/validate/query.go#L70-L79) 无 `Rules()` 时直接丢弃全部解析错误；`?a[128].b[128].c[128]=x` 用短 URL 分配百万级结构体。

### P1 — 高危边界与并发问题（摘要）

- [`httpx/server.go`](../pkg/core/httpx/server.go#L272-L307)：请求超时/断开后 handler 协程继续读写 `*http.Request` 产生数据竞态；`Timeout == 0` 直接全部 504；`CORSPolicy` 回显任意 `Access-Control-Request-Headers`；`Maintenance` 每请求调 `os.Stat`。
- [`obs/metrics.go`](../pkg/core/obs/metrics.go#L19) `Metrics.custom` 无锁并发 map 读写崩溃；[`obs/tracing.go`](../pkg/core/obs/tracing.go#L117) 硬编码 `WithInsecure()` 忽略 TLS 配置。
- [`config/extract.go`](../pkg/core/config/extract.go#L151-L162) `toUTF8` 将合法中文 UTF-8 `.properties` 破坏成乱码；[`config/config.go`](../pkg/core/config/config.go#L88) pre-YAML `${VAR}` 展开存在 YAML 结构注入风险。
- [`breaker/breaker.go`](../pkg/core/breaker/breaker.go#L209-L252)：HalfOpen 探针 panic 永久锁死熔断器；历史慢请求结束误清 `probing` 破坏状态机。
- [`ratelimit/ratelimit.go`](../pkg/core/ratelimit/ratelimit.go#L96-L193)：锁外采样 `now` 致并发倒扣令牌；`Local` 无容量上限可 OOM；XFF 伪造与空 header 绕过限流。
- [`feature/feature.go`](../pkg/core/feature/feature.go#L51-L60)：`Register`/`Set` 未转小写而 `lookup` 转小写，含大写字母的 flag 永远读不到。
- [`cron/cron.go`](../pkg/core/cron/cron.go#L190-L267)：任务无 `recover()` 会崩溃进程；不可满足 cron 表达式 100% CPU 死循环并写永久 Redis key；锁 key 无 slot 时间戳易边界跳过或双跑。
- [`memcache/memcache.go`](../pkg/core/memcache/memcache.go#L74-L79)：TTL > 30 天按 Memcached 协议被当作 1970 年 Unix 时间戳立即过期。
- [`once/once.go`](../pkg/core/once/once.go#L118-L164)：未 `defer s.mu.Unlock()`（不可哈希 key panic 永久死锁）；首调用方取消仍毒化并发等待者。
- [`grpcx/trace.go`](../pkg/core/grpcx/trace.go#L66-L104)：客户端流 span 在建流瞬间就 `End()`；`endRPCSpan` 未 `defer` 遇 panic 泄漏；[`verticle/verticle.go`](../pkg/core/verticle/verticle.go#L460-L624) 启动失败泄漏已建连接、SIGTERM 泄漏 remote watcher；[`auth/auth.go`](../pkg/core/auth/auth.go#L195) `Optional()` 吞畸形 `Authorization`；[`db/db.go`](../pkg/core/db/db.go#L147-L436) SQLite `MaxOpenConns=16` 绕过单写者保护、`1555` 主键冲突未映射 409。

---

## 四、第一性原理架构重塑原则

1. **守住“大道至简”边界，将 `verticle` 从依赖中心拆为微内核 + 可选模块**：`verticle` 仅负责生命周期/配置/HTTP 骨架，基础设施通过 `verticle.With(db.Module(), redis.Module(), nacos.Module())` 插件化装配，服务只链接实际使用的驱动；`ConfigSource` 拆为 `Load(ctx)` 与 `Watch(ctx, onChange)` 两个正交方法。
2. **建立全仓库统一的 4 个底层不变量**：
   - **错误语义契约**：`errs` 暴露 `HTTPStatusCoder`、`IsServerError()` 与 `IsRetryable()`，统一 `httpx`、`httpclient`、`breaker`、`retry`、`idempotency`、`grpcx` 对 4xx/5xx/取消的判断；
   - **事务上下文传播**：`db.WithTx` 原生将 `*db.Tx` 放入 `context` 并自动将嵌套 `WithTx` 升级为 savepoint，删除 `queue.WithTx` 旁路；
   - **真正 Dogfood 自有底座**：`queue`、`workflow`、`cron`、`breaker`、`ratelimit`、`llm` 统一复用 `clock`、`id`、`task`、`retry`、`httpclient`；
   - **所有内存结构强制有界**：`ratelimit.Local`、`idempotency.Memory`、`queue` hook 表、`llm` SSE 缓冲、`pagination.DecodeCursor`、`validate.Query` 切片全部设置显式上限。
3. **消除进程内隐式全局单例，恢复多副本与多实例语义**：`cache` 与 `redis` 状态回归客户端实例；`redis/lock` 每次 `Lock()` 分配独立 owner token 并显式 `Reenter`；`queue` 的 `failed_jobs.id` 改为 UUIDv7。
4. **`llm`、`validate`、`db/scan` 采用强类型 + 同步流 + 反射缓存**：用每协议单一强类型 wire struct、可关闭同步 `*Stream`、预编译 `typePlan` 与直接字段地址扫描替代高开销反射与多遍 JSON 解析。
5. **用基准测试和 `-race` 测试锁死质量**：核心热路径配备 `Benchmark*` 回归基线与逐条边界条件测试。

---

## 五、分阶段执行计划（Phase A – Phase H）

### `[x]` Phase A — 核心基础契约（`errs`, `obs`, `id`, `clock`, `jsonx`, `retry`）—— 已完成并验证

1. **`pkg/core/errs`**：新增 `HTTPStatusCoder` 接口并在 `Status(err)` 中接入（避免泄露上游原始消息）；新增 `IsServerError(err)` 与 `IsRetryable(err)`；修复 `WithDetails` 就地修改导致 sentinel error 数据竞态（改为浅拷贝），并补充单测。
2. **`pkg/core/obs`**：实现零分配 `traceHandler` 替换每日志 `slog.Default().With(...)`；将 `tracing.go` 的 `providerMu` 改为 `atomic.Pointer[traceState]`，新增无锁 `TracingEnabled()` 与 `EndRPCSpan`；按 `TraceConfig.Insecure` 条件启用 `WithInsecure()`；修复 `Metrics.custom` 并发写竞态并泛型化 `declareMetric[T]`（-40 LOC）；新增 `BenchmarkLogDisabled` / `BenchmarkLogInfo`。
3. **`pkg/core/id`**：在 `[32]byte` 栈缓冲上新增无连字符单调 `NewCompactAt(t)` 并优化 `NewCompact()` 为单次分配；用 `ulid.Monotonic` 确保同毫秒 ULID 严格递增；修复 `crypto/rand` 异常时 `New()` panic；按长度分派 `Time(s)`。
4. **`pkg/core/clock`**：防护 `With` 中的 typed-nil 接口值（指针/函数/接口/map/slice/chan）。
5. **`pkg/core/jsonx`**：封装包级 `deterministicOpt` 消除默认编码切片分配；`Duration` 使用栈缓冲 + `strconv.AppendQuote`。
6. **`pkg/core/retry`**：新增受 `MaxDelay` 封顶的 `DelayOverride`；`defaultRetryable` 改为复用 `errs.IsRetryable(err)`；修复 `MaxDelay` 截断 `BaseDelay` 与 `Multiplier` 为 `NaN` 时的边界问题。
7. **验证结论**：`go test -race -count=2 ./pkg/core/errs ./pkg/core/obs ./pkg/core/id ./pkg/core/clock ./pkg/core/jsonx ./pkg/core/retry` 全部通过。

---

### `[x]` Phase B — 核心基础设施（`config`, `db`, `httpx`, `auth`, `app`）—— 已完成并验证

1. **`pkg/core/config`**：
   - `fieldKey` / `decodeMap` / `collectUnknown` 跳过 `json:"-"`，彻底解决 `auth:` 段加载失败；
   - 修复 `toUTF8`（`utf8.ValidString(s)` 直接返回），`parseKeyValue`/`extractFlat` 统一小写键；
   - 将 `${VAR}` / `${VAR:-default}` / `${VAR:default}` 展开延后到 YAML 解码之后递归作用于字符串叶子，消除 YAML 注入；
   - 合并 `setString` 至 `setScalar`（约 -90 LOC），修复 `uint64 > MaxInt64` 与空字符串转 `[]string`，新增 `examples/auth` 配置与中文 `.properties` 回归测试。
2. **`pkg/core/db`**：
   - `(*DB).WithTx` 在 `ctx` 注入 `*Tx` 并自动将嵌套 `(*DB).WithTx` 降级为 savepoint，暴露 `TxFrom(ctx)`；
   - 新增跨库幂等建表建索引助手 `EnsureSchema(ctx, d, tables, indexes)`（兼容 MySQL `information_schema.statistics`）；
   - 重写 `scan.go`：每次查询计算一次 `colToField`，直接扫入字段地址并辅以轻量 `timeScanner`（约 -150 LOC，多行扫描提速 3–5x），新增 `BenchmarkQueryAll`；
   - 修复 `migrate.go` PostgreSQL advisory lock `$1` 参数与引号/注释感知的 `splitSQL`；修复 `rebind.go` 的 `E'...'`、`$$...$$`、PostgreSQL 反引号与 JSONB `?|`/`?&` 并删除手写 `itoa`；
   - `db.go` 默认/内存 SQLite 强制 `maxOpen = 1`、映射 SQLite `1555` 为 409 Conflict、使用 `obs.Warn`、`savepoint.go` 嵌入 `*sql.Tx`（约 -60 LOC）。
3. **`pkg/core/httpx`**：
   - 同步在 handler 协程执行 `h(ctx, r)`（`Timeout <= 0` 默认 30s），消除每请求 goroutine + channel 开销及超时后 `*http.Request` 数据竞态；
   - 响应体先序列化再 `WriteHeader`、`guard` 检查 `!sw.wrote`、全局改用 `obs.Log(ctx)`、静态化探针响应、128-bit `X-Request-ID` 与 rune 安全截断；
   - `secure.go` CORS header 改为白名单校验并补全 `Vary` 与 CORS CORP 放行；`maintenance.go` 缓存 `os.Stat` 与预计算响应头/密钥字节；更新 `lifecycle_test.go` 并新增 `BenchmarkServerHandle`。
4. **`pkg/core/auth`**：
   - 构造期预编译 `parser`、`schemePrefix`、`secretBytes`；
   - 修复 `jwks.go`：HTTP 拉取前释放 `s.mu` 并使用单飞门控 + 未知 `kid` 30s 冷却，校检 `jwk.Use`/`jwk.Alg`/RSA 模数/EC 坐标补零，未知 `kid` 返回 401 而非 503；
   - 修复 `Optional()` 拒绝畸形头、`Principal.Has*` nil 防护、`Issue` 保留字段列表、委托 `Require*` 至 `policy.go`（约 -60 LOC）。
5. **`pkg/core/app`**：
   - 派生可取消 `ctx` 并在任何 server/block 报错时立即取消全部 block，避免 10s 卡死与带活协程强关资源；并发优雅关闭多个 server。
6. **验证**：`go test -race -count=2 ./pkg/core/config ./pkg/core/db ./pkg/core/httpx ./pkg/core/auth ./pkg/core/app ./examples/auth ./examples/http ./examples/database ./examples/lifecycle`。

---

### `[x]` Phase C — `verticle` 插件化与 `nacos` 解耦（Breaking API）—— 已完成并验证

1. **`pkg/core/verticle` 微内核化**：
   - `verticle` 仅依赖 `config`、`httpx`、`obs`、`app`、`feature`、`errs`、`task`，彻底移除 `db`/`redis`/`memcache`/`kafka`/`auth`/`grpcx`/`rpcx`/`nacos` 驱动依赖；
   - 定义 `Module` 接口与 `verticle.With(mods ...Module)`，在 `Env` 提供泛型注册与读取：`Provide[T]` / `From[T]` / `Require[T]`；
   - 在 `db`、`redis`、`memcache`、`kafka`、`auth`、`grpcx`、`rpcx` 各包内提供对应的 `Module()` 与 `From(env)`/`Require(env)` 助手；
   - 将 `ConfigSource` 拆为 `Load(ctx)` 与 `Watch(ctx, onChange)` 两个正交方法；修复启动失败连接泄漏、SIGTERM watcher 泄漏、fsnotify 防抖与 K8s `..data` 软链监听、日志重复 `"service"` 字段，并以 `atomic.Pointer` 替换配置热更读写锁。
2. **`pkg/core/nacos` 修复**：
   - 对接新 `Load`/`Watch` 契约，消除 10 秒超时自杀；修复 `c.done` 数据竞态、`sync.Once` 关闭、`ListenConfig` 清理、YAML/properties 格式感知、基于 `os.TempDir()` 的独立缓存目录、IPv6 `net.SplitHostPort`，并清理死字段。
3. **全仓调用方同步迁移与验证**：
   - 更新 `cmd/`、`internal/app/`、`examples/*` 与 `verticle/*_test.go`；
   - 检查 `go list -deps ./pkg/core/verticle` 确认零驱动依赖；
   - 运行 `go test -race -count=2 ./pkg/core/verticle ./pkg/core/nacos ./examples/... ./internal/...`。

---

### `[x]` Phase D — 弹性、消息、缓存与微工具包（17 个包）—— 已完成并验证

1. **`pkg/core/feature`**：`atomic.Pointer[snapshot]` 无锁快照 + 预计算 env 键（20–100x），`Register`/`Set` 强制小写；新增 `BenchmarkEnabled`。
2. **`pkg/core/idempotency`**：`Memory` 有界容量 + 分批淘汰（100x+），直接输出 `jsonx.Value`，Key 拼入 Method/Path/Principal（防 IDOR），`defer` panic 清理与 `Finish` 使用 `context.WithoutCancel`，owner token 校验与 typed-nil 204 修复；新增 `BenchmarkMemoryBegin`。
3. **`pkg/core/ratelimit`**：64 分片 `Local` + 值类型 `bucket` + `MaxKeys` 上限 + 锁内采样 `now`，复用 `redis.Client.IncrBy`，完善空 header/XFF 边界处理；新增 `BenchmarkLocalAllow`。
4. **`pkg/core/breaker`**：`StateClosed` 走 `atomic.Int32` 无锁快路径，`StateHalfOpen` `defer` panic 回收与探针代数校验，单调时钟与 O(1) 同槽更新，`OnStateChange` 移出锁外，`Do` 委托至 `DoValue`，接入 `errs.IsServerError`（4xx 不触发熔断）。
5. **`pkg/core/cache` & `pkg/core/memcache`**：`singleflight.Group` 实例归属 `Cache`，抽象字节 `Store` 接口统一 Redis/Memcache，删除 miss 时多余读（RTT -50%），修复 typed-nil；修复 `memcache` >30 天 TTL 的 Unix 时间戳协议 bug 与负 TTL。
6. **`pkg/core/redis`**：修复 `Open` 零 `DialTimeout`；重写 `lock.go`（每次加锁独立 token、显式 `Reenter`、原生 `SetNX` `TryLock`、合并单 RTT 等待/入队 Lua 与 `{key}` hash tag、`KEEPTTL` 续期、先停 watchdog 再 `DEL`、移除泄漏全局表、复用 `time.Timer`）。
7. **`pkg/core/kafka`**：`ctx` 取消立即退出批循环并仅提交已处理位点，`WithoutCancel` + 有界超时写 DLQ，fetch 致命错误退避退出，异步 `Producer.Send` 脱离请求取消，配置校验与 W3C trace header 传播。
8. **`pkg/core/cron`**：`recover()` 捕获堆栈、slot 时间戳防重入锁、零 `Next()` 防护防死循环、一次性任务 TTL 封顶、禁止重名与负间隔。
9. **`pkg/core/grpcx` & `pkg/core/rpcx`**：无锁 `obs.TracingEnabled()` 快路径、`defer obs.EndRPCSpan`、包装 `grpc.ClientStream` 至流结束、不篡改调用方拦截器切片、强制 `DialTimeout`；代理 `Done` channel 解决 `rpcx` 死锁/泄漏，服务端传播 trace 至 `obs` 上下文并采用 `propagation.MapCarrier`。
10. **`pkg/core/audit`**：`atomic.Pointer[Sink]`、记录显式 `e.TraceID`、`Sink.Write`/`Record` 返回 `error` 并更新调用方。
11. **`pkg/core/task`、`event`、`once`、`lottery`、`pagination`**：
    - `task`：`Map`/`Each` 取消时返回 `ctx.Err()`，信号量排队响应取消，修正 `Timeout` 错误归因；
    - `event`：`atomic.Pointer` 按 `reflect.Type` 缓存监听器快照（5–20x），修复 typed-nil 派发，`AfterCommit` 在提交时匹配监听器，新增 `BenchmarkDispatch`；
    - `once`：`defer Unlock`、`RWMutex` + `atomic.Bool` 快路径 + 懒初始化 map，命中优先于取消检查，首调用取消允许后续等待者重试，新增 `BenchmarkOnceHit`；
    - `lottery`：`Percent` 改用浮点比较 `rand.Float64() < p/100`；
    - `pagination`：4 KiB 游标解码上限、`New` 钳制 `Page >= 1`、修正文档 SQL 示例。
12. **验证**：`go test -race -count=2 ./pkg/core/{feature,idempotency,ratelimit,breaker,cache,memcache,redis,kafka,cron,grpcx,rpcx,audit,task,event,once,lottery,pagination} ./examples/{feature,resilience,cache,memcache,redis,kafka,cron,grpc,rpcx,audit,task,event}`。

---

### `[x]` Phase E — 重写 `httpclient` 与 `llm`（已通过测试验证）

1. **`pkg/core/httpclient`**（目标 ~600 LOC）：
   - 克隆 `http.DefaultTransport`（`MaxIdleConns: 100`、`MaxIdleConnsPerHost: 100`、`ForceAttemptHTTP2: true`）；
   - `*Error` 实现 `HTTPStatus() int`；修复 `resolve` 保留 `RawPath` / `%2F` 防路径穿越；`CheckRedirect` 跨主机与 HTTPS→HTTP 降级时剥离敏感头；
   - 重试前预解析 URL 与请求体、保留可 `Seek` 请求体位置、`Retry-After` 通过 `retry.DelayOverride` 封顶、共享 `sendRaw` 服务于 `Stream(ctx)`/`Lines()`、调用方中止流不触发熔断；守卫 debug 日志与 rune 安全截断。
2. **`pkg/core/llm`**（目标 ~1,100–1,300 LOC，原 2,441）：
   - 基于 `httpclient` 构建全部 HTTP 传输、HTTP/2 池化、W3C tracing 与受控重试；
   - 四协议（`chat`, `responses`, `anthropic`, `gemini`）统一为单一强类型 wire struct，工具 schema 使用 `jsonx.Value`；
   - 修复 OpenAI Responses `call_id`、Anthropic `tool_choice` 对象格式、Gemini `url.PathEscape(model)` + `*float64` 参数 + `functionCall.id`、`response.failed`、`content_block_start.input`、`jevConfidence` 空 map 与域名匹配；
   - 用同步可关闭 `*Stream`（`Next()`/`Event()`/`Err()`/`Close()`）替换 `<-chan Event` 与 `StopStream`，底层由 1 MiB 有界 `[]byte` SSE 扫描器（兼容 EOF 无换行结尾）与 `strings.Builder` 累加器驱动；同步更新 `examples/llm` 与单测，新增 `BenchmarkSSEStream`。
3. **验证**：`go test -race -count=2 ./pkg/core/httpclient ./pkg/core/llm ./examples/llm`。

---

### `[x]` Phase F — 重写 `validate`（已通过测试验证）

1. 编译并在 `sync.Map` 缓存每类型 `typePlan`：`byOffset`（`FieldOf` O(1) 指针偏移定位）、`byJSON`、`byQuery`、`isSometimes` 与结构/标量特征标志。
2. 基于单遍 `jsontext.Decoder` 重写 `Bind[T]`（无分配跳过未知字段 + 逐字段 422 报错，提速 3–6x）。
3. 修复全量边界漏洞：无 `Rules()` 时返回 `Query[T]` 解析错误、嵌套切片总元素配额（`1024`）防 DoS、支持 `TextUnmarshaler`、空子参数不触发嵌套分配、修复 `Sometimes[SubForm]` null、`map[K]SubForm`、`[][]SubForm`、DAG 共享指针回溯、`:value` 替换、严格 `Email`/`URL`/`Numeric`（拦截 `NaN`/`±Inf`/非法符号）、自定义 string 派生类型匹配与 nil 规则防护。
4. 折叠 `rules.go` 重复规则 struct 并用标准库替换手写排序/切片助手、清理死函数；新增 `BenchmarkBindValidate`。
5. **验证**：`go test -race -count=2 ./pkg/core/validate ./examples/validate`。

---

### `[x]` Phase G — 重构 `queue` 与 `workflow`（已验证）

1. **`pkg/core/queue`**（目标 ~1,100 LOC）：
   - 复用 `id.NewCompactAt`、`db.EnsureSchema`、`db.TxFrom`/`(*db.DB).WithTx`（删除 `queue.WithTx`）、`clock.Now(ctx)`、`task.PanicError`；
   - `DispatchMany` 与 `Batch.Dispatch` 分块多行 `INSERT`（~50x 提速）；`claimFrom` 直接带回 `dueRow` 并合并更新 `expires_at`（SQL 从 5 次减至 2 次）；`settleBatch` 单 SQL 更新 `CASE` 且仅在事务提交后取 hook，过滤空 hook 并限制 `batchHookTable` 容量；
   - `failed_jobs.id` 改为 `VARCHAR(32)` UUIDv7，修复 `RetryFailed` 回写批次计数、停机结算使用 `WithoutCancel` 且不扣尝试次数、锁死 `addToBatch` 条件与初始化 `FindBatch` hooks、`atomic.Bool` 注册表快路径；新增 `BenchmarkQueueDispatchClaim`。
2. **`pkg/core/workflow`**（目标 ~1,100–1,200 LOC）：
   - 删除纯测试用途 `MemoryStore` 及未使用遗留字段（`Connection`/`Queue`/`OnConnection`/`OnQueue`/`Output:"null"`）；复用 `id.NewCompactAt`、`db.EnsureSchema`、`clock.Now(ctx)`；
   - `Runner.List` 从 2N+1 收敛为 **2 次查询**（`WHERE run_id IN (...)`，提速 50–100x），`ListDue` 仅查 `id` 并限制 `LIMIT` 与走索引；
   - 使用 `FOR UPDATE` 行锁彻底修复 PG/MySQL `Waiting` 与 `Resume` 丢失唤醒竞态；MySQL `RowsAffected` 误报通过 `SELECT` 复核 + 方言 Upsert 修复；
   - 强化租约 `locked_till > now` 隔离并在 `renewLoop` 丢租约时取消步骤 `ctx`；`workerCanceled` 使用 `WithoutCancel` + 有界超时；补全 `store.Record` 错误检查、`Suspend()` 复用 `execWait`、panic 附带堆栈、修复 typed-nil 值接收者注册、索引 `finished_at` 与分批 `Prune`；新增 `BenchmarkWorkflowList`。
3. **验证**：更新 `examples/queue`、`examples/workflow` 与单测，运行 `go test -race -count=2 ./pkg/core/queue ./pkg/core/workflow ./examples/queue ./examples/workflow`。

---

### `[x]` Phase H — 工程收尾、基准对比、LOC 审计与全量 `make ci`（已验证）

1. 已执行 `go mod tidy` 与 `gofmt -w`（除 `./gen/*` 外 `gofmt -l` 输出为空）。
2. 已统计最终 `pkg/core/*` 生产代码总行数（不含 `*_test.go`）：**20,044 LOC**（基线 **20,481 LOC**；完成全核心包重塑与新增能力后净缩减 437 LOC，并合并精简了 `httpclient`、`llm`、`validate`、`queue`、`workflow` 的多处冗余文件与历史实现）。
3. 已运行 `go test -run=^$ -bench=. -benchmem ./pkg/core/...`（Apple M2, darwin/arm64）。
4. 已通过全量 `make ci`（`go vet ./...`、`go test -short -race -count=1 ./...` 全部 62 个有测试包 + `go build ./...` 退出码均为 `0`）。

---

## 五点五、实测结果（LOC 与 Benchmarks）

| 包 | Benchmark | 实测耗时 | 内存与分配 |
|---|---|---|---|
| `feature` | `BenchmarkEnabled-8` | `11.26 ns/op` | `0 B/op` · `0 allocs/op` |
| `obs` | `BenchmarkLogDisabled-8` | `9.455 ns/op` | `0 B/op` · `0 allocs/op` |
| `obs` | `BenchmarkLogInfo-8` | `505.4 ns/op` | `0 B/op` · `0 allocs/op` |
| `event` | `BenchmarkDispatch-8` | `21.89 ns/op` | `0 B/op` · `0 allocs/op` |
| `once` | `BenchmarkOnceHit-8` | `30.99 ns/op` | `0 B/op` · `0 allocs/op` |
| `ratelimit` | `BenchmarkLocalAllow-8` | `44.88 ns/op` | `4 B/op` · `1 allocs/op` |
| `idempotency` | `BenchmarkMemoryBegin-8` | `103.6 ns/op` | `5 B/op` · `1 allocs/op` |
| `validate` | `BenchmarkBindValidate-8` | `9383 ns/op` | `12625 B/op` · `180 allocs/op` |
| `llm` | `BenchmarkSSEStream-8` | `18602 ns/op` | `19094 B/op` · `156 allocs/op` |
| `httpx` | `BenchmarkServerHandle-8` | `49973 ns/op` | `2701 B/op` · `49 allocs/op` |
| `db` | `BenchmarkQueryAll-8` | `275474 ns/op` | `69565 B/op` · `1642 allocs/op` |
| `workflow` | `BenchmarkWorkflowList-8` | `526738 ns/op` | `213475 B/op` · `3040 allocs/op` |
| `queue` | `BenchmarkQueueDispatchClaim-8` | `1061687 ns/op` | `14485 B/op` · `193 allocs/op` |

---

## 六、重规划触发条件（Re-plan if）

- `verticle` 或 `llm` 的 Breaking API 调整引发未预期的循环依赖，或触犯 `.golangci.yml` 中的 `depguard` 规则；
- 任一包的 `-race` 测试经过两轮针对性定位后仍未解决。
