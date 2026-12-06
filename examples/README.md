# matex 示例

`pkg/core/*` 的每一项能力配一个**可运行**示例。除 redis / memcache / kafka 需要真实中间件
（`make dev` 起）外，其余都能**离线运行**：不需要 Docker、不需要网络。

| 示例 | 展示的能力 | 外部依赖 | 运行 |
|---|---|---|---|
| [config](config/) | 配置加载：tag（`default`/`env`/`optional`）、`${VAR}` 展开、环境变量覆盖 | 无 | `go run ./examples/config` |
| [nacos](nacos/) | `nacos`：配置中心——本地文件为底、Nacos 覆盖框架段与服务段；服务段热更，namespace/group/账号密码/AK·SK | Nacos（`go test` 用假 source，离线） | `go run ./examples/nacos` |
| [errors](errors/) | 错误模型 `errs`：Kind → HTTP 状态、业务 code、Wrap 不泄露细节 | 无 | `go run ./examples/errors` |
| [clock](clock/) | `clock`：从上下文取当前时间，`clock.WithFake` 让测试秒级跳过长周期过期 | 无 | `go run ./examples/clock` |
| [validate](validate/) | `validate`：结构体绑定与规则校验（`Bind`/`Validate`、`typePlan` 缓存、`transform` 标签） | 无 | `go run ./examples/validate` |
| [database](database/) | `db`：三驱动、`?` 占位符、`QueryAll/One/Scalar` 泛型扫描、`WithTx`、`Querier`（DAO 进出事务） | 默认纯 Go SQLite | `go run ./examples/database` |
| [cache](cache/) | `cache`：cache-aside、并发 miss 合并（防击穿）、TTL 抖动（防雪崩）、写后失效 | Redis | `make dev && go run ./examples/cache` |
| [http](http/) | `httpx`：路由、handler 约定、响应封套、错误映射、`HandleRaw`、中间件槽 | 无 | `go run ./examples/http` |
| [auth](auth/) | `auth`：Bearer token 验签（HMAC/JWKS）、分级授权、`Principal` 进 ctx | 无 | `go run ./examples/auth` |
| [resilience](resilience/) | `ratelimit`/`idempotency`/`breaker`/`retry`：限流、幂等、熔断、退避重试 | 无 | `go run ./examples/resilience` |
| [observability](observability/) | `obs`：结构化日志、相关 id（trace id / X-Request-ID）、Prometheus 指标、OpenTelemetry 链路 | 无 | `go run ./examples/observability` |
| [lifecycle](lifecycle/) | `verticle`/`app`：`Block`、`Closer`、配置热更、优雅退出 | 无 | `go run ./examples/lifecycle` |
| [task](task/) | `task`：handler 内多路并发查询（`Run`/`Group`）与脱离请求的受管 `Background` 任务 | 无 | `go run ./examples/task` |
| [event](event/) | `event`：同步/异步/按接口派发的领域事件总线，`db.WithTx` 提交后派发 | 无 | `go run ./examples/event` |
| [cron](cron/) | `cron`：定时任务——固定周期 / cron 表达式 / 一次性，多副本下 redis 选主保证每槽只跑一次 | 无（选主需 Redis） | `go run ./examples/cron` |
| [queue](queue/) | `queue`：DB 持久化任务队列、单 SQL 抢占、退避重试、`failed_jobs` 与批次协调 | 默认纯 Go SQLite | `go run ./examples/queue` |
| [workflow](workflow/) | `workflow`：持久化多步编排、确定性重放、失败重试与反向补偿（`DBStore`） | 默认纯 Go SQLite | `go run ./examples/workflow` |
| [redis](redis/) | `redis`：缓存读写、`Lock` / `TryLock` 分布式锁 | Redis | `make dev && go run ./examples/redis` |
| [memcache](memcache/) | `memcache`：JSON 缓存、TTL、`Touch` | Memcached（`go test` 用进程内假服务，离线） | `make dev && go run ./examples/memcache` |
| [kafka](kafka/) | `kafka`：生产者（同步/异步）+ 消费者循环 + 死信队列（`RunConsumerDLQ`） | Kafka | `make dev && go run ./examples/kafka` |
| [grpc](grpc/) | `grpcx`：服务注册（`grpcx.Registrar`）+ 客户端拨号（`grpcx.DialEnv`）；内置 `grpc.health.v1`，reflection 开关 | 无 | `go run ./examples/grpc` |
| [rpcx](rpcx/) | `rpcx`：无 IDL 服务注册（`rpcx.Registrar`）+ 客户端调用（`rpcx.PeerClientEnv`） | 无 | `go run ./examples/rpcx` |
| [feature](feature/) | `feature`：功能开关——配置 / 环境变量 / 运行时 `Set` 三层覆盖 | 无 | `go run ./examples/feature` |
| [audit](audit/) | `audit`：审计日志——actor/action/resource/result，默认结构化日志，sink 可插拔 | 无 | `go run ./examples/audit` |
| [llm](llm/) | `llm`：统一 LLM 客户端——OpenAI Chat/Responses、Anthropic、Gemini 四种协议互转，同步 `*Stream`；可选重试；Jev（System One）决策问答 | 无（httptest 假上游） | `go run ./examples/llm` |

也可以 `make example NAME=http`。

## 离线验证

示例的核心逻辑都写了测试，**不依赖任何外部服务**（SQLite / miniredis / kfake / 进程内
gRPC·rpcx 服务）：

```sh
go test ./examples/...
```

## 约定

示例和业务代码同一套规矩：**只经 `pkg/core/*` 访问基础设施，不直接 import 驱动库**
（`depguard` 强制；见 `.golangci.yml` 的 `examples-no-drivers`）。

用 HTTP 服务形态的示例目录里各有一份 `config.yaml`，`main.go` 的 `-conf` 默认指向它；
`config` / `database` / `errors` / `llm` 四个是纯库演示或自带参数，不需要配置文件。
无论哪种，从仓库根目录 `go run ./examples/<name>` 都能直接跑。
