# matex

**大道至简**的企业级 Go 脚手架，AI 原生。

零 Web 框架、零 ORM、零微服务全家桶——只保留最常用的东西：一个清晰的布局、一套薄封装的基础设施（PostgreSQL / MySQL / SQLite / Redis / Memcached / Kafka / 配置），以及一套教 AI（和队友）正确使用它们的 **skills**。代码生成不是交给一个 CLI，而是交给 AI + skill。

> 设计取舍见 [docs/design.md](docs/design.md)。

## 特性

- **最常用布局**：`cmd/` → `internal/app/`（服务装配）→ `internal/domain/`（业务域）→ `pkg/core/`（基础设施）。
- **基础设施一键初始化**：数据库、Kafka、Redis、Memcached、配置——`config.yaml` 里配了哪个就初始化哪个。入口经 `verticle.With(db.Module(), ...)` 按需挂载，业务经各包访问器读取：`db.Require(env)` / `redis.Require(env)` 缺失即启动失败，`db.From(env)` / `redis.From(env)` 逗号-ok 判可用。
- **Verticle 服务抽象**：一个部署单元 = `Name()` + `Setup(ctx, env)` + `BuildRouter(srv)`，`verticle.Run` 统一驱动生命周期与优雅退出，配置热更可插拔。
- **零 Web 框架**：标准库 `net/http` + Go 1.22 ServeMux（方法路由 + 路径参数），`pkg/core/httpx` 统一处理 recover / 超时 / trace id / 访问日志 / metrics / JSON 响应与错误映射。
- **AI skills**：顶层 `skills/` 目录（`matex-` 前缀命名，`npx skills add smallnest/matex --all` 可一次全装）内置 15 个 skill：新增 domain、接数据库/缓存/Nacos/redis/memcache/kafka/grpc/rpcx、加认证/链路追踪/稳定性防护/定时任务/开关/审计，都有规可依（`AGENTS.md` 是总入口）。
- **企业级能力可插拔**：认证授权（HMAC/JWKS）、链路追踪（OpenTelemetry）、限流/熔断/重试/幂等、缓存模式（防击穿·防雪崩）、定时任务选主——**全部 opt-in，不配就不存在**，只跑 HTTP 的服务不必为它们付出代价。
- **测试无 Docker、离线可用**：`dbtest`（默认纯 Go SQLite + 自动迁移，`DB_TEST_DRIVER/DSN` 可切真库）、`redistest`（miniredis）。

## 快速开始

```sh
# 1. 零依赖直接跑（只用 configs/config.min.yaml：http + log + 服务段）
make run-min
curl -i localhost:8080/healthz
curl -i localhost:8080/api/v1/hello/world

# 2. 带数据库、但零外部依赖（纯 Go SQLite，无 cgo / 无 Docker）
make migrate DRIVER=sqlite DSN=file:matex.db
make run-sqlite

# 3. 带真依赖跑（可选）
make dev                          # 起 postgres/mysql/redis/memcache/kafka
make migrate DSN=postgres://matex:matex@localhost:5432/matex?sslmode=disable   # 默认 postgres；DRIVER 可切 sqlite/mysql
make run
```

配置分三份：`configs/config.min.yaml`（零依赖）、`configs/config.sqlite.yaml`（带 SQLite 库、零外部依赖）、`configs/config.yaml`（含 db/redis/memcache/kafka 段，各段可选——配了才初始化）。

## 布局

```
cmd/<service>/            一个二进制一个部署单元
internal/app/             实现 verticle.Service（Name/Setup/BuildRouter），装配 domain
internal/domain/<name>/   业务域：handler.go（HTTP 边界）+ service.go（业务）+ dao.go（数据）
pkg/core/                 基础设施（37 个包）：config / nacos / db / redis / memcache / kafka
                          / httpx / obs / errs / verticle / app / auth / grpcx / rpcx / httpclient
                          / ratelimit / breaker / retry / idempotency / cache / cron / feature / audit
                          / jsonx / validate / task / event / queue / workflow / llm
                          / id / clock / once / lottery / pagination / dbtest / redistest
configs/config.yaml       配置（框架段 + 每服务一段，段 key = Service.Name()）
migrations/*.sql          数据库迁移（文件名序执行，追加不修改）
examples/<feature>/       每个能力一个可运行示例（离线可跑、带测试）
skills/                   AI skill（matex-* 前缀）
.claude-plugin/           skill 插件清单（plugin.json = matex 大伞，一键全装）
```

## 示例

`examples/` 下每个能力一个**可运行**示例（`examples/README.md` 有索引）：

| 示例 | 能力 | 外部依赖 |
|---|---|---|
| `examples/config` | 配置：tag 语义 / `${VAR}` 展开 / 环境覆盖 | 无 |
| `examples/nacos` | Nacos 配置中心：本地文件底座、框架段与服务段覆盖及热更 | Nacos（测试离线） |
| `examples/errors` | 错误模型：Kind → 状态码、业务 code、Wrap | 无 |
| `examples/clock` | 可控时钟：`clock.Now(ctx)` 与离线测试 `clock.WithFake` | 无 |
| `examples/validate` | 输入校验：`typePlan` 缓存、`Bind`/`Query`/`Validate`、`transform` | 无 |
| `examples/database` | 数据库：三驱动、CRUD、struct/map/单字段/单列扫描、事务与 savepoint、`Querier`（DAO 进出事务） | 默认纯 Go SQLite |
| `examples/cache` | 缓存模式：防击穿（并发 miss 合并）、TTL 抖动防雪崩、写后失效 | Redis |
| `examples/http` | Web 层：路由、handler 约定、错误映射、中间件槽、`HandleRaw` | 无 |
| `examples/auth` | 认证：Bearer 验签（HMAC/JWKS）、分级授权、`Principal` 进 ctx | 无 |
| `examples/observability` | 日志 / 相关 id / Prometheus `/metrics` / OpenTelemetry 链路 | 无 |
| `examples/resilience` | 限流 / 幂等 / 熔断（连续失败或错误率滑窗）/ 退避重试 | 无 |
| `examples/lifecycle` | 生命周期：Block、Closer、配置热更、优雅退出 | 无 |
| `examples/task` | 并发任务：`task.Run`/`Group`/`Background`，ctx 传播与 panic 收口 | 无 |
| `examples/event` | 领域事件：同步/异步监听器、接口匹配与事务提交后派发 | 无 |
| `examples/cron` | 定时任务：固定周期 / cron 表达式 / 一次性，多副本 redis 选主每槽只跑一次 | 无（选主需 Redis） |
| `examples/queue` | 任务队列：DB 持久化、批量入队、退避重试、`failed_jobs` 与批次协调 | 默认纯 Go SQLite |
| `examples/workflow` | 工作流：持久化步骤重放、Sleep/Wait/Suspend、失败补偿与租约续期 | 默认纯 Go SQLite |
| `examples/redis` | 缓存读写、`Lock` / `TryLock` 分布式锁 | Redis |
| `examples/memcache` | JSON 缓存、TTL、Touch | Memcached（测试离线） |
| `examples/kafka` | 生产者（同步/异步）+ 消费者循环 + 死信队列 | Kafka |
| `examples/grpc` | gRPC 服务注册（`grpcx.Registrar`）+ 客户端拨号（`grpcx.DialEnv`）；内置健康服务 / reflection | 无 |
| `examples/rpcx` | rpcx 服务注册（`rpcx.Registrar`）+ 客户端调用（`rpcx.PeerClientEnv`，无 IDL） | 无 |
| `examples/llm` | 统一 LLM 客户端：四协议互转 + 同步 `*Stream` + 可选重试 + Jev 决策问答 | 无（假上游，离线） |
| `examples/feature` | 功能开关：配置 / 环境变量 / 运行时 `Set` 三层覆盖 | 无 |
| `examples/audit` | 审计日志：谁对什么做了什么、结果如何，sink 可插拔 | 无 |

```sh
go test ./examples/...        # 全部离线可跑（SQLite / miniredis / kfake / 进程内 gRPC·rpcx）
make example NAME=http        # 等价于 go run ./examples/http
```

## Skills

| Skill | 用途 |
|---|---|
| `matex-add-domain` | 新增业务域（handler/service/dao + 路由 + 装配 + 测试） |
| `matex-setup-database` | 接数据库 PostgreSQL / MySQL / SQLite（配置 / 迁移 / DAO / `Querier` 进出事务 / dbtest） |
| `matex-setup-nacos` | 接 Nacos 配置中心（双 `data_id`、服务段热更、鉴权与命名空间） |
| `matex-setup-redis` | 接 Redis（缓存 / 分布式锁） |
| `matex-setup-memcache` | 接 Memcached |
| `matex-setup-kafka` | 接 Kafka（生产者 / 消费者） |
| `matex-setup-grpc` | 接 gRPC（注册服务 / client） |
| `matex-setup-rpcx` | 接 rpcx（注册服务 / client，无需 IDL） |
| `matex-setup-auth` | 认证授权（HMAC/JWKS 验签、分级授权、`Principal`） |
| `matex-setup-tracing` | 链路追踪（OpenTelemetry span / 跨进程传播 / OTLP） |
| `matex-setup-resilience` | 限流 / 幂等 / 熔断 / 退避重试 |
| `matex-setup-cache` | 缓存模式（防击穿 / 防雪崩 / 写后失效） |
| `matex-setup-cron` | 定时任务：固定周期 / cron 表达式 / 一次性（多副本选主） |
| `matex-setup-feature` | 功能开关：声明 `feature.Flag` 与三层覆盖规则 |
| `matex-setup-audit` | 审计日志：`audit.Record` 与可插拔持久化 `Sink` |

## 核心约定

1. 业务代码**不 import 驱动库**（pgx / go-sql-driver/mysql / modernc.org/sqlite / go-redis / franz-go / gomemcache / gin…），一律经 `pkg/core/*`（depguard 强制）。
2. Handler 签名统一 `func(ctx, *http.Request) (any, error)`：返回 `nil` 即 204，返回 `errs.*` 即对应状态码 + `{code,msg,data}`。
3. 配置用 tag：`default:` / `env:` / `optional`；`${VAR}` / `${VAR:default}` 环境变量展开。
4. 错误用 `errs`，日志用 `obs`（ctx 带 trace id）。

## 常用命令

```sh
make build / make run / make bins       # 编译、运行、打二进制
make test / make test-short             # 全量 / 快速测试（均含 sqlite DB 用例）
make ci                                 # vet + test-short + build
make example NAME=http                  # 跑示例（见 examples/）
make dev / make dev-down                # 起 / 停本地依赖
make migrate DSN=postgres://...          # 迁移（默认 postgres；DRIVER=sqlite|mysql 可切）
make run-sqlite                          # 带 SQLite 库、零外部依赖运行
make lint / make fmt / make tidy
make docker TAG=v1.0.0                  # 镜像
```

## 设计取舍

- **不用 ORM**：SQL 直写 + `*db.DB.QueryOne[T]` 泛型扫描（postgres / mysql / sqlite 三驱动，`?` 占位符统一），简单、可调试、可 review。
- **不用 gin/echo**：ServeMux 够用，`httpx` 补齐统一响应与观测；横切能力走 `httpx.Use` 中间件槽，不引第三方路由。
- **不做服务发现 / 注册中心**：归 K8s。
- **不默认开启重治理**：限流、熔断、幂等、链路追踪都提供了薄封装，但**一律 opt-in**（不配就不存在）。网关的限流按路由/租户、粒度粗，服务内的能按用户/API key 这类业务维度；熔断和重试保护的是"本服务到某个下游"，这一层网关看不到。取舍的完整论证见 [docs/design.md](docs/design.md) §2.2–2.3。
- **代码生成交给 AI**：skills 就是"生成器"，且不用维护一个生成器二进制。
