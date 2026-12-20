[English](plugins.md)

# 插件体系

rinfra 的所有基础设施能力都以插件形式提供。插件在应用启动时自动构建，根据 YAML 配置决定是否启用。

---

## 插件生命周期

```text
ApplicationBuilder::build()      选择插件及替换项
Application::run()               绑定端口
  PluginRegistry::build_owned()  按顺序构建插件并解析默认实例
  PluginContext::into_app_parts()  将组件移入 AppState
  构建所有 HTTP 路由和中间件
  注册集群节点，启动服务并等待关闭
  PluginRegistry::stop_accepting()  停止调度和接收新工作
  等待网络请求结束
  PluginRegistry::shutdown_all()  等待后台任务，再按依赖逆序清理
```

嵌入其他应用时，可用 `app.run_until(shutdown.cancelled()).await?` 传入关闭信号。等待它返回才能完成异步清理。直接丢弃运行中的 Future 会触发同步停止钩子，并请求取消内置定时器的在途处理器。

## 原生 SDK 与命名实例

普通查询可使用 `db()` 或 `db_named("postgres")`。需要 PostgreSQL 特有类型、原生事务或流式查询时，从同一实例获取 SQLx 池。启用 `postgres` feature 后，两条路径可同时使用。

```rust
use rinfra_core::AppState;
use rinfra_plugins::{PostgresStore, sdk::sqlx};
use std::sync::Arc;

async fn read_rate(state: &AppState) -> Result<i32, Box<dyn std::error::Error>> {
    let pg = state.get_named::<Arc<PostgresStore>>("postgres")
        .ok_or("postgres unavailable")?;
    let pool = pg.pool().await?;
    Ok(sqlx::query_scalar::<_, i32>("SELECT 10000::integer")
        .fetch_one(&pool).await?)
}
```

PostgreSQL 通用执行器和事务会按绑定参数的类型及顺序区分预处理语句缓存。`DbValue::Null` 由 PostgreSQL 根据目标列等上下文推断类型。无法推断时可在 SQL 中显式写出 `$1::integer` 等类型。直接使用 SQLx 0.8 时，同一条 SQL 的每个参数位置应保持固定的 Rust 类型，可空参数可绑定 `Option<T>`。

PostgreSQL 的 `NUMERIC` 和 `DECIMAL` 返回 `DbValue::Text`，保留全部精度和末尾的零，SQL 空值仍为 `DbValue::Null`。需要原生十进制类型时，可通过共享连接池使用 SQLx。

通用 PostgreSQL 执行器在 `query` 和 `query_one` 中识别独立的 `RETURNING` 关键字，以及 `WITH` 后出现的 `INSERT`、`UPDATE`、`DELETE` 或 `MERGE`。这些查询会在事务里把全部结果解码为 `DbRow`，成功后才提交。`query_one` 只返回首行，大批量写入请留意内存开销。注释或字符串中的独立关键字也可能触发额外事务。调用会写数据的存储函数时可显式使用 `db.query_returning(sql, params)`。若提交还依赖业务转换或校验，请用 `db.begin()` 自行控制事务。

在 PostgreSQL 显式事务中，单条 SQL 出错可能使整笔事务中止。此时直接调用 `commit()` 会返回错误。若某个步骤允许失败且需保留此前的写入，可在该步骤前创建保存点，失败后用 `ROLLBACK TO SAVEPOINT` 恢复再提交。

`STORE_DECODE_FAILED` 表示返回列解码失败。上述自动事务会先回滚。遇到 `STORE_OUTCOME_UNKNOWN` 时，先按业务幂等键核实写入结果，避免直接重试造成重复写入。

SQLite 的池执行器在 `query` 和 `query_one` 解码前可能已提交写入。收到解码错误后，先核实写入结果再决定是否重试。对于带 `RETURNING` 的写入，即使只返回一行，也请使用 `db.query_returning(sql, params).await?`。该方法在事务内解码全部结果，任一行解码失败都会触发回滚。提交前还需业务校验时，请用 `db.begin()` 显式管理事务。

需要与 `db()` 使用同一个连接池时，调用 `state.default_db_as::<PostgresStore>()`。插件在延迟绑定阶段可调用 `ctx.default_db_as::<PostgresStore>()`。未选定默认库、驱动类型不符或默认库仅通过 `register_db` 注册时，这两个方法都返回 `None`。

显式指定 `plugins.store.default` 后，`get::<Arc<PostgresStore>>()` 也只返回匹配的默认库。未指定时仍可按类型取得该驱动唯一的具体实例。访问其他连接池请用 `get_named`。框架负责关闭共享池，业务侧只需释放借用的连接。在同一个事务中需要原生操作时，请从 `pool.begin()` 开始，全程使用该事务。另取连接不会加入已有事务。

在插件的 `build` 阶段，使用 `ctx.db_named("archive")` 或 `ctx.get_named::<Arc<PostgresStore>>("archive")` 访问已注册的实例。此时默认库尚未确定。如果业务客户端依赖最终选中的库，可以在 `build` 内注册以下工厂。框架会在所有插件完成注册和必需组件检查后按顺序创建客户端。工厂应返回独立的业务类型，不能覆盖已有组件或占用数据库的默认绑定。出现类型冲突或工厂返回错误时，框架会中止启动。

```rust
use rinfra_core::{AppError, DbConnection, ErrorCode, PluginContext};
use std::sync::Arc;

struct Reports(Arc<dyn DbConnection>);

fn register_reports(ctx: &mut PluginContext) {
    ctx.bind_after_resolve(|ctx| {
        ctx.get::<Arc<dyn DbConnection>>().cloned().map(Reports)
            .ok_or_else(|| AppError::new(ErrorCode::PluginInitFailed, "missing reports database"))
    });
}
```

处理器可通过 `state.get::<Reports>()` 读取该客户端。

`rinfra_plugins::sdk` 按 feature 导出原生依赖。应用需要 SQLx 的 UUID、时间或 Decimal 等扩展时，可在自己的 Cargo.toml 中为同一兼容版本启用相应 feature。

| `state.get::<Arc<T>>()` 中的 T | 返回的适配器提供的原生入口 |
|---|---|
| `PostgresStore`, `MysqlStore`, `SqliteStore` | `pool().await?` |
| `MemoryCache` | `inner()` → Moka (`cache::MemoryEntry`) |
| `RedisCache` | `connection().await?`, `key(logical_key)` |
| `RedisLock`, `RedisRateLimiter` | `connection().await?` |
| `mq::RedisStreamBus` | `connection()`, `client()` |
| `mq::NatsBus` | `client()`, `jetstream()` |
| `http_client::ReqwestHttpClient` | `client()` → reqwest |

原生调用会绕过适配器的策略，例如 SQL 慢查询记录、HTTP 重试、熔断和响应大小上限。Redis 原生命令需自行处理键名前缀，阻塞操作使用独立连接。多级缓存默认复用 `memory` 和 `redis`，开启 `isolated_l1` 可独立创建 L1。直接写单层可能产生不一致。

---

## 插件一览

### 数据存储

| 插件 | AppState 访问器 | 后端 | Feature |
|------|-----------------|------|---------|
| `store.postgres` | `state.store()` / `state.db()` | PostgreSQL (sqlx) | `postgres` |
| `store.mysql` | `state.store()` / `state.db()` | MySQL (sqlx) | `mysql` |
| `store.sqlite` | `state.store()` / `state.db()` | SQLite (sqlx) | `sqlite` |

```rust
let db = state.db_named("postgres").ok_or("postgres unavailable")?;
let rows = db.executor().await?
    .query("SELECT id FROM users WHERE id = $1", &[rinfra_core::DbValue::Int(user_id)])
    .await?;
```

### 缓存

| 插件 | AppState 访问器 | 后端 |
|------|-----------------|------|
| `cache.memory` | `state.cache()` | Moka 本地缓存 |
| `cache.redis` | `state.cache()` | Redis |
| `cache.multilevel` | `state.cache()` | L1(Memory) + L2(Redis) |

```rust
let cache = state.cache().unwrap();
cache.set("key", b"value".to_vec()).await?;
cache.set_with_ttl("key", data, Duration::from_secs(60)).await?;
let val = cache.get("key").await?;
cache.delete("key").await?;
```

### 消息队列

| 插件 | AppState 访问器 | 后端 | Feature |
|------|-----------------|------|---------|
| `mq.memory` | `state.message_bus()` | 进程内 MPSC | — |
| `mq.nats` | `state.message_bus()` | NATS JetStream | `nats` |
| `mq.redis_streams` | `state.message_bus()` | Redis Streams | `redis-streams` / `redis-mq` |

```rust
let mq = state.message_bus().unwrap();

// 发布
mq.publish("user.created", serde_json::to_vec(&event)?).await?;

// 订阅
let mut receiver = mq.subscribe("user.created").await?;
while let Some(msg) = receiver.recv().await {
    process(&msg).await?;
    mq.ack(&msg.topic, &msg.id).await?;
}
```

Redis Streams 在 `recv()` 时按需拉取，每个接收端最多保留一批消息。超时或取消会释放尚未交付的本地批次。已发出的阻塞读仍可返回，若此时没有新的接收请求，消息会留在 Redis 的待确认列表中。其他接收端可在 `claim_idle_ms` 后通过 `XAUTOCLAIM` 回收，需要 Redis 6.2 或更高版本。

使用原生 Redis 客户端生产消息时，请向 `RedisStreamBus::stream_key(topic)` 写入 `payload` 字段，允许空字节串。`topic` 可省略，提供时须与订阅主题一致。遇到主题冲突或缺少正文的条目，适配器会记录警告并将其留在待确认列表中，后续正常消息仍可消费。

同一总线会暂时避免重复交付，已接收批次的本地保护期为 `max(claim_idle_ms, 1000)` 毫秒。确认、释放批次或销毁接收端会提前解除保护。处理成功后调用 `mq.ack(&msg.topic, &msg.id).await?`。按至少一次投递设计处理逻辑，保持幂等。关闭总线会停止读取，现有接收端返回 `None`，未确认消息保留在 Redis 等待回收。

内存队列满时，只有发往该队列的消息等待空位，其他主题仍可发布和订阅。调用 `stop_accepting()` 或 `close()` 后，阻塞中的发送会返回错误，新发布和新订阅也会失败。接收端可以读完已入队的消息，随后返回 `None`。

宿主停止接收新工作时，NATS 适配器会停止拉取并拒绝新订阅。正在处理的消息仍可在排空阶段确认。宿主提供的客户端保持可用。

NATS 的 `Message.topic` 返回业务主题，例如 `user.created`。旧版会返回带 `rinfra.` 前缀的原生 subject，升级时请移除业务侧手动去前缀的逻辑。处理成功后用 `mq.ack(&msg.topic, &msg.id).await?` 确认，也可传入原订阅表达式。传错主题会返回错误，正确的确认仍可重试。底层发布 subject 保持不变。框架会复用过滤条件匹配、逐条确认且返回完整正文的旧持久消费者，为新主题使用独立编码的名称。滚动升级期间，请等旧节点退出后再启用原本会重名的主题。

`headers_only` 消费者会省略消息正文。通用接口会在拉取前拒绝此类订阅，正文原本为空的消息仍可正常接收。仅需消息头时可使用 `NatsBus::jetstream()`。拉取请求会适配已有消费者的批量、字节数和过期时间上限，保留其原有配置。

复用 Limits 或 Interest 流时，同一条消息在不同持久消费者上的 `msg.id` 会不同。确认时传入完整 ID。若升级前已将 `流名:流序号` 用作幂等键，或需要跨消费者去重，可通过 `rinfra_plugins::mq::NatsBus::stream_message_id(&msg)` 取得该键。默认 WorkQueue 的 ID 格式保持不变。

### 限流

| 插件 | AppState 访问器 | 后端 |
|------|-----------------|------|
| `ratelimit.memory` | `state.ratelimiter()` | 本地令牌桶 |
| `ratelimit.redis` | `state.ratelimiter()` | Redis 固定窗口或令牌桶 |

```rust
let limiter = state.ratelimiter_named("memory").ok_or("limiter unavailable")?;
let allowed = limiter.check("user:123").await?.allowed;
```

### 加密

| 插件 | AppState 访问器 | 说明 |
|------|-----------------|------|
| `crypto.aesgcm` | `state.crypto()` | AES-256-GCM 加解密 |
| `crypto.env_key` | 内部注入 | 环境变量 Key Provider |
| `crypto.file_key` | 内部注入 | 文件 Key Provider |
| `crypto.rotating` | 内部注入 | Key 自动轮换 |

```rust
let crypto = state.crypto().unwrap();
let encrypted = crypto.encrypt(b"sensitive data")?;
let decrypted = crypto.decrypt(&encrypted)?;
```

### HTTP 客户端

| 插件 | AppState 访问器 | 说明 |
|------|-----------------|------|
| `http_client` | `state.http_client()` | reqwest + 熔断器 |

```rust
let client = state.http_client().unwrap();
let resp = client.get("https://api.example.com/data").await?;
println!("status: {}, body len: {}", resp.status, resp.body.len());
```

内置客户端按协议、主机、有效端口隔离熔断状态，路径和查询参数共享同一上游的状态。最多缓存 1024 个上游，满时优先淘汰最久未用且没有在途请求的项。如果所有项都在使用，新上游的本次请求跳过熔断。连接池保持共享。

可以从 `state.get::<Arc<ReqwestHttpClient>>()` 取得适配器。调用 `request_with_breaker(req, Some(&breaker))` 可使用业务自定义的熔断分组。传入 `None` 只对这次请求关闭熔断，保留重试和响应大小限制。

### 分布式锁

| 插件 | AppState 访问器 | 后端 |
|------|-----------------|------|
| `lock` (memory) | `state.distributed_lock()` | 进程内 Mutex |
| `lock` (redis) | `state.distributed_lock()` | Redis SET NX PX |

```rust
let lock = state.distributed_lock().unwrap();
let handle = lock.acquire("my-resource", Duration::from_secs(10)).await?;
// ... 临界区 ...
lock.release(&handle).await?;
```

### 服务发现

| 后端 | AppState 访问器 | 事实源 |
|------|-----------------|--------|
| `cluster`（embedded，默认） | `state.node_registry()` | Main 节点的内存注册表 |
| `cluster`（etcd） | `state.node_registry()` | etcd 中 `<namespace>/nodes/` 前缀下的键空间 |
| `cluster`（external） | `state.node_registry()` | 宿主插件管理的服务发现 |

由 `plugins.cluster.backend` 选择。内置的 embedded 和 etcd 后端暴露相同的 `NodeRegistry` / `NodeStatusWriter`
trait，也使用相同的 TCP 协议，因此切换后端时业务代码与四种语言 SDK 都无需改动：

```rust
let registry = state.node_registry().unwrap();
let online = registry.discover(&DiscoveryFilter::default()).await?;   // 仅 Online 节点
let all = registry.list_nodes().await?;                              // 含 Offline / Draining
```

| | `embedded` | `etcd` |
| --- | --- | --- |
| 外部依赖 | 无 | 一套 etcd 集群 |
| Main 节点故障 | 服务发现中断，直到 Worker 重连 | 服务发现不受影响 |
| 多个 Main 节点 | 各自持有私有注册表，视图不一致 | 读取同一份键空间，视图一致 |
| 存活信号 | TCP 心跳，随后按 `offline_ttl_secs` 驱逐 | etcd 租约，按 `lease_ttl_secs` 过期 |
| 注册中心故障 | 不适用 | 继续返回最后一份节点列表并标记为 stale |
| 编译 | 默认 | 需 `--features cluster-etcd` |

单 Main 节点部署、开发环境、以及不希望引入额外依赖的场景选 `embedded`；要求服务发现在 Main
节点挂掉后继续可用，或需要多个 Main 节点给出一致节点列表的场景选 `etcd`。不支持混合模式：
切换时需修改所有节点的 `backend` 并滚动重启。完整配置项见
[configuration.zh-CN.md](configuration.zh-CN.md#pluginsclusteretcd--etcd-后端)。

使用 etcd 时，显式注册可以接管同名节点。自动排空和断开连接只处理原注册持有的租约。租约过期后仅在键不存在时恢复注册，避免覆盖已接管的实例。管理员按节点 ID 设置的 `Draining` 或 `Offline` 会跨租约过期和同 ID 重启保留。通过管理接口将节点设为 `Online` 可清除该设置。正常退出时的自动排空只作用于当前注册。

### 定时器

| 插件 | AppState 访问器 | 说明 |
|------|-----------------|------|
| `timer.simple` | 通过 `TimerEngine` | 支持 Delay / Interval / Cron |

```rust
use rinfra_core::{AppError, timer::*};
use std::sync::Arc;

async fn schedule_cleanup(engine: &dyn TimerEngine, handler: Arc<dyn TimerHandler>)
    -> Result<(), AppError>
{
    let task = TimerTask::new(
        "cleanup", TimerSchedule::Cron { expr: "0 */5 * * * *".into() }, vec![]
    ).cluster_id("billing.cleanup").lock_ttl(300);
    engine.schedule(task, handler).await
}
```

- 在 `Application` 的插件构建期间注册任务时，内置引擎会立即校验计划，等插件、集群和监听器全部启动后才调度。启动失败不会执行任务或占用集群触发标记。相对延时从就绪开始，`Once` 保留指定时间。独立创建的引擎和独立使用的 `PluginRegistry` 仍可立即调度。
- `Node` 是默认模式，每个节点独立运行。
- `.scope(TimerScope::Cluster)` 使用任务名作为跨节点 ID。同名的独立业务请分别调用 `.cluster_id("业务标识")`，它会同时设置集群模式和 ID。
- 内置引擎要求集群任务使用共享锁，与是否启用服务发现无关。Redis 锁已支持。自定义共享锁需覆写 `DistributedLock::supports_cluster()` 并返回 `true`。该方法默认返回 `false`，内存锁仅适用于节点任务。
- 同 ID 任务在处理器开始前被替换时，旧任务会按持有者令牌释放未使用的触发标记。处理器一旦开始，去重记录会保留到 TTL 到期，即使随后出错或取消。TTL 应覆盖执行时间和节点延迟。处理器仍需保证幂等。
- 关闭时，定时器先停止调度，再等待正在执行的处理器。内置插件使用 `runtime.shutdown.component_timeout_secs` 作为预算，留出四分之一且最多 1 秒用于释放执行锁。超时后取消处理器，并尝试按持有者令牌释放执行锁。已开始执行的触发仍去重到 TTL 到期。锁服务不可用时，执行锁也可能保留到 TTL 到期。自行创建的引擎可用 `with_shutdown_timeout` 调整预算。释放独立 `SimpleTimerEngine` 的最后一个引用会请求取消任务。如需等待处理器执行完毕，请调用并等待 `shutdown()`。

### 文件存储

| 插件 | AppState 访问器 | 后端 |
|------|-----------------|------|
| `file_store.local` | `state.file_store()` | 本地文件系统 |

```rust
let fs = state.file_store().unwrap();
fs.put("uploads/avatar.png", data).await?;
let content = fs.get("uploads/avatar.png").await?;
let files = fs.list("uploads/").await?;
```

### 审计日志

| 插件 | AppState 访问器 | 后端 |
|------|-----------------|------|
| `audit.file` | `state.audit_logger()` | JSON Lines 文件 |

```rust
use rinfra_core::audit::*;

let logger = state.audit_logger().unwrap();
logger.log(
    AuditEvent::new("user:123", "user.delete", "user", AuditOutcome::Success)
        .details(serde_json::json!({ "reason": "requested" }))
).await?;
```

**自动集成**：启用后，HTTP 请求和 TCP 连接/断开会自动记录审计日志。

### 国际化 (i18n)

| 插件 | AppState 访问器 | 后端 |
|------|-----------------|------|
| `i18n.file` | `state.i18n()` | YAML 翻译文件 |

```rust
let i18n = state.i18n().unwrap();
let msg = i18n.t("error.not_found", "zh-CN");
let msg = i18n.t_args("welcome", "en", &[("name", "Alice")]);
```

**自动集成**：启用后，HTTP 错误响应会根据 `Accept-Language` 头自动翻译。

翻译文件结构：
```
i18n/
├── en.yaml      # error.not_found: "Not Found"
├── zh-CN.yaml   # error.not_found: "未找到"
└── ja.yaml      # error.not_found: "見つかりません"
```

### 配置热更新

| 插件 | AppState 访问器 | 说明 |
|------|-----------------|------|
| `config_watch` | `state.config_watcher()` | 文件轮询检测变更 |

启用后自动注册以下 handler：
- `LogConfigReloadHandler` — 日志记录配置变更
- `AuditConfigReloadHandler` — 审计记录配置变更（若 audit 启用）

### 脚本引擎

| 插件 | AppState 访问器 | 运行时 |
|------|-----------------|--------|
| `script.wasm` | `state.script_engines()` | 需要自定义插件 |
| `script.python` | `state.script_engines()` | Python 子进程 |
| `script.js` | `state.script_engines()` | Node.js 子进程 |

```rust
let engines = state.script_engines().unwrap();
let py = engines.get("python").unwrap();
let output = py.execute("scripts/process.py", r#"{"data": 42}"#).await?;
println!("stdout: {}, exit: {}", output.stdout, output.exit_code);
```

### 编解码器

| 插件 | 说明 |
|------|------|
| `codec.json` | JSON 编解码 |
| `codec.msgpack` | MessagePack 编解码 |
| `codec.protobuf` | Protobuf 编解码 |

```rust
let codecs = state.codecs().unwrap();
let json = codecs.get("json").unwrap();
let bytes = json.encode(&data)?;
let decoded = json.decode::<MyStruct>(&bytes)?;
```

### 可观测性

| 插件 | 说明 |
|------|------|
| `metrics` | Prometheus 指标暴露 (`/metrics`) |
| `telemetry` | OpenTelemetry 分布式追踪 (OTLP) |
| `health` | 健康检查端点 (`/health`, `/healthz`, `/readyz`) |

**健康检查**：`/readyz` 自动聚合所有已注册组件的健康状态（Store、Cache、MQ 等）。

### 网络中间件

**HTTP 中间件**（声明式配置，自动应用）：

| 名称 | 功能 |
|------|------|
| `cors` | 跨域资源共享 |
| `request_id` | 自动生成 X-Request-Id |
| `timeout` | 请求超时 |
| `auth` | JWT 认证 |
| `rate_limit` | 限流 |
| `trace` | 请求追踪 (tracing span) |
| `otel_propagation` | OpenTelemetry 上下文传播 |
| `audit` | HTTP 请求审计（自动） |
| `i18n_error` | 错误消息国际化（自动） |

**TCP 中间件**（插件自动注入）：

| 名称 | 功能 |
|------|------|
| `audit` | TCP 连接/断开审计（自动） |

可通过 `ApplicationBuilder::tcp_middleware()` 自定义。

---

## Cargo features

`Infrastructure` 始终可用。内存消息队列、内存限流、内存锁、JSON、本地文件、文件审计、i18n 和配置监听可独立于应用运行时使用。见[嵌入与迁移](embedding.zh-CN.md)。

| Feature | 启用内容 | 额外依赖 | 属于 `default` |
|---------|----------|----------|----------------|
| `runtime` | 应用生命周期、退出信号 | `tokio-util` | 是 |
| `http-server` | HTTP、WebSocket 和健康路由 | Axum, Hyper, Tower | 是 |
| `tcp-server` | TCP、tRPC | `tokio-util/codec` | 是 |
| `cli` | 命令行，包含 runtime、http-server 和 tcp-server | `clap` | 是 |
| `logging` | 日志初始化 | `tracing-subscriber` | 是 |
| `cluster` | 内嵌注册中心与集群 TCP 协议 | `hostname` | 是 |
| `script` | Python、JavaScript 子进程 | `tokio/process` | 是 |
| `repository` | 实体、查询条件和 GenericRepository | `rinfra-core/repository` | 是 |
| `postgres` | `store.postgres` | `sqlx`（postgres 驱动） | 否 |
| `mysql` | `store.mysql` | `sqlx` + `sqlx/mysql` | 否 |
| `sqlite` | `store.sqlite` | `sqlx` + `sqlx/sqlite` | 否 |
| `memory-cache` | `cache.memory`、`cache.multilevel` 的 L1 | `moka` | 是 |
| `redis` | `cache.redis`、`lock`（redis）、`ratelimit.redis`、`cache.multilevel` 的 L2 | `redis` | 否 |
| `nats` | `mq.nats` | `async-nats` | 否 |
| `redis-streams` | 仅 Redis Streams 消息队列 | `redis` | 否 |
| `redis-mq` | `mq.redis_streams`（隐含 `redis`） | `redis` | 否 |
| `grpc` | gRPC 服务端与 gRPC 健康检查服务 | `tonic`、`tonic-health` | 否 |
| `cluster-etcd` | etcd 服务发现后端 | `cluster` + `etcd-client` | 否 |
| `http-client` | `state.http_client()`、CLI HTTP runner | `reqwest` | 是 |
| `jwt-auth` | `auth` HTTP 中间件 | `jsonwebtoken` | 是 |
| `metrics` | `metrics` 插件与 `/metrics` 端点 | `http-server` + `metrics-exporter-prometheus` | 是 |
| `telemetry` | `telemetry` 插件、OTLP 链路导出 | `logging` + `opentelemetry*`、`tracing-opentelemetry` | 否 |
| `crypto` | `crypto.aesgcm` 与各密钥提供者 | `aes-gcm` | 是 |
| `compress` | LZ4 / gzip 压缩工具 | `lz4_flex`、`flate2` | 是 |
| `timer` | `timer.simple`（Delay / Interval / Cron） | `cron` | 是 |
| `codec-msgpack` | `codec.msgpack` | `rmp-serde` | 是 |
| `codec-protobuf` | `codec.protobuf` | `prost`、`prost-types` | 是 |

`default` 启用表中标记为“是”的功能。`full` 包含全部功能。两者均可用 `default-features = false` 关闭默认选择后按需显式启用。

```bash
# 默认组合
cargo build -p rinfra-plugins

# 全部后端
cargo build -p rinfra-plugins --features full

# 仅 Postgres 存储 + Redis 缓存
cargo build -p rinfra-plugins --no-default-features --features postgres,redis
```

---

## 自定义插件

`Infrastructure::builder()`、`Application::builder()` 和 `RunOptions::new()` 都支持以下两种方式。

- `.plugin(Box::new(plugin))` 在内置插件之后运行，可读取已注册实例并追加业务组件。
- `.replace_plugin(Box::new(plugin))` 按 `manifest().name` 原位替换内置插件。例如替换 `lock`，后续的定时器就能使用自定义分布式锁。重复名称、重复替换和替换不存在的插件会报错。替换插件采用内置插件的构建位置，需自行注册其下游需要的接口、健康检查和清理逻辑。

应用构建和 CLI 的 `config validate` 先检查通用配置，随后只调用实际选中的插件的 `Plugin::validate(&self, config: &RinfraConfig)`。该方法默认成功，可用于检查自定义选项。请勿在校验时建立连接。内置锁只支持 memory 和编译启用的 redis，替换插件可自行解释 `plugins.lock.backend`。配置文件监听沿用已选内置插件的通用规则，应用重启时才会重新校验和构建插件。

以下示例在启用 `http-client` 后为业务注册一个命名的原生 HTTP 客户端，复用现有连接池。

```rust
use async_trait::async_trait;
use rinfra_core::{AppError, ErrorCode, Plugin, PluginContext, PluginManifest};
use rinfra_plugins::{RunOptions, http_client::ReqwestHttpClient};
use std::sync::Arc;

struct Billing(PluginManifest);

#[async_trait]
impl Plugin for Billing {
    fn manifest(&self) -> &PluginManifest { &self.0 }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let http = ctx.get::<Arc<ReqwestHttpClient>>().ok_or_else(||
            AppError::new(ErrorCode::PluginInitFailed, "enable plugins.http_client")
        )?;
        let client = http.client().clone();
        ctx.register_named("billing", client)
    }
}

fn options() -> RunOptions {
    RunOptions::new().plugin(Box::new(Billing(
        PluginManifest::new("billing", "1", "Billing client")
    )))
}
```

在处理器中使用 `state.get_named::<rinfra_plugins::sdk::reqwest::Client>("billing")`。同一类型下名称不得重复，插件可从 `ctx.config().business` 读取自定义配置。

自定义缓存和限流器通过 `ctx.register_cache`、`ctx.register_ratelimiter` 注册。对已经连接的数据库，调用 `rinfra_plugins::store::register_store(ctx, "archive", store)?` 可同时注册通用接口、具体类型、健康探针和关闭回调。只需要抽象层时可用 `ctx.register_db` 并自行安排资源管理。见[双数据库集成示例](../rinfra-plugins/tests/integration_plugin_instances.rs)。

有后台任务的插件可按需注册两个回调。使用同步的 `ctx.add_stop_hook` 发出停止接收新工作的信号，避免在此处阻塞。使用异步的 `ctx.add_drain_hook` 等待在途任务完成，此时数据库等依赖仍然可用。直接调用 `PluginRegistry::shutdown_all` 也会执行这两个阶段。

所有等待回调执行完毕或超时后，运行时按构建顺序的逆序逐个清理插件。每个成功构建的插件先执行 `shutdown()`，随后执行该插件通过 `ctx.add_shutdown_hook` 注册的回调。构建失败的插件仍会运行此前注册的回调。单个清理失败或超时后继续清理其余资源。自行使用借用式 `PluginRegistry::build_all` 时，由调用方负责插件的 `shutdown()`，注册表仍管理回调。

---

## 插件执行顺序

内置插件按依赖关系排序。大致顺序：

1. Codec (JSON, Msgpack, Protobuf)
2. Cache (Memory → Redis → Multilevel)
3. MQ (InMemory / NATS / Redis Streams)
4. Store (Postgres / MySQL / SQLite)
5. Rate Limiter
6. Crypto (Key Providers → AES-GCM)
7. Script Engines
8. gRPC / tRPC
9. FileStore
10. HttpClient (+ CircuitBreaker)
11. Lock (Memory / Redis)
12. Timer (after Lock, for cluster-safe scheduling)
13. Audit
14. i18n
15. ConfigWatch (after Audit + i18n)
16. 用户自定义插件

用户通过 `RunOptions::plugin()` 注入的插件在内置插件之后执行。
