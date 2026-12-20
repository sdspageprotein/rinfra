[English](api-reference.md)

# 核心 API 参考

本文档列出 `rinfra-core` 和 `rinfra-plugins` 中所有公开 trait、struct 和关键函数。

---

## 目录

1. [入口 API](#入口-api)
2. [AppState](#appstate)
3. [Plugin 系统](#plugin-系统)
4. [网络层](#网络层)
5. [数据存储](#数据存储)
6. [缓存](#缓存)
7. [消息队列](#消息队列)
8. [HTTP 客户端](#http-客户端)
9. [分布式锁](#分布式锁)
10. [定时器](#定时器)
11. [文件存储](#文件存储)
12. [审计日志](#审计日志)
13. [国际化](#国际化)
14. [加密](#加密)
15. [限流](#限流)
16. [弹性（熔断/重试）](#弹性熔断重试)
17. [脚本引擎](#脚本引擎)
18. [编解码器](#编解码器)
19. [集群](#集群)
20. [Admin REST 端点](#admin-rest-端点)
21. [配置热更新](#配置热更新)
22. [健康检查](#健康检查)
23. [错误处理](#错误处理)
24. [API 响应](#api-响应)

---

## 入口 API

### `Infrastructure`

`Infrastructure::builder()` 可在已有 Tokio 服务中构建插件。`build().await?` 返回管理生命周期的宿主对象。`state()` 克隆 `Arc<AppState>`，`take_routers()` 取出路由。使用 `stop_accepting()` 停止接收工作，最后等待 `shutdown().await?`。`InfrastructureBuilder` 与 `ApplicationBuilder` 都提供 `provide`、`provide_managed` 和 `provide_store`，详见[嵌入与迁移](embedding.zh-CN.md)。

### `rinfra_plugins::run(opts: RunOptions)`

框架一站式入口。解析 CLI 参数、加载配置、构建插件、启动所有 listener。

### `RunOptions`

```rust
RunOptions::new()
    .http_router("listener-name", |state| Router)    // HTTP 路由
    .tcp_handler("listener-name", Arc<dyn TcpHandler>) // TCP 处理器
    .ws_handler("listener-name", Arc<dyn WsHandler>)   // WebSocket 处理器
    .grpc_service("listener-name", |router| router)    // gRPC 服务
    .plugin(Box<dyn Plugin>)                            // 自定义插件
    .metadata(vec![("key", "value")])                   // 节点元数据
    .extra_commands(|args, config, format| bool)        // 自定义 CLI 命令
```

### `Application` / `ApplicationBuilder`

底层构建器（`run()` 内部使用，高级用法可直接使用）：

```rust
Application::builder()
    .config_path("config/custom.yaml")
    .plugin(Box::new(MyPlugin))
    .http_router("main", |state| router)
    .map_http_router("main", |r| r.layer(layer))
    .tcp_handler("tcp", handler)
    .http_middleware(Arc::new(MyMiddleware))
    .tcp_middleware(Arc::new(MyTcpMiddleware))
    .byte_transform(Arc::new(MyTransform))
    .build()?
    .run().await?;
```

`Application` 需要 `runtime`，HTTP 路由需要 `http-server`。`RunOptions` 同样支持 `map_http_router`。多个 HTTP 监听器下，插件使用 `ctx.add_router_for("internal", router)` 指定目标。

`Application::run_until(stop)` 接收一个 `Future<Output = ()>` 作为关闭信号。可使用 `app.run_until(token.cancelled()).await?` 让宿主控制退出并等待异步清理。

---

## AppState

所有框架能力的运行时访问入口。通过 Axum `State` 提取器注入。

```rust
pub struct AppState {
    pub config: Arc<RinfraConfig>,   // 完整配置
    pub started_at: Instant,         // 启动时间
}
```

### 便捷访问器

| 方法 | 返回类型 | 对应插件 |
|------|---------|---------|
| `cache()` | `Option<&Arc<dyn Cache>>` | cache.* |
| `store()` | `Option<&Arc<dyn Store>>` | store.* |
| `db()` | `Option<&Arc<dyn DbConnection>>` | store.* |
| `db_named(name)` | `Option<&Arc<dyn DbConnection>>` | store.* |
| `cache_named(name)` | `Option<&Arc<dyn Cache>>` | cache.* |
| `ratelimiter_named(name)` | `Option<&Arc<dyn RateLimiter>>` | ratelimit.* |
| `get_named::<T>(name)` | `Option<&T>` | PluginContext |
| `stores()` | `Option<&StoreRegistry>` | store.* |
| `message_bus()` | `Option<&Arc<dyn MessageBus>>` | mq.* |
| `ratelimiter()` | `Option<&Arc<dyn RateLimiter>>` | ratelimit.* |
| `crypto()` | `Option<&Arc<dyn Crypto>>` | crypto.aesgcm |
| `http_client()` | `Option<&Arc<dyn HttpClient>>` | http_client |
| `distributed_lock()` | `Option<&Arc<dyn DistributedLock>>` | lock |
| `file_store()` | `Option<&Arc<dyn FileStore>>` | file_store |
| `audit_logger()` | `Option<&Arc<dyn AuditLogger>>` | audit |
| `i18n()` | `Option<&Arc<dyn I18n>>` | i18n |
| `config_watcher()` | `Option<&Arc<dyn ConfigWatcher>>` | config_watch |
| `script_engine()` | `Option<&Arc<dyn ScriptEngine>>` | script.* |
| `script_engines()` | `Option<&ScriptEngineRegistry>` | script.* |
| `codecs()` | `Option<&CodecRegistry>` | codec.* |
| `node_registry()` | `Option<&Arc<dyn NodeRegistry>>` | cluster（Main **与** Worker 均可用） |
| `node_status_writer()` | `Option<&Arc<dyn NodeStatusWriter>>` | cluster（`embedded` 下仅 Main；`etcd` 下每个节点都有） |
| `cluster_backend()` | `Option<&Arc<dyn ClusterBackendReporter>>` | etcd 或外部插件提供，external 缺少报告器时管理端按不健康处理 |
| `health_checkers()` | `Option<&HealthCheckerRegistry>` | 自动 |
| `uptime_secs()` | `u64` | — |

### 泛型类型映射

```rust
// 注册任意类型
state.set::<MyType>(value);

// 读取
let val: Option<&MyType> = state.get::<MyType>();

// 检查
let exists: bool = state.has::<MyType>();
```

---

## Plugin 系统

### `Plugin` trait

```rust
#[async_trait]
pub trait Plugin: Send + Sync + 'static {
    fn manifest(&self) -> &PluginManifest;
    fn validate(&self, config: &RinfraConfig) -> Result<(), AppError> { Ok(()) }
    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError>;
    async fn shutdown(&self) -> Result<(), AppError> { Ok(()) }
}
```

### `PluginContext`

插件 build 阶段的上下文，用于注册组件。

```rust
ctx.config()                        // 读取配置
ctx.set::<T>(value)                 // 注册任意组件
ctx.get::<T>()                      // 读取已注册组件
ctx.register_named("tenant", value)?
ctx.get_named::<T>("tenant")
ctx.register_db("analytics", db)?
ctx.default_db_as::<PostgresStore>()
ctx.bind_after_resolve(factory)
ctx.register_cache("sessions", cache)?
ctx.register_ratelimiter("upload", limiter)?
ctx.set_cache(Arc<dyn Cache>)       // 注册缓存
ctx.set_store(Arc<dyn Store>)       // 注册存储
ctx.set_message_bus(Arc<dyn MessageBus>)
ctx.set_db(Arc<dyn DbConnection>)
ctx.add_codec(Box<dyn Codec>)
ctx.add_health_checker(Arc<dyn HealthCheckable>)
ctx.add_shutdown_hook(|| async { Ok(()) })
```

通过 `.plugin(...)` 追加插件，或用 `.replace_plugin(...)` 同名替换内置插件。参见[原生 SDK 与命名实例](plugins.zh-CN.md#原生-sdk-与命名实例)。

### `HealthCheckable` trait

```rust
#[async_trait]
pub trait HealthCheckable: Send + Sync + 'static {
    fn name(&self) -> &str;                  // 探针名
    async fn check(&self) -> HealthCheckResult;
}

// HealthCheckResult
HealthCheckResult::healthy()
HealthCheckResult::unhealthy("reason")
HealthCheckResult::degraded("reason")
```

---

## 网络层

### `TcpHandler` trait

```rust
#[async_trait]
pub trait TcpHandler: Send + Sync + 'static {
    async fn on_connect(&self, ctx: &TcpContext) -> Result<(), AppError> { Ok(()) }
    async fn on_message(&self, ctx: &TcpContext, data: Vec<u8>) -> Result<Option<Vec<u8>>, AppError>;
    async fn on_disconnect(&self, ctx: &TcpContext) -> Result<(), AppError> { Ok(()) }
}

pub struct TcpContext {
    pub peer: SocketAddr,
    pub listener_name: String,
}
```

### `TcpMiddleware` trait

```rust
#[async_trait]
pub trait TcpMiddleware: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn order(&self) -> i32;
    async fn on_connect(&self, ctx: &TcpContext) -> Result<(), AppError> { Ok(()) }
    async fn on_inbound(&self, ctx: &TcpContext, data: Vec<u8>) -> Result<Option<Vec<u8>>, AppError> { Ok(Some(data)) }
    async fn on_outbound(&self, ctx: &TcpContext, data: Vec<u8>) -> Result<Option<Vec<u8>>, AppError> { Ok(Some(data)) }
    async fn on_disconnect(&self, ctx: &TcpContext) {}
}
```

### `HttpMiddleware` trait

```rust
pub trait HttpMiddleware: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn order(&self) -> i32;        // 越小越靠近 handler
    fn apply(&self, router: Box<dyn Any>) -> Result<Box<dyn Any>, AppError>;
}
```

### `WsHandler` trait

```rust
#[async_trait]
pub trait WsHandler: Send + Sync + 'static {
    async fn on_open(&self, conn_id: u64, sender: WsSender);
    async fn on_message(&self, conn_id: u64, msg: WsMessage);
    async fn on_close(&self, conn_id: u64);
}
```

### `ByteTransform` trait

```rust
pub trait ByteTransform: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn decode(&self, data: Vec<u8>) -> Result<Vec<u8>, AppError>;
    fn encode(&self, data: Vec<u8>) -> Result<Vec<u8>, AppError>;
}
```

---

## 数据存储

`GenericRepository` 和实体查询接口归属 `repository` 功能。`PostgresStore`、`MysqlStore`、`SqliteStore` 均支持 `from_pool`、`from_owned_pool` 和 `pool().await`。

### `Store` trait

```rust
#[async_trait]
pub trait Store: Send + Sync + 'static {
    async fn connect(&self) -> Result<(), AppError>;
    async fn disconnect(&self) -> Result<(), AppError>;
    async fn health_check(&self) -> Result<bool, AppError>;
}
```

### `DbConnection` trait

```rust
#[async_trait]
pub trait DbConnection: Store {
    fn dialect(&self) -> SqlDialect { SqlDialect::Postgres }
    async fn executor(&self) -> Result<Box<dyn DbExecutor>, AppError>;
    async fn begin(&self) -> Result<Box<dyn Transaction>, AppError>;
    async fn query_returning(&self, sql: &str, params: &[DbValue]) -> Result<Vec<DbRow>, AppError> {
        let tx = self.begin().await?;
        let rows = tx.query(sql, params).await;
        tx.finish(rows).await
    }
}

#[async_trait]
pub trait DbExecutor: Send + Sync {
    async fn execute(&self, sql: &str, params: &[DbValue]) -> Result<u64, AppError>;
    async fn query(&self, sql: &str, params: &[DbValue]) -> Result<Vec<DbRow>, AppError>;
    async fn query_one(&self, sql: &str, params: &[DbValue]) -> Result<Option<DbRow>, AppError>;
}
```

### `Repository<E>` trait

```rust
#[async_trait]
pub trait Repository<E: Entity>: Send + Sync {
    async fn find_by_id(&self, id: &E::Id) -> Result<Option<E>, AppError>;
    async fn find_all(&self, opts: QueryOptions) -> Result<Vec<E>, AppError>;
    async fn find_by_spec(&self, spec: &dyn Specification, opts: QueryOptions) -> Result<Vec<E>, AppError>;
    async fn count(&self, spec: &dyn Specification) -> Result<i64, AppError>;
    async fn save(&self, entity: &E) -> Result<(), AppError>;
    async fn delete(&self, id: &E::Id) -> Result<bool, AppError>;
}
```

### Specification 模式

```rust
let spec = EqSpec::new("status", "active")
    .and(LikeSpec::new("name", "%alice%"))
    .and(BetweenSpec::new("age", 18, 30));

let users = repo.find_by_spec(&spec, QueryOptions::default()).await?;
```

---

## 缓存

### `Cache` trait

```rust
#[async_trait]
pub trait Cache: Send + Sync + 'static {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, AppError>;
    async fn set(&self, key: &str, value: Vec<u8>) -> Result<(), AppError>;
    async fn set_with_ttl(&self, key: &str, value: Vec<u8>, ttl: Duration) -> Result<(), AppError>;
    async fn delete(&self, key: &str) -> Result<(), AppError>;
    async fn exists(&self, key: &str) -> Result<bool, AppError>;
}
```

---

## 消息队列

### `MessageBus` trait

```rust
#[async_trait]
pub trait MessageBus: Send + Sync + 'static {
    async fn publish(&self, topic: &str, payload: &[u8]) -> Result<(), AppError>;
    async fn subscribe(&self, topic: &str) -> Result<MessageReceiverImpl, AppError>;
    async fn unsubscribe(&self, topic: &str) -> Result<(), AppError>;
    async fn health_check(&self) -> Result<bool, AppError> { Ok(true) }
    async fn close(&self) -> Result<(), AppError> { Ok(()) }
}
```

---

## HTTP 客户端

### `HttpClient` trait

```rust
#[async_trait]
pub trait HttpClient: Send + Sync + 'static {
    async fn request(&self, req: HttpRequest) -> Result<HttpResponse, AppError>;
    async fn get(&self, url: &str) -> Result<HttpResponse, AppError>;
    async fn post(&self, url: &str, body: Vec<u8>) -> Result<HttpResponse, AppError>;
}

pub struct HttpRequest {
    pub method: HttpMethod,
    pub url: String,
    pub headers: HashMap<String, String>,
    pub body: Option<Vec<u8>>,
}

pub struct HttpResponse {
    pub status: u16,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}
```

---

## 分布式锁

### `DistributedLock` trait

```rust
#[async_trait]
pub trait DistributedLock: Send + Sync + 'static {
    fn lock_name(&self) -> &str;
    fn supports_cluster(&self) -> bool {
        false
    }
    async fn try_acquire(&self, key: &str, ttl_secs: u64) -> Result<Option<LockHandle>, AppError>;
    async fn acquire(
        &self,
        key: &str,
        ttl_secs: u64,
        wait_timeout_secs: u64,
    ) -> Result<LockHandle, AppError>;
    async fn release(&self, handle: &LockHandle) -> Result<bool, AppError>;
    async fn extend(&self, handle: &LockHandle, ttl_secs: u64) -> Result<bool, AppError>;
}

pub struct LockHandle {
    pub key: String,
    pub token: String,
    pub acquired_at_ms: u64,
}
```

内置定时器只在锁的 `supports_cluster()` 返回 `true` 时接受集群任务。自定义锁应确保不同进程通过同一个后端协调后，再覆写该方法并返回 `true`。

---

## 定时器

### `TimerEngine` trait

```rust
#[async_trait]
pub trait TimerEngine: Send + Sync + 'static {
    fn engine_name(&self) -> &str;
    async fn schedule(&self, task: TimerTask, handler: Arc<dyn TimerHandler>) -> Result<(), AppError>;
    async fn cancel(&self, task_id: &str) -> Result<bool, AppError>;
    async fn list_tasks(&self) -> Vec<TimerTaskInfo>;
    async fn shutdown(&self) -> Result<(), AppError>;
}
```

### `TimerTask`

```rust
let task = TimerTask::new("report", TimerSchedule::Interval { secs: 60 }, vec![])
    .cluster_id("billing.report")
    .lock_ttl(300);
```

默认使用 `TimerScope::Node`。调用 `.scope(TimerScope::Cluster)` 时使用任务名作为跨节点 ID，或用 `.cluster_id(...)` 同时指定集群模式和稳定 ID。

### `TimerSchedule`

```rust
TimerSchedule::Delay { secs: 10 }
TimerSchedule::Interval { secs: 60 }
TimerSchedule::Cron { expr: "0 */5 * * * *".into() }
TimerSchedule::Once { at_unix_ms: 1_900_000_000_000 }
```

---

## 文件存储

### `FileStore` trait

```rust
#[async_trait]
pub trait FileStore: Send + Sync + 'static {
    async fn put(&self, path: &str, data: Vec<u8>) -> Result<(), AppError>;
    async fn get(&self, path: &str) -> Result<Vec<u8>, AppError>;
    async fn delete(&self, path: &str) -> Result<(), AppError>;
    async fn exists(&self, path: &str) -> Result<bool, AppError>;
    async fn list(&self, prefix: &str) -> Result<Vec<FileInfo>, AppError>;
    async fn metadata(&self, path: &str) -> Result<FileInfo, AppError>;
}
```

---

## 审计日志

### `AuditLogger` trait

```rust
#[async_trait]
pub trait AuditLogger: Send + Sync + 'static {
    async fn log(&self, event: AuditEvent) -> Result<(), AppError>;
    async fn query(&self, filter: AuditFilter) -> Result<Vec<AuditEvent>, AppError>;
}
```

### `AuditEvent`

```rust
AuditEvent::new("actor", "action", "resource", AuditOutcome::Success)
    .resource_id("123")
    .ip("192.168.1.1")
    .details(serde_json::json!({ "key": "value" }))
```

---

## 国际化

### `I18n` trait

```rust
pub trait I18n: Send + Sync + 'static {
    fn t(&self, key: &str, locale: &str) -> String;
    fn t_args(&self, key: &str, locale: &str, args: &[(&str, &str)]) -> String;
    fn available_locales(&self) -> Vec<String>;
    fn default_locale(&self) -> &str;
}
```

---

## 加密

### `Crypto` trait

```rust
pub trait Crypto: Send + Sync + 'static {
    fn encrypt(&self, plaintext: &[u8]) -> Result<Vec<u8>, AppError>;
    fn decrypt(&self, ciphertext: &[u8]) -> Result<Vec<u8>, AppError>;
}
```

---

## 限流

### `RateLimiter` trait

```rust
#[async_trait]
pub trait RateLimiter: Send + Sync + 'static {
    async fn check(&self, key: &str) -> Result<RateLimitResult, AppError>;
    async fn reset(&self, key: &str) -> Result<(), AppError>;
}

pub enum RateLimitResult {
    Allowed,
    Limited,
}
```

---

## 弹性（熔断/重试）

### `CircuitBreaker`

```rust
let breaker = CircuitBreaker::new("name", CircuitBreakerConfig {
    failure_threshold: 5,
    success_threshold: 3,
    open_duration_secs: 30,
});

if breaker.allow_request() {
    match do_work().await {
        Ok(_) => breaker.record_success(),
        Err(_) => breaker.record_failure(),
    }
}
```

### `RetryPolicy`

```rust
let policy = RetryPolicy::new(3, RetryStrategy::Exponential {
    base_ms: 100,
    max_ms: 5000,
});

let result = rinfra_plugins::resilience::with_retry(&policy, || async {
    http_client.get("https://api.example.com").await
}).await;
```

---

## 脚本引擎

### `ScriptEngine` trait

```rust
#[async_trait]
pub trait ScriptEngine: Send + Sync + 'static {
    fn name(&self) -> &str;
    async fn execute(&self, script: &str, input: &str) -> Result<ScriptOutput, AppError>;
}

pub struct ScriptOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
}
```

---

## 编解码器

### `Codec` trait

```rust
pub trait Codec: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn encode(&self, data: &[u8]) -> Result<Vec<u8>, AppError>;
    fn decode(&self, data: &[u8]) -> Result<Vec<u8>, AppError>;
}
```

---

## 集群

### `NodeRegistry` trait

Main 与 Worker 节点都通过 `state.node_registry()` 拿到该句柄，业务代码无需按角色分叉。

```rust
#[async_trait]
pub trait NodeRegistry: Send + Sync + 'static {
    async fn get_node(&self, node_id: &str) -> Result<Option<NodeInfo>, AppError>;

    /// 全量节点，含 `Offline` 与 `Draining`。用于可观测性场景，
    /// 例如 Admin 节点列表。
    async fn list_nodes(&self) -> Result<Vec<NodeInfo>, AppError>;

    /// 匹配 `filter` 的 `Online` 节点。路由与负载均衡应使用此方法；
    /// 返回空列表不算错误。
    async fn discover(&self, filter: &DiscoveryFilter) -> Result<Vec<NodeInfo>, AppError>;

    /// 匹配 `filter` 的所有节点的端点展平结果。
    async fn discover_endpoints(&self, filter: &DiscoveryFilter) -> Result<Vec<Endpoint>, AppError>;
}
```

`discover()` 与 `discover_endpoints()` 都基于 `list_nodes()` 提供默认实现，既有实现者无需改动即可编译。

### `DiscoveryFilter`

值为 `None` 的字段被忽略。服务标识按约定的元数据键匹配，这些键以常量形式导出，避免与各语言 SDK 的拼写产生漂移。

```rust
// service.name = "web" 且带 HTTP 端点的 Online 节点
let filter = DiscoveryFilter::service("web").with_protocol("http");
let nodes = state.node_registry().unwrap().discover(&filter).await?;

// 约定的元数据键
METADATA_SERVICE_NAME    // "service.name"
METADATA_SERVICE_VERSION // "service.version"
METADATA_SERVICE_ZONE    // "service.zone"
```

### `NodeStatusWriter` trait

持有权威注册表的节点提供该句柄：`embedded` 后端下仅 Main，`etcd` 后端下每个节点都有。

```rust
#[async_trait]
pub trait NodeStatusWriter: Send + Sync + 'static {
    /// 节点不存在时返回 `CLUSTER_NODE_NOT_FOUND`。
    async fn set_node_status(&self, node_id: &str, status: NodeStatus) -> Result<(), AppError>;
}
```

### `ServiceRegistrar` trait

服务发现的写侧，由持有注册权的后端实现。业务代码通常不需要直接调用它（本节点的注册由 runtime
在启动时完成），但集群 TCP 网关会把 SDK 的 `Register` 帧转发到该 trait，从而让两种后端共用同一条
代码路径。

```rust
#[async_trait]
pub trait ServiceRegistrar: NodeStatusWriter {
    /// 注册或覆盖一个节点，返回的句柄中 `liveness_token` 为初始 etcd 租约 ID
    /// （`embedded` 后端恒为 `0`）。
    async fn register(&self, node: &NodeInfo) -> Result<RegistrationHandle, AppError>;

    /// 刷新存活状态：etcd 后端为租约续租，embedded 后端为刷新
    /// `last_seen_unix_ms`。
    async fn keep_alive(&self, handle: &RegistrationHandle) -> Result<(), AppError>;

    /// 移除节点。目标不存在不算错误。
    async fn deregister(&self, node_id: &str) -> Result<(), AppError>;

    async fn on_connection_lost(&self, node_id: &str) -> Result<(), AppError> {
        self.deregister(node_id).await
    }

    async fn set_registration_status(&self, handle: &RegistrationHandle, status: NodeStatus)
        -> Result<(), AppError> {
        self.set_node_status(&handle.node_id, status).await
    }

    async fn deregister_registration(&self, handle: &RegistrationHandle) -> Result<(), AppError> {
        self.deregister(&handle.node_id).await
    }

    async fn on_registration_lost(&self, handle: &RegistrationHandle) -> Result<(), AppError> {
        self.on_connection_lost(&handle.node_id).await
    }
}
```

### 集群 Admin 端点

| 方法 | 路径 | 描述 |
|------|------|------|
| GET | `/api/admin/cluster/nodes` | 全量节点（含 `Offline` / `Draining`），每项带 `last_seen_unix_ms`；另含 `mode` 与 `backend` |
| GET | `/api/admin/cluster/backend` | 本进程实际装配的服务发现后端，以及其数据是否可信 |
| POST | `/api/admin/cluster/nodes/{node_id}/status` | 手动设置节点状态；请求体 `{ "status": "Online" \| "Offline" \| "Draining" }` |

```bash
curl -s http://127.0.0.1:8080/api/admin/cluster/nodes | jq

curl -s http://127.0.0.1:8080/api/admin/cluster/backend | jq

# 不重启节点即摘除流量
curl -s -X POST http://127.0.0.1:8080/api/admin/cluster/nodes/w1/status \
  -H 'Content-Type: application/json' \
  -d '{"status":"Draining"}' | jq
```

`/cluster/nodes` 在既有的 `mode` 与 `nodes` 之外新增 `backend` 字段，取值来自进程实际装配的后端，
而非直接回显配置：

```json
{
  "code": "OK",
  "data": {
    "mode": "cluster",
    "backend": "etcd",
    "nodes": [ { "id": "w1", "role": "Worker", "status": "Online", "last_seen_unix_ms": 1755000000000, "endpoints": [], "metadata": {} } ]
  },
  "message": "ok"
}
```

`/cluster/backend` 回答「当前的服务发现数据是否可信」，且不依赖节点列表本身完好。`embedded`
后端下 etcd 专属字段整体省略——该后端没有 endpoints、namespace 与租约可报告，输出为 null 反而
会让人误以为有：

```json
{ "code": "OK", "data": { "backend": "embedded", "healthy": true, "stale": false }, "message": "ok" }
```

```json
{
  "code": "OK",
  "data": {
    "backend": "etcd",
    "healthy": false,
    "stale": true,
    "endpoints": ["http://127.0.0.1:2379"],
    "namespace": "/rinfra",
    "lease_ttl_secs": 15,
    "last_sync_unix_ms": 1755000000000
  },
  "message": "ok"
}
```

`stale` 表示 etcd 不可达、本地镜像可能已过期；此时读取仍会返回最后一份已知节点列表而不是报错，
因此 `stale` 就是调用方判断「这份数据还能不能信」的依据。`healthy` 取 `stale` 的反面而非另发一次
探测请求，因为 watch 连接本身已经是本进程对链路故障最敏感的探测器。该响应中不存在承载凭据的字段，
因此也就不可能泄露凭据。

状态值大小写不敏感。错误码：`CLUSTER_NODE_NOT_FOUND`（404，节点不存在或本进程没有注册表）、`CLUSTER_NODE_STATUS_INVALID`（400，取值不在 `Online` / `Offline` / `Draining` 之内）。

etcd 后端新增的集群错误码：`CLUSTER_ETCD_UNREACHABLE`（503）、`CLUSTER_ETCD_LEASE_EXPIRED`（503）、
`CLUSTER_ETCD_KEY_CORRUPT`（500）、`CLUSTER_BACKEND_UNSUPPORTED`（500，`backend` 取值未知，
或在未启用 `--features cluster-etcd` 的二进制中请求了 `etcd`）。

---

## Admin REST 端点

所有 admin 路由都挂载在 `/api/admin` 之下。当 `plugins.admin.auth.enabled: true`
时，除 `plugins.admin.auth.exclude_paths` 中列出的路径外，每个路由都需要令牌，可通过
`Authorization: Bearer <token>` 或 `X-Admin-Token: <token>` 传入。不带令牌返回
`401` / `ADMIN_TOKEN_MISSING`；令牌未知或已过期返回 `401` / `ADMIN_TOKEN_INVALID`。
排除项按「完全相等」或「按 `/` 段边界」匹配，因此排除 `/api/admin/health` 不会连带
放行 `/api/admin/healthz-dump`。

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/admin/info` | 包名、版本、rustc 版本、操作系统、架构 |
| GET | `/api/admin/health` | `status`、`uptime_secs`，以及缓存 / 存储 / 消息总线 / 限流器是否已装配 |
| GET | `/api/admin/config` | 配置摘要：应用名与版本、监听器列表、集群模式与角色、各插件启用状态 |
| GET | `/api/admin/plugins` | 全部已知插件及其分类与启用状态 |
| GET | `/api/admin/extensions` | 扩展注册的 admin 菜单项 |
| GET | `/api/admin/metrics` | 解析为 JSON 条目的 Prometheus 指标；metrics 插件关闭时为空 |
| GET | `/api/admin/cache/{key}` | 按 UTF-8 返回单条缓存值；非文本时返回 `<binary N bytes>` |
| POST | `/api/admin/cache/flush` | 请求清空缓存 |
| GET | `/api/admin/cluster/nodes` | 节点列表 —— 见 [集群](#集群) |
| GET | `/api/admin/cluster/backend` | 实际装配的服务发现后端 —— 见 [集群](#集群) |
| POST | `/api/admin/cluster/nodes/{node_id}/status` | 设置节点状态 —— 见 [集群](#集群) |
| GET | `/api/admin/tokens` | 列出控制令牌（仅元数据，绝不返回令牌本身） |
| POST | `/api/admin/tokens` | 创建令牌；明文仅返回一次 |
| DELETE | `/api/admin/tokens/{id}` | 吊销令牌 |
| POST | `/api/admin/tokens/root/rotate` | 轮换 root 令牌 |

`/tokens*` 四个路由仅在 admin 鉴权开启时挂载，且都要求 `Root` 令牌；`Admin` 令牌
会得到 `403` / `FORBIDDEN`。

```bash
# 已开启鉴权
curl -s -H 'X-Admin-Token: <token>' http://127.0.0.1:8080/api/admin/info | jq

# 不带令牌：401 ADMIN_TOKEN_MISSING
curl -s http://127.0.0.1:8080/api/admin/info | jq
```

---

## 配置热更新

### `ConfigWatcher` trait

```rust
#[async_trait]
pub trait ConfigWatcher: Send + Sync + 'static {
    fn add_handler(&self, handler: Arc<dyn OnConfigReload>);
    async fn start(&self) -> Result<(), AppError>;
    async fn stop(&self) -> Result<(), AppError>;
}

#[async_trait]
pub trait OnConfigReload: Send + Sync + 'static {
    fn name(&self) -> &str;
    async fn on_reload(&self, new_config: &RinfraConfig);
}
```

---

## 错误处理

### `AppError`

```rust
pub struct AppError {
    pub code: ErrorCode,
    pub message: String,
}

// 常用 ErrorCode
ErrorCode::Internal
ErrorCode::NotFound
ErrorCode::Unauthorized
ErrorCode::BadRequest
ErrorCode::Forbidden
ErrorCode::Conflict
ErrorCode::RateLimited
ErrorCode::CircuitBreakerOpen
// ... 更多
```

在 Axum handler 中，`AppError` 自动实现 `IntoResponse`，返回结构化 JSON 错误。

---

## API 响应

### `ApiResponse<T>`

```rust
// 成功
ApiResponse::ok(data)

// 错误
ApiResponse::error(&app_error)

// 带 i18n 错误
ApiResponse::error_i18n(&app_error, &i18n, "zh-CN")
```

JSON 格式：

```json
{
  "success": true,
  "data": { ... },
  "error": null
}

{
  "success": false,
  "data": null,
  "error": {
    "code": "NOT_FOUND",
    "message": "Resource not found"
  }
}
```
