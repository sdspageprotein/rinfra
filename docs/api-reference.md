[中文文档](api-reference.zh-CN.md)

# Core API reference

This document lists all public traits, structs, and key functions in `rinfra-core` and `rinfra-plugins`.

---

## Table of contents

1. [Entry API](#entry-api)
2. [AppState](#appstate)
3. [Plugin system](#plugin-system)
4. [Networking](#networking)
5. [Data storage](#data-storage)
6. [Cache](#cache)
7. [Message queue](#message-queue)
8. [HTTP client](#http-client)
9. [Distributed lock](#distributed-lock)
10. [Timers](#timers)
11. [File storage](#file-storage)
12. [Audit logging](#audit-logging)
13. [Internationalization](#internationalization)
14. [Cryptography](#cryptography)
15. [Rate limiting](#rate-limiting)
16. [Resilience (circuit breaker / retry)](#resilience-circuit-breaker-retry)
17. [Script engine](#script-engine)
18. [Codecs](#codecs)
19. [Cluster](#cluster)
20. [Admin REST endpoints](#admin-rest-endpoints)
21. [Hot config reload](#hot-config-reload)
22. [Health checks](#health-checks)
23. [Error handling](#error-handling)
24. [API responses](#api-responses)

---

## Entry API

### `Infrastructure`

`Infrastructure::builder()` configures plugins in an existing Tokio service. `build().await?` returns the lifecycle owner. `state()` clones `Arc<AppState>` and `take_routers()` takes the plugin routes. Use `stop_accepting()` to stop intake and await `shutdown().await?` for cleanup. `InfrastructureBuilder` and `ApplicationBuilder` both support `provide`, `provide_managed` and `provide_store`. See [embedding and migration](embedding.md).

### `rinfra_plugins::run(opts: RunOptions)`

One-stop framework entry: parses CLI arguments, loads configuration, builds plugins, and starts all listeners.

### `RunOptions`

```rust
RunOptions::new()
    .http_router("listener-name", |state| Router)    // HTTP routing
    .tcp_handler("listener-name", Arc<dyn TcpHandler>) // TCP handler
    .ws_handler("listener-name", Arc<dyn WsHandler>)   // WebSocket handler
    .grpc_service("listener-name", |router| router)    // gRPC service
    .plugin(Box<dyn Plugin>)                            // custom plugin
    .metadata(vec![("key", "value")])                   // node metadata
    .extra_commands(|args, config, format| bool)        // custom CLI commands
```

### `Application` / `ApplicationBuilder`

Low-level builder (used inside `run()`; suitable for advanced direct use):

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

`Application` requires `runtime` and HTTP routes require `http-server`. `RunOptions` also supports `map_http_router`. With multiple HTTP listeners use `ctx.add_router_for("internal", router)` in plugins.

`Application::run_until(stop)` accepts a `Future<Output = ()>` as the shutdown signal. Use `app.run_until(token.cancelled()).await?` to let the host initiate shutdown and wait for asynchronous cleanup.

---

## AppState

Runtime access point for all framework capabilities. Injected via the Axum `State` extractor.

```rust
pub struct AppState {
    pub config: Arc<RinfraConfig>,   // full configuration
    pub started_at: Instant,         // process start time
}
```

### Convenience accessors

| Method | Return type | Related plugin |
|--------|-------------|----------------|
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
| `node_registry()` | `Option<&Arc<dyn NodeRegistry>>` | cluster (main **and** worker) |
| `node_status_writer()` | `Option<&Arc<dyn NodeStatusWriter>>` | cluster (main only under `embedded`; every node under `etcd`) |
| `cluster_backend()` | `Option<&Arc<dyn ClusterBackendReporter>>` | Provided by etcd or a plugin. Admin reports external discovery as unhealthy if the reporter is absent. |
| `health_checkers()` | `Option<&HealthCheckerRegistry>` | automatic |
| `uptime_secs()` | `u64` | — |

### Generic type map

```rust
// register an arbitrary type
state.set::<MyType>(value);

// read
let val: Option<&MyType> = state.get::<MyType>();

// check presence
let exists: bool = state.has::<MyType>();
```

---

## Plugin system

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

Context during plugin `build` for registering components.

```rust
ctx.config()                        // read configuration
ctx.set::<T>(value)                 // register arbitrary component
ctx.get::<T>()                      // read registered component
ctx.register_named("tenant", value)?
ctx.get_named::<T>("tenant")
ctx.register_db("analytics", db)?
ctx.default_db_as::<PostgresStore>()
ctx.bind_after_resolve(factory)
ctx.register_cache("sessions", cache)?
ctx.register_ratelimiter("upload", limiter)?
ctx.set_cache(Arc<dyn Cache>)       // register cache
ctx.set_store(Arc<dyn Store>)       // register store
ctx.set_message_bus(Arc<dyn MessageBus>)
ctx.set_db(Arc<dyn DbConnection>)
ctx.add_codec(Box<dyn Codec>)
ctx.add_health_checker(Arc<dyn HealthCheckable>)
ctx.add_shutdown_hook(|| async { Ok(()) })
```

Use `.plugin(...)` to append a plugin and `.replace_plugin(...)` to replace a built-in by name. See [native SDKs and named instances](plugins.md#native-sdks-and-named-instances).

### `HealthCheckable` trait

```rust
#[async_trait]
pub trait HealthCheckable: Send + Sync + 'static {
    fn name(&self) -> &str;                  // probe name
    async fn check(&self) -> HealthCheckResult;
}

// HealthCheckResult
HealthCheckResult::healthy()
HealthCheckResult::unhealthy("reason")
HealthCheckResult::degraded("reason")
```

---

## Networking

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
    fn order(&self) -> i32;        // lower values run closer to the handler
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

## Data storage

`GenericRepository` and entity queries require `repository`. `PostgresStore`, `MysqlStore` and `SqliteStore` support `from_pool`, `from_owned_pool` and `pool().await`.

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

### Specification pattern

```rust
let spec = EqSpec::new("status", "active")
    .and(LikeSpec::new("name", "%alice%"))
    .and(BetweenSpec::new("age", 18, 30));

let users = repo.find_by_spec(&spec, QueryOptions::default()).await?;
```

---

## Cache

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

## Message queue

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

## HTTP client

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

## Distributed lock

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

The built-in timer accepts cluster tasks only when the lock returns `true` from `supports_cluster()`. Custom backends should opt in only when separate processes coordinate through the same lock store.

---

## Timers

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

The default scope is `TimerScope::Node`. Calling `.scope(TimerScope::Cluster)` uses the task name as a shared ID. Use `.cluster_id(...)` to set both cluster scope and a stable ID.

### `TimerSchedule`

```rust
TimerSchedule::Delay { secs: 10 }
TimerSchedule::Interval { secs: 60 }
TimerSchedule::Cron { expr: "0 */5 * * * *".into() }
TimerSchedule::Once { at_unix_ms: 1_900_000_000_000 }
```

---

## File storage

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

## Audit logging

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

## Internationalization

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

## Cryptography

### `Crypto` trait

```rust
pub trait Crypto: Send + Sync + 'static {
    fn encrypt(&self, plaintext: &[u8]) -> Result<Vec<u8>, AppError>;
    fn decrypt(&self, ciphertext: &[u8]) -> Result<Vec<u8>, AppError>;
}
```

---

## Rate limiting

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

## Resilience (circuit breaker / retry)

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

## Script engine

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

## Codecs

### `Codec` trait

```rust
pub trait Codec: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn encode(&self, data: &[u8]) -> Result<Vec<u8>, AppError>;
    fn decode(&self, data: &[u8]) -> Result<Vec<u8>, AppError>;
}
```

---

## Cluster

### `NodeRegistry` trait

Available through `state.node_registry()` on both main and worker nodes, so
business code queries nodes the same way regardless of role.

```rust
#[async_trait]
pub trait NodeRegistry: Send + Sync + 'static {
    async fn get_node(&self, node_id: &str) -> Result<Option<NodeInfo>, AppError>;

    /// Every node, including `Offline` and `Draining`. Backs observability
    /// surfaces such as the admin node list.
    async fn list_nodes(&self) -> Result<Vec<NodeInfo>, AppError>;

    /// `Online` nodes matching `filter`. Use this for routing and load
    /// balancing; an empty result is not an error.
    async fn discover(&self, filter: &DiscoveryFilter) -> Result<Vec<NodeInfo>, AppError>;

    /// Flattened endpoints of all nodes matching `filter`.
    async fn discover_endpoints(&self, filter: &DiscoveryFilter) -> Result<Vec<Endpoint>, AppError>;
}
```

`discover()` and `discover_endpoints()` have default implementations built on
`list_nodes()`, so existing implementors keep compiling.

### `DiscoveryFilter`

Filter fields left as `None` are ignored. Service identity is matched against the
canonical metadata keys, exposed as constants so the spelling cannot drift from
the language SDKs.

```rust
// Online nodes advertising service.name = "web" with an HTTP endpoint
let filter = DiscoveryFilter::service("web").with_protocol("http");
let nodes = state.node_registry().unwrap().discover(&filter).await?;

// canonical metadata keys
METADATA_SERVICE_NAME    // "service.name"
METADATA_SERVICE_VERSION // "service.version"
METADATA_SERVICE_ZONE    // "service.zone"
```

### `NodeStatusWriter` trait

Present on the node owning the authoritative registry: the main node under the
`embedded` backend, and every node under the `etcd` backend.

```rust
#[async_trait]
pub trait NodeStatusWriter: Send + Sync + 'static {
    /// Returns `CLUSTER_NODE_NOT_FOUND` when the node is absent.
    async fn set_node_status(&self, node_id: &str, status: NodeStatus) -> Result<(), AppError>;
}
```

### `ServiceRegistrar` trait

The write side of discovery, implemented by whichever backend owns registration.
Application code rarely calls it — the runtime registers the local node on
startup — but the cluster TCP gateway routes SDK `Register` frames through it, so
both backends share one code path.

```rust
#[async_trait]
pub trait ServiceRegistrar: NodeStatusWriter {
    /// Registers or overwrites a node, returning a handle whose
    /// `liveness_token` is the initial etcd lease id (`0` for the embedded backend).
    async fn register(&self, node: &NodeInfo) -> Result<RegistrationHandle, AppError>;

    /// Refreshes liveness: lease keep-alive under etcd, `last_seen_unix_ms`
    /// under the embedded backend.
    async fn keep_alive(&self, handle: &RegistrationHandle) -> Result<(), AppError>;

    /// Removes the node. Absent nodes are not an error.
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

### Cluster admin endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/admin/cluster/nodes` | All nodes including `Offline` / `Draining`, each with `last_seen_unix_ms`; plus `mode` and `backend` |
| GET | `/api/admin/cluster/backend` | Which discovery backend this process assembled, and whether its data is trustworthy |
| POST | `/api/admin/cluster/nodes/{node_id}/status` | Manually set a node's status; body `{ "status": "Online" \| "Offline" \| "Draining" }` |

```bash
curl -s http://127.0.0.1:8080/api/admin/cluster/nodes | jq

curl -s http://127.0.0.1:8080/api/admin/cluster/backend | jq

# pull a node out of rotation without restarting it
curl -s -X POST http://127.0.0.1:8080/api/admin/cluster/nodes/w1/status \
  -H 'Content-Type: application/json' \
  -d '{"status":"Draining"}' | jq
```

`/cluster/nodes` reports `backend` alongside the existing `mode` and `nodes`
fields, taken from what the process actually assembled rather than echoed from
config:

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

`/cluster/backend` answers the question "is my discovery data trustworthy"
without depending on the node list being intact. The etcd-specific fields are
omitted entirely under the embedded backend, which has no endpoints, namespace or
lease to report:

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

`stale` means the local mirror may be outdated because etcd is unreachable;
reads keep serving the last known node list instead of failing, so `stale` is how
a caller learns to distrust them. `healthy` is the inverse of `stale` rather than
a fresh probe, since the watch connection is already the most sensitive detector
of a broken link this process has. Credentials have no field in this response and
therefore cannot appear in it.

Status values are matched case-insensitively. Errors: `CLUSTER_NODE_NOT_FOUND`
(404, unknown node or no registry in this process), `CLUSTER_NODE_STATUS_INVALID`
(400, value outside `Online` / `Offline` / `Draining`).

Cluster error codes added by the etcd backend: `CLUSTER_ETCD_UNREACHABLE` (503),
`CLUSTER_ETCD_LEASE_EXPIRED` (503), `CLUSTER_ETCD_KEY_CORRUPT` (500),
`CLUSTER_BACKEND_UNSUPPORTED` (500, unknown `backend` value or `etcd` requested
from a binary built without `--features cluster-etcd`).

---

## Admin REST endpoints

Every admin route is mounted under `/api/admin`. With
`plugins.admin.auth.enabled: true`, each route except those listed in
`plugins.admin.auth.exclude_paths` requires a token, passed either as
`Authorization: Bearer <token>` or `X-Admin-Token: <token>`. A request without a
token gets `401` / `ADMIN_TOKEN_MISSING`; an unknown or expired token gets
`401` / `ADMIN_TOKEN_INVALID`. Exclusion matches a path exactly or on a `/`
segment boundary, so excluding `/api/admin/health` does not expose
`/api/admin/healthz-dump`.

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/admin/info` | Package name, version, rustc version, OS, arch |
| GET | `/api/admin/health` | `status`, `uptime_secs`, and which of cache / store / message bus / rate limiter are wired up |
| GET | `/api/admin/config` | Config summary: app name and version, listener list, cluster mode and role, per-plugin enabled flags |
| GET | `/api/admin/plugins` | Every known plugin with its category and enabled flag |
| GET | `/api/admin/extensions` | Admin menu entries contributed by extensions |
| GET | `/api/admin/metrics` | Prometheus metrics parsed into JSON entries; empty when the metrics plugin is off |
| GET | `/api/admin/cache/{key}` | One cache entry as UTF-8, or `<binary N bytes>` for non-text values |
| POST | `/api/admin/cache/flush` | Request a cache flush |
| GET | `/api/admin/cluster/nodes` | Node list — see [Cluster](#cluster) |
| GET | `/api/admin/cluster/backend` | Assembled discovery backend — see [Cluster](#cluster) |
| POST | `/api/admin/cluster/nodes/{node_id}/status` | Set a node status — see [Cluster](#cluster) |
| GET | `/api/admin/tokens` | List admin tokens (metadata only, never the token itself) |
| POST | `/api/admin/tokens` | Create a token; the plaintext is returned exactly once |
| DELETE | `/api/admin/tokens/{id}` | Revoke a token |
| POST | `/api/admin/tokens/root/rotate` | Rotate the root token |

The `/tokens*` routes are mounted only when admin auth is enabled, and all four
require a `Root` token; an `Admin` token gets `403` / `FORBIDDEN`.

```bash
# with auth enabled
curl -s -H 'X-Admin-Token: <token>' http://127.0.0.1:8080/api/admin/info | jq

# without a token: 401 ADMIN_TOKEN_MISSING
curl -s http://127.0.0.1:8080/api/admin/info | jq
```

---

## Hot config reload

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

## Error handling

### `AppError`

```rust
pub struct AppError {
    pub code: ErrorCode,
    pub message: String,
}

// common ErrorCode variants
ErrorCode::Internal
ErrorCode::NotFound
ErrorCode::Unauthorized
ErrorCode::BadRequest
ErrorCode::Forbidden
ErrorCode::Conflict
ErrorCode::RateLimited
ErrorCode::CircuitBreakerOpen
// ... and more
```

In Axum handlers, `AppError` implements `IntoResponse` and returns structured JSON errors.

---

## API responses

### `ApiResponse<T>`

```rust
// success
ApiResponse::ok(data)

// error
ApiResponse::error(&app_error)

// error with i18n
ApiResponse::error_i18n(&app_error, &i18n, "zh-CN")
```

JSON shape:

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
