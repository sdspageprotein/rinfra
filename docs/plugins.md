[中文文档](plugins.zh-CN.md)

# Plugin system

All infrastructure capabilities in rinfra are provided as plugins. Plugins are built automatically at application startup and are enabled or disabled according to YAML configuration.

---

## Plugin lifecycle

```text
ApplicationBuilder::build()      Select plugins and replacements
Application::run()               Bind listeners
  PluginRegistry::build_owned()  Build plugins in order and resolve defaults
  PluginContext::into_app_parts()  Transfer components to AppState
  Prepare all HTTP routers and middleware
  Register the cluster node, serve requests and await shutdown
  PluginRegistry::stop_accepting()  Signal producers to stop
  Wait for network requests to finish
  PluginRegistry::shutdown_all()  Drain background work, then release dependencies in reverse order
```

When embedding rinfra, pass a shutdown signal with `app.run_until(shutdown.cancelled()).await?`. Await completion for asynchronous cleanup. Dropping the running future invokes synchronous stop hooks and requests cancellation of in-flight built-in timer handlers.

## Native SDKs and named instances

Use `db()` or `db_named("postgres")` for common queries. For PostgreSQL types, native transactions or streaming, obtain the SQLx pool from the same instance. Both paths are available with the `postgres` feature.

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

The PostgreSQL executor and transaction paths separate cached statements by ordered parameter types. PostgreSQL infers the type of `DbValue::Null` from context such as a target column. Use an explicit cast like `$1::integer` if the context is ambiguous. With native SQLx 0.8, keep the Rust type of each parameter position stable for a given SQL string and use `Option<T>` for nullable parameters.

PostgreSQL `NUMERIC` and `DECIMAL` map to `DbValue::Text` with full precision and trailing zeros. SQL nulls remain `DbValue::Null`. Use SQLx through the shared pool for native decimal types.

When the PostgreSQL pool executor detects a standalone `RETURNING` keyword or a `WITH` followed by `INSERT`, `UPDATE`, `DELETE` or `MERGE`, `query` and `query_one` decode every result into a `DbRow` inside a transaction before committing. `query_one` returns only the first row, so account for memory use on bulk writes. A keyword in a comment or literal can trigger an extra transaction. Use `db.query_returning(sql, params)` explicitly for stored functions with hidden writes. Use `db.begin()` if application mapping or validation must succeed before commit.

In an explicit PostgreSQL transaction, a failed statement can abort the entire transaction. `commit()` returns an error if it is still aborted. To retain earlier writes after an optional step fails, create a savepoint before the step and use `ROLLBACK TO SAVEPOINT` on failure.

`STORE_DECODE_FAILED` indicates a column decoding failure. The automatic transaction rolls back first. On `STORE_OUTCOME_UNKNOWN`, check the result using a business idempotency key before retrying a write.

SQLite pool executors can commit writes before `query` or `query_one` decodes the rows. Verify the write before retrying after a decode error. For writes with `RETURNING`, use `db.query_returning(sql, params).await?` even for a single row. It decodes all rows in a transaction and rolls back on a decoding error. Use `db.begin()` when application validation must also succeed before commit.

Use `state.default_db_as::<PostgresStore>()` to select the same pool as `db()`, or `ctx.default_db_as::<PostgresStore>()` inside a deferred factory. Both return `None` when no default is selected, its driver differs, or it was registered only via `register_db`.

With an explicit `plugins.store.default`, `get::<Arc<PostgresStore>>()` also requires a matching default. Without a pin it can still return a unique concrete instance of that driver. Use `get_named` for other pools. Let the framework close the shared pool. If a transaction requires native operations, start it with `pool.begin()` and keep using that transaction. A new connection will not join an existing transaction.

During plugin construction, use `ctx.db_named("archive")` or `ctx.get_named::<Arc<PostgresStore>>("archive")` to access a registered instance. The default is selected after registration. For a business client that depends on that selection, register a factory inside `build`. Factories run in order once all providers and required services have been resolved. Use a distinct business type for each factory. A collision with an existing component or reserved database binding stops startup, as does a factory error.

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

Handlers can access the client through `state.get::<Reports>()`.

`rinfra_plugins::sdk` re-exports SDKs according to enabled features. For additional SQLx types, enable the relevant features on a compatible version in the application's Cargo.toml.

| T in `state.get::<Arc<T>>()` | Native adapter access |
|---|---|
| `PostgresStore`, `MysqlStore`, `SqliteStore` | `pool().await?` |
| `MemoryCache` | `inner()` → Moka (`cache::MemoryEntry`) |
| `RedisCache` | `connection().await?`, `key(logical_key)` |
| `RedisLock`, `RedisRateLimiter` | `connection().await?` |
| `mq::RedisStreamBus` | `connection()`, `client()` |
| `mq::NatsBus` | `client()`, `jetstream()` |
| `http_client::ReqwestHttpClient` | `client()` → reqwest |

Native calls bypass adapter policies such as slow SQL logging, HTTP retries, circuit breaking and response limits. Apply Redis key prefixes explicitly and use a dedicated connection for blocking commands. By default, multilevel mode shares `memory` and `redis`. Enable `isolated_l1` to use a private L1. A direct write to one layer can leave the other stale.

---

## Plugin reference

### Data store

| Plugin | AppState accessor | Backend | Feature |
|--------|-------------------|---------|---------|
| `store.postgres` | `state.store()` / `state.db()` | PostgreSQL (sqlx) | `postgres` |
| `store.mysql` | `state.store()` / `state.db()` | MySQL (sqlx) | `mysql` |
| `store.sqlite` | `state.store()` / `state.db()` | SQLite (sqlx) | `sqlite` |

```rust
let db = state.db_named("postgres").ok_or("postgres unavailable")?;
let rows = db.executor().await?
    .query("SELECT id FROM users WHERE id = $1", &[rinfra_core::DbValue::Int(user_id)])
    .await?;
```

### Cache

| Plugin | AppState accessor | Backend |
|--------|-------------------|---------|
| `cache.memory` | `state.cache()` | Moka in-process cache |
| `cache.redis` | `state.cache()` | Redis |
| `cache.multilevel` | `state.cache()` | L1(Memory) + L2(Redis) |

```rust
let cache = state.cache().unwrap();
cache.set("key", b"value".to_vec()).await?;
cache.set_with_ttl("key", data, Duration::from_secs(60)).await?;
let val = cache.get("key").await?;
cache.delete("key").await?;
```

### Message queue

| Plugin | AppState accessor | Backend | Feature |
|--------|-------------------|---------|---------|
| `mq.memory` | `state.message_bus()` | In-process MPSC | — |
| `mq.nats` | `state.message_bus()` | NATS JetStream | `nats` |
| `mq.redis_streams` | `state.message_bus()` | Redis Streams | `redis-streams` / `redis-mq` |

```rust
let mq = state.message_bus().unwrap();

// Publish
mq.publish("user.created", serde_json::to_vec(&event)?).await?;

// Subscribe
let mut receiver = mq.subscribe("user.created").await?;
while let Some(msg) = receiver.recv().await {
    process(&msg).await?;
    mq.ack(&msg.topic, &msg.id).await?;
}
```

Redis Streams fetches up to one batch per receiver on demand from `recv()`. A timeout or cancellation releases an undelivered local batch. An outstanding blocking read can still return. With no new request waiting, the entries remain pending in Redis for other receivers to recover via `XAUTOCLAIM` after `claim_idle_ms` on Redis 6.2 or later.

For native Redis producers, write a `payload` field to `RedisStreamBus::stream_key(topic)`. Empty bytes are valid. The `topic` field is optional and must match the subscription if present. The adapter logs conflicting topics or missing payloads and leaves those entries pending for inspection. It continues delivering valid entries.

Subscriptions on the same bus suppress duplicate delivery for up to `max(claim_idle_ms, 1000)` milliseconds per reserved entry. ACK, batch release or dropping the receiver clears the reservation earlier. Call `mq.ack(&msg.topic, &msg.id).await?` after processing. Keep handlers idempotent for at-least-once delivery. Closing the bus stops readers and makes existing receivers return `None`. Pending entries remain in Redis for recovery.

A full memory queue delays sends to that queue. Other topics can still publish and subscribe. After `stop_accepting()` or `close()`, blocked sends fail and receivers drain accepted messages before returning `None`. New publishes and subscriptions fail.

Stopping the host ends NATS pulls and rejects new subscriptions. Handlers can still acknowledge deliveries during the drain phase. A host-supplied client stays open.

NATS now returns the logical topic in `Message.topic`, such as `user.created`. Remove any manual stripping of the old `rinfra.` prefix on upgrade. The wire subject is unchanged. After processing, use `mq.ack(&msg.topic, &msg.id).await?` or pass the original subscription filter. A wrong topic fails without consuming the pending ACK. The bus reuses legacy durables with a matching filter, explicit acknowledgements and full payload delivery. New durables encode group and topic separately. During a rolling upgrade, wait for old nodes to exit before introducing topics that collided under the old naming scheme.

A `headers_only` consumer omits the payload even when a message has a body. The bus rejects it before delivery. Genuine empty payloads remain valid. For header-only processing, use `NatsBus::jetstream()`. Pull requests follow the existing consumer’s batch, byte and expiry limits without rewriting its settings.

On Limits and Interest streams, deliveries of the same message to different consumers have distinct `msg.id` values. Pass the full ID to `ack`. If your idempotency keys used `stream:sequence` before upgrading, or you deduplicate across consumers, use `rinfra_plugins::mq::NatsBus::stream_message_id(&msg)` to obtain that key. The default WorkQueue ID format is unchanged.

### Rate limiting

| Plugin | AppState accessor | Backend |
|--------|-------------------|---------|
| `ratelimit.memory` | `state.ratelimiter()` | Local token bucket |
| `ratelimit.redis` | `state.ratelimiter()` | Redis fixed window or token bucket |

```rust
let limiter = state.ratelimiter_named("memory").ok_or("limiter unavailable")?;
let allowed = limiter.check("user:123").await?.allowed;
```

### Crypto

| Plugin | AppState accessor | Description |
|--------|-------------------|-------------|
| `crypto.aesgcm` | `state.crypto()` | AES-256-GCM encrypt/decrypt |
| `crypto.env_key` | Internal injection | Environment variable key provider |
| `crypto.file_key` | Internal injection | File key provider |
| `crypto.rotating` | Internal injection | Automatic key rotation |

```rust
let crypto = state.crypto().unwrap();
let encrypted = crypto.encrypt(b"sensitive data")?;
let decrypted = crypto.decrypt(&encrypted)?;
```

### HTTP client

| Plugin | AppState accessor | Description |
|--------|-------------------|-------------|
| `http_client` | `state.http_client()` | reqwest + circuit breaker |

```rust
let client = state.http_client().unwrap();
let resp = client.get("https://api.example.com/data").await?;
println!("status: {}, body len: {}", resp.status, resp.body.len());
```

The built-in client shares one connection pool and isolates breakers by scheme, host and effective port. Paths and queries share their origin's breaker. The cache tracks up to 1024 origins and evicts the least recently used idle entry. When every entry is busy, a request to a new origin skips breaking for that call.

Get the adapter via `state.get::<Arc<ReqwestHttpClient>>()`. Use `request_with_breaker(req, Some(&breaker))` to select a business group or pass `None` to skip breaking for one request while retaining retries and response limits.

### Distributed lock

| Plugin | AppState accessor | Backend |
|--------|-------------------|---------|
| `lock` (memory) | `state.distributed_lock()` | In-process mutex |
| `lock` (redis) | `state.distributed_lock()` | Redis SET NX PX |

```rust
let lock = state.distributed_lock().unwrap();
let handle = lock.acquire("my-resource", Duration::from_secs(10)).await?;
// ... critical section ...
lock.release(&handle).await?;
```

### Service discovery

| Backend | AppState accessor | Source of truth |
|---------|-------------------|-----------------|
| `cluster` (embedded, default) | `state.node_registry()` | Main node's in-memory registry |
| `cluster` (etcd) | `state.node_registry()` | etcd keyspace under `<namespace>/nodes/` |
| `cluster` (external) | `state.node_registry()` | Discovery provided by a host plugin |

Selected by `plugins.cluster.backend`. The embedded and etcd backends expose the same
`NodeRegistry` / `NodeStatusWriter` traits and the same TCP protocol, so
application code and the language SDKs do not change when you switch:

```rust
let registry = state.node_registry().unwrap();
let online = registry.discover(&DiscoveryFilter::default()).await?;   // Online nodes only
let all = registry.list_nodes().await?;                              // includes Offline / Draining
```

| | `embedded` | `etcd` |
| --- | --- | --- |
| External dependency | None | An etcd cluster |
| Main node failure | Discovery stops until workers reconnect | Discovery keeps working |
| Multiple main nodes | Views diverge (private registries) | Views agree (shared keyspace) |
| Liveness signal | TCP heartbeat, then `offline_ttl_secs` | etcd lease, `lease_ttl_secs` |
| Registry outage | Not applicable | Last known node list is served and flagged stale |
| Build | Default | `--features cluster-etcd` |

Pick `embedded` for a single main node, for development, and wherever an extra
dependency is unwelcome. Pick `etcd` when discovery must survive losing the main
node, or when several main nodes must answer with the same node list. Mixed
clusters are not supported: change `backend` everywhere and roll-restart. Full
field reference: [configuration.md](configuration.md#pluginsclusteretcd--etcd-backend).

With etcd, explicit registration can take over an existing node ID. Automatic draining and disconnect cleanup act only on the original registration's lease. Recovery after expiry creates the entry only if the key is absent. Administrative `Draining` and `Offline` overrides survive lease expiry and restart under the same ID. Set the node to `Online` through the admin API to clear the override. Automatic draining during shutdown ends with the registration.

### Timer

| Plugin | AppState accessor | Description |
|--------|-------------------|-------------|
| `timer.simple` | Via `TimerEngine` | Supports Delay / Interval / Cron |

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

- During `Application` startup the built-in engine validates schedules immediately and waits for plugins, cluster setup and listeners before scheduling. A failed startup never runs a handler or claims a cluster trigger. Relative delays start at readiness. `Once` keeps its absolute timestamp. Standalone engines and standalone `PluginRegistry` builds schedule immediately.
- `Node` is the default. Each node runs independently.
- `.scope(TimerScope::Cluster)` uses the task name as its shared ID. Use `.cluster_id("billing.cleanup")` to select cluster scope and give same-name jobs distinct identities.
- The built-in engine requires a shared lock for cluster tasks, independently of service discovery. Redis supports this. Custom shared locks must override `DistributedLock::supports_cluster()` to return `true`. The default is `false`, so an in-memory lock only supports node tasks.
- If a replacement arrives before its predecessor starts the handler, the old job releases the unused trigger by owner token. Once a handler starts, its claim remains until TTL expiry even on failure or cancellation. Choose a TTL covering execution time and peer delays, and keep handlers idempotent.
- Shutdown stops scheduling and drains active handlers. The built-in engine reserves a quarter of `runtime.shutdown.component_timeout_secs` (up to one second) for lock cleanup. At the drain deadline it cancels handlers and attempts to release owned execution locks. Claims for started handlers remain until expiry. If the lock service is unavailable, the running lease may also persist until expiry. Standalone engines can set the budget with `with_shutdown_timeout`. Dropping the last handle to a standalone `SimpleTimerEngine` requests cancellation. Await `shutdown()` for graceful completion.

### File storage

| Plugin | AppState accessor | Backend |
|--------|-------------------|---------|
| `file_store.local` | `state.file_store()` | Local filesystem |

```rust
let fs = state.file_store().unwrap();
fs.put("uploads/avatar.png", data).await?;
let content = fs.get("uploads/avatar.png").await?;
let files = fs.list("uploads/").await?;
```

### Audit log

| Plugin | AppState accessor | Backend |
|--------|-------------------|---------|
| `audit.file` | `state.audit_logger()` | JSON Lines file |

```rust
use rinfra_core::audit::*;

let logger = state.audit_logger().unwrap();
logger.log(
    AuditEvent::new("user:123", "user.delete", "user", AuditOutcome::Success)
        .details(serde_json::json!({ "reason": "requested" }))
).await?;
```

**Automatic integration**: When enabled, HTTP requests and TCP connect/disconnect events are recorded to the audit log automatically.

### Internationalization (i18n)

| Plugin | AppState accessor | Backend |
|--------|-------------------|---------|
| `i18n.file` | `state.i18n()` | YAML translation files |

```rust
let i18n = state.i18n().unwrap();
let msg = i18n.t("error.not_found", "zh-CN");
let msg = i18n.t_args("welcome", "en", &[("name", "Alice")]);
```

**Automatic integration**: When enabled, HTTP error responses are translated using the `Accept-Language` header.

Translation file layout:
```
i18n/
├── en.yaml      # error.not_found: "Not Found"
├── zh-CN.yaml   # error.not_found: "未找到"
└── ja.yaml      # error.not_found: "見つかりません"
```

### Hot config reload

| Plugin | AppState accessor | Description |
|--------|-------------------|-------------|
| `config_watch` | `state.config_watcher()` | File polling for changes |

When enabled, the following handlers are registered automatically:
- `LogConfigReloadHandler` — reload logging configuration
- `AuditConfigReloadHandler` — reload audit configuration (if audit is enabled)

### Script engines

| Plugin | AppState accessor | Runtime |
|--------|-------------------|---------|
| `script.wasm` | `state.script_engines()` | Requires a custom plugin |
| `script.python` | `state.script_engines()` | Python subprocess |
| `script.js` | `state.script_engines()` | Node.js subprocess |

```rust
let engines = state.script_engines().unwrap();
let py = engines.get("python").unwrap();
let output = py.execute("scripts/process.py", r#"{"data": 42}"#).await?;
println!("stdout: {}, exit: {}", output.stdout, output.exit_code);
```

### Codecs

| Plugin | Description |
|--------|-------------|
| `codec.json` | JSON encode/decode |
| `codec.msgpack` | MessagePack encode/decode |
| `codec.protobuf` | Protobuf encode/decode |

```rust
let codecs = state.codecs().unwrap();
let json = codecs.get("json").unwrap();
let bytes = json.encode(&data)?;
let decoded = json.decode::<MyStruct>(&bytes)?;
```

### Observability

| Plugin | Description |
|--------|-------------|
| `metrics` | Prometheus metrics (`/metrics`) |
| `telemetry` | OpenTelemetry distributed tracing (OTLP) |
| `health` | Health endpoints (`/health`, `/healthz`, `/readyz`) |

**Health checks**: `/readyz` aggregates health from all registered components (Store, Cache, MQ, etc.).

### Network middleware

**HTTP middleware** (declarative config, applied automatically):

| Name | Role |
|------|------|
| `cors` | Cross-origin resource sharing |
| `request_id` | Auto-generate `X-Request-Id` |
| `timeout` | Request timeout |
| `auth` | JWT authentication |
| `rate_limit` | Rate limiting |
| `trace` | Request tracing (tracing span) |
| `otel_propagation` | OpenTelemetry context propagation |
| `audit` | HTTP request audit (automatic) |
| `i18n_error` | Localized error messages (automatic) |

**TCP middleware** (injected by plugins):

| Name | Role |
|------|------|
| `audit` | TCP connect/disconnect audit (automatic) |

Customize via `ApplicationBuilder::tcp_middleware()`.

---

## Cargo features

`Infrastructure` is always available. In-memory messaging, rate limiting and locks, JSON, local files, file auditing, i18n and config watching work without the application runtime. See [embedding and migration](embedding.md).

| Feature | Enables | Extra dependency | In `default` |
|---------|---------|------------------|--------------|
| `runtime` | Application lifecycle and signals | `tokio-util` | yes |
| `http-server` | HTTP, WebSocket and health routes | Axum, Hyper, Tower | yes |
| `tcp-server` | TCP, tRPC | `tokio-util/codec` | yes |
| `cli` | CLI with runtime, http-server and tcp-server | `clap` | yes |
| `logging` | Logging setup | `tracing-subscriber` | yes |
| `cluster` | Embedded registry and cluster TCP protocol | `hostname` | yes |
| `script` | Python and JavaScript subprocesses | `tokio/process` | yes |
| `repository` | Entities, specifications and GenericRepository | `rinfra-core/repository` | yes |
| `postgres` | `store.postgres` | `sqlx` (postgres driver) | no |
| `mysql` | `store.mysql` | `sqlx` + `sqlx/mysql` | no |
| `sqlite` | `store.sqlite` | `sqlx` + `sqlx/sqlite` | no |
| `memory-cache` | `cache.memory`, L1 of `cache.multilevel` | `moka` | yes |
| `redis` | `cache.redis`, `lock` (redis), `ratelimit.redis`, L2 of `cache.multilevel` | `redis` | no |
| `nats` | `mq.nats` | `async-nats` | no |
| `redis-streams` | Redis Streams messaging only | `redis` | no |
| `redis-mq` | `mq.redis_streams` (implies `redis`) | `redis` | no |
| `grpc` | gRPC server and gRPC health service | `tonic`, `tonic-health` | no |
| `cluster-etcd` | etcd service discovery backend | `cluster` + `etcd-client` | no |
| `http-client` | `state.http_client()`, CLI HTTP runner | `reqwest` | yes |
| `jwt-auth` | `auth` HTTP middleware | `jsonwebtoken` | yes |
| `metrics` | `metrics` plugin and the `/metrics` endpoint | `http-server` + `metrics-exporter-prometheus` | yes |
| `telemetry` | `telemetry` plugin, OTLP trace export | `logging` + `opentelemetry*`, `tracing-opentelemetry` | no |
| `crypto` | `crypto.aesgcm` and the key providers | `aes-gcm` | yes |
| `compress` | LZ4 / gzip compression helpers | `lz4_flex`, `flate2` | yes |
| `timer` | `timer.simple` (Delay / Interval / Cron) | `cron` | yes |
| `codec-msgpack` | `codec.msgpack` | `rmp-serde` | yes |
| `codec-protobuf` | `codec.protobuf` | `prost`, `prost-types` | yes |

`default` enables every row marked yes. `full` enables all features. Use `default-features = false` to select individual capabilities.

```bash
# default set
cargo build -p rinfra-plugins

# every backend
cargo build -p rinfra-plugins --features full

# Postgres store + Redis cache only
cargo build -p rinfra-plugins --no-default-features --features postgres,redis
```

---

## Custom plugins

`Infrastructure::builder()`, `Application::builder()` and `RunOptions::new()` support two registration modes.

- `.plugin(Box::new(plugin))` runs after built-ins and can consume previously registered instances.
- `.replace_plugin(Box::new(plugin))` replaces the built-in matching `manifest().name` at its original position. Replacing `lock` lets the timer plugin use a custom distributed lock. Duplicate registrations, duplicate replacements and missing targets fail explicitly. A replacement supplies its own interfaces, health checks and cleanup.

The application builder and CLI `config validate` check the common configuration first, then call `Plugin::validate(&self, config: &RinfraConfig)` on the selected plugins. This method defaults to success. Validate custom settings here without opening connections. A replacement lock may interpret `plugins.lock.backend` itself. The file watcher reuses the common rules for the selected built-ins. Restarting the application revalidates and rebuilds plugins.

With `http-client` enabled, this plugin registers a named native HTTP client sharing the existing connection pool.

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

Handlers can call `state.get_named::<rinfra_plugins::sdk::reqwest::Client>("billing")`. Names are unique per type. Read application configuration through `ctx.config().business`.

Use `ctx.register_cache` or `ctx.register_ratelimiter` for custom implementations. For an already connected database, `rinfra_plugins::store::register_store(ctx, "archive", store)?` registers its interfaces, concrete type, probe and cleanup. With `ctx.register_db` alone, the plugin manages its own resources. See the [two-database integration example](../rinfra-plugins/tests/integration_plugin_instances.rs).

Plugins that own background work can register two optional hooks. Use a nonblocking `ctx.add_stop_hook` to signal producers to stop and an async `ctx.add_drain_hook` to wait for active tasks while dependencies are still available. Calling `PluginRegistry::shutdown_all` directly also runs both phases.

After all drain hooks complete or time out, the runtime cleans up plugins in reverse build order. Each successfully built plugin runs `shutdown()` followed by its `ctx.add_shutdown_hook` callbacks. A failed build retains the hooks already registered by that plugin. Cleanup continues after errors or timeouts. Direct users of the borrowed `PluginRegistry::build_all` own plugin shutdown and the registry still manages context hooks.

---

## Plugin execution order

Builtin plugins are ordered by dependency. Approximate order:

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
16. User-defined plugins

Plugins added with `RunOptions::plugin()` run after all builtin plugins.
