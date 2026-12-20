[中文文档](embedding.zh-CN.md)

# Embedding rinfra in an existing Rust service

Use `Infrastructure` to build plugins and `AppState` inside an existing Tokio application. The host retains its listeners, process signals, logging, metrics exporter and tracing. The embedded entry point skips the CLI and built-in discovery. Custom plugins control their own side effects.

## Reuse a connection pool

Disable defaults and enable `postgres` as shown in the [README](../README.md#feature-flags). This example shows the whole lifecycle for one query. In a service, build once at startup, share `infra.state()` with handlers and await shutdown after requests finish.

```rust
use rinfra_plugins::{Infrastructure, PostgresStore, sdk::sqlx};
use std::sync::Arc;

async fn query(pool: &sqlx::PgPool) -> Result<i32, Box<dyn std::error::Error>> {
    let infra = Infrastructure::builder()
        .without_builtins()
        .provide_store("main", Arc::new(PostgresStore::from_pool(pool.clone())))
        .build().await?;

    let result = async {
        let state = infra.state();
        let adapter = state.default_db_as::<PostgresStore>().ok_or("missing main")?;
        let shared = adapter.pool().await?;
        Ok::<_, Box<dyn std::error::Error>>(
            sqlx::query_scalar::<_, i32>("SELECT 10000::integer").fetch_one(&shared).await?
        )
    }.await;

    infra.shutdown().await?;
    result
}
```

`provide_store` registers a connected adapter, its concrete type, generic interfaces, health probe and disconnect hook. `state.db_named("main")` and `get_named::<Arc<PostgresStore>>("main")` share a pool. Use `pool()` for SQLx UUIDs, timestamps, arrays, extensions and complex queries. Generic SQL distinguishes decode failures from SQL NULL. To participate in a transaction use its connection. Executing directly against the pool checks out a separate connection. The `repository` feature is optional.

- `from_pool` shares a host pool. Disconnect releases the adapter’s handle. `from_owned_pool` delegates closing the pool to the adapter, affecting all clones. Both skip connection setup and automatic migrations.
- `provide(name, value)` registers a named instance before plugins run. Lookup matches the exact Rust type and name. `Arc<T>` and `T` are distinct. Retrieve custom values with `state.get_named::<T>(name)`.
- `provide_managed(name, value, release)` adds async cleanup once registration succeeds. Use a cloneable handle sharing the underlying resource. Cleanup runs in reverse order on later startup failure and normal shutdown. Ownership stays with the caller during preflight. Dropping a pending build or run future can only invoke collected synchronous stop hooks. Await shutdown for async cleanup.

`Application::run()` and `run_until()` await cleanup. If a hook fails or times out, the remaining hooks still run and the first cleanup error is returned. An earlier startup or server error takes precedence. With Rust’s default panic unwinding, conflicts during Axum router assembly return `ServerStartFailed` with the listener name and trigger registered asynchronous cleanup. With `panic = "abort"`, an Axum panic terminates the process.

## Supply native clients to built-ins

Enable each backend in configuration and inject a matching value such as `.provide("postgres", pool.clone())`. Injection alone leaves disabled plugins inactive. On a name or type mismatch an enabled built-in will use its normal configuration to create a client. `Application::builder()` also supports the three injection methods. The types below are available through `rinfra_plugins::sdk`.

| Name | Value type | Cargo feature |
|---|---|---|
| `postgres` / `mysql` / `sqlite` | `sqlx::PgPool` / `sqlx::MySqlPool` / `sqlx::SqlitePool` | `postgres` / `mysql` / `sqlite` |
| `cache.redis` / `lock.redis` / `ratelimit.redis` | `redis::aio::ConnectionManager` | `redis` |
| `http_client` | `reqwest::Client` | `http-client` |
| `mq.nats` | `async_nats::Client` | `nats` |
| `mq.redis_streams` | `redis::Client` | `redis-streams` / `redis-mq` |

The host’s reqwest client retains its TLS, proxy and timeout settings. Generic HTTP calls still apply the plugin’s retry, response size and breaker policies. Closing NATS preserves a host connection. Stream and consumer creation have separate switches. Redis Streams opens connections using the supplied client.

## Choose what the host manages

- `without_builtins()` builds only explicit plugins. Use `.plugin(...)` to add components. With built-ins enabled, `.replace_plugin(...)` substitutes a plugin in place by manifest name. Registered components must satisfy explicit service requirements and default selections.
- Use `infra.take_routers()` to mount plugin routes yourself. Downcast ordinary routes to the agreed type such as `axum::Router`. Named routes use `rinfra_core::plugin::ListenerRouter`.
- For managed listeners, enable `runtime` plus the desired protocol such as `http-server`. Both `ApplicationBuilder` and `RunOptions` accept `.http_router("api", |_| router)` and `.map_http_router("api", |r| r.layer(layer))`. Transformations run in registration order on the complete listener router, including plugin and health routes. With multiple HTTP listeners use `ctx.add_router_for("internal", router)`. Automatic `add_router` binding requires exactly one HTTP listener.
- See [configuration](configuration.md) for custom discovery, timers, messaging and health routes, and the [plugin feature table](plugins.md#cargo-features) for build options.

## Migration

Default features retain the existing application stack. With defaults disabled, add the modules your service uses explicitly. `cli` includes `runtime`, `http-server` and `tcp-server`. For data access alone, disable defaults on both `rinfra-core` and `rinfra-plugins` to avoid enabling `repository` through Cargo feature unification. `redis-mq` retains its original bundle. Select `redis-streams` for messaging alone.

Existing YAML uses compatible defaults for omitted fields. Update exhaustive literals for `HealthConfig`, `HttpClientConfig`, `NatsConfig` and multilevel cache settings with explicit fields or `..Default::default()`. Include `External` in exhaustive `ClusterBackend` matches. Review plugin routes on multiple listeners, probe addresses when health is disabled and backend names that previously fell back silently.
