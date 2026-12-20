[English](embedding.md)

# 在已有 Rust 服务中使用 rinfra

已有 Tokio 运行时、Axum 服务或连接池时，可只用 `Infrastructure` 构建插件和 `AppState`。宿主继续管理端口、进程信号、日志、指标导出和追踪。这个入口不执行 CLI，也不启动内置服务发现。自定义插件自行决定是否执行额外操作。

## 复用连接池

按 [README](../README.zh-CN.md#feature-flags) 关闭默认功能并启用 `postgres`。下面用一条查询演示完整生命周期。实际服务通常在启动时构建一次，把 `infra.state()` 分发给处理器，在所有请求结束后调用 `shutdown`。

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

`provide_store` 接收已连接的适配器，注册通用接口、具体类型、健康探针和退出清理。`state.db_named("main")` 和 `get_named::<Arc<PostgresStore>>("main")` 使用同一个池。SQLx 的 UUID、时间、数组、扩展类型和复杂查询可直接通过 `pool()` 使用。通用 SQL 仍会区分解码错误与 SQL NULL。原生查询要加入已有事务，必须使用该事务的连接，直接从池执行会另取连接。`repository` 可按需开启。

- `from_pool` 共享宿主的池。关闭时适配器移除自己的句柄。`from_owned_pool` 将关闭责任交给适配器，所有池克隆都会受到关闭影响。两者均跳过连接创建和自动迁移。
- `provide(name, value)` 在插件前注册命名实例。按值的具体 Rust 类型和名称精确匹配，`Arc<T>` 与 `T` 是不同类型。自定义名称可通过 `state.get_named::<T>(name)` 获取。
- `provide_managed(name, value, release)` 为成功注册的值增加异步释放回调。使用可克隆且共享底层资源的句柄。后续启动失败或正常退出都会按逆序清理。预检失败时尚未转移资源。提前丢弃构建或运行中的 future 只能触发已收集的同步停止钩子，异步清理需要显式等待。

`Application::run()` 和 `run_until()` 会等待清理完成。若清理失败或超时，会继续执行后续回调并返回首个清理错误。若启动或运行已失败，则优先返回原错误。使用 Rust 默认的 panic 展开策略时，框架组装 Axum 路由遇到冲突会返回带监听器名的 `ServerStartFailed`，并执行已注册的异步清理。编译为 `panic = "abort"` 时，Axum 的 panic 会直接终止进程。

## 让内置插件使用原生客户端

保留内置插件时，先在配置中启用对应的后端，再用 `.provide("postgres", pool.clone())` 等注入客户端。仅注入不会打开插件。类型或名称未匹配时，启用的内置插件会照常从配置创建资源。`Application::builder()` 也有上述三个注入方法。下表类型均可通过 `rinfra_plugins::sdk` 引用。

| 注册名 | 值类型 | Cargo feature |
|---|---|---|
| `postgres` / `mysql` / `sqlite` | `sqlx::PgPool` / `sqlx::MySqlPool` / `sqlx::SqlitePool` | `postgres` / `mysql` / `sqlite` |
| `cache.redis` / `lock.redis` / `ratelimit.redis` | `redis::aio::ConnectionManager` | `redis` |
| `http_client` | `reqwest::Client` | `http-client` |
| `mq.nats` | `async_nats::Client` | `nats` |
| `mq.redis_streams` | `redis::Client` | `redis-streams` / `redis-mq` |

宿主提供的 reqwest 客户端保留自己的 TLS、代理和超时。通过通用接口调用时，插件仍应用重试、响应大小和熔断配置。NATS 关闭时保留宿主连接，Stream 与 Consumer 的创建由各自的配置开关控制。Redis Streams 会用传入的客户端建立自己的连接。

## 选择接管范围

- `without_builtins()` 仅构建显式注册的插件。使用 `.plugin(...)` 添加组件。保留内置插件时可用 `.replace_plugin(...)` 按清单名原位替换。配置中仍显式要求的服务和默认实例必须由实际注册的组件满足。
- 宿主自行挂路由时，用 `infra.take_routers()` 取走插件提供的对象。普通路由可按约定转换为 `axum::Router`，带监听器名的对象为 `rinfra_core::plugin::ListenerRouter`。
- 交给框架启动时选 `runtime` 加所需协议，例如 `http-server`。`ApplicationBuilder` 和 `RunOptions` 都支持 `.http_router("api", |_| router)` 与 `.map_http_router("api", |r| r.layer(layer))`。后者按注册顺序作用于整个监听器，包括插件和健康路由。多 HTTP 监听器下，插件需用 `ctx.add_router_for("internal", router)` 指定目标。`add_router` 仅在恰好一个 HTTP 监听器时自动绑定。
- 自定义服务发现、定时器、消息队列以及健康检查路径见[配置参考](configuration.zh-CN.md)。[插件指南](plugins.zh-CN.md#cargo-features)列出功能依赖。

## 从旧版本迁移

默认功能组合保留。已关闭默认功能的应用需显式添加使用的模块。`cli` 包含 `runtime`、`http-server` 和 `tcp-server`。若只需要数据访问，可同时关闭 `rinfra-core` 和 `rinfra-plugins` 的默认功能，避免 Cargo 合并其他依赖启用的 `repository`。`redis-mq` 保留旧组合，仅使用 Streams 时可选择 `redis-streams`。

旧 YAML 省略新增字段会使用兼容默认值。检查显式构造的 `HealthConfig`、`HttpClientConfig`、`NatsConfig` 和多级缓存配置，按需补齐字段或写 `..Default::default()`。穷举匹配 `ClusterBackend` 时补上 `External`。检查多监听器的插件路由、健康检查关闭后的探针地址，以及之前依赖错误后端名自动回退的配置。
