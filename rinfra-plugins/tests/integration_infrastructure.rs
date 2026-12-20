//! Downstream use without an application runtime.
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rinfra_core::{
    AppError, AuditEvent, AuditLogger, ErrorCode, Plugin, PluginContext, PluginManifest,
    RinfraConfig,
};
use rinfra_plugins::{Infrastructure, config::load_from_str};

struct HostPlugin(PluginManifest);

impl HostPlugin {
    fn new(name: &str) -> Box<Self> {
        Box::new(Self(PluginManifest::new(name, "1", "integration test")))
    }
}

struct HostTimer;

#[async_trait]
impl rinfra_core::TimerEngine for HostTimer {
    fn engine_name(&self) -> &str {
        "external"
    }
    async fn schedule(
        &self,
        _: rinfra_core::TimerTask,
        _: Arc<dyn rinfra_core::TimerHandler>,
    ) -> Result<(), AppError> {
        Ok(())
    }
    async fn cancel(&self, _: &str) -> Result<bool, AppError> {
        Ok(false)
    }
    async fn list_tasks(&self) -> Vec<rinfra_core::TimerTaskInfo> {
        vec![]
    }
    async fn shutdown(&self) -> Result<(), AppError> {
        Ok(())
    }
}

struct HostAudit;

#[async_trait]
impl AuditLogger for HostAudit {
    fn logger_name(&self) -> &str {
        "host"
    }
    async fn log(&self, _: AuditEvent) -> Result<(), AppError> {
        Ok(())
    }
}

#[async_trait]
impl Plugin for HostPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.0
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        match self.0.name.as_str() {
            "host" => {
                assert_eq!(ctx.get_named::<u64>("main"), Some(&42));
                ctx.set::<Arc<dyn AuditLogger>>(Arc::new(HostAudit));
            }
            "timers" => {
                let mut engines = rinfra_core::TimerEngineRegistry::new();
                engines.register(Arc::new(HostTimer))?;
                ctx.set(engines);
            }
            "stop" => {
                let stopped = ctx
                    .get_named::<Arc<std::sync::atomic::AtomicBool>>("stopped")
                    .unwrap()
                    .clone();
                ctx.add_stop_hook(move || stopped.store(true, std::sync::atomic::Ordering::SeqCst));
            }
            "wait" => std::future::pending::<()>().await,
            "fail" => return Err(AppError::new(ErrorCode::Internal, "simulated failure")),
            #[cfg(all(feature = "memory-cache", feature = "redis"))]
            "cache.multilevel" | "cache.redis" => {
                let memory = rinfra_plugins::MemoryCache::new(&Default::default());
                ctx.register_cache(
                    self.0.name.split('.').next_back().unwrap(),
                    Arc::new(memory),
                )?;
            }
            _ => {}
        }
        Ok(())
    }
}

#[tokio::test]
async fn embedding_respects_host_resources_and_ignores_listener_and_process_settings() {
    let cfg = load_from_str(
        r#"
plugins:
  audit: {enabled: true, backend: host}
  log: {stdout: {level: "not a tracing filter!"}}
  net: {listeners: [{name: "unused", protocol: http, bind: ""}]}
  cluster: {mode: cluster, role: worker, backend: embedded}
"#,
    )
    .unwrap();
    let infra = Infrastructure::builder()
        .config(cfg)
        .without_builtins()
        .provide("main", 42_u64)
        .plugin(HostPlugin::new("host"))
        .build()
        .await
        .unwrap();
    let state = infra.state();
    assert_eq!(state.audit_logger().unwrap().logger_name(), "host");
    assert!(state.message_bus().is_none() && state.cache().is_none());
    assert!(state.node_registry().is_none());
    infra.shutdown().await.unwrap();
    assert_eq!(state.get_named::<u64>("main"), Some(&42));
}

#[tokio::test]
async fn custom_timer_does_not_require_the_builtin_engine_or_its_settings() {
    let cfg = load_from_str(
        "plugins: {timer: {enabled: true, engine: external, simple: {max_concurrent: 0}}}",
    )
    .unwrap();
    let infra = Infrastructure::builder()
        .config(cfg)
        .plugin(HostPlugin::new("timers"))
        .build()
        .await
        .unwrap();
    assert_eq!(infra.state().timer().unwrap().engine_name(), "external");
    infra.shutdown().await.unwrap();
}

#[tokio::test]
async fn dropping_pending_startup_stops_already_built_plugins() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let stopped = Arc::new(AtomicBool::new(false));
    let mut pending = Box::pin(
        Infrastructure::builder()
            .without_builtins()
            .provide("stopped", stopped.clone())
            .plugin(HostPlugin::new("stop"))
            .plugin(HostPlugin::new("wait"))
            .build(),
    );
    assert!(futures_util::poll!(&mut pending).is_pending());
    assert!(!stopped.load(Ordering::SeqCst));
    drop(pending);
    assert!(stopped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn delegated_cleanup_runs_once_in_reverse_even_on_failed_startup() {
    for mode in ["ok", "duplicate", "plugin", "resolve"] {
        let record = Arc::new(Mutex::new(Vec::new()));
        let mut builder = Infrastructure::builder();
        for id in [1_u32, 2] {
            let events = record.clone();
            builder = builder.provide_managed(id.to_string(), id, move |n| async move {
                events.lock().unwrap().push(n);
                Ok(())
            });
        }
        builder = match mode {
            "duplicate" => builder.provide("1", 0_u32),
            "plugin" => builder.plugin(HostPlugin::new("fail")),
            "resolve" => {
                let mut config = RinfraConfig::default();
                config.plugins.store.default = Some("missing".into());
                builder.config(config)
            }
            _ => builder,
        };
        let result = builder.build().await;
        if mode == "ok" {
            assert!(record.lock().unwrap().is_empty());
            result.unwrap().shutdown().await.unwrap();
        } else {
            assert!(result.is_err());
        }
        assert_eq!(*record.lock().unwrap(), [2, 1]);
    }
}

#[tokio::test]
async fn unknown_or_mismatched_backends_cannot_silently_install_local_services() {
    for (path, key) in [
        ("file_store", "backend"),
        ("audit", "backend"),
        ("timer", "engine"),
    ] {
        let cfg = load_from_str(&format!(
            "plugins: {{{path}: {{enabled: true, {key}: missing}}}}"
        ))
        .unwrap();
        for custom in [false, true] {
            let mut builder = Infrastructure::builder().config(cfg.clone());
            if custom {
                builder = builder.plugin(HostPlugin::new("unrelated"));
            }
            let err = builder.build().await.err().unwrap();
            assert_eq!(err.code, ErrorCode::ConfigValidationFailed);
            assert!(err.message.contains("missing"), "{err}");
        }
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn shared_and_transferred_sqlx_pools_have_different_lifetimes() {
    use rinfra_plugins::{SqliteStore, sdk::sqlx};
    for owner in ["host", "framework", "auto"] {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE probe (rate INTEGER)")
            .execute(&pool)
            .await
            .unwrap();
        let builder = Infrastructure::builder();
        let builder = if owner == "auto" {
            let mut cfg = RinfraConfig::default();
            cfg.plugins.store.sqlite.enabled = true;
            cfg.plugins.store.sqlite.required = true;
            cfg.plugins.store.sqlite.path = "/unused/path".into();
            builder.config(cfg).provide("sqlite", pool.clone())
        } else {
            let store = if owner == "host" {
                SqliteStore::from_pool(pool.clone())
            } else {
                SqliteStore::from_owned_pool(pool.clone())
            };
            builder.provide_store("main", Arc::new(store))
        };
        let infra = builder.build().await.unwrap();
        let state = infra.state();
        let adapter = state.default_db_as::<SqliteStore>().unwrap();
        state
            .db()
            .unwrap()
            .executor()
            .await
            .unwrap()
            .execute("INSERT INTO probe VALUES (10000)", &[])
            .await
            .unwrap();
        let probe = state
            .health_checkers()
            .unwrap()
            .checkers()
            .iter()
            .find(|p| p.name().starts_with("store."))
            .unwrap();
        assert!(probe.check().await.is_healthy());
        infra.shutdown().await.unwrap();
        assert!(adapter.pool().await.is_err());
        assert_eq!(pool.is_closed(), owner == "framework");
        if owner != "framework" {
            let value: i32 = sqlx::query_scalar("SELECT rate FROM probe")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(value, 10000);
        }
    }
}

#[cfg(all(feature = "memory-cache", feature = "redis"))]
#[tokio::test]
async fn custom_multilevel_does_not_require_redis_and_isolated_l1_keeps_its_own_values() {
    let cfg = load_from_str("plugins: {cache: {memory: {max_capacity: 42}, multilevel: {enabled: true, l1_max_capacity: 0}}}").unwrap();
    let infra = Infrastructure::builder()
        .config(cfg)
        .replace_plugin(HostPlugin::new("cache.multilevel"))
        .build()
        .await
        .unwrap();
    assert!(infra.state().cache_named("multilevel").is_some());
    let state = infra.state();
    let memory = state.get::<Arc<rinfra_plugins::MemoryCache>>().unwrap();
    assert_eq!(memory.inner().policy().max_capacity(), Some(42));
    infra.shutdown().await.unwrap();

    let cfg = load_from_str(
        r#"
plugins:
  cache:
    multilevel: {enabled: true, isolated_l1: true}
    redis: {enabled: true, required: true, namespace: "custom.namespace"}
"#,
    )
    .unwrap();
    let infra = Infrastructure::builder()
        .config(cfg)
        .replace_plugin(HostPlugin::new("cache.redis"))
        .build()
        .await
        .unwrap();
    let state = infra.state();
    state.cache().unwrap().set("shared", vec![7]).await.unwrap();
    assert_eq!(
        state
            .cache_named("memory")
            .unwrap()
            .get("shared")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        state
            .cache_named("redis")
            .unwrap()
            .get("shared")
            .await
            .unwrap(),
        Some(vec![7])
    );
    infra.shutdown().await.unwrap();
}

#[cfg(feature = "http-client")]
#[tokio::test]
async fn injected_client_preserves_host_headers_and_allows_disabling_breakers() {
    use axum::{Router, http::HeaderMap, http::StatusCode};
    use rinfra_plugins::sdk::reqwest;
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    let mut headers = HeaderMap::new();
    headers.insert("x-host", "yes".parse().unwrap());
    let client = reqwest::Client::builder()
        .no_proxy()
        .default_headers(headers)
        .build()
        .unwrap();
    let task = tokio::spawn(async move {
        let router = Router::new().fallback(|headers: HeaderMap| async move {
            if headers.contains_key("x-host") {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::BAD_REQUEST
            }
        });
        axum::serve(socket, router).await.unwrap();
    });
    for (policy, attempts) in [("null", 7), ("{failure_threshold: 2}", 2)] {
        let cfg = load_from_str(&format!(
            "plugins: {{http_client: {{enabled: true, circuit_breaker: {policy}}}}}"
        ))
        .unwrap();
        let infra = Infrastructure::builder()
            .config(cfg)
            .provide("http_client", client.clone())
            .build()
            .await
            .unwrap();
        let state = infra.state();
        for _ in 0..attempts {
            assert_eq!(
                state.http_client().unwrap().get(&url).await.unwrap().status,
                503
            );
        }
        if attempts == 2 {
            assert_eq!(
                state
                    .http_client()
                    .unwrap()
                    .get(&url)
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::CircuitBreakerOpen
            );
        }
        infra.shutdown().await.unwrap();
    }
    assert_eq!(
        client.get(url).send().await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    task.abort();
}

#[cfg(all(feature = "postgres", feature = "redis"))]
#[tokio::test]
#[ignore = "requires isolated PostgreSQL and Redis instances"]
async fn injected_postgres_and_redis_use_host_connections_and_preserve_them_on_shutdown() {
    use rinfra_plugins::sdk::{redis, sqlx};
    let cfg = load_from_str(
        r#"
plugins:
  store:
    postgres: {enabled: true, required: true, url: invalid}
  cache:
    redis: {enabled: true, required: true, url: invalid}
  ratelimit:
    redis: {enabled: true, required: true, url: invalid}
  lock:
    enabled: true
    backend: redis
    redis: {url: invalid}
"#,
    )
    .unwrap();
    let pool = sqlx::PgPool::connect(&std::env::var("RINFRA_TEST_POSTGRES_URL").unwrap())
        .await
        .unwrap();
    let mut manager = redis::Client::open(std::env::var("RINFRA_TEST_REDIS_URL").unwrap())
        .unwrap()
        .get_connection_manager()
        .await
        .unwrap();
    let infra = Infrastructure::builder()
        .config(cfg)
        .provide("postgres", pool.clone())
        .provide("cache.redis", manager.clone())
        .provide("ratelimit.redis", manager.clone())
        .provide("lock.redis", manager.clone())
        .build()
        .await
        .unwrap();
    let state = infra.state();
    let rate = state
        .db()
        .unwrap()
        .executor()
        .await
        .unwrap()
        .query_one("SELECT 10000::integer AS rate", &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rate.get::<i64>("rate").unwrap(), 10000);
    let key = uuid::Uuid::new_v4().to_string();
    let cache = state.cache_named("redis").unwrap();
    cache.set(&key, vec![42]).await.unwrap();
    assert_eq!(cache.get(&key).await.unwrap(), Some(vec![42]));
    cache.delete(&key).await.unwrap();
    let limiter = state.ratelimiter_named("redis").unwrap();
    assert!(limiter.check(&key).await.unwrap().allowed);
    limiter.reset(&key).await.unwrap();
    let lock = state.distributed_lock().unwrap();
    let handle = lock.try_acquire(&key, 10).await.unwrap().unwrap();
    assert!(lock.release(&handle).await.unwrap());
    infra.shutdown().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    let pong: String = redis::cmd("PING").query_async(&mut manager).await.unwrap();
    assert_eq!(pong, "PONG");
}

#[cfg(feature = "mysql")]
#[tokio::test]
async fn injected_lazy_mysql_pool_preserves_host_connection_policy() {
    use rinfra_plugins::{MysqlStore, sdk::sqlx};
    let cfg =
        load_from_str("plugins: {store: {mysql: {enabled: true, required: true, url: invalid}}}")
            .unwrap();
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(7)
        .connect_lazy("mysql://localhost/example")
        .unwrap();
    let infra = Infrastructure::builder()
        .config(cfg)
        .provide("mysql", pool.clone())
        .build()
        .await
        .unwrap();
    let state = infra.state();
    let adapter = state.default_db_as::<MysqlStore>().unwrap();
    assert_eq!(
        adapter
            .pool()
            .await
            .unwrap()
            .options()
            .get_max_connections(),
        7
    );
    assert_eq!(pool.size(), 0);
    infra.shutdown().await.unwrap();
    assert!(adapter.pool().await.is_err());
    assert!(!pool.is_closed());
}

#[cfg(feature = "redis-streams")]
#[tokio::test]
#[ignore = "requires an isolated Redis instance at RINFRA_TEST_REDIS_URL"]
async fn redis_streams_use_supplied_client_even_when_config_url_is_invalid() {
    use rinfra_plugins::sdk::redis;
    let cfg =
        load_from_str("plugins: {mq: {backend: redis_streams, redis_streams: {url: invalid}}}")
            .unwrap();
    let client = redis::Client::open(std::env::var("RINFRA_TEST_REDIS_URL").unwrap()).unwrap();
    let infra = Infrastructure::builder()
        .config(cfg)
        .provide("mq.redis_streams", client.clone())
        .build()
        .await
        .unwrap();
    let state = infra.state();
    assert!(state.message_bus().unwrap().health_check().await.unwrap());
    infra.shutdown().await.unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let pong: String = redis::cmd("PING").query_async(&mut conn).await.unwrap();
    assert_eq!(pong, "PONG");
}
