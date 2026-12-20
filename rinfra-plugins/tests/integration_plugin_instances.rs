//! Exercise public plugin APIs as a downstream crate, without external servers.

use std::sync::Arc;
use std::time::Duration;

use rinfra_core::{ErrorCode, PluginContext, PluginRegistry, RinfraConfig};
use rinfra_plugins::{InMemoryBus, MemoryRateLimiter, builtin_plugins};

#[test]
fn names_are_scoped_by_type_and_duplicates_do_not_replace_the_first_value() {
    let mut ctx = PluginContext::new(RinfraConfig::default());
    ctx.register_named("main", 12_u64).unwrap();
    ctx.register_named("main", String::from("app")).unwrap();
    assert_eq!(
        ctx.register_named("main", 13_u64).unwrap_err().code,
        ErrorCode::PluginAlreadyRegistered
    );
    assert!(ctx.register_named(" ", 1_u64).is_err());
    assert_eq!(ctx.get_named::<u64>("main"), Some(&12));
    let (state, _) = ctx.into_app_parts();
    assert_eq!(state.get_named::<u64>("main"), Some(&12));
    assert_eq!(state.get_named::<String>("main").unwrap(), "app");
    assert!(state.get_named::<u64>("absent").is_none());
}

#[tokio::test]
async fn custom_limiter_can_be_default_alongside_the_builtin_and_concrete_bus() {
    let mut cfg = RinfraConfig::default();
    cfg.plugins.ratelimit.memory.enabled = true;
    cfg.plugins.ratelimit.default = Some("tenant".into());
    let custom = Arc::new(MemoryRateLimiter::new(&cfg.plugins.ratelimit.memory));
    let mut ctx = PluginContext::new(cfg);
    ctx.register_ratelimiter("tenant", custom).unwrap();
    let mut registry = PluginRegistry::new();
    registry
        .build_owned(builtin_plugins(), &mut ctx)
        .await
        .unwrap();
    let (state, _) = ctx.into_app_parts();
    assert!(Arc::ptr_eq(
        state.ratelimiter().unwrap(),
        state.ratelimiter_named("tenant").unwrap()
    ));
    assert!(!Arc::ptr_eq(
        state.ratelimiter().unwrap(),
        state.ratelimiter_named("memory").unwrap()
    ));
    let bus: Arc<dyn rinfra_core::MessageBus> = state.get::<Arc<InMemoryBus>>().unwrap().clone();
    assert!(Arc::ptr_eq(&bus, state.message_bus().unwrap()));
    registry.shutdown_all(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn explicit_default_cannot_silently_fall_back() {
    for kind in ["store", "cache", "ratelimit"] {
        let mut cfg = RinfraConfig::default();
        let default = match kind {
            "store" => &mut cfg.plugins.store.default,
            "cache" => &mut cfg.plugins.cache.default,
            _ => &mut cfg.plugins.ratelimit.default,
        };
        *default = Some("missing".into());
        let mut ctx = PluginContext::new(cfg);
        let mut registry = PluginRegistry::new();
        let err = registry
            .build_owned(builtin_plugins(), &mut ctx)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::ConfigValidationFailed);
        assert!(err.message.contains(&format!("plugins.{kind}.default")));
        registry.shutdown_all(Duration::from_secs(2)).await.unwrap();
    }
}

#[cfg(all(feature = "memory-cache", feature = "redis"))]
#[tokio::test]
async fn optional_connection_failures_leave_only_the_working_local_instances() {
    let mut cfg = RinfraConfig::default();
    cfg.plugins.cache.redis.enabled = true;
    cfg.plugins.cache.redis.url = "invalid".into();
    cfg.plugins.cache.multilevel.enabled = true;
    cfg.plugins.ratelimit.memory.enabled = true;
    cfg.plugins.ratelimit.redis.enabled = true;
    cfg.plugins.ratelimit.redis.url = "invalid".into();
    let mut ctx = PluginContext::new(cfg);
    let mut registry = PluginRegistry::new();
    registry
        .build_owned(builtin_plugins(), &mut ctx)
        .await
        .unwrap();
    let (state, _) = ctx.into_app_parts();
    assert!(state.cache_named("redis").is_none() && state.cache_named("multilevel").is_none());
    assert!(state.ratelimiter_named("redis").is_none());
    assert!(state.get::<Arc<rinfra_plugins::RedisCache>>().is_none());
    assert!(
        state
            .get::<Arc<rinfra_plugins::RedisRateLimiter>>()
            .is_none()
    );
    assert!(Arc::ptr_eq(
        state.cache().unwrap(),
        state.cache_named("memory").unwrap()
    ));
    assert!(Arc::ptr_eq(
        state.ratelimiter().unwrap(),
        state.ratelimiter_named("memory").unwrap()
    ));
    registry.shutdown_all(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn missing_capabilities_fail_after_registration_even_without_the_feature() {
    use rinfra_core::config::MqBackend;
    let mut cfg = RinfraConfig::default();
    cfg.plugins.store.mysql.enabled = true;
    cfg.plugins.store.mysql.required = true;
    cfg.plugins.cache.redis.enabled = true;
    cfg.plugins.cache.redis.required = true;
    cfg.plugins.ratelimit.redis.enabled = true;
    cfg.plugins.ratelimit.redis.required = true;
    cfg.plugins.mq.backend = MqBackend::Nats;
    let mut ctx = PluginContext::new(cfg);
    let err = PluginRegistry::new()
        .build_owned(vec![], &mut ctx)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::ConfigValidationFailed);
    for name in ["store.mysql", "cache.redis", "ratelimit.redis", "mq.nats"] {
        assert!(err.message.contains(name));
    }
}

#[tokio::test]
async fn custom_message_bus_satisfies_selected_backend() {
    let mut cfg = RinfraConfig::default();
    cfg.plugins.mq.backend = rinfra_core::config::MqBackend::RedisStreams;
    let custom = Arc::new(InMemoryBus::new(&cfg.plugins.mq.memory));
    let mut ctx = PluginContext::new(cfg);
    assert!(ctx.resolve_defaults().is_err());
    ctx.set_message_bus(custom);
    ctx.resolve_defaults().unwrap();
}

#[cfg(not(feature = "mysql"))]
#[tokio::test]
async fn compiled_out_mysql_cannot_silently_pass_startup() {
    let mut cfg = RinfraConfig::default();
    cfg.plugins.store.mysql.enabled = true;
    cfg.plugins.store.mysql.required = true;
    let mut ctx = PluginContext::new(cfg);
    let mut registry = PluginRegistry::new();
    let error = registry
        .build_owned(builtin_plugins(), &mut ctx)
        .await
        .unwrap_err();
    assert!(error.message.contains("store.mysql"));
    registry.shutdown_all(Duration::from_secs(2)).await.unwrap();
}

#[test]
fn yaml_selects_named_defaults_and_redis_strategy() {
    use rinfra_core::config::RedisRateLimitAlgorithm;
    let cfg = rinfra_plugins::config::load_from_str(
        r#"
plugins:
  store: {default: analytics}
  cache: {default: memory, redis: {enabled: true}}
  ratelimit:
    default: tenant
    redis: {enabled: true, algorithm: token_bucket}
  http_client: {max_response_bytes: 0}
"#,
    )
    .unwrap();
    rinfra_core::config::validate(&cfg).unwrap();
    assert_eq!(cfg.plugins.store.default.as_deref(), Some("analytics"));
    assert_eq!(cfg.plugins.cache.default.as_deref(), Some("memory"));
    assert_eq!(cfg.plugins.ratelimit.default.as_deref(), Some("tenant"));
    assert_eq!(
        cfg.plugins.ratelimit.redis.algorithm,
        RedisRateLimitAlgorithm::TokenBucket
    );
    assert_eq!(cfg.plugins.http_client.max_response_bytes, 0);
}

#[cfg(feature = "http-client")]
#[tokio::test]
async fn builtin_breakers_isolate_origins_and_allow_explicit_overrides() {
    use rinfra_core::{CircuitBreaker, HttpRequest};
    use rinfra_plugins::http_client::ReqwestHttpClient;
    let mut config = RinfraConfig::default();
    config.plugins.http_client.enabled = true;
    let mut ctx = PluginContext::new(config);
    let mut registry = PluginRegistry::new();
    registry
        .build_owned(builtin_plugins(), &mut ctx)
        .await
        .unwrap();
    let (state, _) = ctx.into_app_parts();
    let client = state.http_client().unwrap();
    let adapter = state.get::<Arc<ReqwestHttpClient>>().unwrap();
    let mut servers = tokio::task::JoinSet::new();
    let mut urls = Vec::new();
    for status in [
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        axum::http::StatusCode::OK,
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.push(format!("http://{}", listener.local_addr().unwrap()));
        servers.spawn(async move {
            let router = axum::Router::new().fallback(move || async move { status });
            axum::serve(listener, router).await.unwrap();
        });
    }
    for i in 0..5 {
        assert_eq!(
            client
                .get(&format!("{}/path/{i}", urls[0]))
                .await
                .unwrap()
                .status,
            503
        );
    }
    assert_eq!(
        client.get(&urls[0]).await.unwrap_err().code,
        ErrorCode::CircuitBreakerOpen
    );
    assert_eq!(client.get(&urls[1]).await.unwrap().status, 200);
    assert_eq!(
        client.get(&urls[0]).await.unwrap_err().code,
        ErrorCode::CircuitBreakerOpen
    );
    assert_eq!(
        adapter
            .request_with_breaker(HttpRequest::get(&urls[0]), None)
            .await
            .unwrap()
            .status,
        503
    );
    let custom = CircuitBreaker::new("business", Default::default());
    for _ in 0..5 {
        custom.record_failure();
    }
    assert_eq!(
        adapter
            .request_with_breaker(HttpRequest::get(&urls[1]), Some(&custom))
            .await
            .unwrap_err()
            .code,
        ErrorCode::CircuitBreakerOpen
    );
    servers.shutdown().await;
    registry.shutdown_all(Duration::from_secs(2)).await.unwrap();
}

#[cfg(feature = "http-client")]
#[tokio::test]
async fn reqwest_and_http_client_share_the_configured_adapter() {
    use rinfra_plugins::http_client::ReqwestHttpClient;
    let mut config = RinfraConfig::default();
    config.plugins.http_client.enabled = true;
    let mut ctx = PluginContext::new(config);
    let mut registry = PluginRegistry::new();
    registry
        .build_owned(builtin_plugins(), &mut ctx)
        .await
        .unwrap();
    let (state, _) = ctx.into_app_parts();
    let adapter = state.get::<Arc<ReqwestHttpClient>>().unwrap();
    let client: &rinfra_plugins::sdk::reqwest::Client = adapter.client();
    let request = client.get("http://localhost/stream").build().unwrap();
    assert_eq!(request.url().path(), "/stream");
    let erased: Arc<dyn rinfra_core::HttpClient> = adapter.clone();
    assert!(Arc::ptr_eq(&erased, state.http_client().unwrap()));
    registry.shutdown_all(Duration::from_secs(2)).await.unwrap();
}

#[cfg(feature = "memory-cache")]
#[tokio::test]
async fn moka_and_custom_cache_share_only_their_own_named_data() {
    use rinfra_plugins::{MemoryCache, cache::MemoryEntry};
    let mut cfg = RinfraConfig::default();
    cfg.plugins.cache.default = Some("private".into());
    let mut ctx = PluginContext::new(cfg);
    let private = Arc::new(MemoryCache::new(&ctx.config().plugins.cache.memory));
    ctx.register_cache("private", private).unwrap();
    let mut registry = PluginRegistry::new();
    registry
        .build_owned(builtin_plugins(), &mut ctx)
        .await
        .unwrap();
    let (state, _) = ctx.into_app_parts();
    let memory = state.get::<Arc<MemoryCache>>().unwrap();
    let entry = MemoryEntry::new(vec![7], Duration::from_secs(30)).unwrap();
    memory.inner().insert("key".into(), entry).await;
    let named = state.cache_named("memory").unwrap();
    assert_eq!(named.get("key").await.unwrap(), Some(vec![7]));
    assert_eq!(state.cache().unwrap().get("key").await.unwrap(), None);
    named.set("key", vec![8]).await.unwrap();
    assert_eq!(memory.inner().get("key").await.unwrap().value(), &[8]);
    registry.shutdown_all(Duration::from_secs(2)).await.unwrap();
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use super::*;
    use async_trait::async_trait;
    use rinfra_core::{AppError, Plugin, PluginManifest, Store};
    use rinfra_plugins::{SqliteStore, sdk::sqlx, store::register_store};

    struct Archive(PluginManifest);
    struct Client(Arc<SqliteStore>);
    struct Consumer(PluginManifest);

    #[async_trait]
    impl Plugin for Consumer {
        fn manifest(&self) -> &PluginManifest {
            &self.0
        }

        async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
            assert!(ctx.get::<Arc<SqliteStore>>().is_none());
            assert!(ctx.db_named("archive").is_none());
            ctx.bind_after_resolve(|ctx| {
                ctx.get::<Arc<SqliteStore>>()
                    .cloned()
                    .map(Client)
                    .ok_or_else(|| {
                        AppError::new(ErrorCode::PluginInitFailed, "missing default store")
                    })
            });
            Ok(())
        }
    }

    #[async_trait]
    impl Plugin for Archive {
        fn manifest(&self) -> &PluginManifest {
            &self.0
        }

        async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
            assert!(ctx.db_named("sqlite").is_some());
            assert!(ctx.get_named::<Arc<SqliteStore>>("sqlite").is_some());
            // An earlier consumer must never cache the first driver's handle
            // before the later archive provider can register.
            assert!(ctx.get::<Arc<SqliteStore>>().is_none());
            assert!(ctx.get::<Arc<dyn rinfra_core::DbConnection>>().is_none());
            assert!(ctx.get::<Arc<dyn Store>>().is_none());
            let store = Arc::new(SqliteStore::new(ctx.config().plugins.store.sqlite.clone()));
            store.connect().await?;
            register_store(ctx, "archive", store)
        }
    }

    async fn build(default: Option<&str>) -> (rinfra_core::AppState, PluginRegistry) {
        let mut cfg = RinfraConfig::default();
        cfg.plugins.store.default = default.map(str::to_owned);
        let sqlite = &mut cfg.plugins.store.sqlite;
        sqlite.enabled = true;
        sqlite.path = ":memory:".into();
        sqlite.max_connections = 1;
        let mut ctx = PluginContext::new(cfg);
        let mut plugins = builtin_plugins();
        if default == Some("archive") {
            plugins.push(Box::new(Consumer(PluginManifest::new("consumer", "1", ""))));
        }
        plugins.push(Box::new(Archive(PluginManifest::new("archive", "1", ""))));
        let mut registry = PluginRegistry::new();
        registry.build_owned(plugins, &mut ctx).await.unwrap();
        (ctx.into_app_parts().0, registry)
    }

    #[tokio::test]
    async fn deferred_provider_collision_stops_before_a_client_can_capture_the_wrong_pool() {
        let mut cfg = RinfraConfig::default();
        cfg.plugins.store.default = Some("archive".into());
        let mut ctx = PluginContext::new(cfg);
        for name in ["main", "archive"] {
            ctx.register_typed_db(name, Arc::new(SqliteStore::new(Default::default())))
                .unwrap();
        }
        ctx.bind_after_resolve(|ctx| Ok(ctx.db_named("main").unwrap().clone()));
        ctx.bind_after_resolve(|_| -> Result<Client, AppError> { panic!("too late") });
        assert_eq!(
            ctx.resolve_defaults().unwrap_err().code,
            ErrorCode::PluginAlreadyRegistered
        );
        assert!(Arc::ptr_eq(
            ctx.get::<Arc<dyn rinfra_core::DbConnection>>().unwrap(),
            ctx.db_named("archive").unwrap()
        ));
    }

    #[test]
    fn abstract_default_never_falls_back_to_another_concrete_store() {
        let mut cfg = RinfraConfig::default();
        cfg.plugins.store.default = Some("archive".into());
        let mut ctx = PluginContext::new(cfg);
        let main = Arc::new(SqliteStore::new(Default::default()));
        ctx.register_typed_db("main", main.clone()).unwrap();
        ctx.register_db("archive", Arc::new(SqliteStore::new(Default::default())))
            .unwrap();
        ctx.resolve_defaults().unwrap();
        assert!(ctx.get::<Arc<SqliteStore>>().is_none());
        assert!(ctx.default_db_as::<SqliteStore>().is_none());
        let (state, _) = ctx.into_app_parts();
        assert!(state.default_db_as::<SqliteStore>().is_none());
        assert!(state.get::<Arc<SqliteStore>>().is_none());
        assert!(Arc::ptr_eq(
            state.db().unwrap(),
            state.db_named("archive").unwrap()
        ));
        assert!(Arc::ptr_eq(
            state.get_named::<Arc<SqliteStore>>("main").unwrap(),
            &main
        ));
    }

    #[tokio::test]
    async fn raw_sqlx_and_generic_queries_reuse_the_pool_and_obey_shutdown() {
        let (state, mut registry) = build(Some("archive")).await;
        let db = state.db().unwrap();
        assert!(Arc::ptr_eq(db, state.db_named("archive").unwrap()));
        assert!(Arc::ptr_eq(db, state.stores().unwrap().default().unwrap()));
        let lifecycle: Arc<dyn Store> = db.clone();
        assert!(Arc::ptr_eq(&lifecycle, state.store().unwrap()));
        let archive = state.get_named::<Arc<SqliteStore>>("archive").unwrap();
        assert!(Arc::ptr_eq(
            archive,
            state.default_db_as::<SqliteStore>().unwrap()
        ));
        assert!(Arc::ptr_eq(&state.get::<Client>().unwrap().0, archive));
        assert!(Arc::ptr_eq(
            archive,
            state.get::<Arc<SqliteStore>>().unwrap()
        ));
        let pool = archive.pool().await.unwrap();
        let main = state
            .get_named::<Arc<SqliteStore>>("sqlite")
            .unwrap()
            .pool()
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("CREATE TABLE rates (bps INTEGER)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("INSERT INTO rates VALUES (10000)")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let exec = db.executor().await.unwrap();
        let row = exec
            .query_one("SELECT bps FROM rates", &[])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<i64>("bps").unwrap(), 10000);
        exec.execute("UPDATE rates SET bps = 42", &[])
            .await
            .unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT bps FROM rates")
                .fetch_one(&pool)
                .await
                .unwrap(),
            42
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM sqlite_master WHERE name='rates'")
                .fetch_one(&main)
                .await
                .unwrap(),
            0
        );
        let probes = state.health_checkers().unwrap().checkers();
        assert_eq!(
            probes
                .iter()
                .filter(|p| p.name().starts_with("store."))
                .count(),
            2
        );
        registry.shutdown_all(Duration::from_secs(2)).await.unwrap();
        assert!(main.is_closed() && pool.is_closed());
        assert!(archive.pool().await.is_err());
    }

    #[tokio::test]
    async fn a_later_same_driver_registration_cannot_replace_the_pinned_default() {
        let (state, mut registry) = build(Some("sqlite")).await;
        assert!(Arc::ptr_eq(
            state.db().unwrap(),
            state.db_named("sqlite").unwrap()
        ));
        assert!(Arc::ptr_eq(
            state.get::<Arc<SqliteStore>>().unwrap(),
            state.get_named::<Arc<SqliteStore>>("sqlite").unwrap()
        ));
        registry.shutdown_all(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn multiple_stores_without_a_default_remain_named_only() {
        let (state, mut registry) = build(None).await;
        assert!(state.db().is_none() && state.store().is_none());
        assert!(state.get::<Arc<SqliteStore>>().is_none());
        assert!(state.get_named::<Arc<SqliteStore>>("archive").is_some());
        let stores = state.stores().unwrap();
        assert!(stores.default().is_none());
        assert_eq!(stores.list_names(), ["archive", "sqlite"]);
        registry.shutdown_all(Duration::from_secs(2)).await.unwrap();
    }
}
