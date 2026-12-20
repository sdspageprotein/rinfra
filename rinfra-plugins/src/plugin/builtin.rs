use std::sync::Arc;

use async_trait::async_trait;
#[cfg(feature = "crypto")]
use rinfra_core::crypto::Crypto;
use rinfra_core::crypto::{KeyProvider, VersionedKeyProvider};
use rinfra_core::config::RinfraConfig;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::plugin::{Plugin, PluginContext, PluginManifest};
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
use rinfra_core::store::Store;
use rinfra_core::audit::AuditLogger;
use rinfra_core::config::watch::ConfigWatcher;
use rinfra_core::file_store::FileStore;
#[cfg(feature = "http-client")]
use rinfra_core::http_client::HttpClient;
use rinfra_core::i18n::I18n;
use rinfra_core::lock::DistributedLock;
#[cfg(feature = "timer")]
use rinfra_core::timer::{TimerEngine, TimerEngineRegistry};
use tracing::info;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite", feature = "redis"))]
use tracing::warn;

#[cfg(feature = "memory-cache")]
use crate::cache::MemoryCache;
#[cfg(all(feature = "memory-cache", feature = "redis"))]
use crate::cache::MultilevelCache;
#[cfg(feature = "redis")]
use crate::cache::RedisCache;
use crate::codec::JsonCodec;
#[cfg(feature = "codec-msgpack")]
use crate::codec::MsgpackCodec;
#[cfg(feature = "codec-protobuf")]
use crate::codec::ProtobufCodec;
#[cfg(feature = "crypto")]
use crate::crypto::AesGcmCrypto;
use crate::crypto::{EnvKeyProvider, RotatingKeyProvider};
use crate::mq::InMemoryBus;
use crate::ratelimit::MemoryRateLimiter;
#[cfg(feature = "redis")]
use crate::ratelimit::RedisRateLimiter;
#[cfg(feature = "postgres")]
use crate::store::PostgresStore;
#[cfg(feature = "mysql")]
use crate::store::mysql::MysqlStore;
#[cfg(feature = "sqlite")]
use crate::store::sqlite::SqliteStore;

// ---------------------------------------------------------------------------
// Cache plugins
// ---------------------------------------------------------------------------

#[cfg(feature = "memory-cache")]
pub struct MemoryCachePlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "memory-cache")]
impl MemoryCachePlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("cache.memory", "0.1.0", "In-memory cache (moka)"),
        }
    }
}

#[cfg(feature = "memory-cache")]
#[async_trait]
impl Plugin for MemoryCachePlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = &ctx.config().plugins.cache;
        if !cfg.memory.enabled {
            return Ok(());
        }
        let mut memory = cfg.memory.clone();
        let multilevel_builtin = ctx
            .get::<super::Selection>()
            .map_or(cfg!(feature = "redis"), |s| s.contains("cache.multilevel"));
        if multilevel_builtin && cfg.multilevel.enabled && !cfg.multilevel.isolated_l1 {
            memory.max_capacity = cfg.multilevel.l1_max_capacity;
            memory.ttl_secs = cfg.multilevel.l1_ttl_secs;
        }
        let cache = Arc::new(MemoryCache::new(&memory));
        ctx.register_cache("memory", cache.clone())?;
        ctx.set(cache);
        info!("initialized memory cache");
        Ok(())
    }
}

#[cfg(feature = "redis")]
pub struct RedisCachePlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "redis")]
impl RedisCachePlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("cache.redis", "0.1.0", "Redis cache"),
        }
    }
}

#[cfg(feature = "redis")]
#[async_trait]
impl Plugin for RedisCachePlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = &ctx.config().plugins.cache.redis;
        if !cfg.enabled {
            return Ok(());
        }
        let cache = Arc::new(
            match ctx.get_named::<redis::aio::ConnectionManager>("cache.redis") {
                Some(conn) => RedisCache::from_connection_with_config(conn.clone(), cfg)?,
                None => RedisCache::new(cfg),
            },
        );
        let c = cache.clone();
        if let Err(e) = cache.connect().await {
            if cfg.required {
                return Err(AppError::new(
                    ErrorCode::PluginInitFailed,
                    format!("redis cache connect failed (required): {e}"),
                ));
            }
            warn!(error = %e, "redis cache connect failed, continuing without redis");
            return Ok(());
        }
        ctx.add_shutdown_hook(move || async move {
            c.close().await;
            Ok(())
        });
        ctx.register_cache("redis", cache.clone())?;
        ctx.add_health_checker(Arc::new(crate::health::CacheHealthChecker::new(
            "cache.redis",
            cache.clone(),
        )));
        ctx.set(cache);
        info!("initialized redis cache");
        Ok(())
    }
}

#[cfg(all(feature = "memory-cache", feature = "redis"))]
pub struct MultilevelCachePlugin {
    manifest: PluginManifest,
}

#[cfg(all(feature = "memory-cache", feature = "redis"))]
impl MultilevelCachePlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("cache.multilevel", "0.1.0", "Multi-level cache (L1+L2)"),
        }
    }
}

#[cfg(all(feature = "memory-cache", feature = "redis"))]
#[async_trait]
impl Plugin for MultilevelCachePlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = &ctx.config().plugins.cache;
        if !cfg.multilevel.enabled {
            return Ok(());
        }
        // Compose the registered layers, including custom replacements.
        // Each layer owns its health check and cleanup exactly once.
        let l1: Arc<dyn rinfra_core::Cache> = if cfg.multilevel.isolated_l1 {
            Arc::new(MemoryCache::new(&rinfra_core::config::MemoryCacheConfig {
                enabled: true,
                max_capacity: cfg.multilevel.l1_max_capacity,
                ttl_secs: cfg.multilevel.l1_ttl_secs,
            }))
        } else {
            ctx.cache_named("memory").cloned().ok_or_else(|| AppError::new(
                ErrorCode::PluginInitFailed, "multilevel cache requires memory"
            ))?
        };
        let Some(l2) = ctx.cache_named("redis") else {
            if cfg.redis.required {
                return Err(AppError::new(
                    ErrorCode::PluginInitFailed,
                    "multilevel cache requires redis",
                ));
            }
            warn!("redis unavailable, using memory cache only");
            return Ok(());
        };
        let cache = Arc::new(
            MultilevelCache::new(l1, l2.clone())
                .with_l1_ttl(std::time::Duration::from_secs(cfg.multilevel.l1_ttl_secs)),
        );
        ctx.register_cache("multilevel", cache.clone())?;
        ctx.set(cache);
        info!("initialized multilevel cache (L1=memory, L2=redis)");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Store plugin
// ---------------------------------------------------------------------------

#[cfg(feature = "postgres")]
pub struct PostgresStorePlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "postgres")]
impl PostgresStorePlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("store.postgres", "0.1.0", "PostgreSQL store"),
        }
    }
}

#[cfg(feature = "postgres")]
#[async_trait]
impl Plugin for PostgresStorePlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = &ctx.config().plugins.store.postgres;
        if !cfg.enabled {
            return Ok(());
        }
        if ctx.db_named("postgres").is_some() {
            return Ok(());
        }
        if let Some(pool) = ctx.get_named::<sqlx::PgPool>("postgres").cloned() {
            return crate::store::register_store(
                ctx,
                "postgres",
                Arc::new(PostgresStore::from_pool(pool)),
            );
        }
        let store = Arc::new(PostgresStore::new(cfg.clone()));
        if let Err(e) = Store::connect(store.as_ref()).await {
            if cfg.required {
                return Err(AppError::new(
                    ErrorCode::PluginInitFailed,
                    format!("postgres store connect failed (required): {e}"),
                ));
            }
            warn!(error = %e, "postgres store connect failed, continuing without postgres");
            return Ok(());
        }
        crate::store::register_store(ctx, "postgres", store)?;
        info!("registered postgres store (Store + DbConnection)");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// MySQL store plugin
// ---------------------------------------------------------------------------

#[cfg(feature = "mysql")]
pub struct MysqlStorePlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "mysql")]
impl MysqlStorePlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("store.mysql", "0.1.0", "MySQL store"),
        }
    }
}

#[cfg(feature = "mysql")]
#[async_trait]
impl Plugin for MysqlStorePlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = &ctx.config().plugins.store.mysql;
        if !cfg.enabled {
            return Ok(());
        }
        if ctx.db_named("mysql").is_some() {
            return Ok(());
        }
        if let Some(pool) = ctx.get_named::<sqlx::MySqlPool>("mysql").cloned() {
            return crate::store::register_store(
                ctx,
                "mysql",
                Arc::new(MysqlStore::from_pool(pool)),
            );
        }
        let store = Arc::new(MysqlStore::new(cfg.clone()));
        if let Err(e) = Store::connect(store.as_ref()).await {
            if cfg.required {
                return Err(AppError::new(
                    ErrorCode::PluginInitFailed,
                    format!("mysql store connect failed (required): {e}"),
                ));
            }
            warn!(error = %e, "mysql store connect failed, continuing without mysql");
            return Ok(());
        }
        crate::store::register_store(ctx, "mysql", store)?;
        info!("registered mysql store (Store + DbConnection)");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// SQLite store plugin
// ---------------------------------------------------------------------------

#[cfg(feature = "sqlite")]
pub struct SqliteStorePlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "sqlite")]
impl SqliteStorePlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("store.sqlite", "0.1.0", "SQLite store"),
        }
    }
}

#[cfg(feature = "sqlite")]
#[async_trait]
impl Plugin for SqliteStorePlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = &ctx.config().plugins.store.sqlite;
        if !cfg.enabled {
            return Ok(());
        }
        if ctx.db_named("sqlite").is_some() {
            return Ok(());
        }
        if let Some(pool) = ctx.get_named::<sqlx::SqlitePool>("sqlite").cloned() {
            return crate::store::register_store(
                ctx,
                "sqlite",
                Arc::new(SqliteStore::from_pool(pool)),
            );
        }
        let store = Arc::new(SqliteStore::new(cfg.clone()));
        if let Err(e) = Store::connect(store.as_ref()).await {
            if cfg.required {
                return Err(AppError::new(
                    ErrorCode::PluginInitFailed,
                    format!("sqlite store connect failed (required): {e}"),
                ));
            }
            warn!(error = %e, "sqlite store connect failed, continuing without sqlite");
            return Ok(());
        }
        crate::store::register_store(ctx, "sqlite", store)?;
        info!("registered sqlite store (Store + DbConnection)");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Message Queue plugins
// ---------------------------------------------------------------------------

pub struct InMemoryBusPlugin {
    manifest: PluginManifest,
}

impl InMemoryBusPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("mq.memory", "0.1.0", "In-memory message bus"),
        }
    }
}

#[async_trait]
impl Plugin for InMemoryBusPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        if ctx.config().plugins.mq.backend != rinfra_core::config::MqBackend::Memory {
            return Ok(());
        }
        let bus = Arc::new(InMemoryBus::new(&ctx.config().plugins.mq.memory));
        let intake = bus.clone();
        ctx.add_stop_hook(move || intake.stop());
        ctx.add_health_checker(Arc::new(crate::health::MessageBusHealthChecker::new(
            "mq.memory",
            bus.clone(),
        )));
        ctx.set_message_bus(bus.clone());
        ctx.set(bus);
        info!("initialized in-memory message bus");
        Ok(())
    }
}

#[cfg(feature = "nats")]
pub struct NatsBusPlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "nats")]
impl NatsBusPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("mq.nats", "0.1.0", "NATS JetStream message bus"),
        }
    }
}

#[cfg(feature = "nats")]
#[async_trait]
impl Plugin for NatsBusPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn validate(&self, config: &RinfraConfig) -> Result<(), AppError> {
        if config.plugins.mq.backend == rinfra_core::config::MqBackend::Nats {
            crate::mq::NatsBus::validate(&config.plugins.mq.nats)?;
        }
        Ok(())
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        if ctx.config().plugins.mq.backend != rinfra_core::config::MqBackend::Nats {
            return Ok(());
        }
        let nats_cfg = ctx.config().plugins.mq.nats.clone();
        let bus = Arc::new(match ctx.get_named::<async_nats::Client>("mq.nats") {
            Some(client) => crate::mq::NatsBus::from_client(client.clone(), &nats_cfg).await?,
            None => crate::mq::NatsBus::connect(&nats_cfg).await?,
        });
        let intake = bus.clone();
        ctx.add_stop_hook(move || intake.stop_readers());
        ctx.add_health_checker(Arc::new(crate::health::MessageBusHealthChecker::new(
            "mq.nats",
            bus.clone(),
        )));
        ctx.set_message_bus(bus.clone());
        let cleanup = bus.clone();
        ctx.add_shutdown_hook(move || async move { rinfra_core::MessageBus::close(cleanup.as_ref()).await });
        ctx.set(bus);
        info!(stream = %nats_cfg.stream_name, "initialized NATS JetStream message bus");
        Ok(())
    }
}

#[cfg(feature = "redis-streams")]
pub struct RedisStreamBusPlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "redis-streams")]
impl RedisStreamBusPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("mq.redis_streams", "0.1.0", "Redis Streams message bus"),
        }
    }
}

#[cfg(feature = "redis-streams")]
#[async_trait]
impl Plugin for RedisStreamBusPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        if ctx.config().plugins.mq.backend != rinfra_core::config::MqBackend::RedisStreams {
            return Ok(());
        }
        let rs_cfg = ctx.config().plugins.mq.redis_streams.clone();
        let bus = Arc::new(match ctx.get_named::<redis::Client>("mq.redis_streams") {
            Some(client) => crate::mq::RedisStreamBus::from_client(client.clone(), &rs_cfg).await?,
            None => crate::mq::RedisStreamBus::connect(&rs_cfg).await?,
        });
        let intake = bus.clone();
        ctx.add_stop_hook(move || intake.stop_readers());
        let cleanup = bus.clone();
        ctx.add_drain_hook(move || async move {
            rinfra_core::MessageBus::close(cleanup.as_ref()).await
        });
        ctx.add_health_checker(Arc::new(crate::health::MessageBusHealthChecker::new(
            "mq.redis_streams",
            bus.clone(),
        )));
        ctx.set_message_bus(bus.clone());
        ctx.set(bus);
        info!(group = %rs_cfg.group_name, "initialized Redis Streams message bus");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Rate Limiter plugin
// ---------------------------------------------------------------------------

pub struct MemoryRateLimiterPlugin {
    manifest: PluginManifest,
}

impl MemoryRateLimiterPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new(
                "ratelimit.memory",
                "0.1.0",
                "In-memory rate limiter",
            ),
        }
    }
}

#[async_trait]
impl Plugin for MemoryRateLimiterPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = &ctx.config().plugins.ratelimit.memory;
        if !cfg.enabled {
            return Ok(());
        }
        let limiter = Arc::new(MemoryRateLimiter::new(cfg));
        ctx.register_ratelimiter("memory", limiter.clone())?;
        ctx.set(limiter);
        info!("initialized memory rate limiter");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Codec plugins
// ---------------------------------------------------------------------------

pub struct JsonCodecPlugin {
    manifest: PluginManifest,
}

impl JsonCodecPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("codec.json", "0.1.0", "JSON codec"),
        }
    }
}

#[async_trait]
impl Plugin for JsonCodecPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        ctx.add_codec(Box::new(JsonCodec::new()))?;
        Ok(())
    }
}

#[cfg(feature = "codec-msgpack")]
pub struct MsgpackCodecPlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "codec-msgpack")]
impl MsgpackCodecPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("codec.msgpack", "0.1.0", "MessagePack codec"),
        }
    }
}

#[cfg(feature = "codec-msgpack")]
#[async_trait]
impl Plugin for MsgpackCodecPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        ctx.add_codec(Box::new(MsgpackCodec))?;
        Ok(())
    }
}

#[cfg(feature = "codec-protobuf")]
pub struct ProtobufCodecPlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "codec-protobuf")]
impl ProtobufCodecPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("codec.protobuf", "0.1.0", "Protobuf codec (prost)"),
        }
    }
}

#[cfg(feature = "codec-protobuf")]
#[async_trait]
impl Plugin for ProtobufCodecPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        ctx.add_codec(Box::new(ProtobufCodec))?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// gRPC plugin
// ---------------------------------------------------------------------------

#[cfg(feature = "grpc")]
pub struct GrpcPlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "grpc")]
impl GrpcPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("net.rpc", "0.1.0", "gRPC server (tonic)"),
        }
    }
}

#[cfg(feature = "grpc")]
#[async_trait]
impl Plugin for GrpcPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, _ctx: &mut PluginContext) -> Result<(), AppError> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// TRPC plugin
// ---------------------------------------------------------------------------

pub struct TrpcPlugin {
    manifest: PluginManifest,
}

impl TrpcPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("net.trpc", "0.1.0", "Lightweight TCP RPC server"),
        }
    }
}

#[async_trait]
impl Plugin for TrpcPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, _ctx: &mut PluginContext) -> Result<(), AppError> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Redis Rate Limiter plugin
// ---------------------------------------------------------------------------

#[cfg(feature = "redis")]
pub struct RedisRateLimiterPlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "redis")]
impl RedisRateLimiterPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new(
                "ratelimit.redis",
                "0.1.0",
                "Redis-backed distributed rate limiter",
            ),
        }
    }
}

#[cfg(feature = "redis")]
#[async_trait]
impl Plugin for RedisRateLimiterPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = &ctx.config().plugins.ratelimit.redis;
        if !cfg.enabled {
            return Ok(());
        }
        let limiter = Arc::new(
            match ctx.get_named::<redis::aio::ConnectionManager>("ratelimit.redis") {
                Some(conn) => RedisRateLimiter::from_connection_with_config(conn.clone(), cfg)?,
                None => RedisRateLimiter::new(cfg),
            },
        );
        if let Err(e) = limiter.connect().await {
            if cfg.required {
                return Err(AppError::new(
                    ErrorCode::PluginInitFailed,
                    format!("redis rate limiter connect failed (required): {e}"),
                ));
            }
            warn!(error = %e, "redis rate limiter connect failed, continuing without it");
            return Ok(());
        }
        let l = limiter.clone();
        ctx.add_shutdown_hook(move || async move {
            l.close().await;
            Ok(())
        });
        ctx.register_ratelimiter("redis", limiter.clone())?;
        ctx.set(limiter);
        info!("initialized redis rate limiter");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Crypto plugins
// ---------------------------------------------------------------------------

pub struct EnvKeyProviderPlugin {
    manifest: PluginManifest,
}

impl EnvKeyProviderPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new(
                "crypto.env_key",
                "0.1.0",
                "Environment variable key provider",
            ),
        }
    }
}

#[async_trait]
impl Plugin for EnvKeyProviderPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let provider: Arc<dyn KeyProvider> = Arc::new(EnvKeyProvider);
        ctx.set(provider);
        info!("registered env key provider");
        Ok(())
    }
}

pub struct FileKeyProviderPlugin {
    manifest: PluginManifest,
}

impl FileKeyProviderPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new(
                "crypto.file_key",
                "0.1.0",
                "File-based key provider",
            ),
        }
    }
}

#[async_trait]
impl Plugin for FileKeyProviderPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn validate(&self, config: &RinfraConfig) -> Result<(), AppError> {
        if config.plugins.crypto.file.enabled {
            return Err(AppError::new(
                ErrorCode::ConfigValidationFailed,
                "plugins.crypto.file is not implemented by the built-in plugin",
            ));
        }
        Ok(())
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        self.validate(ctx.config())
    }
}

pub struct RotatingKeyProviderPlugin {
    manifest: PluginManifest,
}

impl RotatingKeyProviderPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new(
                "crypto.rotating_key",
                "0.1.0",
                "Rotating versioned key provider",
            ),
        }
    }
}

#[async_trait]
impl Plugin for RotatingKeyProviderPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = &ctx.config().plugins.crypto.rotating;
        if !cfg.enabled {
            return Ok(());
        }
        let provider: Arc<dyn VersionedKeyProvider> = Arc::new(RotatingKeyProvider::new(cfg));
        ctx.set(provider);
        info!("registered rotating key provider");
        Ok(())
    }
}

#[cfg(feature = "crypto")]
pub struct AesGcmCryptoPlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "crypto")]
impl AesGcmCryptoPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("crypto.aesgcm", "0.1.0", "AES-256-GCM encryption"),
        }
    }
}

#[cfg(feature = "crypto")]
#[async_trait]
impl Plugin for AesGcmCryptoPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = &ctx.config().plugins.crypto.aesgcm;
        if !cfg.enabled {
            return Ok(());
        }
        let key_provider = ctx.get::<Arc<dyn KeyProvider>>().cloned().ok_or_else(|| {
            AppError::new(
                ErrorCode::PluginInitFailed,
                "crypto.aesgcm requires a KeyProvider plugin (e.g. crypto.env_key)",
            )
        })?;
        let key = key_provider.get_key(&cfg.key_env_var).await.map_err(|e| {
            AppError::new(
                ErrorCode::PluginInitFailed,
                format!("crypto.aesgcm: failed to read key from '{}': {e}", cfg.key_env_var),
            )
        })?;
        let crypto = AesGcmCrypto::new(key)?;
        let crypto: Arc<dyn Crypto> = Arc::new(crypto);
        ctx.set(crypto);
        info!("initialized AES-GCM crypto");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Script plugins (all engines share a ScriptEngineRegistry)
// ---------------------------------------------------------------------------

#[cfg(feature = "script")]
#[path = "scripts.rs"]
mod scripts;
#[cfg(feature = "script")]
pub use scripts::*;

// ---------------------------------------------------------------------------
// Timer
// ---------------------------------------------------------------------------

#[cfg(feature = "timer")]
fn ensure_timer_registry(ctx: &mut PluginContext) {
    if ctx.get::<TimerEngineRegistry>().is_none() {
        ctx.set(TimerEngineRegistry::new());
    }
}

#[cfg(feature = "timer")]
pub struct SimpleTimerPlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "timer")]
impl SimpleTimerPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("timer.simple", "0.1.0", "Simple in-process timer engine"),
        }
    }
}

#[cfg(feature = "timer")]
#[async_trait]
impl Plugin for SimpleTimerPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = ctx.config().plugins.timer.clone();
        if !cfg.enabled || cfg.engine != "simple" {
            return Ok(());
        }
        ensure_timer_registry(ctx);
        let timeout = ctx.config().runtime.shutdown.component_timeout_secs;
        let mut engine = crate::timer::SimpleTimerEngine::new(&cfg.simple)
            .with_shutdown_timeout(std::time::Duration::from_secs(timeout));
        if let Some(gate) = ctx.get::<crate::timer::StartupGate>() {
            engine = engine.with_startup_gate(gate.clone());
        }
        if let Some(lock) = ctx.get::<Arc<dyn DistributedLock>>() {
            engine = engine.with_lock(lock.clone());
        }
        let engine = Arc::new(engine);
        ctx.set(engine.clone());
        let intake = engine.clone();
        ctx.add_stop_hook(move || intake.stop_scheduling());
        let cleanup = engine.clone();
        // If run() is dropped there is no drain phase. Dropping the uncalled
        // hook must still cancel in-flight managed handlers.
        let abort = engine.managed_abort_guard();
        ctx.add_drain_hook(move || async move {
            let _abort = abort;
            cleanup.shutdown().await
        });
        ctx.get_mut::<TimerEngineRegistry>()
            .unwrap()
            .register(engine)?;
        info!("initialized simple timer engine");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// FileStore
// ---------------------------------------------------------------------------

pub struct LocalFileStorePlugin {
    manifest: PluginManifest,
}

impl LocalFileStorePlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new(
                "file_store.local",
                "0.1.0",
                "Local filesystem file store",
            ),
        }
    }
}

#[async_trait]
impl Plugin for LocalFileStorePlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = ctx.config().plugins.file_store.clone();
        if !cfg.enabled || cfg.backend != "local" {
            return Ok(());
        }
        let store = Arc::new(crate::file_store::LocalFileStore::new(&cfg.local.root_dir));
        ctx.set::<Arc<dyn FileStore>>(store.clone());
        ctx.set(store);
        info!(root_dir = %cfg.local.root_dir, "initialized local file store");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// HttpClient
// ---------------------------------------------------------------------------

#[cfg(feature = "http-client")]
pub struct HttpClientPlugin {
    manifest: PluginManifest,
}

#[cfg(feature = "http-client")]
impl HttpClientPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("http_client", "0.1.0", "HTTP client (reqwest)"),
        }
    }
}

#[cfg(feature = "http-client")]
#[async_trait]
impl Plugin for HttpClientPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn validate(&self, config: &RinfraConfig) -> Result<(), AppError> {
        let cfg = &config.plugins.http_client;
        if cfg.enabled
            && cfg.circuit_breaker.as_ref().is_some_and(|p| {
                p.failure_threshold == 0 || p.success_threshold == 0 || p.open_duration_secs == 0
            })
        {
            return Err(AppError::new(
                ErrorCode::ConfigValidationFailed,
                "circuit breaker thresholds and duration must be positive",
            ));
        }
        Ok(())
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = ctx.config().plugins.http_client.clone();
        if !cfg.enabled {
            return Ok(());
        }
        use crate::http_client::ReqwestHttpClient;
        let mut reqwest_client = match ctx.get_named::<reqwest::Client>("http_client") {
            Some(client) => ReqwestHttpClient::from_client_with_config(client.clone(), &cfg),
            None => ReqwestHttpClient::new(&cfg)?,
        };
        if let Some(policy) = cfg.circuit_breaker {
            reqwest_client = reqwest_client.with_origin_breakers(policy);
        }
        let client = Arc::new(reqwest_client);
        ctx.set::<Arc<dyn HttpClient>>(client.clone());
        ctx.set(client);
        info!(
            timeout_secs = cfg.timeout_secs,
            max_retries = cfg.max_retries,
            "initialized HTTP client"
        );
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// DistributedLock
// ---------------------------------------------------------------------------

pub struct LockPlugin {
    manifest: PluginManifest,
}

impl LockPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("lock", "0.1.0", "Distributed lock (memory / redis)"),
        }
    }
}

#[async_trait]
impl Plugin for LockPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn validate(&self, config: &RinfraConfig) -> Result<(), AppError> {
        let lock = &config.plugins.lock;
        if lock.enabled && !(lock.backend == "memory"
            || (lock.backend == "redis" && cfg!(feature = "redis")))
        {
            return Err(AppError::new(
                ErrorCode::ConfigValidationFailed,
                format!("unavailable plugins.lock.backend '{}'", lock.backend),
            ));
        }
        Ok(())
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = ctx.config().plugins.lock.clone();
        if !cfg.enabled {
            return Ok(());
        }

        let lock: Arc<dyn DistributedLock> = match cfg.backend.as_str() {
            #[cfg(feature = "redis")]
            "redis" => {
                let redis_lock = match ctx.get_named::<redis::aio::ConnectionManager>("lock.redis")
                {
                    Some(conn) => crate::lock::RedisLock::from_connection_with_config(
                        conn.clone(),
                        &cfg.redis,
                    ),
                    None => crate::lock::RedisLock::new(&cfg.redis),
                };
                redis_lock.connect().await?;
                info!("initialized redis distributed lock");
                let lock = Arc::new(redis_lock);
                ctx.set(lock.clone());
                lock
            }
            "memory" => {
                info!("initialized in-memory distributed lock");
                let lock = Arc::new(crate::lock::InMemoryLock::new());
                ctx.set(lock.clone());
                lock
            }
            _ => {
                return Err(AppError::new(
                    rinfra_core::error::ErrorCode::PluginInitFailed,
                    format!("unavailable lock backend '{}'", cfg.backend),
                ));
            }
        };

        ctx.set(lock);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// ConfigWatch
// ---------------------------------------------------------------------------

pub struct ConfigWatchPlugin {
    manifest: PluginManifest,
}

impl ConfigWatchPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new(
                "config_watch",
                "0.1.0",
                "Validated configuration change notifications",
            ),
        }
    }
}

#[async_trait]
impl Plugin for ConfigWatchPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = ctx.config().plugins.config_watch.clone();
        if !cfg.enabled {
            return Ok(());
        }

        let config_path = ctx.config().config_path.clone();
        let watcher = Arc::new(
            crate::config_watch::FileConfigWatcher::new(config_path, cfg.poll_interval_secs)
                .with_selection(ctx.get::<super::Selection>().cloned()),
        );

        watcher.add_handler(Arc::new(crate::config_watch::LogConfigReloadHandler));

        if let Some(audit) = ctx.get::<Arc<dyn AuditLogger>>() {
            watcher.add_handler(Arc::new(
                crate::config_watch::AuditConfigReloadHandler::new(audit.clone()),
            ));
            info!("config watcher integrated with audit logger");
        }

        watcher.start().await?;

        let cleanup = watcher.clone();
        ctx.add_stop_hook(move || cleanup.stop_polling());
        ctx.set(watcher.clone());
        let w: Arc<dyn ConfigWatcher> = watcher;
        ctx.set(w);
        info!(
            poll_secs = cfg.poll_interval_secs,
            "initialized config file watcher"
        );
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Audit
// ---------------------------------------------------------------------------

pub struct FileAuditPlugin {
    manifest: PluginManifest,
}

impl FileAuditPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("audit.file", "0.1.0", "File-based audit logger"),
        }
    }
}

#[async_trait]
impl Plugin for FileAuditPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = ctx.config().plugins.audit.clone();
        if !cfg.enabled || cfg.backend != "file" {
            return Ok(());
        }
        let logger = Arc::new(crate::audit::FileAuditLogger::new(&cfg.file.path));
        ctx.set::<Arc<dyn AuditLogger>>(logger.clone());
        ctx.set(logger);
        info!(path = %cfg.file.path, "initialized file audit logger");
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// i18n
// ---------------------------------------------------------------------------

pub struct I18nPlugin {
    manifest: PluginManifest,
}

impl I18nPlugin {
    pub fn new() -> Self {
        Self {
            manifest: PluginManifest::new("i18n", "0.1.0", "File-based i18n"),
        }
    }
}

#[async_trait]
impl Plugin for I18nPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
        let cfg = ctx.config().plugins.i18n.clone();
        if !cfg.enabled {
            return Ok(());
        }
        let i18n = Arc::new(crate::i18n::FileI18n::load(&cfg.dir, &cfg.default_locale)?);
        ctx.set::<Arc<dyn I18n>>(i18n.clone());
        ctx.set(i18n);
        info!(dir = %cfg.dir, default = %cfg.default_locale, "initialized i18n");
        Ok(())
    }
}

/// Returns the default set of built-in plugins in the recommended order.
/// Ordering matters: KeyProvider plugins must come before AesGcm which depends on them.
pub fn builtin_plugins() -> Vec<Box<dyn Plugin>> {
    let mut plugins: Vec<Box<dyn Plugin>> = Vec::new();

    // Codecs
    plugins.push(Box::new(JsonCodecPlugin::new()));
    #[cfg(feature = "codec-msgpack")]
    plugins.push(Box::new(MsgpackCodecPlugin::new()));
    #[cfg(feature = "codec-protobuf")]
    plugins.push(Box::new(ProtobufCodecPlugin::new()));

    // Cache
    #[cfg(feature = "memory-cache")]
    plugins.push(Box::new(MemoryCachePlugin::new()));
    #[cfg(feature = "redis")]
    plugins.push(Box::new(RedisCachePlugin::new()));
    #[cfg(all(feature = "memory-cache", feature = "redis"))]
    plugins.push(Box::new(MultilevelCachePlugin::new()));

    // Messaging
    plugins.push(Box::new(InMemoryBusPlugin::new()));
    #[cfg(feature = "nats")]
    plugins.push(Box::new(NatsBusPlugin::new()));
    #[cfg(feature = "redis-streams")]
    plugins.push(Box::new(RedisStreamBusPlugin::new()));

    // Store
    #[cfg(feature = "postgres")]
    plugins.push(Box::new(PostgresStorePlugin::new()));
    #[cfg(feature = "mysql")]
    plugins.push(Box::new(MysqlStorePlugin::new()));
    #[cfg(feature = "sqlite")]
    plugins.push(Box::new(SqliteStorePlugin::new()));

    // Rate limiting
    plugins.push(Box::new(MemoryRateLimiterPlugin::new()));
    #[cfg(feature = "redis")]
    plugins.push(Box::new(RedisRateLimiterPlugin::new()));

    // Crypto (key providers first, then crypto impl)
    plugins.push(Box::new(EnvKeyProviderPlugin::new()));
    plugins.push(Box::new(FileKeyProviderPlugin::new()));
    plugins.push(Box::new(RotatingKeyProviderPlugin::new()));
    #[cfg(feature = "crypto")]
    plugins.push(Box::new(AesGcmCryptoPlugin::new()));

    // Script engines
    #[cfg(feature = "script")]
    plugins.push(Box::new(WasmScriptPlugin::new()));
    #[cfg(feature = "script")]
    plugins.push(Box::new(PythonScriptPlugin::new()));
    #[cfg(feature = "script")]
    plugins.push(Box::new(JsScriptPlugin::new()));

    // Network servers
    #[cfg(feature = "grpc")]
    plugins.push(Box::new(GrpcPlugin::new()));
    #[cfg(feature = "tcp-server")]
    plugins.push(Box::new(TrpcPlugin::new()));

    // FileStore
    plugins.push(Box::new(LocalFileStorePlugin::new()));

    // HttpClient
    #[cfg(feature = "http-client")]
    plugins.push(Box::new(HttpClientPlugin::new()));

    // Lock (before Timer so timer can use distributed lock)
    plugins.push(Box::new(LockPlugin::new()));

    // Timer (after Lock so it can integrate cluster-safe scheduling)
    #[cfg(feature = "timer")]
    plugins.push(Box::new(SimpleTimerPlugin::new()));

    // Audit (before ConfigWatch so watcher can use audit logger)
    plugins.push(Box::new(FileAuditPlugin::new()));

    // i18n
    plugins.push(Box::new(I18nPlugin::new()));

    // ConfigWatch (after audit + i18n so it can integrate with them)
    plugins.push(Box::new(ConfigWatchPlugin::new()));

    plugins
}

#[cfg(test)]
mod tests {
    use super::*;
    use rinfra_core::config::RinfraConfig;

    #[cfg(feature = "timer")]
    #[tokio::test]
    async fn timer_drains_before_later_plugin_releases_resources() {
        use crate::timer::SimpleTimerEngine;
        use rinfra_core::timer::{TimerHandler, TimerSchedule, TimerTask};
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;

        #[derive(Default)]
        struct Job {
            started: CancellationToken,
            stopping: CancellationToken,
            finished: CancellationToken,
        }

        #[async_trait]
        impl TimerHandler for Job {
            async fn handle(&self, _: &TimerTask) -> Result<(), AppError> {
                self.started.cancel();
                self.stopping.cancelled().await;
                self.finished.cancel();
                Ok(())
            }
        }

        struct Business(PluginManifest, Arc<Job>);

        #[async_trait]
        impl Plugin for Business {
            fn manifest(&self) -> &PluginManifest {
                &self.0
            }

            async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
                let job = self.1.clone();
                ctx.add_stop_hook(move || job.stopping.cancel());
                let job = self.1.clone();
                ctx.add_shutdown_hook(move || async move {
                    assert!(job.finished.is_cancelled());
                    Ok(())
                });
                let engine = ctx.get::<Arc<SimpleTimerEngine>>().unwrap().clone();
                let task = TimerTask::new("settle", TimerSchedule::Delay { secs: 0 }, vec![]);
                engine.schedule(task, self.1.clone()).await
            }

            async fn shutdown(&self) -> Result<(), AppError> {
                assert!(self.1.finished.is_cancelled());
                Ok(())
            }
        }

        let job = Arc::new(Job::default());
        let mut config = RinfraConfig::default();
        config.plugins.timer.enabled = true;
        let mut ctx = PluginContext::new(config);
        let mut registry = rinfra_core::PluginRegistry::new();
        registry
            .build_owned(
                vec![
                    Box::new(SimpleTimerPlugin::new()),
                    Box::new(Business(
                        PluginManifest::new("billing", "1", ""),
                        job.clone(),
                    )),
                ],
                &mut ctx,
            )
            .await
            .unwrap();
        let deadline = Duration::from_secs(2);
        tokio::time::timeout(deadline, job.started.cancelled())
            .await
            .unwrap();
        registry.stop_accepting();
        let engine = ctx.get::<Arc<SimpleTimerEngine>>().unwrap();
        let extra = TimerTask::new("late", TimerSchedule::Delay { secs: 0 }, vec![]);
        assert!(engine.schedule(extra, job.clone()).await.is_err());
        registry.shutdown_all(deadline).await.unwrap();
        assert!(job.finished.is_cancelled());
    }

    #[cfg(feature = "memory-cache")]
    #[tokio::test]
    async fn test_memory_cache_plugin_disabled() {
        let mut cfg = RinfraConfig::default();
        cfg.plugins.cache.memory.enabled = false;
        let mut ctx = PluginContext::new(cfg);
        MemoryCachePlugin::new().build(&mut ctx).await.unwrap();
        let (state, _) = ctx.into_app_parts();
        assert!(state.cache().is_none());
    }

    #[cfg(feature = "memory-cache")]
    #[tokio::test]
    async fn test_memory_cache_plugin_enabled() {
        let mut cfg = RinfraConfig::default();
        cfg.plugins.cache.memory.enabled = true;
        let mut ctx = PluginContext::new(cfg);
        MemoryCachePlugin::new().build(&mut ctx).await.unwrap();
        let (state, _) = ctx.into_app_parts();
        assert!(state.cache().is_some());
    }

    #[tokio::test]
    async fn test_codec_plugins_register() {
        let mut ctx = PluginContext::new(RinfraConfig::default());
        JsonCodecPlugin::new().build(&mut ctx).await.unwrap();
        #[cfg(feature = "codec-msgpack")]
        MsgpackCodecPlugin::new().build(&mut ctx).await.unwrap();
        #[cfg(feature = "codec-protobuf")]
        ProtobufCodecPlugin::new().build(&mut ctx).await.unwrap();
        let (state, _) = ctx.into_app_parts();
        let codecs = state.codecs().unwrap();
        assert!(codecs.get_by_name("json").is_some());
        #[cfg(feature = "codec-msgpack")]
        assert!(codecs.get_by_name("msgpack").is_some());
        #[cfg(feature = "codec-protobuf")]
        assert!(codecs.get_by_name("protobuf").is_some());
    }

    #[tokio::test]
    async fn test_mq_plugin_disabled() {
        let mut cfg = RinfraConfig::default();
        cfg.plugins.mq.backend = rinfra_core::config::MqBackend::None;
        let mut ctx = PluginContext::new(cfg);
        InMemoryBusPlugin::new().build(&mut ctx).await.unwrap();
        let (state, _) = ctx.into_app_parts();
        assert!(state.message_bus().is_none());
    }

    #[tokio::test]
    async fn test_ratelimiter_plugin_enabled() {
        let mut cfg = RinfraConfig::default();
        cfg.plugins.ratelimit.memory.enabled = true;
        let mut ctx = PluginContext::new(cfg);
        MemoryRateLimiterPlugin::new().build(&mut ctx).await.unwrap();
        let (state, _) = ctx.into_app_parts();
        assert!(state.ratelimiter().is_some());
    }

    #[cfg(feature = "grpc")]
    #[tokio::test]
    async fn test_grpc_plugin_noop() {
        let cfg = RinfraConfig::default();
        let mut ctx = PluginContext::new(cfg);
        GrpcPlugin::new().build(&mut ctx).await.unwrap();
    }

    #[test]
    fn json_codec_is_available_without_scripting() {
        assert!(
            builtin_plugins()
                .iter()
                .any(|p| p.manifest().name == "codec.json")
        );
    }
}
