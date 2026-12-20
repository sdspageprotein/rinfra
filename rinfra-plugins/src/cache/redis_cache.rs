use std::time::Duration;

use async_trait::async_trait;
use redis::AsyncCommands;
use rinfra_core::cache::Cache;
use rinfra_core::config::RedisCacheConfig;
use rinfra_core::error::{AppError, ErrorCode};
use tokio::sync::RwLock;
use tracing::info;

pub struct RedisCache {
    config: RedisCacheConfig,
    conn: RwLock<Option<redis::aio::ConnectionManager>>,
}

impl RedisCache {
    pub fn new(config: &RedisCacheConfig) -> Self {
        Self {
            config: config.clone(),
            conn: RwLock::new(None),
        }
    }

    /// Physical Redis key for this cache namespace.
    pub fn key(&self, key: &str) -> String {
        if self.config.namespace.is_empty() {
            key.to_owned()
        } else {
            format!("rinfra:cache:{}:{key}", self.config.namespace)
        }
    }

    /// Share a host connection manager. Dropping this adapter only releases its clone.
    pub fn from_connection(conn: redis::aio::ConnectionManager) -> Self {
        Self {
            config: Default::default(),
            conn: RwLock::new(Some(conn)),
        }
    }

    pub fn from_connection_with_config(
        conn: redis::aio::ConnectionManager,
        config: &RedisCacheConfig,
    ) -> Result<Self, AppError> {
        if !config
            .namespace
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        {
            return Err(AppError::new(
                ErrorCode::InvalidArgument,
                "invalid Redis cache namespace",
            ));
        }
        Ok(Self {
            config: config.clone(),
            conn: RwLock::new(Some(conn)),
        })
    }

    pub async fn connect(&self) -> Result<(), AppError> {
        if self.conn.read().await.is_some() {
            return Ok(());
        }
        if !self.config.enabled {
            info!("redis cache disabled, skipping connect");
            return Ok(());
        }
        if !self
            .config
            .namespace
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        {
            return Err(AppError::new(
                ErrorCode::InvalidArgument,
                "invalid Redis cache namespace",
            ));
        }
        let client = redis::Client::open(self.config.url.as_str()).map_err(|e| {
            AppError::new(
                ErrorCode::CacheConnectionFailed,
                format!("invalid redis url: {e}"),
            )
        })?;
        let mgr = redis::aio::ConnectionManager::new(client).await.map_err(|e| {
            AppError::new(
                ErrorCode::CacheConnectionFailed,
                format!("redis connect failed: {e}"),
            )
        })?;
        *self.conn.write().await = Some(mgr);
        info!("redis cache connected");
        Ok(())
    }

    pub async fn close(&self) {
        *self.conn.write().await = None;
        info!("redis cache connection closed");
    }

    /// Clone the shared Redis connection manager. Raw commands bypass the
    /// adapter's key formatting and policies. Avoid blocking commands here.
    pub async fn connection(&self) -> Result<redis::aio::ConnectionManager, AppError> {
        self.conn
            .read()
            .await
            .clone()
            .ok_or_else(|| AppError::new(ErrorCode::CacheConnectionFailed, "redis not connected"))
    }
}

#[async_trait]
impl Cache for RedisCache {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, AppError> {
        let mut conn = self.connection().await?;
        let result: Option<Vec<u8>> = conn.get(self.key(key)).await.map_err(|e| {
            AppError::new(ErrorCode::CacheGetFailed, format!("redis GET failed: {e}"))
        })?;
        let labels = [("backend", "redis")];
        if result.is_some() {
            metrics::counter!("cache_hits_total", &labels).increment(1);
        } else {
            metrics::counter!("cache_misses_total", &labels).increment(1);
        }
        Ok(result)
    }

    async fn set(&self, key: &str, value: Vec<u8>) -> Result<(), AppError> {
        let mut conn = self.connection().await?;
        conn.set(self.key(key), value)
            .await
            .map_err(|e| AppError::new(ErrorCode::CacheSetFailed, format!("redis SET failed: {e}")))
    }

    async fn set_with_ttl(
        &self,
        key: &str,
        value: Vec<u8>,
        ttl: Duration,
    ) -> Result<(), AppError> {
        let mut conn = self.connection().await?;
        if ttl.is_zero() {
            return self.delete(key).await;
        }
        let ms = u64::try_from(ttl.as_millis().max(1))
            .map_err(|_| AppError::new(ErrorCode::CacheSetFailed, "TTL too large"))?;
        conn.pset_ex(self.key(key), value, ms).await.map_err(|e| {
            AppError::new(
                ErrorCode::CacheSetFailed,
                format!("redis PSETEX failed: {e}"),
            )
        })
    }

    async fn delete(&self, key: &str) -> Result<(), AppError> {
        let mut conn = self.connection().await?;
        conn.del(self.key(key)).await.map_err(|e| {
            AppError::new(
                ErrorCode::CacheDeleteFailed,
                format!("redis DEL failed: {e}"),
            )
        })
    }

    async fn get_with_ttl(
        &self,
        key: &str,
    ) -> Result<Option<(Vec<u8>, Option<Duration>)>, AppError> {
        let mut conn = self.connection().await?;
        let key = self.key(key);
        let start = std::time::Instant::now();
        let (value, ms): (Option<Vec<u8>>, i64) = redis::pipe()
            .atomic()
            .cmd("GET")
            .arg(&key)
            .cmd("PTTL")
            .arg(&key)
            .query_async(&mut conn)
            .await
            .map_err(|e| AppError::new(ErrorCode::CacheGetFailed, e.to_string()))?;
        let ttl =
            (ms >= 0).then(|| Duration::from_millis(ms as u64).saturating_sub(start.elapsed()));
        Ok(value.map(|v| (v, ttl)))
    }

    async fn clear(&self) -> Result<(), AppError> {
        if self.config.namespace.is_empty() {
            return Err(AppError::new(
                ErrorCode::CacheDeleteFailed,
                "configure a dedicated Redis cache namespace before clearing",
            ));
        }
        let mut conn = self.connection().await?;
        let pattern = self.key("*");
        let mut cursor = 0u64;
        let failed =
            |e: redis::RedisError| AppError::new(ErrorCode::CacheDeleteFailed, e.to_string());
        loop {
            let (next, keys): (u64, Vec<Vec<u8>>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(256)
                .query_async(&mut conn)
                .await
                .map_err(failed)?;
            if !keys.is_empty() {
                let _: usize = conn.del(keys).await.map_err(failed)?;
            }
            cursor = next;
            if cursor == 0 {
                return Ok(());
            }
        }
    }

    async fn exists(&self, key: &str) -> Result<bool, AppError> {
        let mut conn = self.connection().await?;
        let result: bool = conn.exists(self.key(key)).await.map_err(|e| {
            AppError::new(
                ErrorCode::CacheGetFailed,
                format!("redis EXISTS failed: {e}"),
            )
        })?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn legacy_keys_are_preserved_and_unscoped_clear_is_refused() {
        let cache = RedisCache::new(&Default::default());
        assert_eq!(cache.key("key"), "key");
        assert_eq!(
            cache.clear().await.unwrap_err().code,
            ErrorCode::CacheDeleteFailed
        );
    }

    #[tokio::test]
    async fn test_redis_cache_disabled_returns_ok_on_connect() {
        let config = RedisCacheConfig::default();
        let cache = RedisCache::new(&config);
        assert!(cache.connect().await.is_ok());
    }

    #[tokio::test]
    async fn test_redis_cache_not_connected_returns_error() {
        let mut config = RedisCacheConfig::default();
        config.enabled = true;
        let cache = RedisCache::new(&config);
        let result = cache.get("key").await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().code, ErrorCode::CacheConnectionFailed);
    }

    #[tokio::test]
    async fn test_redis_cache_close_when_not_connected() {
        let config = RedisCacheConfig::default();
        let cache = RedisCache::new(&config);
        cache.close().await;
    }

    #[tokio::test]
    #[ignore = "requires a running Redis instance at localhost:6379"]
    async fn test_redis_cache_set_get_roundtrip() {
        let config = RedisCacheConfig {
            enabled: true,
            url: "redis://127.0.0.1:6379".to_string(),
            ..Default::default()
        };
        let cache = RedisCache::new(&config);
        cache.connect().await.unwrap();

        cache.set("test:key1", b"hello".to_vec()).await.unwrap();
        let val = cache.get("test:key1").await.unwrap();
        assert_eq!(val, Some(b"hello".to_vec()));

        cache.delete("test:key1").await.unwrap();
        let val = cache.get("test:key1").await.unwrap();
        assert_eq!(val, None);

        cache.close().await;
    }

    #[tokio::test]
    #[ignore = "requires a running Redis instance at localhost:6379"]
    async fn test_redis_cache_exists() {
        let config = RedisCacheConfig {
            enabled: true,
            url: "redis://127.0.0.1:6379".to_string(),
            ..Default::default()
        };
        let cache = RedisCache::new(&config);
        cache.connect().await.unwrap();

        cache.delete("test:exists_key").await.ok();
        assert!(!cache.exists("test:exists_key").await.unwrap());

        cache
            .set("test:exists_key", b"val".to_vec())
            .await
            .unwrap();
        assert!(cache.exists("test:exists_key").await.unwrap());

        cache.delete("test:exists_key").await.unwrap();
        cache.close().await;
    }

    #[tokio::test]
    #[ignore = "requires a running Redis instance at localhost:6379"]
    async fn test_redis_cache_set_with_ttl() {
        let config = RedisCacheConfig {
            enabled: true,
            url: "redis://127.0.0.1:6379".to_string(),
            ..Default::default()
        };
        let cache = RedisCache::new(&config);
        cache.connect().await.unwrap();

        cache
            .set_with_ttl("test:ttl_key", b"temp".to_vec(), Duration::from_secs(10))
            .await
            .unwrap();
        let val = cache.get("test:ttl_key").await.unwrap();
        assert_eq!(val, Some(b"temp".to_vec()));

        cache.delete("test:ttl_key").await.unwrap();
        cache.close().await;
    }
}
