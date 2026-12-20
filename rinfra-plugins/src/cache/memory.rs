use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rinfra_core::cache::Cache;
use rinfra_core::config::MemoryCacheConfig;
use rinfra_core::error::AppError;

#[derive(Clone)]
pub struct MemoryEntry {
    value: Vec<u8>,
    expires: Instant,
}

impl MemoryEntry {
    pub fn new(value: Vec<u8>, ttl: Duration) -> Result<Self, AppError> {
        let expires = Instant::now().checked_add(ttl).ok_or_else(|| {
            AppError::new(
                rinfra_core::error::ErrorCode::CacheSetFailed,
                "TTL too large",
            )
        })?;
        Ok(Self { value, expires })
    }

    pub fn value(&self) -> &[u8] {
        &self.value
    }

    pub fn expires_at(&self) -> Instant {
        self.expires
    }
}

struct MemoryExpiry;

impl moka::Expiry<String, MemoryEntry> for MemoryExpiry {
    fn expire_after_create(
        &self,
        _: &String,
        entry: &MemoryEntry,
        now: Instant,
    ) -> Option<Duration> {
        Some(entry.expires.saturating_duration_since(now))
    }

    fn expire_after_update(
        &self,
        key: &String,
        entry: &MemoryEntry,
        now: Instant,
        _: Option<Duration>,
    ) -> Option<Duration> {
        self.expire_after_create(key, entry, now)
    }
}

pub struct MemoryCache {
    inner: Arc<moka::future::Cache<String, MemoryEntry>>,
    default_ttl: Duration,
}

impl MemoryCache {
    /// Access the same Moka cache, including per-entry expiration.
    pub fn inner(&self) -> &moka::future::Cache<String, MemoryEntry> {
        &self.inner
    }

    pub fn new(config: &MemoryCacheConfig) -> Self {
        let cache = moka::future::Cache::builder()
            .max_capacity(config.max_capacity)
            .expire_after(MemoryExpiry)
            .build();
        Self {
            inner: Arc::new(cache),
            default_ttl: Duration::from_secs(config.ttl_secs),
        }
    }
}

#[async_trait]
impl Cache for MemoryCache {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, AppError> {
        Ok(self.get_with_ttl(key).await?.map(|(value, _)| value))
    }

    async fn clear(&self) -> Result<(), AppError> {
        self.inner.invalidate_all();
        Ok(())
    }

    async fn get_with_ttl(
        &self,
        key: &str,
    ) -> Result<Option<(Vec<u8>, Option<Duration>)>, AppError> {
        let result = self.inner.get(key).await.and_then(|entry| {
            let remaining = entry.expires.checked_duration_since(Instant::now())?;
            Some((entry.value, Some(remaining)))
        });
        let labels = [("backend", "memory")];
        if result.is_some() {
            metrics::counter!("cache_hits_total", &labels).increment(1);
        } else {
            metrics::counter!("cache_misses_total", &labels).increment(1);
        }
        Ok(result)
    }

    async fn set(&self, key: &str, value: Vec<u8>) -> Result<(), AppError> {
        self.set_with_ttl(key, value, self.default_ttl).await
    }

    async fn set_with_ttl(&self, key: &str, value: Vec<u8>, ttl: Duration) -> Result<(), AppError> {
        if ttl.is_zero() {
            return self.delete(key).await;
        }
        self.inner
            .insert(key.to_owned(), MemoryEntry::new(value, ttl)?)
            .await;
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), AppError> {
        self.inner.invalidate(key).await;
        Ok(())
    }

    async fn exists(&self, key: &str) -> Result<bool, AppError> {
        Ok(self.inner.get(key).await.is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> MemoryCacheConfig {
        MemoryCacheConfig {
            enabled: true,
            max_capacity: 100,
            ttl_secs: 60,
        }
    }

    #[tokio::test]
    async fn entry_ttl_overrides_default_on_update_and_clear_removes_all() {
        let cache = MemoryCache::new(&test_config());
        cache.set("a", vec![1]).await.unwrap();
        cache.set("b", vec![2]).await.unwrap();
        cache
            .set_with_ttl("a", vec![3], Duration::from_millis(10))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(cache.get("a").await.unwrap(), None);
        assert!(cache.exists("b").await.unwrap());
        cache.clear().await.unwrap();
        assert_eq!(cache.get("b").await.unwrap(), None);
    }

    #[tokio::test]
    async fn test_memory_cache_set_and_get() {
        let cache = MemoryCache::new(&test_config());
        cache.set("key1", b"value1".to_vec()).await.unwrap();
        let result = cache.get("key1").await.unwrap();
        assert_eq!(result, Some(b"value1".to_vec()));
    }

    #[tokio::test]
    async fn test_memory_cache_get_miss() {
        let cache = MemoryCache::new(&test_config());
        let result = cache.get("nonexistent").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_memory_cache_delete() {
        let cache = MemoryCache::new(&test_config());
        cache.set("key1", b"value1".to_vec()).await.unwrap();
        cache.delete("key1").await.unwrap();
        let result = cache.get("key1").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_memory_cache_exists() {
        let cache = MemoryCache::new(&test_config());
        assert!(!cache.exists("key1").await.unwrap());
        cache.set("key1", b"value1".to_vec()).await.unwrap();
        assert!(cache.exists("key1").await.unwrap());
    }

    #[tokio::test]
    async fn test_memory_cache_overwrite() {
        let cache = MemoryCache::new(&test_config());
        cache.set("key1", b"v1".to_vec()).await.unwrap();
        cache.set("key1", b"v2".to_vec()).await.unwrap();
        let result = cache.get("key1").await.unwrap();
        assert_eq!(result, Some(b"v2".to_vec()));
    }
}
