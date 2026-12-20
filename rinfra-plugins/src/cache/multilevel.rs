use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rinfra_core::cache::Cache;
use rinfra_core::error::AppError;
use tokio::sync::Mutex;

/// Multi-level cache: L1 (fast, in-memory) + L2 (shared, e.g. Redis).
/// On get: L1 hit → return; L1 miss → query L2 → backfill L1 on hit.
/// On set: write both L1 and L2.
/// On delete: remove from both L1 and L2.
pub struct MultilevelCache {
    l1: Arc<dyn Cache>,
    l2: Arc<dyn Cache>,
    l1_ttl: Option<Duration>,
    // Bounded stripes avoid an ever-growing map of keys. Collisions can
    // suppress a fill, but cannot allow an obsolete value back into L1.
    hasher: RandomState,
    versions: [Mutex<u64>; 64],
}

impl MultilevelCache {
    pub fn new(l1: Arc<dyn Cache>, l2: Arc<dyn Cache>) -> Self {
        Self {
            l1,
            l2,
            l1_ttl: None,
            hasher: RandomState::new(),
            versions: std::array::from_fn(|_| Mutex::new(0)),
        }
    }

    pub fn with_l1_ttl(mut self, ttl: Duration) -> Self {
        self.l1_ttl = Some(ttl);
        self
    }

    fn version(&self, key: &str) -> &Mutex<u64> {
        &self.versions[self.hasher.hash_one(key) as usize % self.versions.len()]
    }

    async fn fill(&self, key: &str, value: Vec<u8>, ttl: Option<Duration>) -> Result<(), AppError> {
        match (ttl, self.l1_ttl) {
            (Some(remaining), cap) => {
                self.l1
                    .set_with_ttl(key, value, remaining.min(cap.unwrap_or(remaining)))
                    .await
            }
            (None, Some(cap)) => self.l1.set_with_ttl(key, value, cap).await,
            (None, None) => self.l1.set(key, value).await,
        }
    }
}

#[async_trait]
impl Cache for MultilevelCache {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, AppError> {
        if let Some(val) = self.l1.get(key).await? {
            return Ok(Some(val));
        }
        let version = self.version(key);
        let observed = *version.lock().await;
        let start = std::time::Instant::now();
        if let Some((val, ttl)) = self.l2.get_with_ttl(key).await? {
            // Don't block invalidations on an L2 read. Check the version and
            // finish the L1 write under the same guard as set/delete.
            let current = version.lock().await;
            let ttl = ttl.map(|t| t.saturating_sub(start.elapsed()));
            if *current == observed && ttl != Some(Duration::ZERO) {
                self.fill(key, val.clone(), ttl).await?;
            }
            return Ok(Some(val));
        }
        Ok(None)
    }

    async fn set(&self, key: &str, value: Vec<u8>) -> Result<(), AppError> {
        let mut version = self.version(key).lock().await;
        *version = version.wrapping_add(1);
        self.l2.set(key, value.clone()).await?;
        self.fill(key, value, None).await?;
        Ok(())
    }

    async fn set_with_ttl(&self, key: &str, value: Vec<u8>, ttl: Duration) -> Result<(), AppError> {
        let mut version = self.version(key).lock().await;
        *version = version.wrapping_add(1);
        let start = std::time::Instant::now();
        self.l2.set_with_ttl(key, value.clone(), ttl).await?;
        self.fill(key, value, Some(ttl.saturating_sub(start.elapsed())))
            .await?;
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), AppError> {
        let mut version = self.version(key).lock().await;
        *version = version.wrapping_add(1);
        self.l2.delete(key).await?;
        self.l1.delete(key).await?;
        Ok(())
    }

    async fn clear(&self) -> Result<(), AppError> {
        // Lock in a fixed order. No single-key operation locks two stripes.
        let mut guards = Vec::with_capacity(self.versions.len());
        for version in &self.versions {
            let mut guard = version.lock().await;
            *guard = guard.wrapping_add(1);
            guards.push(guard);
        }
        self.l2.clear().await?;
        self.l1.clear().await
    }

    async fn exists(&self, key: &str) -> Result<bool, AppError> {
        if self.l1.exists(key).await? {
            return Ok(true);
        }
        self.l2.exists(key).await
    }
}

#[cfg(all(test, feature = "memory-cache"))]
mod tests {
    use super::*;
    use rinfra_core::config::MemoryCacheConfig;

    use crate::cache::MemoryCache;

    fn make_l1() -> Arc<dyn Cache> {
        let config = MemoryCacheConfig {
            enabled: true,
            max_capacity: 100,
            ttl_secs: 60,
        };
        Arc::new(MemoryCache::new(&config))
    }

    // Use a second MemoryCache as a stand-in for L2 (since RedisCache is a stub)
    fn make_l2() -> Arc<dyn Cache> {
        let config = MemoryCacheConfig {
            enabled: true,
            max_capacity: 1000,
            ttl_secs: 300,
        };
        Arc::new(MemoryCache::new(&config))
    }

    #[tokio::test]
    async fn test_set_writes_both_levels() {
        let l1 = make_l1();
        let l2 = make_l2();
        let ml = MultilevelCache::new(l1.clone(), l2.clone());
        ml.set("k", b"v".to_vec()).await.unwrap();
        assert_eq!(l1.get("k").await.unwrap(), Some(b"v".to_vec()));
        assert_eq!(l2.get("k").await.unwrap(), Some(b"v".to_vec()));
    }

    #[tokio::test]
    async fn test_get_l1_hit() {
        let l1 = make_l1();
        let l2 = make_l2();
        l1.set("k", b"v1".to_vec()).await.unwrap();
        let ml = MultilevelCache::new(l1, l2);
        let val = ml.get("k").await.unwrap();
        assert_eq!(val, Some(b"v1".to_vec()));
    }

    #[tokio::test]
    async fn test_get_l1_miss_l2_hit_backfills_l1() {
        let l1 = make_l1();
        let l2 = make_l2();
        l2.set("k", b"v2".to_vec()).await.unwrap();
        let ml = MultilevelCache::new(l1.clone(), l2);
        let val = ml.get("k").await.unwrap();
        assert_eq!(val, Some(b"v2".to_vec()));
        // L1 should now have it
        assert_eq!(l1.get("k").await.unwrap(), Some(b"v2".to_vec()));
    }

    #[tokio::test]
    async fn backfill_preserves_short_expiry_and_clear_reaches_both_levels() {
        let l1 = make_l1();
        let l2 = make_l2();
        let cache = MultilevelCache::new(l1.clone(), l2.clone());
        l2.set_with_ttl("short", vec![1], Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(cache.get("short").await.unwrap(), Some(vec![1]));
        let (_, remaining) = l1.get_with_ttl("short").await.unwrap().unwrap();
        assert!(remaining.unwrap() <= Duration::from_secs(5));
        cache.clear().await.unwrap();
        assert!(!l1.exists("short").await.unwrap());
        assert!(!l2.exists("short").await.unwrap());
    }

    struct PausedRead {
        cache: Arc<dyn Cache>,
        read: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    #[async_trait]
    impl Cache for PausedRead {
        async fn get_with_ttl(
            &self,
            key: &str,
        ) -> Result<Option<(Vec<u8>, Option<Duration>)>, AppError> {
            let snapshot = self.cache.get_with_ttl(key).await?;
            self.read.notify_one();
            self.resume.notified().await;
            Ok(snapshot)
        }
        async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, AppError> {
            self.cache.get(key).await
        }
        async fn set(&self, key: &str, value: Vec<u8>) -> Result<(), AppError> {
            self.cache.set(key, value).await
        }
        async fn set_with_ttl(
            &self,
            key: &str,
            value: Vec<u8>,
            ttl: Duration,
        ) -> Result<(), AppError> {
            self.cache.set_with_ttl(key, value, ttl).await
        }
        async fn delete(&self, key: &str) -> Result<(), AppError> {
            self.cache.delete(key).await
        }
        async fn clear(&self) -> Result<(), AppError> {
            self.cache.clear().await
        }
        async fn exists(&self, key: &str) -> Result<bool, AppError> {
            self.cache.exists(key).await
        }
    }

    #[tokio::test]
    async fn delayed_read_cannot_undo_invalidation_or_overwrite_new_data() {
        let l1 = make_l1();
        let l2 = Arc::new(PausedRead {
            cache: make_l2(),
            read: Default::default(),
            resume: Default::default(),
        });
        let cache = MultilevelCache::new(l1.clone(), l2.clone());
        for operation in ["delete", "clear", "set", "set_with_ttl"] {
            l1.delete("key").await.unwrap();
            l2.set("key", vec![1]).await.unwrap();
            let write = async {
                l2.read.notified().await;
                match operation {
                    "delete" => cache.delete("key").await.unwrap(),
                    "clear" => cache.clear().await.unwrap(),
                    "set" => cache.set("key", vec![2]).await.unwrap(),
                    _ => cache
                        .set_with_ttl("key", vec![2], Duration::from_secs(60))
                        .await
                        .unwrap(),
                }
                l2.resume.notify_one();
            };
            tokio::time::timeout(Duration::from_secs(2), async {
                let (read, ()) = tokio::join!(cache.get("key"), write);
                assert_eq!(read.unwrap(), Some(vec![1]));
            })
            .await
            .unwrap();
            assert_eq!(l1.get("key").await.unwrap(), l2.get("key").await.unwrap());
        }
    }

    #[tokio::test]
    async fn test_get_miss_both() {
        let ml = MultilevelCache::new(make_l1(), make_l2());
        let val = ml.get("nope").await.unwrap();
        assert!(val.is_none());
    }

    #[tokio::test]
    async fn test_delete_from_both() {
        let l1 = make_l1();
        let l2 = make_l2();
        let ml = MultilevelCache::new(l1.clone(), l2.clone());
        ml.set("k", b"v".to_vec()).await.unwrap();
        ml.delete("k").await.unwrap();
        assert!(l1.get("k").await.unwrap().is_none());
        assert!(l2.get("k").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_exists() {
        let l1 = make_l1();
        let l2 = make_l2();
        l2.set("k", b"v".to_vec()).await.unwrap();
        let ml = MultilevelCache::new(l1, l2);
        assert!(ml.exists("k").await.unwrap());
        assert!(!ml.exists("nope").await.unwrap());
    }
}
