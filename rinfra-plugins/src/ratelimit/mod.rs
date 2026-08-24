#[cfg(feature = "redis")]
mod redis_limiter;
#[cfg(feature = "redis")]
pub use redis_limiter::RedisRateLimiter;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rinfra_core::config::MemoryRateLimitConfig;
use rinfra_core::error::AppError;
use rinfra_core::ratelimit::{RateLimiter, RateLimitResult};
use tokio::sync::Mutex;
use tracing::warn;

struct TokenBucket {
    tokens: f64,
    last_refill: Instant,
    max_tokens: f64,
    refill_rate: f64,
}

impl TokenBucket {
    fn new(max_tokens: u64, refill_rate: u64) -> Self {
        Self {
            tokens: max_tokens as f64,
            last_refill: Instant::now(),
            max_tokens: max_tokens as f64,
            refill_rate: refill_rate as f64,
        }
    }

    fn try_consume(&mut self) -> RateLimitResult {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.refill_rate).min(self.max_tokens);
        self.last_refill = now;

        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            RateLimitResult {
                allowed: true,
                remaining: self.tokens as u64,
                retry_after_ms: None,
            }
        } else {
            let wait = (1.0 - self.tokens) / self.refill_rate;
            RateLimitResult {
                allowed: false,
                remaining: 0,
                retry_after_ms: Some((wait * 1000.0) as u64),
            }
        }
    }

    /// A bucket is evictable only when it has been idle long enough AND its
    /// tokens would have fully refilled by now. Dropping a bucket that is
    /// still throttled would hand the caller a fresh full bucket, turning
    /// eviction into a rate-limit bypass.
    ///
    /// The projected token count is used instead of the stored `tokens`
    /// field because `tokens` is only updated on access: a bucket throttled
    /// long ago still holds a low value even though it has since recovered.
    fn is_evictable(&self, now: Instant, idle_ttl: Duration) -> bool {
        let idle = now.saturating_duration_since(self.last_refill);
        if idle < idle_ttl {
            return false;
        }
        let projected = self.tokens + idle.as_secs_f64() * self.refill_rate;
        projected >= self.max_tokens
    }
}

/// Bucket map plus the timestamp of the last sweep, kept together so both are
/// covered by the same lock.
struct BucketTable {
    buckets: HashMap<String, TokenBucket>,
    last_sweep: Instant,
}

pub struct MemoryRateLimiter {
    table: Arc<Mutex<BucketTable>>,
    burst_size: u64,
    rps: u64,
    max_keys: usize,
    idle_ttl: Duration,
}

impl MemoryRateLimiter {
    pub fn new(config: &MemoryRateLimitConfig) -> Self {
        Self {
            table: Arc::new(Mutex::new(BucketTable {
                buckets: HashMap::new(),
                last_sweep: Instant::now(),
            })),
            burst_size: config.burst_size,
            rps: config.requests_per_second,
            // A zero bound would make every insert evict the entry it just
            // added; config validation rejects 0, this is belt and braces.
            max_keys: config.max_keys.max(1),
            idle_ttl: Duration::from_secs(config.idle_ttl_secs.max(1)),
        }
    }

    /// Reclaims idle buckets, then enforces `max_keys` by dropping the least
    /// recently used bucket. Sweeping is throttled to once per `idle_ttl / 2`
    /// so the common path does not scan the whole table; a table already at
    /// capacity is swept regardless, because that is the case where growth
    /// must be stopped.
    fn sweep_if_needed(&self, table: &mut BucketTable, now: Instant, key_is_new: bool) {
        let at_capacity = table.buckets.len() >= self.max_keys;
        let due = now.saturating_duration_since(table.last_sweep) >= self.idle_ttl / 2;
        let must_sweep = due || (at_capacity && key_is_new);
        if !must_sweep {
            return;
        }

        table
            .buckets
            .retain(|_, bucket| !bucket.is_evictable(now, self.idle_ttl));
        table.last_sweep = now;

        // Still full of live buckets: make room for the incoming key by
        // evicting the one untouched for longest.
        if key_is_new && table.buckets.len() >= self.max_keys {
            let victim = table
                .buckets
                .iter()
                .min_by_key(|(_, bucket)| bucket.last_refill)
                .map(|(k, _)| k.clone());
            if let Some(victim) = victim {
                let keys = table.buckets.len();
                table.buckets.remove(&victim);
                // The evicted key is deliberately not logged: it can be a
                // client IP, which is identifying information.
                warn!(
                    max_keys = self.max_keys,
                    keys, "rate limit bucket table at capacity, evicted least recently used bucket"
                );
            }
        }
    }

    #[cfg(test)]
    async fn key_count(&self) -> usize {
        self.table.lock().await.buckets.len()
    }

    #[cfg(test)]
    async fn contains_key(&self, key: &str) -> bool {
        self.table.lock().await.buckets.contains_key(key)
    }
}

#[async_trait]
impl RateLimiter for MemoryRateLimiter {
    async fn check(&self, key: &str) -> Result<RateLimitResult, AppError> {
        let mut table = self.table.lock().await;
        let now = Instant::now();
        let key_is_new = !table.buckets.contains_key(key);
        self.sweep_if_needed(&mut table, now, key_is_new);

        let bucket = table
            .buckets
            .entry(key.to_string())
            .or_insert_with(|| TokenBucket::new(self.burst_size, self.rps));
        Ok(bucket.try_consume())
    }

    async fn reset(&self, key: &str) -> Result<(), AppError> {
        let mut table = self.table.lock().await;
        table.buckets.remove(key);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> MemoryRateLimitConfig {
        MemoryRateLimitConfig {
            enabled: true,
            requests_per_second: 10,
            burst_size: 5,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_rate_limiter_allows_within_burst() {
        let limiter = MemoryRateLimiter::new(&test_config());
        for i in 0..5 {
            let result = limiter.check("client1").await.unwrap();
            assert!(result.allowed, "request {i} should be allowed");
        }
    }

    #[tokio::test]
    async fn test_rate_limiter_denies_over_burst() {
        let limiter = MemoryRateLimiter::new(&test_config());
        for _ in 0..5 {
            limiter.check("client1").await.unwrap();
        }
        let result = limiter.check("client1").await.unwrap();
        assert!(!result.allowed);
        assert!(result.retry_after_ms.is_some());
    }

    #[tokio::test]
    async fn test_rate_limiter_reset() {
        let limiter = MemoryRateLimiter::new(&test_config());
        for _ in 0..5 {
            limiter.check("client1").await.unwrap();
        }
        limiter.reset("client1").await.unwrap();
        let result = limiter.check("client1").await.unwrap();
        assert!(result.allowed);
    }

    #[tokio::test]
    async fn test_rate_limiter_independent_keys() {
        let limiter = MemoryRateLimiter::new(&test_config());
        for _ in 0..5 {
            limiter.check("client1").await.unwrap();
        }
        let result = limiter.check("client2").await.unwrap();
        assert!(result.allowed);
    }

    #[tokio::test]
    async fn test_rate_limiter_recovery_after_wait() {
        let config = MemoryRateLimitConfig {
            enabled: true,
            requests_per_second: 1000,
            burst_size: 1,
            ..Default::default()
        };
        let limiter = MemoryRateLimiter::new(&config);
        let r1 = limiter.check("k").await.unwrap();
        assert!(r1.allowed);
        let r2 = limiter.check("k").await.unwrap();
        assert!(!r2.allowed);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let r3 = limiter.check("k").await.unwrap();
        assert!(r3.allowed);
    }

    fn bucket(tokens: f64, max_tokens: f64, refill_rate: f64) -> TokenBucket {
        TokenBucket {
            tokens,
            last_refill: Instant::now(),
            max_tokens,
            refill_rate,
        }
    }

    const TTL: Duration = Duration::from_secs(300);

    #[test]
    fn test_is_evictable_idle_and_projected_full_returns_true() {
        let b = bucket(0.0, 5.0, 10.0);
        let now = b.last_refill + Duration::from_secs(301);
        assert!(b.is_evictable(now, TTL));
    }

    #[test]
    fn test_is_evictable_active_bucket_returns_false() {
        let b = bucket(4.0, 5.0, 10.0);
        let now = b.last_refill + Duration::from_secs(1);
        assert!(!b.is_evictable(now, TTL));
    }

    #[test]
    fn test_is_evictable_recently_throttled_within_ttl_returns_false() {
        // Just rate limited and still inside the idle window: dropping this
        // bucket would reset the caller's quota.
        let b = bucket(0.0, 5.0, 10.0);
        let now = b.last_refill + Duration::from_secs(10);
        assert!(!b.is_evictable(now, TTL));
    }

    #[test]
    fn test_is_evictable_idle_but_not_yet_refilled_returns_false() {
        // Idle past the TTL, but a huge burst with a slow refill means the
        // bucket has not recovered yet, so it must be kept.
        let b = bucket(0.0, 10_000.0, 1.0);
        let now = b.last_refill + Duration::from_secs(400);
        assert!(!b.is_evictable(now, TTL));
    }

    fn bounded_config(max_keys: usize) -> MemoryRateLimitConfig {
        MemoryRateLimitConfig {
            enabled: true,
            requests_per_second: 10,
            burst_size: 5,
            max_keys,
            idle_ttl_secs: 300,
        }
    }

    #[tokio::test]
    async fn test_check_at_max_keys_evicts_least_recently_used_bucket() {
        let limiter = MemoryRateLimiter::new(&bounded_config(3));
        for key in ["k1", "k2", "k3"] {
            limiter.check(key).await.unwrap();
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(limiter.key_count().await, 3);

        limiter.check("k4").await.unwrap();

        assert_eq!(
            limiter.key_count().await,
            3,
            "table must never exceed max_keys"
        );
        assert!(
            !limiter.contains_key("k1").await,
            "the bucket untouched for longest should be evicted"
        );
        for key in ["k2", "k3", "k4"] {
            assert!(limiter.contains_key(key).await, "{key} should be retained");
        }
    }

    #[tokio::test]
    async fn test_check_many_distinct_keys_keeps_table_within_max_keys() {
        let limiter = MemoryRateLimiter::new(&bounded_config(5));
        for i in 0..200 {
            limiter.check(&format!("client{i}")).await.unwrap();
        }
        assert!(
            limiter.key_count().await <= 5,
            "bucket table grew past max_keys: {}",
            limiter.key_count().await
        );
    }

    #[tokio::test]
    async fn test_check_under_capacity_keeps_all_keys() {
        let limiter = MemoryRateLimiter::new(&bounded_config(100));
        for i in 0..10 {
            limiter.check(&format!("client{i}")).await.unwrap();
        }
        assert_eq!(limiter.key_count().await, 10);
    }

    #[tokio::test]
    async fn test_check_after_eviction_still_enforces_limit_for_live_keys() {
        // Capacity pressure must not turn into a free pass: a key that keeps
        // being used is never the least recently used entry, so it survives
        // eviction and stays throttled.
        let config = MemoryRateLimitConfig {
            enabled: true,
            requests_per_second: 1,
            burst_size: 1,
            max_keys: 2,
            idle_ttl_secs: 300,
        };
        let limiter = MemoryRateLimiter::new(&config);
        assert!(limiter.check("hot").await.unwrap().allowed);
        for i in 0..20 {
            limiter.check(&format!("cold{i}")).await.unwrap();
            assert!(
                !limiter.check("hot").await.unwrap().allowed,
                "hot key must stay limited while cold keys are evicted"
            );
        }
        assert!(limiter.contains_key("hot").await);
    }
}
