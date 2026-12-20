use async_trait::async_trait;
use redis::AsyncCommands;
use rinfra_core::config::{RedisRateLimitAlgorithm, RedisRateLimitConfig};
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::ratelimit::{RateLimitResult, RateLimiter};
use tokio::sync::RwLock;
use tracing::info;

/// Distributed rate limiter backed by Redis.
/// Fixed windows keep the legacy key format. Token buckets use Redis time.
pub struct RedisRateLimiter {
    config: RedisRateLimitConfig,
    conn: RwLock<Option<redis::aio::ConnectionManager>>,
}

impl RedisRateLimiter {
    pub fn new(config: &RedisRateLimitConfig) -> Self {
        Self {
            config: config.clone(),
            conn: RwLock::new(None),
        }
    }

    /// Share a host connection manager. Dropping this adapter only releases its clone.
    pub fn from_connection(conn: redis::aio::ConnectionManager) -> Self {
        Self {
            config: RedisRateLimitConfig {
                enabled: true,
                ..Default::default()
            },
            conn: RwLock::new(Some(conn)),
        }
    }

    pub fn from_connection_with_config(
        conn: redis::aio::ConnectionManager,
        config: &RedisRateLimitConfig,
    ) -> Result<Self, AppError> {
        if config.requests_per_second == 0
            || config.window_secs == 0
            || (config.algorithm == RedisRateLimitAlgorithm::TokenBucket && config.burst_size == 0)
        {
            return Err(AppError::new(
                ErrorCode::InvalidArgument,
                "invalid Redis limiter settings",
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
            info!("redis rate limiter disabled, skipping connect");
            return Ok(());
        }
        let client = redis::Client::open(self.config.url.as_str()).map_err(|e| {
            AppError::new(
                ErrorCode::CacheConnectionFailed,
                format!("invalid redis url: {e}"),
            )
        })?;
        let mgr = redis::aio::ConnectionManager::new(client)
            .await
            .map_err(|e| {
                AppError::new(
                    ErrorCode::CacheConnectionFailed,
                    format!("redis connect failed: {e}"),
                )
            })?;
        *self.conn.write().await = Some(mgr);
        info!("redis rate limiter connected");
        Ok(())
    }

    pub async fn close(&self) {
        *self.conn.write().await = None;
        info!("redis rate limiter connection closed");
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

    fn rate_key(&self, key: &str) -> String {
        match self.config.algorithm {
            RedisRateLimitAlgorithm::FixedWindow => {
                let seconds = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let window = seconds / self.config.window_secs.max(1);
                format!("rinfra:rl:{key}:{window}")
            }
            RedisRateLimitAlgorithm::TokenBucket => format!("rinfra:rl:bucket:{key}"),
        }
    }
}

#[async_trait]
impl RateLimiter for RedisRateLimiter {
    async fn check(&self, key: &str) -> Result<RateLimitResult, AppError> {
        if !self.config.enabled {
            return Err(AppError::new(
                ErrorCode::RateLimitExceeded,
                "redis rate limiter not enabled",
            ));
        }

        let mut conn = self.connection().await?;
        let rk = self.rate_key(key);
        let rps = self.config.requests_per_second;
        let burst = self.config.burst_size;
        let window = self.config.window_secs;
        if self.config.algorithm == RedisRateLimitAlgorithm::FixedWindow {
            let limit = rps.checked_mul(window).filter(|n| *n > 0).ok_or_else(|| {
                AppError::new(
                    ErrorCode::InvalidArgument,
                    "invalid fixed-window rate limit",
                )
            })?;
            // Each window has its own key. Renewing the cleanup TTL cannot
            // change the window boundary. MULTI/EXEC also covers first use.
            let (count,): (u64,) = redis::pipe()
                .atomic()
                .cmd("INCR")
                .arg(&rk)
                .cmd("EXPIRE")
                .arg(&rk)
                .arg(window.saturating_add(1))
                .ignore()
                .query_async(&mut conn)
                .await
                .map_err(|e| {
                    AppError::new(ErrorCode::Internal, format!("Redis rate check failed: {e}"))
                })?;
            return Ok(RateLimitResult {
                allowed: count <= limit,
                remaining: limit.saturating_sub(count),
                retry_after_ms: (count > limit).then_some(window.saturating_mul(1000)),
            });
        }
        if rps == 0 || burst == 0 {
            return Err(AppError::new(
                ErrorCode::InvalidArgument,
                "invalid Redis rate limit",
            ));
        }
        // Keep the bucket until it has fully refilled. Expiring earlier
        // would let an idle key consume a second burst before it is due.
        let ttl = self.config.window_secs.max(burst.div_ceil(rps)).max(1);
        let (allowed, remaining, retry_ms): (bool, u64, u64) = redis::Script::new(
            r#"
            local clock = redis.call('TIME')
            local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
            local state = redis.call('HMGET', KEYS[1], 'tokens', 'last')
            local rate, capacity = tonumber(ARGV[1]), tonumber(ARGV[2])
            local last = tonumber(state[2]) or now
            local tokens = math.min(capacity, (tonumber(state[1]) or capacity)
                + math.max(0, now - last) * rate / 1000)
            local allowed, retry = 0, 0
            if tokens >= 1 then
                tokens = tokens - 1
                allowed = 1
            else
                retry = math.ceil((1 - tokens) * 1000 / rate)
            end
            redis.call('HSET', KEYS[1], 'tokens', tokens, 'last', math.max(now, last))
            redis.call('EXPIRE', KEYS[1], ARGV[3])
            return {allowed, math.floor(tokens), retry}
            "#,
        )
        .key(rk)
        .arg(rps)
        .arg(burst)
        .arg(ttl)
        .invoke_async(&mut conn)
        .await
        .map_err(|e| AppError::new(ErrorCode::Internal, format!("Redis rate check failed: {e}")))?;
        Ok(RateLimitResult {
            allowed,
            remaining,
            retry_after_ms: (!allowed).then_some(retry_ms),
        })
    }

    async fn reset(&self, key: &str) -> Result<(), AppError> {
        if !self.config.enabled {
            return Err(AppError::new(
                ErrorCode::RateLimitExceeded,
                "redis rate limiter not enabled",
            ));
        }
        let mut conn = self.connection().await?;
        let rk = self.rate_key(key);
        conn.del(&rk)
            .await
            .map_err(|e| AppError::new(ErrorCode::Internal, format!("redis DEL failed: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn disabled_config() -> RedisRateLimitConfig {
        RedisRateLimitConfig::default()
    }

    fn enabled_config() -> RedisRateLimitConfig {
        RedisRateLimitConfig {
            enabled: true,
            url: "redis://127.0.0.1:6379".to_string(),
            requests_per_second: 100,
            burst_size: 200,
            window_secs: 1,
            ..Default::default()
        }
    }

    #[test]
    fn algorithms_have_separate_keys_and_fixed_windows_remain_the_default() {
        let mut config = enabled_config();
        let fixed = RedisRateLimiter::new(&config);
        assert!(fixed.rate_key("user").starts_with("rinfra:rl:user:"));
        config.algorithm = RedisRateLimitAlgorithm::TokenBucket;
        let bucket = RedisRateLimiter::new(&config);
        assert_eq!(bucket.rate_key("user"), "rinfra:rl:bucket:user");
    }

    #[tokio::test]
    async fn test_redis_limiter_disabled() {
        let limiter = RedisRateLimiter::new(&disabled_config());
        let result = limiter.check("key").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_redis_limiter_not_connected() {
        let limiter = RedisRateLimiter::new(&enabled_config());
        let result = limiter.check("key").await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().code, ErrorCode::CacheConnectionFailed);
    }

    #[tokio::test]
    async fn test_redis_limiter_reset_disabled() {
        let limiter = RedisRateLimiter::new(&disabled_config());
        let result = limiter.reset("key").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_redis_limiter_connect_disabled() {
        let limiter = RedisRateLimiter::new(&disabled_config());
        assert!(limiter.connect().await.is_ok());
    }

    #[tokio::test]
    #[ignore = "requires a running Redis instance at localhost:6379"]
    async fn test_redis_limiter_check_and_reset() {
        let limiter = RedisRateLimiter::new(&enabled_config());
        limiter.connect().await.unwrap();

        let result = limiter.check("test:rl:key1").await.unwrap();
        assert!(result.allowed);

        limiter.reset("test:rl:key1").await.unwrap();
        limiter.close().await;
    }
}
