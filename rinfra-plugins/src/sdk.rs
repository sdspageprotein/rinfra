//! The SDK versions used by enabled plugins. Access shared clients through
//! their concrete adapters in AppState. Extra driver features can be enabled
//! by depending on the same compatible SDK version in the application.

#[cfg(feature = "nats")]
pub use async_nats;
#[cfg(feature = "memory-cache")]
pub use moka;
#[cfg(any(feature = "redis", feature = "redis-streams"))]
pub use redis;
#[cfg(feature = "http-client")]
pub use reqwest;
#[cfg(feature = "postgres")]
/// Use the pool created by the PostgreSQL plugin for a driver-specific query.
///
/// ```no_run
/// use rinfra_plugins::{PostgresStore, sdk::sqlx};
/// use std::sync::Arc;
///
/// async fn read(state: &rinfra_core::AppState) -> Result<i32, Box<dyn std::error::Error>> {
///     let store = state.get_named::<Arc<PostgresStore>>("postgres")
///         .ok_or("missing postgres")?;
///     let pool = store.pool().await?;
///     let rate = sqlx::query_scalar::<_, i32>("SELECT 10000::integer")
///         .fetch_one(&pool).await?;
///     Ok(rate)
/// }
/// ```
pub use sqlx;
#[cfg(all(not(feature = "postgres"), any(feature = "mysql", feature = "sqlite")))]
pub use sqlx;
#[cfg(feature = "grpc")]
pub use tonic;
