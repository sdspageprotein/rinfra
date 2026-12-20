#[cfg(feature = "postgres")]
mod executor;
#[cfg(feature = "repository")]
mod generic_repo;
#[cfg(feature = "postgres")]
mod numeric;
#[cfg(feature = "mysql")]
pub mod mysql;
#[cfg(feature = "sqlite")]
pub mod sqlite;
#[cfg(feature = "postgres")]
mod transaction;

#[cfg(feature = "postgres")]
use std::path::Path;
use std::sync::Arc;

#[cfg(feature = "postgres")]
use async_trait::async_trait;
#[cfg(feature = "postgres")]
use rinfra_core::config::PostgresConfig;
use rinfra_core::error::AppError;
#[cfg(feature = "postgres")]
use rinfra_core::error::ErrorCode;
use rinfra_core::plugin::PluginContext;
use rinfra_core::store::DbConnection;
#[cfg(feature = "postgres")]
use rinfra_core::store::{DbExecutor, Store, Transaction};
#[cfg(feature = "postgres")]
use sqlx::migrate::Migrator;
#[cfg(feature = "postgres")]
use sqlx::postgres::PgPoolOptions;
#[cfg(feature = "postgres")]
use sqlx::PgPool;
#[cfg(feature = "postgres")]
use tokio::sync::RwLock;
#[cfg(feature = "postgres")]
use tracing::{info, warn};

#[cfg(feature = "postgres")]
pub use executor::PgExecutor;
#[cfg(feature = "repository")]
pub use generic_repo::GenericRepository;
#[cfg(feature = "postgres")]
pub use transaction::PgTransaction;

#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum PoolSource {
    Config,
    Shared,
    Transferred,
}

/// Publish an already connected store, including its health probe and
/// shutdown hook. Custom plugins can call this once per data source. The
/// concrete handle is also available via `get_named::<Arc<T>>(name)`.
pub fn register_store<T: DbConnection>(
    ctx: &mut PluginContext,
    name: &str,
    store: Arc<T>,
) -> Result<(), AppError> {
    let cleanup = store.clone();
    ctx.add_shutdown_hook(move || async move { cleanup.disconnect().await });
    ctx.register_typed_db(name, store.clone())?;
    ctx.add_health_checker(Arc::new(crate::health::StoreHealthChecker::new(
        format!("store.{name}"),
        store,
    )));
    Ok(())
}

#[cfg(feature = "postgres")]
pub struct PostgresStore {
    config: PostgresConfig,
    pool: RwLock<Option<PgPool>>,
    source: PoolSource,
}

#[cfg(feature = "postgres")]
impl PostgresStore {
    /// Reuse a host pool without migrations, reconnecting or closing it on shutdown.
    pub fn from_pool(pool: PgPool) -> Self {
        Self {
            config: PostgresConfig {
                enabled: true,
                ..Default::default()
            },
            pool: RwLock::new(Some(pool)),
            source: PoolSource::Shared,
        }
    }

    /// Transfer shutdown responsibility for this pool to the adapter.
    pub fn from_owned_pool(pool: PgPool) -> Self {
        Self {
            source: PoolSource::Transferred,
            ..Self::from_pool(pool)
        }
    }

    pub fn new(config: PostgresConfig) -> Self {
        Self {
            config,
            pool: RwLock::new(None),
            source: PoolSource::Config,
        }
    }

    /// Get a reference to the underlying connection pool.
    /// Returns an error if not connected.
    pub async fn pool(&self) -> Result<PgPool, AppError> {
        let guard = self.pool.read().await;
        guard.clone().ok_or_else(|| {
            AppError::new(
                ErrorCode::StoreConnectionFailed,
                "postgres store not connected",
            )
        })
    }
}

#[cfg(feature = "postgres")]
#[async_trait]
impl Store for PostgresStore {
    async fn connect(&self) -> Result<(), AppError> {
        if self.source != PoolSource::Config {
            return self.pool().await.map(|_| ());
        }
        if !self.config.enabled {
            info!("postgres store disabled, skipping connect");
            return Ok(());
        }
        info!(
            max_connections = self.config.max_connections,
            "postgres store connecting"
        );
        let pg_pool = PgPoolOptions::new()
            .max_connections(self.config.max_connections)
            .idle_timeout(std::time::Duration::from_secs(self.config.idle_timeout_secs))
            .connect(&self.config.url)
            .await
            .map_err(|e| {
                AppError::new(
                    ErrorCode::StoreConnectionFailed,
                    format!("postgres connect failed: {e}"),
                )
            })?;
        if let Some(ref migrations_path) = self.config.migrations_path {
            let migrator =
                Migrator::new(Path::new(migrations_path))
                    .await
                    .map_err(|e| {
                        AppError::new(
                            ErrorCode::Internal,
                            format!("failed to load migrations from '{migrations_path}': {e}"),
                        )
                    })?;
            migrator.run(&pg_pool).await.map_err(|e| {
                AppError::new(
                    ErrorCode::Internal,
                    format!("migration failed: {e}"),
                )
            })?;
            info!(path = %migrations_path, "database migrations applied");
        }

        *self.pool.write().await = Some(pg_pool);
        info!("postgres store connected");
        Ok(())
    }

    async fn disconnect(&self) -> Result<(), AppError> {
        if let Some(pool) = self.pool.write().await.take() {
            if self.source != PoolSource::Shared {
                pool.close().await;
            }
            info!("postgres store disconnected");
        }
        Ok(())
    }

    async fn health_check(&self) -> Result<bool, AppError> {
        let Some(pool) = self.pool.read().await.clone() else {
            if !self.config.enabled {
                return Ok(true);
            }
            return Ok(false);
        };
        let labels = [("backend", "postgres")];
        metrics::gauge!("db_pool_size", &labels).set(pool.size() as f64);
        metrics::gauge!("db_pool_idle", &labels).set(pool.num_idle() as f64);
        match sqlx::query("SELECT 1").execute(&pool).await {
            Ok(_) => Ok(true),
            Err(e) => {
                warn!(error = %e, "postgres health check failed");
                Ok(false)
            }
        }
    }
}

#[cfg(feature = "postgres")]
impl PostgresStore {
    /// Pool statistics (active, idle, total size).
    pub async fn pool_stats(&self) -> Option<(u32, u32, u32)> {
        let guard = self.pool.read().await;
        guard.as_ref().map(|p| (p.size(), p.num_idle() as u32, p.size()))
    }
}

#[cfg(feature = "postgres")]
#[async_trait]
impl DbConnection for PostgresStore {
    async fn executor(&self) -> Result<Box<dyn DbExecutor>, AppError> {
        let pool = self.pool().await?;
        let threshold_ms = self.config.slow_query_threshold_ms;
        Ok(Box::new(PgExecutor::new(pool).with_slow_threshold_ms(threshold_ms)))
    }

    async fn begin(&self) -> Result<Box<dyn Transaction>, AppError> {
        let pool = self.pool().await?;
        let tx = pool.begin().await.map_err(|e| {
            AppError::new(
                ErrorCode::StoreQueryFailed,
                format!("failed to begin transaction: {e}"),
            )
        })?;
        Ok(Box::new(PgTransaction::new(tx)))
    }
}

#[cfg(feature = "postgres")]
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_postgres_store_disabled() {
        let config = PostgresConfig::default();
        let store = PostgresStore::new(config);
        store.connect().await.unwrap();
        assert!(store.health_check().await.unwrap());
        store.disconnect().await.unwrap();
    }

    #[test]
    fn postgres_cache_separates_parameter_types_without_embedding_values() {
        use rinfra_core::store::DbValue::{Float, Int, Text};
        let sql = "SELECT $1, $2";
        let key = |params: &[rinfra_core::store::DbValue]| {
            super::executor::pg_statement(sql, params)
                .unwrap()
                .0
                .into_owned()
        };
        assert_ne!(key(&[Int(1), Float(2.0)]), key(&[Float(1.0), Int(2)]));
        assert_eq!(key(&[Int(1), Float(2.0)]), key(&[Int(3), Float(4.0)]));
        let bound = key(&[Int(1), Text("private-value".into())]);
        assert!(!bound.contains("private-value"));
        assert!(bound.ends_with(sql));
    }

    #[tokio::test]
    async fn test_postgres_store_not_connected_health_false() {
        let config = PostgresConfig {
            enabled: true,
            url: "postgres://localhost:5432/test".to_string(),
            max_connections: 5,
            idle_timeout_secs: 60,
            migrations_path: None,
            slow_query_threshold_ms: 200,
            ..Default::default()
        };
        let store = PostgresStore::new(config);
        assert!(!store.health_check().await.unwrap());
    }

    #[tokio::test]
    async fn test_postgres_disconnect_when_not_connected() {
        let config = PostgresConfig::default();
        let store = PostgresStore::new(config);
        assert!(store.disconnect().await.is_ok());
    }

    #[tokio::test]
    async fn test_pool_not_connected_returns_error() {
        let config = PostgresConfig::default();
        let store = PostgresStore::new(config);
        // disabled store won't connect, pool() should error
        store.connect().await.unwrap();
        let result = store.pool().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres instance at localhost:5432"]
    async fn test_postgres_store_connect_and_health() {
        let config = PostgresConfig {
            enabled: true,
            url: "postgres://rinfra:rinfra@localhost:5432/rinfra".to_string(),
            max_connections: 2,
            idle_timeout_secs: 60,
            migrations_path: None,
            slow_query_threshold_ms: 200,
            ..Default::default()
        };
        let store = PostgresStore::new(config);
        store.connect().await.unwrap();
        assert!(store.health_check().await.unwrap());
        store.disconnect().await.unwrap();
        assert!(!store.health_check().await.unwrap());
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres instance at localhost:5432"]
    async fn test_postgres_returning_decodes_before_commit() {
        use rinfra_core::store::DbValue;
        let store = PostgresStore::new(PostgresConfig {
            enabled: true,
            url: "postgres://rinfra:rinfra@localhost:5432/rinfra".into(),
            max_connections: 1,
            ..Default::default()
        });
        store.connect().await.unwrap();
        let db = store.executor().await.unwrap();
        db.execute("CREATE TEMP TABLE balances (amount numeric(40,8))", &[])
            .await
            .unwrap();
        db.execute("INSERT INTO balances VALUES (0)", &[])
            .await
            .unwrap();
        let sql = "UPDATE balances SET amount = amount + $1 ReTuRnInG amount";
        let row = db
            .query_one(sql, &[DbValue::Int(10)])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<String>("amount").unwrap(), "10.00000000");
        let unsupported = "UPDATE balances SET amount = amount + 10 RETURNING '{}'::jsonb";
        let cte = "WITH changed AS (UPDATE balances SET amount = amount + 10 RETURNING amount)
                   SELECT '{}'::jsonb AS unsupported FROM changed";
        // PostgreSQL also allows a side-effect-only CTE. The result comes
        // from the outer SELECT, which doesn't need a RETURNING clause.
        let receipt = "WITH applied AS (UPDATE balances SET amount = amount + 10)
                       SELECT jsonb_build_object('id', 1) AS receipt";
        for result in [
            db.query_one(receipt, &[]).await.map(|_| ()),
            db.query(receipt, &[]).await.map(|_| ()),
            db.query_one(cte, &[]).await.map(|_| ()),
            db.query_one(unsupported, &[]).await.map(|_| ()),
            db.query(unsupported, &[]).await.map(|_| ()),
            store.query_returning(unsupported, &[]).await.map(|_| ()),
        ] {
            assert_eq!(result.unwrap_err().code, ErrorCode::StoreDecodeFailed);
        }
        let amount: String = sqlx::query_scalar("SELECT amount::text FROM balances")
            .fetch_one(&store.pool().await.unwrap())
            .await
            .unwrap();
        assert_eq!(amount, "10.00000000");
        let receipt = db
            .query_one(
                "WITH applied AS (UPDATE balances SET amount = amount + 1)
             SELECT jsonb_build_object('id', 1)::text AS receipt",
                &[],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.get::<String>("receipt").unwrap(), r#"{"id": 1}"#);
        let committed = db
            .query_one("SELECT amount FROM balances", &[])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(committed.get::<String>("amount").unwrap(), "11.00000000");
        let row = db
            .query_one(
                "SELECT -123456789012345678901234567890.1234567800::numeric AS exact, \
             NULL::numeric AS missing, 0.00000000000000000001::numeric AS small",
                &[],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.get::<String>("exact").unwrap(),
            "-123456789012345678901234567890.1234567800"
        );
        assert_eq!(row.get::<Option<String>>("missing").unwrap(), None);
        assert_eq!(
            row.get::<String>("small").unwrap(),
            "0.00000000000000000001"
        );
        assert_eq!(
            db.query("SELECT 1/0", &[]).await.err().unwrap().code,
            ErrorCode::StoreQueryFailed
        );
        store.disconnect().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres instance at localhost:5432"]
    async fn test_postgres_dynamic_parameter_types_on_one_connection() {
        use rinfra_core::store::DbValue::{Float, Int, Null};

        let store = PostgresStore::new(PostgresConfig {
            enabled: true,
            url: "postgres://rinfra:rinfra@localhost:5432/rinfra".into(),
            max_connections: 1,
            ..Default::default()
        });
        store.connect().await.unwrap();
        let db = store.executor().await.unwrap();
        let pool = store.pool().await.unwrap();
        db.execute(
            "CREATE TEMP TABLE samples (id SERIAL, amount DOUBLE PRECISION, rate INTEGER)",
            &[],
        )
        .await
        .unwrap();
        let insert = "INSERT INTO samples(amount) VALUES ($1)";
        // A native query may have populated SQLx's cache on the same connection.
        sqlx::query(insert)
            .bind(1_i64)
            .execute(&pool)
            .await
            .unwrap();
        db.execute(insert, &[Int(5)]).await.unwrap();
        db.execute(insert, &[Float(5.25)]).await.unwrap();
        db.execute("INSERT INTO samples(rate) VALUES ($1)", &[Null])
            .await
            .unwrap();
        let tx = store.begin().await.unwrap();
        tx.execute(insert, &[Float(9.875)]).await.unwrap();
        tx.execute(insert, &[Int(10)]).await.unwrap();
        let query = "SELECT $1::float8 AS n";
        let row = tx.query_one(query, &[Int(8)]).await.unwrap().unwrap();
        assert_eq!(row.get::<f64>("n").unwrap(), 8.0);
        tx.commit().await.unwrap();
        let rows = db.query(query, &[Float(1.5)]).await.unwrap();
        assert_eq!(rows[0].get::<f64>("n").unwrap(), 1.5);
        let values: Vec<Option<f64>> = sqlx::query_scalar("SELECT amount FROM samples ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(
            values,
            [
                Some(1.0),
                Some(5.0),
                Some(5.25),
                None,
                Some(9.875),
                Some(10.0)
            ]
        );
        store.disconnect().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires a running Postgres instance at localhost:5432"]
    async fn test_postgres_integer_width_mapping() {
        let config = PostgresConfig {
            enabled: true,
            url: "postgres://rinfra:rinfra@localhost:5432/rinfra".to_string(),
            max_connections: 2,
            idle_timeout_secs: 60,
            migrations_path: None,
            slow_query_threshold_ms: 200,
            ..Default::default()
        };
        let store = PostgresStore::new(config);
        store.connect().await.unwrap();

        let executor = store.executor().await.unwrap();
        let rows = executor
            .query(
                "SELECT 10000::INT2 AS int2_value, 10000::INT4 AS int4_value, \
                        10000::INT8 AS int8_value, NULL::INT4 AS null_value",
                &[],
            )
            .await
            .unwrap();
        let row = rows.first().unwrap();
        assert_eq!(row.get::<i64>("int2_value").unwrap(), 10_000);
        assert_eq!(row.get::<i64>("int4_value").unwrap(), 10_000);
        assert_eq!(row.get::<i64>("int8_value").unwrap(), 10_000);
        assert_eq!(row.get::<Option<i64>>("null_value").unwrap(), None);

        let tx = store.begin().await.unwrap();
        let rows = tx
            .query("SELECT 10000::INT4 AS int4_value", &[])
            .await
            .unwrap();
        assert_eq!(rows[0].get::<i64>("int4_value").unwrap(), 10_000);
        tx.rollback().await.unwrap();

        store.disconnect().await.unwrap();
    }
}
