#[cfg(feature = "repository")]
mod audit;
#[cfg(feature = "repository")]
mod mapping;
mod registry;
#[cfg(feature = "repository")]
mod spec;
mod value;

use async_trait::async_trait;

use crate::error::AppError;

#[cfg(feature = "repository")]
pub use audit::{Auditable, SoftDeletable, now_unix_secs};
#[cfg(feature = "repository")]
pub use mapping::{FromRow, ToRow};
pub use registry::StoreRegistry;
#[cfg(feature = "repository")]
pub use spec::{
    AndSpec, BetweenSpec, EqSpec, InSpec, LikeSpec, OrSpec, Specification, is_column_name,
};
pub use value::{DbValue, FromDbValue, IntoDbValue};

// ---------------------------------------------------------------------------
// Lifecycle (existing Store trait — kept for backward compat)
// ---------------------------------------------------------------------------

/// Database store abstraction for connection pool lifecycle management.
#[async_trait]
pub trait Store: Send + Sync + 'static {
    async fn connect(&self) -> Result<(), AppError>;
    async fn disconnect(&self) -> Result<(), AppError>;
    async fn health_check(&self) -> Result<bool, AppError>;
}

// ---------------------------------------------------------------------------
// Query result row
// ---------------------------------------------------------------------------

/// A single row returned from a database query.
pub struct DbRow {
    columns: Vec<String>,
    values: Vec<DbValue>,
}

impl DbRow {
    pub fn new(columns: Vec<String>, values: Vec<DbValue>) -> Self {
        Self { columns, values }
    }

    /// Get a typed value by column name.
    pub fn get<T: FromDbValue>(&self, column: &str) -> Result<T, AppError> {
        let idx = self
            .columns
            .iter()
            .position(|c| c == column)
            .ok_or_else(|| {
                AppError::new(
                    crate::error::ErrorCode::StoreQueryFailed,
                    format!("column '{column}' not found in row"),
                )
            })?;
        T::from_db_value(&self.values[idx])
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    pub fn values(&self) -> &[DbValue] {
        &self.values
    }
}

// ---------------------------------------------------------------------------
// Executor / Transaction / Connection
// ---------------------------------------------------------------------------

/// Abstraction for executing SQL statements against a database.
///
/// Use pool-backed `query` and `query_one` for reads. A driver such as SQLite
/// may commit a write before its result rows are decoded. For writes returning
/// rows, use [`DbConnection::query_returning`] or an explicit transaction.
#[async_trait]
pub trait DbExecutor: Send + Sync {
    /// Execute a statement, returning the number of affected rows.
    async fn execute(&self, sql: &str, params: &[DbValue]) -> Result<u64, AppError>;
    /// Execute a query, returning all result rows. A decoding error alone
    /// does not guarantee rollback on a pool-backed executor.
    async fn query(&self, sql: &str, params: &[DbValue]) -> Result<Vec<DbRow>, AppError>;
    /// Execute a query expecting at most one row. Use [`DbConnection::query_returning`]
    /// for a write even if it returns just one row.
    async fn query_one(&self, sql: &str, params: &[DbValue]) -> Result<Option<DbRow>, AppError>;
}

/// A database transaction that can be committed or rolled back.
#[async_trait]
pub trait Transaction: DbExecutor {
    async fn commit(self: Box<Self>) -> Result<(), AppError>;
    async fn rollback(self: Box<Self>) -> Result<(), AppError>;
}

/// SQL syntax used by the generic repository.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlDialect {
    Postgres,
    Mysql,
    Sqlite,
}

impl SqlDialect {
    pub fn placeholder(self, index: usize) -> String {
        match self {
            Self::Postgres => format!("${index}"),
            Self::Mysql | Self::Sqlite => "?".into(),
        }
    }
}

/// Full database connection providing executor access and transaction support.
/// Extends `Store` to include query capabilities.
#[async_trait]
pub trait DbConnection: Store {
    fn dialect(&self) -> SqlDialect {
        SqlDialect::Postgres
    }

    /// Obtain an executor backed by the connection pool.
    async fn executor(&self) -> Result<Box<dyn DbExecutor>, AppError>;
    /// Begin a new transaction.
    async fn begin(&self) -> Result<Box<dyn Transaction>, AppError>;

    /// Execute a row-producing write in its own transaction. All returned
    /// columns must decode into DbRow before commit. For application-level
    /// validation before commit, use begin() and commit explicitly.
    async fn query_returning(&self, sql: &str, params: &[DbValue]) -> Result<Vec<DbRow>, AppError> {
        let tx = self.begin().await?;
        let rows = tx.query(sql, params).await;
        tx.finish(rows).await
    }
}

impl dyn Transaction {
    /// Commit a successful result, or roll back a failed operation, including
    /// application-level decoding. A failed rollback leaves the outcome unknown.
    pub async fn finish<T>(self: Box<Self>, result: Result<T, AppError>) -> Result<T, AppError> {
        match result {
            Ok(value) => {
                self.commit().await?;
                Ok(value)
            }
            Err(error) => {
                self.rollback().await.map_err(|rollback| {
                    AppError::with_source(
                        crate::error::ErrorCode::StoreOutcomeUnknown,
                        format!("rollback unconfirmed after {error}: {rollback}"),
                        rollback,
                    )
                })?;
                Err(error)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Entity / Repository
// ---------------------------------------------------------------------------

#[cfg(feature = "repository")]
mod repository;
#[cfg(feature = "repository")]
pub use repository::*;

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_rollback_does_not_report_a_safe_to_retry_decode_failure() {
        use crate::error::ErrorCode;

        struct BrokenTransaction;

        #[async_trait]
        impl DbExecutor for BrokenTransaction {
            async fn execute(&self, _: &str, _: &[DbValue]) -> Result<u64, AppError> {
                unreachable!()
            }
            async fn query(&self, _: &str, _: &[DbValue]) -> Result<Vec<DbRow>, AppError> {
                Err(AppError::new(ErrorCode::StoreDecodeFailed, "bad column"))
            }
            async fn query_one(&self, _: &str, _: &[DbValue]) -> Result<Option<DbRow>, AppError> {
                unreachable!()
            }
        }

        #[async_trait]
        impl Transaction for BrokenTransaction {
            async fn commit(self: Box<Self>) -> Result<(), AppError> {
                panic!("a failed query must never be committed")
            }
            async fn rollback(self: Box<Self>) -> Result<(), AppError> {
                Err(AppError::new(
                    ErrorCode::StoreQueryFailed,
                    "connection lost",
                ))
            }
        }

        let tx: Box<dyn Transaction> = Box::new(BrokenTransaction);
        let result = tx.query("test", &[]).await;
        let error = tx.finish(result).await.err().unwrap();
        assert_eq!(error.code, ErrorCode::StoreOutcomeUnknown);
        assert!(error.message.contains("bad column"));
        assert!(error.message.contains("connection lost"));
    }

    #[cfg(feature = "repository")]
    struct StubEntity {
        id: i64,
    }
    #[cfg(feature = "repository")]
    impl Entity for StubEntity {
        type Id = i64;
        fn id(&self) -> &i64 {
            &self.id
        }
    }

    #[cfg(feature = "repository")]
    #[test]
    fn test_entity_id() {
        let e = StubEntity { id: 42 };
        assert_eq!(*e.id(), 42);
    }

    #[cfg(feature = "repository")]
    #[test]
    fn test_query_options_default() {
        let opts = QueryOptions::default();
        assert_eq!(opts.limit, 100);
        assert_eq!(opts.offset, 0);
        assert!(opts.order_by.is_empty());
    }

    #[test]
    fn test_db_row_get_existing_column() {
        let row = DbRow::new(
            vec!["id".into(), "name".into()],
            vec![DbValue::Int(1), DbValue::Text("alice".into())],
        );
        let id: i64 = row.get("id").unwrap();
        assert_eq!(id, 1);
        let name: String = row.get("name").unwrap();
        assert_eq!(name, "alice");
    }

    #[test]
    fn test_db_row_get_missing_column() {
        let row = DbRow::new(vec!["id".into()], vec![DbValue::Int(1)]);
        let result = row.get::<i64>("missing");
        assert!(result.is_err());
    }

    #[cfg(feature = "repository")]
    #[test]
    fn test_sort_direction() {
        let asc = SortDirection::Asc;
        let desc = SortDirection::Desc;
        assert_ne!(asc, desc);
    }
}
