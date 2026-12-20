use super::executor::pg_statement;
use async_trait::async_trait;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::store::{DbExecutor, DbRow, DbValue, Transaction};
use sqlx::Postgres;
use tokio::sync::Mutex;

/// PostgreSQL transaction wrapper.
pub struct PgTransaction {
    state: Mutex<State>,
}

struct State {
    tx: sqlx::Transaction<'static, Postgres>,
    // True until a statement completes successfully, including when a
    // caller passes in an existing transaction or drops a query future.
    check_before_commit: bool,
}

impl PgTransaction {
    pub fn new(tx: sqlx::Transaction<'static, Postgres>) -> Self {
        Self {
            state: Mutex::new(State {
                tx,
                check_before_commit: true,
            }),
        }
    }
}

#[async_trait]
impl DbExecutor for PgTransaction {
    async fn execute(&self, sql: &str, params: &[DbValue]) -> Result<u64, AppError> {
        let (statement, args) = pg_statement(sql, params)?;
        let q = sqlx::query_with(&statement, args);
        let mut state = self.state.lock().await;
        state.check_before_commit = true;
        let result = q.execute(&mut *state.tx).await.map_err(|e| {
            AppError::new(
                ErrorCode::StoreQueryFailed,
                format!("tx execute failed: {e}"),
            )
        })?;
        state.check_before_commit = false;
        Ok(result.rows_affected())
    }

    async fn query(&self, sql: &str, params: &[DbValue]) -> Result<Vec<DbRow>, AppError> {
        let (statement, args) = pg_statement(sql, params)?;
        let q = sqlx::query_with(&statement, args);
        let mut state = self.state.lock().await;
        state.check_before_commit = true;
        let rows = q.fetch_all(&mut *state.tx).await.map_err(|e| {
            AppError::new(ErrorCode::StoreQueryFailed, format!("tx query failed: {e}"))
        })?;
        state.check_before_commit = false;
        rows.iter().map(super::executor::pg_row_to_db_row).collect()
    }

    async fn query_one(&self, sql: &str, params: &[DbValue]) -> Result<Option<DbRow>, AppError> {
        let (statement, args) = pg_statement(sql, params)?;
        let q = sqlx::query_with(&statement, args);
        let mut state = self.state.lock().await;
        state.check_before_commit = true;
        let row = q.fetch_optional(&mut *state.tx).await.map_err(|e| {
            AppError::new(
                ErrorCode::StoreQueryFailed,
                format!("tx query_one failed: {e}"),
            )
        })?;
        state.check_before_commit = false;
        match row {
            Some(r) => Ok(Some(super::executor::pg_row_to_db_row(&r)?)),
            None => Ok(None),
        }
    }
}

#[async_trait]
impl Transaction for PgTransaction {
    async fn commit(self: Box<Self>) -> Result<(), AppError> {
        let State {
            mut tx,
            check_before_commit,
        } = self.state.into_inner();
        // PostgreSQL answers COMMIT in an aborted transaction with ROLLBACK,
        // which SQLx treats as success. Check only an uncertain transaction.
        // A successful ROLLBACK TO SAVEPOINT already cleared the flag.
        if check_before_commit {
            sqlx::query("SELECT 1")
                .execute(&mut *tx)
                .await
                .map_err(|e| {
                    super::executor::execution_error("transaction check before commit", e)
                })?;
        }
        tx.commit()
            .await
            .map_err(|e| super::executor::execution_error("commit", e))
    }

    async fn rollback(self: Box<Self>) -> Result<(), AppError> {
        let tx = self.state.into_inner().tx;
        tx.rollback().await.map_err(|e| {
            AppError::new(ErrorCode::StoreQueryFailed, format!("rollback failed: {e}"))
        })
    }
}

#[cfg(test)]
mod tests {
    use rinfra_core::store::DbConnection;

    #[tokio::test]
    #[ignore = "requires RINFRA_TEST_POSTGRES_URL"]
    async fn aborted_transaction_cannot_report_a_successful_commit() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("RINFRA_TEST_POSTGRES_URL").unwrap())
            .await
            .unwrap();
        let store = crate::store::PostgresStore::from_pool(pool.clone());
        sqlx::query("CREATE TEMP TABLE tx_check (id INTEGER PRIMARY KEY)")
            .execute(&pool)
            .await
            .unwrap();
        for method in ["execute", "query", "query_one"] {
            let tx = store.begin().await.unwrap();
            tx.execute("INSERT INTO tx_check VALUES (1)", &[])
                .await
                .unwrap();
            let sql = "INSERT INTO tx_check VALUES (1) RETURNING id";
            let failed = match method {
                "execute" => tx.execute(sql, &[]).await.is_err(),
                "query" => tx.query(sql, &[]).await.is_err(),
                _ => tx.query_one(sql, &[]).await.is_err(),
            };
            assert!(failed);
            let result = tx.commit().await;
            let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM tx_check")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(rows, 0);
            assert!(
                result.is_err(),
                "{method} aborted the transaction, commit reported success"
            );
        }

        let tx = store.begin().await.unwrap();
        tx.execute("INSERT INTO tx_check VALUES (2)", &[])
            .await
            .unwrap();
        tx.execute("SAVEPOINT optional", &[]).await.unwrap();
        assert!(tx.query_one("SELECT 1/0", &[]).await.is_err());
        tx.execute("ROLLBACK TO SAVEPOINT optional", &[])
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let id: i32 = sqlx::query_scalar("SELECT id FROM tx_check")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(id, 2);
    }
}
