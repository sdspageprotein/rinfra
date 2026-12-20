use std::borrow::Cow;
use std::time::Instant;

use async_trait::async_trait;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::store::{DbExecutor, DbRow, DbValue, Transaction};
use sqlx::postgres::{PgArgumentBuffer, PgArguments, PgTypeInfo, PgValueFormat, types::Oid};
use sqlx::{Arguments, Column, PgPool, Postgres, Row, TypeInfo, ValueRef};

/// PostgreSQL executor backed by a connection pool.
pub struct PgExecutor {
    pool: PgPool,
    slow_threshold_ms: u64,
}

impl PgExecutor {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            slow_threshold_ms: 200,
        }
    }

    pub fn with_slow_threshold_ms(mut self, ms: u64) -> Self {
        self.slow_threshold_ms = ms;
        self
    }

    fn check_slow(&self, sql: &str, elapsed: std::time::Duration) {
        let ms = elapsed.as_millis() as u64;
        if self.slow_threshold_ms > 0 && ms >= self.slow_threshold_ms {
            tracing::warn!(
                elapsed_ms = ms,
                threshold_ms = self.slow_threshold_ms,
                sql = sql,
                "slow query detected"
            );
        }
    }

    async fn returning(&self, sql: &str, params: &[DbValue]) -> Result<Vec<DbRow>, AppError> {
        let start = Instant::now();
        let tx = self.pool.begin().await.map_err(|e| {
            AppError::with_source(ErrorCode::StoreQueryFailed, "failed to begin write", e)
        })?;
        let tx: Box<dyn Transaction> = Box::new(super::PgTransaction::new(tx));
        let rows = tx.query(sql, params).await;
        let result = tx.finish(rows).await;
        self.check_slow(sql, start.elapsed());
        result
    }
}

// A modifying CTE may omit RETURNING and still commit before the outer
// SELECT is decoded. Prefer an extra transaction for ambiguous tokens in
// literals/comments. Hidden writes in functions need query_returning().
fn needs_decode_transaction(sql: &str) -> bool {
    let mut with = false;
    for word in sql
        .as_bytes()
        .split(|c| !c.is_ascii_alphanumeric() && *c != b'_')
    {
        if word.eq_ignore_ascii_case(b"returning") {
            return true;
        }
        if word.eq_ignore_ascii_case(b"with") {
            with = true;
        } else if with
            && (word.eq_ignore_ascii_case(b"insert")
                || word.eq_ignore_ascii_case(b"update")
                || word.eq_ignore_ascii_case(b"delete")
                || word.eq_ignore_ascii_case(b"merge"))
        {
            return true;
        }
    }
    false
}

pub(super) fn execution_error(operation: &str, error: sqlx::Error) -> AppError {
    let code = match &error {
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_)
        | sqlx::Error::WorkerCrashed => ErrorCode::StoreOutcomeUnknown,
        // SQLSTATE transaction_resolution_unknown / statement_completion_unknown.
        sqlx::Error::Database(db) if matches!(db.code().as_deref(), Some("08007" | "40003")) => {
            ErrorCode::StoreOutcomeUnknown
        }
        _ => ErrorCode::StoreQueryFailed,
    };
    AppError::with_source(code, format!("{operation} failed: {error}"), error)
}

#[async_trait]
impl DbExecutor for PgExecutor {
    async fn execute(&self, sql: &str, params: &[DbValue]) -> Result<u64, AppError> {
        let (statement, args) = pg_statement(sql, params)?;
        let q = sqlx::query_with(&statement, args);
        let start = Instant::now();
        let result = q
            .execute(&self.pool)
            .await
            .map_err(|e| execution_error("execute", e))?;
        self.check_slow(sql, start.elapsed());
        Ok(result.rows_affected())
    }

    async fn query(&self, sql: &str, params: &[DbValue]) -> Result<Vec<DbRow>, AppError> {
        if needs_decode_transaction(sql) {
            return self.returning(sql, params).await;
        }
        let (statement, args) = pg_statement(sql, params)?;
        let q = sqlx::query_with(&statement, args);
        let start = Instant::now();
        let rows = q
            .fetch_all(&self.pool)
            .await
            .map_err(|e| execution_error("query", e))?;
        self.check_slow(sql, start.elapsed());
        rows.iter().map(pg_row_to_db_row).collect()
    }

    async fn query_one(&self, sql: &str, params: &[DbValue]) -> Result<Option<DbRow>, AppError> {
        if needs_decode_transaction(sql) {
            return Ok(self.returning(sql, params).await?.into_iter().next());
        }
        let (statement, args) = pg_statement(sql, params)?;
        let q = sqlx::query_with(&statement, args);
        let start = Instant::now();
        let row = q
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| execution_error("query_one", e))?;
        self.check_slow(sql, start.elapsed());
        match row {
            Some(r) => Ok(Some(pg_row_to_db_row(&r)?)),
            None => Ok(None),
        }
    }
}

// SQLx 0.8 keys prepared statements by SQL alone. PostgreSQL interprets
// binary binds using the types from Parse, even if the next call binds
// different types of the same width. Keep a separate cache entry per
// ordered wire signature, also distinct from the native SDK's plain SQL.
pub(super) fn pg_statement<'s>(
    sql: &'s str,
    params: &[DbValue],
) -> Result<(Cow<'s, str>, PgArguments), AppError> {
    let mut args = PgArguments::default();
    if params.is_empty() {
        return Ok((Cow::Borrowed(sql), args));
    }
    let mut statement = String::with_capacity(sql.len() + params.len() + 16);
    statement.push_str("/*rinfra:");
    for value in params {
        // Only fixed type tags enter the SQL text. Values stay bound.
        let (tag, result) = match value {
            DbValue::Null => ('n', args.add(PgNull)),
            DbValue::Bool(v) => ('b', args.add(v)),
            DbValue::Int(v) => ('i', args.add(v)),
            DbValue::Float(v) => ('f', args.add(v)),
            DbValue::Text(v) => ('s', args.add(v.as_str())),
            DbValue::Bytes(v) => ('x', args.add(v.as_slice())),
        };
        result.map_err(|e| {
            AppError::new(ErrorCode::StoreQueryFailed, format!("bind failed: {e}"))
        })?;
        statement.push(tag);
    }
    statement.push_str("*/ ");
    statement.push_str(sql);
    Ok((Cow::Owned(statement), args))
}

// A dynamic NULL has no Rust type. OID zero lets PostgreSQL infer it from
// the SQL context (e.g. the target column) without an earlier cached bind.
struct PgNull;

impl sqlx::Type<Postgres> for PgNull {
    fn type_info() -> PgTypeInfo {
        PgTypeInfo::with_oid(Oid(0))
    }
}

impl sqlx::Encode<'_, Postgres> for PgNull {
    fn encode_by_ref(
        &self,
        _: &mut PgArgumentBuffer,
    ) -> Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
        Ok(sqlx::encode::IsNull::Yes)
    }
}

/// Convert a PostgreSQL row while preserving decode failures.
///
/// PostgreSQL integer types have distinct wire representations. Decoding an
/// `INT4` as `i64` is not guaranteed to be supported by sqlx, and turning that
/// error into `None` makes a real value indistinguishable from SQL `NULL`.
/// Decode each type using its native Rust width and propagate any error to the
/// caller instead.
pub(crate) fn pg_row_to_db_row(row: &sqlx::postgres::PgRow) -> Result<DbRow, AppError> {
    let columns: Vec<String> = row.columns().iter().map(|c| c.name().to_string()).collect();
    let mut values = Vec::with_capacity(columns.len());
    for col in row.columns() {
        let type_name = col.type_info().name();
        let ordinal = col.ordinal();
        let column_name = col.name();
        let val = match type_name {
            "BOOL" => {
                let v: Option<bool> = row.try_get(ordinal).map_err(|e| decode_error(
                    column_name,
                    type_name,
                    e,
                ))?;
                v.map(DbValue::Bool).unwrap_or(DbValue::Null)
            }
            "INT2" => {
                let v: Option<i16> = row.try_get(ordinal).map_err(|e| decode_error(
                    column_name,
                    type_name,
                    e,
                ))?;
                v.map(|v| DbValue::Int(v as i64)).unwrap_or(DbValue::Null)
            }
            "INT4" => {
                let v: Option<i32> = row.try_get(ordinal).map_err(|e| decode_error(
                    column_name,
                    type_name,
                    e,
                ))?;
                v.map(|v| DbValue::Int(v as i64)).unwrap_or(DbValue::Null)
            }
            "INT8" => {
                let v: Option<i64> = row.try_get(ordinal).map_err(|e| decode_error(
                    column_name,
                    type_name,
                    e,
                ))?;
                v.map(DbValue::Int).unwrap_or(DbValue::Null)
            }
            "FLOAT4" => {
                let v: Option<f32> = row.try_get(ordinal).map_err(|e| decode_error(
                    column_name,
                    type_name,
                    e,
                ))?;
                v.map(|v| DbValue::Float(v as f64)).unwrap_or(DbValue::Null)
            }
            "NUMERIC" => {
                let raw = row
                    .try_get_raw(ordinal)
                    .map_err(|e| decode_error(column_name, type_name, e))?;
                if raw.is_null() {
                    DbValue::Null
                } else {
                    let text = match raw.format() {
                        PgValueFormat::Text => raw.as_str().map(str::to_owned),
                        PgValueFormat::Binary => {
                            raw.as_bytes().and_then(super::numeric::decimal_text)
                        }
                    }
                    .map_err(|e| decode_error(column_name, type_name, sqlx::Error::Decode(e)))?;
                    DbValue::Text(text)
                }
            }
            "FLOAT8" => {
                let v: Option<f64> = row.try_get(ordinal).map_err(|e| decode_error(
                    column_name,
                    type_name,
                    e,
                ))?;
                v.map(DbValue::Float).unwrap_or(DbValue::Null)
            }
            "BYTEA" => {
                let v: Option<Vec<u8>> = row.try_get(ordinal).map_err(|e| decode_error(
                    column_name,
                    type_name,
                    e,
                ))?;
                v.map(DbValue::Bytes).unwrap_or(DbValue::Null)
            }
            _ => {
                let v: Option<String> = row.try_get(ordinal).map_err(|e| decode_error(
                    column_name,
                    type_name,
                    e,
                ))?;
                v.map(DbValue::Text).unwrap_or(DbValue::Null)
            }
        };
        values.push(val);
    }
    Ok(DbRow::new(columns, values))
}

fn decode_error(column: &str, type_name: &str, error: sqlx::Error) -> AppError {
    AppError::with_source(
        ErrorCode::StoreDecodeFailed,
        format!("failed to decode PostgreSQL column '{column}' ({type_name}): {error}"),
        error,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_row_producing_writes_including_ctes() {
        for verb in ["INSERT", "uPdAtE", "delete", "MERGE"] {
            assert!(needs_decode_transaction(&format!(
                "/* change */ WiTh x AS ({verb} items) SELECT now()"
            )));
        }
        assert!(!needs_decode_transaction(
            "WITH x AS (SELECT 1) SELECT * FROM x"
        ));
        assert!(!needs_decode_transaction("SELECT * FROM items FOR UPDATE"));
        assert!(needs_decode_transaction(
            "UPDATE item SET value=2 ReTuRnInG(value)"
        ));
        assert!(needs_decode_transaction(
            "WITH x AS (DELETE FROM item RETURNING *) SELECT * FROM x"
        ));
        assert!(!needs_decode_transaction(
            "SELECT returning_id, is_returning FROM items"
        ));
    }

    #[test]
    fn transport_failure_leaves_commit_outcome_unknown() {
        let error = sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into());
        assert_eq!(
            execution_error("commit", error).code,
            ErrorCode::StoreOutcomeUnknown
        );
    }
}
