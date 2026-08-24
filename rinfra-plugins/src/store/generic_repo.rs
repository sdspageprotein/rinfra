use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::store::{
    DbConnection, DbValue, Entity, FromRow, OrderBy, QueryOptions, Repository, SortDirection,
    Specification, ToRow,
};
use tracing::warn;

/// Builds the `ORDER BY` list (without the keyword) from validated field names.
///
/// Column names cannot be bound as SQL placeholders, so a character-set
/// whitelist is the only available defense. Sort fields commonly come straight
/// from an HTTP query parameter, which would otherwise put
/// `?sort=id;DROP TABLE users--` directly into the statement.
fn build_order_by(order_by: &[OrderBy]) -> Result<String, AppError> {
    let mut clauses = Vec::with_capacity(order_by.len());
    for o in order_by {
        validate_sort_field(&o.field)?;
        let dir = match o.direction {
            SortDirection::Asc => "ASC",
            SortDirection::Desc => "DESC",
        };
        clauses.push(format!("{} {dir}", o.field));
    }
    Ok(clauses.join(", "))
}

fn validate_sort_field(field: &str) -> Result<(), AppError> {
    // Accepts `column` and `table.column`; every dot-separated segment must be
    // a plain identifier.
    if !field.is_empty() && field.split('.').all(is_plain_identifier) {
        return Ok(());
    }
    warn!(field = %field, "rejected invalid sort field, query not executed");
    Err(AppError::new(
        ErrorCode::StoreInvalidSortField,
        format!("sort field '{field}' is not a valid column name"),
    ))
}

fn is_plain_identifier(segment: &str) -> bool {
    let mut chars = segment.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A generic repository that auto-generates SQL CRUD based on `FromRow` + `ToRow`.
///
/// Works with any database backend implementing `DbConnection`.
pub struct GenericRepository<T: Entity + FromRow + ToRow> {
    db: Arc<dyn DbConnection>,
    _phantom: PhantomData<T>,
}

impl<T: Entity + FromRow + ToRow> GenericRepository<T> {
    pub fn new(db: Arc<dyn DbConnection>) -> Self {
        Self {
            db,
            _phantom: PhantomData,
        }
    }
}

#[async_trait]
impl<T> Repository<T> for GenericRepository<T>
where
    T: Entity<Id = i64> + FromRow + ToRow + Send + Sync + 'static,
{
    async fn find_by_id(&self, id: &i64) -> Result<Option<T>, AppError> {
        let table = T::table_name();
        let id_col = T::id_column();
        let sql = format!("SELECT * FROM {table} WHERE {id_col} = $1");
        let exec = self.db.executor().await?;
        let row = exec.query_one(&sql, &[DbValue::Int(*id)]).await?;
        match row {
            Some(r) => Ok(Some(T::from_row(&r)?)),
            None => Ok(None),
        }
    }

    async fn find_all(&self, opts: &QueryOptions) -> Result<Vec<T>, AppError> {
        let table = T::table_name();
        let mut sql = format!("SELECT * FROM {table}");
        if !opts.order_by.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(&build_order_by(&opts.order_by)?);
        }
        sql.push_str(&format!(" LIMIT {} OFFSET {}", opts.limit, opts.offset));
        let exec = self.db.executor().await?;
        let rows = exec.query(&sql, &[]).await?;
        rows.iter().map(|r| T::from_row(r)).collect()
    }

    async fn count(&self) -> Result<u64, AppError> {
        let table = T::table_name();
        let sql = format!("SELECT count(*) AS cnt FROM {table}");
        let exec = self.db.executor().await?;
        let row = exec.query_one(&sql, &[]).await?;
        match row {
            Some(r) => {
                let cnt: i64 = r.get("cnt")?;
                Ok(cnt as u64)
            }
            None => Ok(0),
        }
    }

    async fn create(&self, entity: &T) -> Result<T, AppError> {
        let table = T::table_name();
        let params = entity.to_params();
        let cols: Vec<&str> = params.iter().map(|(c, _)| *c).collect();
        let placeholders: Vec<String> = (1..=cols.len()).map(|i| format!("${i}")).collect();
        let sql = format!(
            "INSERT INTO {table} ({}) VALUES ({}) RETURNING *",
            cols.join(", "),
            placeholders.join(", ")
        );
        let values: Vec<DbValue> = params.into_iter().map(|(_, v)| v).collect();
        let exec = self.db.executor().await?;
        let row = exec.query_one(&sql, &values).await?;
        match row {
            Some(r) => T::from_row(&r),
            None => Err(AppError::new(
                rinfra_core::error::ErrorCode::StoreQueryFailed,
                "INSERT RETURNING returned no rows",
            )),
        }
    }

    async fn update(&self, entity: &T) -> Result<T, AppError> {
        let table = T::table_name();
        let id_col = T::id_column();
        let params = entity.to_params();
        let mut set_clauses = Vec::new();
        let mut values = Vec::new();
        for (i, (col, val)) in params.into_iter().enumerate() {
            set_clauses.push(format!("{col} = ${}", i + 1));
            values.push(val);
        }
        let id_param_idx = values.len() + 1;
        values.push(DbValue::Int(*entity.id()));
        let sql = format!(
            "UPDATE {table} SET {} WHERE {id_col} = ${id_param_idx} RETURNING *",
            set_clauses.join(", ")
        );
        let exec = self.db.executor().await?;
        let row = exec.query_one(&sql, &values).await?;
        match row {
            Some(r) => T::from_row(&r),
            None => Err(AppError::new(
                rinfra_core::error::ErrorCode::StoreQueryFailed,
                "UPDATE RETURNING returned no rows",
            )),
        }
    }

    async fn delete(&self, id: &i64) -> Result<bool, AppError> {
        let table = T::table_name();
        let id_col = T::id_column();
        let sql = format!("DELETE FROM {table} WHERE {id_col} = $1");
        let exec = self.db.executor().await?;
        let affected = exec.execute(&sql, &[DbValue::Int(*id)]).await?;
        Ok(affected > 0)
    }

    async fn exists(&self, id: &i64) -> Result<bool, AppError> {
        let table = T::table_name();
        let id_col = T::id_column();
        let sql = format!("SELECT 1 FROM {table} WHERE {id_col} = $1 LIMIT 1");
        let exec = self.db.executor().await?;
        let row = exec.query_one(&sql, &[DbValue::Int(*id)]).await?;
        Ok(row.is_some())
    }

    async fn find_by(
        &self,
        spec: &dyn Specification,
        opts: &QueryOptions,
    ) -> Result<Vec<T>, AppError> {
        let table = T::table_name();
        let (where_clause, params) = spec.to_where_clause(1);
        let mut sql = format!("SELECT * FROM {table} WHERE {where_clause}");
        if !opts.order_by.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(&build_order_by(&opts.order_by)?);
        }
        sql.push_str(&format!(" LIMIT {} OFFSET {}", opts.limit, opts.offset));
        let exec = self.db.executor().await?;
        let rows = exec.query(&sql, &params).await?;
        rows.iter().map(|r| T::from_row(r)).collect()
    }

    async fn count_by(&self, spec: &dyn Specification) -> Result<u64, AppError> {
        let table = T::table_name();
        let (where_clause, params) = spec.to_where_clause(1);
        let sql = format!("SELECT count(*) AS cnt FROM {table} WHERE {where_clause}");
        let exec = self.db.executor().await?;
        let row = exec.query_one(&sql, &params).await?;
        match row {
            Some(r) => {
                let cnt: i64 = r.get("cnt")?;
                Ok(cnt as u64)
            }
            None => Ok(0),
        }
    }

    async fn delete_by(&self, spec: &dyn Specification) -> Result<u64, AppError> {
        let table = T::table_name();
        let (where_clause, params) = spec.to_where_clause(1);
        let sql = format!("DELETE FROM {table} WHERE {where_clause}");
        let exec = self.db.executor().await?;
        exec.execute(&sql, &params).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone)]
    struct TestUser {
        id: i64,
        name: String,
    }

    impl Entity for TestUser {
        type Id = i64;
        fn id(&self) -> &i64 {
            &self.id
        }
    }

    impl FromRow for TestUser {
        fn from_row(row: &rinfra_core::store::DbRow) -> Result<Self, AppError> {
            Ok(Self {
                id: row.get("id")?,
                name: row.get("name")?,
            })
        }
    }

    impl ToRow for TestUser {
        fn table_name() -> &'static str {
            "test_users"
        }
        fn columns() -> &'static [&'static str] {
            &["name"]
        }
        fn to_params(&self) -> Vec<(&'static str, DbValue)> {
            vec![("name", DbValue::Text(self.name.clone()))]
        }
    }

    #[test]
    fn test_generic_repo_can_be_constructed() {
        // Compile-time verification that GenericRepository builds with the trait bounds.
        fn _assert_repo_is_send_sync<T: Send + Sync>() {}
        _assert_repo_is_send_sync::<GenericRepository<TestUser>>();
    }

    // ── ORDER BY whitelist ───────────────────────────────────────────

    fn order(field: &str, direction: SortDirection) -> OrderBy {
        OrderBy {
            field: field.to_string(),
            direction,
        }
    }

    #[test]
    fn test_build_order_by_simple_column_returns_clause() {
        let clause = build_order_by(&[order("created_at", SortDirection::Desc)]).unwrap();
        assert_eq!(clause, "created_at DESC");
    }

    #[test]
    fn test_build_order_by_qualified_column_returns_clause() {
        let clause = build_order_by(&[order("users.created_at", SortDirection::Asc)]).unwrap();
        assert_eq!(clause, "users.created_at ASC");
    }

    #[test]
    fn test_build_order_by_multiple_fields_joins_with_comma() {
        let clause = build_order_by(&[
            order("status", SortDirection::Asc),
            order("_internal_id", SortDirection::Desc),
            order("col2", SortDirection::Asc),
        ])
        .unwrap();
        assert_eq!(clause, "status ASC, _internal_id DESC, col2 ASC");
    }

    #[test]
    fn test_build_order_by_empty_slice_returns_empty_string() {
        assert_eq!(build_order_by(&[]).unwrap(), "");
    }

    #[test]
    fn test_build_order_by_invalid_field_returns_invalid_sort_field() {
        for field in [
            "",
            "1abc",
            "a b",
            "a\"b",
            "a'b",
            "id; DROP TABLE users--",
            "id)",
            "count(*)",
            "users..id",
            "users.",
            ".id",
        ] {
            let err = build_order_by(&[order(field, SortDirection::Asc)]).unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::StoreInvalidSortField,
                "field {field:?} should be rejected"
            );
            assert!(
                err.message.contains(field),
                "message should quote the offending field, got: {}",
                err.message
            );
        }
    }

    #[test]
    fn test_build_order_by_invalid_field_rejects_whole_list() {
        // One bad field aborts the query rather than being silently dropped.
        let err = build_order_by(&[
            order("created_at", SortDirection::Asc),
            order("id; DROP TABLE users--", SortDirection::Asc),
        ])
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::StoreInvalidSortField);
    }
}
