use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::store::{
    DbConnection, DbValue, Entity, FromRow, OrderBy, QueryOptions, Repository, SortDirection,
    Specification, SqlDialect, ToRow, is_column_name,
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
    if is_column_name(field) {
        return Ok(());
    }
    warn!(field = %field, "rejected invalid sort field, query not executed");
    Err(AppError::new(
        ErrorCode::StoreInvalidSortField,
        format!("sort field '{field}' is not a valid column name"),
    ))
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

    async fn write_and_read(
        &self,
        sql: String,
        values: &[DbValue],
        id: Option<i64>,
    ) -> Result<T, AppError> {
        // RETURNING may succeed even when decoding a column or building T fails.
        // Keep both steps inside the write transaction on every backend.
        let tx = self.db.begin().await?;
        let result = async {
            let row = if self.db.dialect() == SqlDialect::Mysql {
                tx.execute(&sql, values).await?;
                // LAST_INSERT_ID() is connection-local.
                let (key, params) = match id {
                    Some(id) => ("?", vec![DbValue::Int(id)]),
                    None => ("LAST_INSERT_ID()", vec![]),
                };
                let select = format!(
                    "SELECT * FROM {} WHERE {} = {key}",
                    T::table_name(),
                    T::id_column()
                );
                tx.query_one(&select, &params).await?
            } else {
                tx.query_one(&format!("{sql} RETURNING *"), values).await?
            }
            .ok_or_else(|| AppError::new(ErrorCode::StoreQueryFailed, "write returned no row"))?;
            T::from_row(&row)
        }
        .await;
        tx.finish(result).await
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
        let sql = format!(
            "SELECT * FROM {table} WHERE {id_col} = {}",
            self.db.dialect().placeholder(1)
        );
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
        if opts.limit < 0 || opts.offset < 0 {
            return Err(AppError::new(
                ErrorCode::InvalidArgument,
                "negative pagination value",
            ));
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
        let placeholders: Vec<String> = (1..=cols.len())
            .map(|i| self.db.dialect().placeholder(i))
            .collect();
        let sql = format!(
            "INSERT INTO {table} ({}) VALUES ({})",
            cols.join(", "),
            placeholders.join(", ")
        );
        let explicit_id = params.iter().find_map(|(col, value)| match value {
            DbValue::Int(id) if *col == T::id_column() && *id != 0 => Some(*id),
            _ => None,
        });
        let values: Vec<DbValue> = params.into_iter().map(|(_, v)| v).collect();
        self.write_and_read(sql, &values, explicit_id).await
    }

    async fn update(&self, entity: &T) -> Result<T, AppError> {
        let table = T::table_name();
        let id_col = T::id_column();
        let params = entity.to_params();
        let mut set_clauses = Vec::new();
        let mut values = Vec::new();
        for (i, (col, val)) in params.into_iter().enumerate() {
            set_clauses.push(format!("{col} = {}", self.db.dialect().placeholder(i + 1)));
            values.push(val);
        }
        let key = self.db.dialect().placeholder(values.len() + 1);
        values.push(DbValue::Int(*entity.id()));
        let sql = format!(
            "UPDATE {table} SET {} WHERE {id_col} = {key}",
            set_clauses.join(", ")
        );
        self.write_and_read(sql, &values, Some(*entity.id())).await
    }

    async fn delete(&self, id: &i64) -> Result<bool, AppError> {
        let table = T::table_name();
        let id_col = T::id_column();
        let sql = format!(
            "DELETE FROM {table} WHERE {id_col} = {}",
            self.db.dialect().placeholder(1)
        );
        let exec = self.db.executor().await?;
        let affected = exec.execute(&sql, &[DbValue::Int(*id)]).await?;
        Ok(affected > 0)
    }

    async fn exists(&self, id: &i64) -> Result<bool, AppError> {
        let table = T::table_name();
        let id_col = T::id_column();
        let sql = format!(
            "SELECT 1 FROM {table} WHERE {id_col} = {} LIMIT 1",
            self.db.dialect().placeholder(1)
        );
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
        let (where_clause, params) = spec.try_where_clause(1, self.db.dialect())?;
        let mut sql = format!("SELECT * FROM {table} WHERE {where_clause}");
        if !opts.order_by.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(&build_order_by(&opts.order_by)?);
        }
        if opts.limit < 0 || opts.offset < 0 {
            return Err(AppError::new(
                ErrorCode::InvalidArgument,
                "negative pagination value",
            ));
        }
        sql.push_str(&format!(" LIMIT {} OFFSET {}", opts.limit, opts.offset));
        let exec = self.db.executor().await?;
        let rows = exec.query(&sql, &params).await?;
        rows.iter().map(|r| T::from_row(r)).collect()
    }

    async fn count_by(&self, spec: &dyn Specification) -> Result<u64, AppError> {
        let table = T::table_name();
        let (where_clause, params) = spec.try_where_clause(1, self.db.dialect())?;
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
        let (where_clause, params) = spec.try_where_clause(1, self.db.dialect())?;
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

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn sqlite_repository_crud_and_filters() {
        use rinfra_core::store::{EqSpec, InSpec, Store};
        let db = Arc::new(crate::store::sqlite::SqliteStore::new(
            rinfra_core::config::SqliteConfig {
                path: ":memory:".into(),
                enabled: true,
                max_connections: 1,
                ..Default::default()
            },
        ));
        db.connect().await.unwrap();
        db.executor()
            .await
            .unwrap()
            .execute(
                "CREATE TABLE test_users (id INTEGER PRIMARY KEY, name TEXT)",
                &[],
            )
            .await
            .unwrap();
        let repo = GenericRepository::new(db);
        let mut user = repo
            .create(&TestUser {
                id: 0,
                name: "one".into(),
            })
            .await
            .unwrap();
        user.name = "two".into();
        assert_eq!(repo.update(&user).await.unwrap().name, "two");
        assert_eq!(
            repo.find_by_id(&user.id).await.unwrap().unwrap().name,
            "two"
        );
        assert_eq!(
            repo.count_by(&EqSpec::new("name", DbValue::Text("two".into())))
                .await
                .unwrap(),
            1
        );
        assert_eq!(repo.delete_by(&InSpec::new("id", vec![])).await.unwrap(), 0);
        assert!(repo.exists(&user.id).await.unwrap());
        assert!(repo.delete(&user.id).await.unwrap());
        assert_eq!(repo.count().await.unwrap(), 0);
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn failed_entity_mapping_rolls_back_create_and_update() {
        use rinfra_core::store::Store;
        let db = Arc::new(crate::SqliteStore::new(rinfra_core::config::SqliteConfig {
            path: ":memory:".into(),
            enabled: true,
            max_connections: 1,
            ..Default::default()
        }));
        db.connect().await.unwrap();
        let exec = db.executor().await.unwrap();
        // SQLite's INTEGER affinity converts numeric text to an integer. TestUser
        // requires a String, so mapping the returned row fails after the write.
        exec.execute(
            "CREATE TABLE test_users (id INTEGER PRIMARY KEY, name INTEGER)",
            &[],
        )
        .await
        .unwrap();
        let repo = GenericRepository::new(db);
        let invalid = TestUser {
            id: 1,
            name: "10000".into(),
        };
        for _ in 0..2 {
            assert!(repo.create(&invalid).await.is_err());
            assert_eq!(repo.count().await.unwrap(), 0);
        }
        exec.execute("INSERT INTO test_users VALUES (1, 'old')", &[])
            .await
            .unwrap();
        assert!(repo.update(&invalid).await.is_err());
        assert_eq!(repo.find_by_id(&1).await.unwrap().unwrap().name, "old");
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires RINFRA_TEST_POSTGRES_URL"]
    async fn postgres_returning_decode_error_rolls_back_create_and_update() {
        use rinfra_core::store::Store;
        let db = Arc::new(crate::PostgresStore::new(
            rinfra_core::config::PostgresConfig {
                url: std::env::var("RINFRA_TEST_POSTGRES_URL").unwrap(),
                enabled: true,
                max_connections: 1,
                ..Default::default()
            },
        ));
        db.connect().await.unwrap();
        let exec = db.executor().await.unwrap();
        exec.execute(
            "CREATE TEMP TABLE test_users (id SERIAL PRIMARY KEY, name TEXT, extra JSONB DEFAULT '{}')",
            &[],
        ).await.unwrap();
        // The generic adapter cannot decode JSONB into a String.
        let repo = GenericRepository::new(db.clone());
        let user = TestUser {
            id: 10000,
            name: "new".into(),
        };
        for _ in 0..2 {
            let error = repo.create(&user).await.unwrap_err();
            assert!(error.message.contains("extra"), "{error}");
            assert_eq!(repo.count().await.unwrap(), 0);
        }
        exec.execute(
            "INSERT INTO test_users (id, name) VALUES (10000, 'old')",
            &[],
        )
        .await
        .unwrap();
        assert!(repo.update(&user).await.is_err());
        let row = exec
            .query_one("SELECT id, name FROM test_users", &[])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<i32>("id").unwrap(), 10000);
        assert_eq!(row.get::<String>("name").unwrap(), "old");
        db.disconnect().await.unwrap();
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
