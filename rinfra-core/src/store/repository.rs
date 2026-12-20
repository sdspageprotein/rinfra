use super::{AppError, Specification};
use async_trait::async_trait;

/// Represents a database row that can be identified by a primary key.
pub trait Entity: Send + Sync + 'static {
    type Id: Send + Sync + 'static;
    fn id(&self) -> &Self::Id;
}

/// Sort direction for query ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDirection {
    Asc,
    Desc,
}

/// A single ordering clause.
#[derive(Debug, Clone)]
pub struct OrderBy {
    pub field: String,
    pub direction: SortDirection,
}

/// Pagination and ordering options for queries.
#[derive(Debug, Clone)]
pub struct QueryOptions {
    pub limit: i64,
    pub offset: i64,
    pub order_by: Vec<OrderBy>,
}

impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            limit: 100,
            offset: 0,
            order_by: Vec::new(),
        }
    }
}

/// Generic repository trait for basic CRUD operations.
#[async_trait]
pub trait Repository<T: Entity>: Send + Sync + 'static {
    async fn find_by_id(&self, id: &T::Id) -> Result<Option<T>, AppError>;
    async fn find_all(&self, opts: &QueryOptions) -> Result<Vec<T>, AppError>;
    async fn count(&self) -> Result<u64, AppError>;
    async fn create(&self, entity: &T) -> Result<T, AppError>;
    async fn update(&self, entity: &T) -> Result<T, AppError>;
    async fn delete(&self, id: &T::Id) -> Result<bool, AppError>;
    async fn exists(&self, id: &T::Id) -> Result<bool, AppError>;

    /// Find entities matching a specification with pagination.
    async fn find_by(
        &self,
        _spec: &dyn Specification,
        _opts: &QueryOptions,
    ) -> Result<Vec<T>, AppError> {
        Err(AppError::new(
            crate::error::ErrorCode::Internal,
            "find_by not implemented",
        ))
    }

    /// Count entities matching a specification.
    async fn count_by(&self, _spec: &dyn Specification) -> Result<u64, AppError> {
        Err(AppError::new(
            crate::error::ErrorCode::Internal,
            "count_by not implemented",
        ))
    }

    /// Delete entities matching a specification, returning rows affected.
    async fn delete_by(&self, _spec: &dyn Specification) -> Result<u64, AppError> {
        Err(AppError::new(
            crate::error::ErrorCode::Internal,
            "delete_by not implemented",
        ))
    }
}
