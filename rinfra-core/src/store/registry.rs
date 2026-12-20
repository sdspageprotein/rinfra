use std::sync::Arc;

use super::DbConnection;
use crate::error::{AppError, ErrorCode};
use crate::instances::NamedInstances;

/// Named databases shared by the plugin context and AppState.
pub type StoreRegistry = NamedInstances<Arc<dyn DbConnection>>;

impl StoreRegistry {
    /// Legacy registration replaces a matching name and defaults to the first store.
    pub fn register(&mut self, name: &str, db: Arc<dyn DbConnection>) {
        if self.is_empty() {
            self.default_name = Some(name.to_owned());
        }
        self.entries.insert(name.to_owned(), db);
    }

    pub fn default(&self) -> Option<&Arc<dyn DbConnection>> {
        self.get(self.default_name.as_deref()?)
    }

    pub(crate) fn typed_default<'a, T: DbConnection>(
        &self,
        instances: &'a NamedInstances<Arc<T>>,
    ) -> Option<&'a Arc<T>> {
        let typed = instances.get(self.default_name.as_deref()?)?;
        let erased: Arc<dyn DbConnection> = typed.clone();
        Arc::ptr_eq(self.default()?, &erased).then_some(typed)
    }

    pub fn set_default(&mut self, name: &str) -> Result<(), AppError> {
        if self.get(name).is_none() {
            return Err(AppError::new(
                ErrorCode::StoreConnectionFailed,
                format!("store '{name}' not found in registry"),
            ));
        }
        self.default_name = Some(name.to_owned());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_empty_registry() {
        let reg = StoreRegistry::new();
        assert!(reg.is_empty());
        assert_eq!(reg.len(), 0);
        assert!(reg.default().is_none());
        assert!(reg.list_names().is_empty());
    }

    #[test]
    fn test_set_default_missing() {
        let mut reg = StoreRegistry::new();
        assert!(reg.set_default("nope").is_err());
    }
}
