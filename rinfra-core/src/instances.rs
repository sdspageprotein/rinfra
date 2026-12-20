//! Named instances live in the same type map as ordinary plugin extensions.
//! A name is unique within its Rust type, so different services can share it.

use std::collections::HashMap;

use crate::error::{AppError, ErrorCode};

pub struct NamedInstances<T> {
    pub(crate) entries: HashMap<String, T>,
    pub(crate) default_name: Option<String>,
}

impl<T> Default for NamedInstances<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> NamedInstances<T> {
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
            default_name: None,
        }
    }

    pub(crate) fn insert(&mut self, name: &str, value: T) -> Result<(), AppError> {
        if name.trim().is_empty() {
            return Err(AppError::new(
                ErrorCode::InvalidArgument,
                "empty instance name",
            ));
        }
        if self.entries.contains_key(name) {
            return Err(AppError::new(
                ErrorCode::PluginAlreadyRegistered,
                format!(
                    "instance '{name}' of {} is already registered",
                    std::any::type_name::<T>()
                ),
            ));
        }
        self.entries.insert(name.to_owned(), value);
        Ok(())
    }

    pub fn get(&self, name: &str) -> Option<&T> {
        self.entries.get(name)
    }

    pub fn list_names(&self) -> Vec<&str> {
        let mut names: Vec<_> = self.entries.keys().map(String::as_str).collect();
        names.sort_unstable();
        names
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}
