use std::path::{Component, Path, PathBuf};
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::file_store::{FileInfo, FileStore};
use tracing::warn;

/// File store backed by the local filesystem.
///
/// All paths are resolved relative to `root_dir`. Parent directories
/// are created automatically on `put()`.
pub struct LocalFileStore {
    root: PathBuf,
}

impl LocalFileStore {
    pub fn new(root_dir: impl Into<PathBuf>) -> Self {
        Self {
            root: root_dir.into(),
        }
    }

    /// Lexical containment check. `canonicalize()` is unusable here because
    /// `put()` targets usually do not exist yet, and it would also follow
    /// symlinks. Validation happens before any filesystem call, so a rejected
    /// path never creates directories or touches data.
    fn resolve(&self, path: &str) -> Result<PathBuf, AppError> {
        self.resolve_inner(path, false)
    }

    /// `list("")` means "the root directory" and predates this check, so the
    /// empty prefix stays valid there. Absolute and escaping prefixes are
    /// still rejected.
    fn resolve_prefix(&self, prefix: &str) -> Result<PathBuf, AppError> {
        self.resolve_inner(prefix, true)
    }

    fn resolve_inner(&self, path: &str, allow_empty: bool) -> Result<PathBuf, AppError> {
        if path.is_empty() && !allow_empty {
            return Err(self.reject(path, "path must not be empty"));
        }

        let mut stack: Vec<&std::ffi::OsStr> = Vec::new();
        for component in Path::new(path).components() {
            match component {
                // Both variants must be checked: on Windows
                // `Path::new("/etc/passwd").is_absolute()` is false because the
                // drive prefix is missing, so `is_absolute()` alone would let
                // that form through.
                Component::RootDir | Component::Prefix(_) => {
                    return Err(self.reject(path, "absolute paths are not allowed"));
                }
                Component::CurDir => {}
                Component::Normal(part) => stack.push(part),
                Component::ParentDir => {
                    // Popping an empty stack means the path left the root at
                    // this point, even if later components would come back in.
                    if stack.pop().is_none() {
                        return Err(self.reject(path, "path escapes the store root"));
                    }
                }
            }
        }

        let mut full = self.root.clone();
        for part in stack {
            full.push(part);
            match std::fs::symlink_metadata(&full) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    return Err(self.reject(path, "symbolic links are not allowed"));
                }
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(AppError::new(ErrorCode::FileReadFailed, e.to_string()));
                }
                _ => {}
            }
        }
        Ok(full)
    }

    fn reject(&self, path: &str, reason: &str) -> AppError {
        warn!(
            path = %path,
            root = %self.root.display(),
            "rejected file store path outside of root"
        );
        AppError::new(
            ErrorCode::FilePathNotAllowed,
            format!("path '{path}' is not allowed: {reason}"),
        )
    }
}

#[async_trait]
impl FileStore for LocalFileStore {
    fn store_name(&self) -> &str {
        "local"
    }

    async fn put(&self, path: &str, data: &[u8]) -> Result<(), AppError> {
        let full = self.resolve(path)?;
        if let Some(parent) = full.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|e| {
                AppError::new(
                    ErrorCode::FileWriteFailed,
                    format!("failed to create directory: {e}"),
                )
            })?;
        }
        tokio::fs::write(&full, data).await.map_err(|e| {
            AppError::new(
                ErrorCode::FileWriteFailed,
                format!("failed to write '{path}': {e}"),
            )
        })
    }

    async fn get(&self, path: &str) -> Result<Vec<u8>, AppError> {
        let full = self.resolve(path)?;
        tokio::fs::read(&full).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                AppError::new(ErrorCode::FileNotFound, format!("file not found: '{path}'"))
            } else {
                AppError::new(
                    ErrorCode::FileReadFailed,
                    format!("failed to read '{path}': {e}"),
                )
            }
        })
    }

    async fn delete(&self, path: &str) -> Result<bool, AppError> {
        let full = self.resolve(path)?;
        match tokio::fs::remove_file(&full).await {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(AppError::new(
                ErrorCode::FileDeleteFailed,
                format!("failed to delete '{path}': {e}"),
            )),
        }
    }

    async fn exists(&self, path: &str) -> Result<bool, AppError> {
        let full = self.resolve(path)?;
        Ok(full.exists())
    }

    async fn list(&self, prefix: &str) -> Result<Vec<FileInfo>, AppError> {
        let dir = self.resolve_prefix(prefix)?;
        if !dir.exists() {
            return Ok(vec![]);
        }
        let mut entries = Vec::new();
        let mut read_dir = tokio::fs::read_dir(&dir).await.map_err(|e| {
            AppError::new(
                ErrorCode::FileReadFailed,
                format!("failed to list '{prefix}': {e}"),
            )
        })?;
        while let Some(entry) = read_dir.next_entry().await.map_err(|e| {
            AppError::new(
                ErrorCode::FileReadFailed,
                format!("failed to read directory entry: {e}"),
            )
        })? {
            let meta = entry.metadata().await.map_err(|e| {
                AppError::new(
                    ErrorCode::FileReadFailed,
                    format!("failed to read metadata: {e}"),
                )
            })?;
            if meta.file_type().is_symlink() {
                continue;
            }
            let relative = make_relative(&self.root, &entry.path());
            entries.push(FileInfo {
                path: relative,
                size: meta.len(),
                last_modified: meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_secs()),
                content_type: None,
                is_dir: meta.is_dir(),
            });
        }
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(entries)
    }

    async fn metadata(&self, path: &str) -> Result<FileInfo, AppError> {
        let full = self.resolve(path)?;
        let meta = tokio::fs::metadata(&full).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                AppError::new(ErrorCode::FileNotFound, format!("file not found: '{path}'"))
            } else {
                AppError::new(
                    ErrorCode::FileReadFailed,
                    format!("failed to read metadata for '{path}': {e}"),
                )
            }
        })?;
        Ok(FileInfo {
            path: path.to_string(),
            size: meta.len(),
            last_modified: meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs()),
            content_type: None,
            is_dir: meta.is_dir(),
        })
    }
}

fn make_relative(root: &Path, full: &Path) -> String {
    full.strip_prefix(root)
        .unwrap_or(full)
        .to_string_lossy()
        .replace('\\', "/")
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn temp_store() -> (LocalFileStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalFileStore::new(dir.path());
        (store, dir)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rejects_symlinks_inside_store() {
        let (store, dir) = temp_store().await;
        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), dir.path().join("link")).unwrap();
        assert!(store.put("link/value", b"x").await.is_err());
        assert!(!outside.path().join("value").exists());
        assert!(store.list("link").await.is_err());
    }

    #[tokio::test]
    async fn test_put_and_get() {
        let (store, _dir) = temp_store().await;
        store.put("hello.txt", b"world").await.unwrap();
        let data = store.get("hello.txt").await.unwrap();
        assert_eq!(data, b"world");
    }

    #[tokio::test]
    async fn test_put_creates_dirs() {
        let (store, _dir) = temp_store().await;
        store
            .put("a/b/c/deep.txt", b"nested")
            .await
            .unwrap();
        let data = store.get("a/b/c/deep.txt").await.unwrap();
        assert_eq!(data, b"nested");
    }

    #[tokio::test]
    async fn test_get_not_found() {
        let (store, _dir) = temp_store().await;
        let err = store.get("missing.txt").await.unwrap_err();
        assert_eq!(err.code, ErrorCode::FileNotFound);
    }

    #[tokio::test]
    async fn test_delete_existing() {
        let (store, _dir) = temp_store().await;
        store.put("del.txt", b"data").await.unwrap();
        assert!(store.delete("del.txt").await.unwrap());
        assert!(!store.exists("del.txt").await.unwrap());
    }

    #[tokio::test]
    async fn test_delete_missing() {
        let (store, _dir) = temp_store().await;
        assert!(!store.delete("nope.txt").await.unwrap());
    }

    #[tokio::test]
    async fn test_exists() {
        let (store, _dir) = temp_store().await;
        assert!(!store.exists("x.txt").await.unwrap());
        store.put("x.txt", b"").await.unwrap();
        assert!(store.exists("x.txt").await.unwrap());
    }

    #[tokio::test]
    async fn test_list() {
        let (store, _dir) = temp_store().await;
        store.put("dir/a.txt", b"a").await.unwrap();
        store.put("dir/b.txt", b"bb").await.unwrap();

        let items = store.list("dir").await.unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].path, "dir/a.txt");
        assert_eq!(items[1].path, "dir/b.txt");
    }

    #[tokio::test]
    async fn test_list_empty_dir() {
        let (store, _dir) = temp_store().await;
        let items = store.list("nonexistent").await.unwrap();
        assert!(items.is_empty());
    }

    #[tokio::test]
    async fn test_metadata() {
        let (store, _dir) = temp_store().await;
        store.put("meta.txt", b"12345").await.unwrap();
        let info = store.metadata("meta.txt").await.unwrap();
        assert_eq!(info.size, 5);
        assert!(!info.is_dir);
        assert!(info.last_modified.is_some());
    }

    #[tokio::test]
    async fn test_metadata_not_found() {
        let (store, _dir) = temp_store().await;
        let err = store.metadata("missing").await.unwrap_err();
        assert_eq!(err.code, ErrorCode::FileNotFound);
    }

    #[test]
    fn test_store_name() {
        let store = LocalFileStore::new("/tmp/test");
        assert_eq!(store.store_name(), "local");
    }

    // ── Path containment ─────────────────────────────────────────────

    #[test]
    fn test_resolve_plain_relative_path_returns_path_under_root() {
        let store = LocalFileStore::new("/srv/files");
        let full = store.resolve("a/b/c.txt").unwrap();
        assert_eq!(full, Path::new("/srv/files").join("a").join("b").join("c.txt"));
    }

    #[test]
    fn test_resolve_cur_dir_components_are_ignored() {
        let store = LocalFileStore::new("/srv/files");
        let full = store.resolve("./a/./b.txt").unwrap();
        assert_eq!(full, Path::new("/srv/files").join("a").join("b.txt"));
    }

    #[test]
    fn test_resolve_inner_parent_dir_stays_under_root() {
        // `..` that never leaves the root is legitimate normalization.
        let store = LocalFileStore::new("/srv/files");
        let full = store.resolve("a/b/../c.txt").unwrap();
        assert_eq!(full, Path::new("/srv/files").join("a").join("c.txt"));
    }

    #[test]
    fn test_resolve_escaping_parent_dir_returns_path_not_allowed() {
        let store = LocalFileStore::new("/srv/files");
        let err = store.resolve("../../etc/passwd").unwrap_err();
        assert_eq!(err.code, ErrorCode::FilePathNotAllowed);
        assert!(
            err.message.contains("../../etc/passwd"),
            "message should quote the offending input, got: {}",
            err.message
        );
    }

    #[test]
    fn test_resolve_root_relative_path_returns_path_not_allowed() {
        // Must be rejected on Windows too, where `is_absolute()` is false for
        // this form because there is no drive prefix.
        let store = LocalFileStore::new("/srv/files");
        let err = store.resolve("/etc/passwd").unwrap_err();
        assert_eq!(err.code, ErrorCode::FilePathNotAllowed);
    }

    #[test]
    fn test_resolve_empty_path_returns_path_not_allowed() {
        let store = LocalFileStore::new("/srv/files");
        let err = store.resolve("").unwrap_err();
        assert_eq!(err.code, ErrorCode::FilePathNotAllowed);
    }

    #[test]
    fn test_resolve_escape_then_reenter_returns_path_not_allowed() {
        // Rejected even though the result would land back inside the root:
        // a sibling directory named "files" elsewhere is still out of bounds.
        let store = LocalFileStore::new("/srv/files");
        let err = store.resolve("../files/x.txt").unwrap_err();
        assert_eq!(err.code, ErrorCode::FilePathNotAllowed);
    }

    #[test]
    #[cfg(windows)]
    fn test_resolve_windows_drive_prefix_returns_path_not_allowed() {
        // Only Windows parses "C:" as `Component::Prefix`; elsewhere it is an
        // ordinary file name and legitimately stays under the root.
        let store = LocalFileStore::new("/srv/files");
        let err = store.resolve("C:/Windows/system32/config").unwrap_err();
        assert_eq!(err.code, ErrorCode::FilePathNotAllowed);
    }

    #[test]
    fn test_resolve_prefix_empty_returns_root() {
        // `list("")` keeps meaning "the root directory".
        let store = LocalFileStore::new("/srv/files");
        assert_eq!(store.resolve_prefix("").unwrap(), Path::new("/srv/files"));
    }

    #[test]
    fn test_resolve_prefix_escaping_returns_path_not_allowed() {
        let store = LocalFileStore::new("/srv/files");
        let err = store.resolve_prefix("../other").unwrap_err();
        assert_eq!(err.code, ErrorCode::FilePathNotAllowed);
    }

    #[tokio::test]
    async fn test_put_escaping_path_returns_path_not_allowed() {
        let (store, _dir) = temp_store().await;
        let err = store.put("../escape.txt", b"data").await.unwrap_err();
        assert_eq!(err.code, ErrorCode::FilePathNotAllowed);
    }

    #[tokio::test]
    async fn test_put_escaping_path_creates_no_directories() {
        let (store, dir) = temp_store().await;
        let before = std::fs::read_dir(dir.path()).unwrap().count();

        let err = store
            .put("../sneaky/deep/file.txt", b"data")
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::FilePathNotAllowed);

        let after = std::fs::read_dir(dir.path()).unwrap().count();
        assert_eq!(after, before, "validation must run before create_dir_all");
        assert!(
            !dir.path().parent().unwrap().join("sneaky").exists(),
            "no directory may be created outside the root"
        );
    }

    #[tokio::test]
    async fn test_read_operations_reject_escaping_path() {
        let (store, _dir) = temp_store().await;
        assert_eq!(
            store.get("../../etc/passwd").await.unwrap_err().code,
            ErrorCode::FilePathNotAllowed
        );
        assert_eq!(
            store.delete("../../etc/passwd").await.unwrap_err().code,
            ErrorCode::FilePathNotAllowed
        );
        assert_eq!(
            store.exists("../../etc/passwd").await.unwrap_err().code,
            ErrorCode::FilePathNotAllowed
        );
        assert_eq!(
            store.metadata("../../etc/passwd").await.unwrap_err().code,
            ErrorCode::FilePathNotAllowed
        );
        assert_eq!(
            store.list("../../etc").await.unwrap_err().code,
            ErrorCode::FilePathNotAllowed
        );
    }

    #[tokio::test]
    async fn test_list_empty_prefix_lists_root() {
        let (store, _dir) = temp_store().await;
        store.put("top.txt", b"x").await.unwrap();
        let items = store.list("").await.unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].path, "top.txt");
    }
}
