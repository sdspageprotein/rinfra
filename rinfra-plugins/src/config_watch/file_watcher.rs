use crate::plugin::Selection;
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use rinfra_core::config::RinfraConfig;
use rinfra_core::config::watch::{ConfigWatcher, OnConfigReload};
use rinfra_core::error::{AppError, ErrorCode};
use tracing::{debug, error, info};

/// Watches a YAML config file for changes by polling its modification time.
///
/// Uses filesystem polling instead of `inotify`/`FSEvents` for maximum
/// portability across platforms (Windows, Linux, macOS) and container
/// environments.
pub struct FileConfigWatcher {
    config_path: PathBuf,
    selection: Option<Selection>,
    poll_interval: Duration,
    handlers: Arc<StdMutex<Vec<Arc<dyn OnConfigReload>>>>,
    task: StdMutex<Option<tokio::task::JoinHandle<()>>>,
}

impl FileConfigWatcher {
    pub fn new(config_path: impl Into<PathBuf>, poll_interval_secs: u64) -> Self {
        Self {
            config_path: config_path.into(),
            selection: None,
            poll_interval: Duration::from_secs(poll_interval_secs.max(1)),
            handlers: Arc::new(StdMutex::new(Vec::new())),
            task: StdMutex::new(None),
        }
    }

    pub(crate) fn stop_polling(&self) {
        if let Some(task) = self.task.lock().unwrap().take() {
            task.abort();
        }
    }

    pub(crate) fn with_selection(mut self, selection: Option<Selection>) -> Self {
        self.selection = selection;
        self
    }
}

fn read_mtime(path: &PathBuf) -> Option<SystemTime> {
    std::fs::metadata(path).ok().and_then(|m| m.modified().ok())
}

fn parse_config(path: &PathBuf, selection: Option<&Selection>) -> Result<RinfraConfig, AppError> {
    crate::config::load_with_env(path)
        .and_then(|config| {
            match selection {
                Some(selected) => selected.validate(&config)?,
                None => rinfra_core::config::validate(&config)?,
            }
            Ok(config)
        })
        .map_err(|error| AppError::new(ErrorCode::ConfigReloadFailed, error.to_string()))
}

#[async_trait]
impl ConfigWatcher for FileConfigWatcher {
    fn watcher_name(&self) -> &str {
        "file"
    }

    fn add_handler(&self, handler: Arc<dyn OnConfigReload>) {
        self.handlers.lock().unwrap().push(handler);
    }

    async fn start(&self) -> Result<(), AppError> {
        let mut task = self.task.lock().unwrap();
        if task.as_ref().is_some_and(|handle| !handle.is_finished()) {
            return Ok(());
        }

        let path = self.config_path.clone();
        let interval = self.poll_interval;
        let selection = self.selection.clone();
        let handlers = self.handlers.clone();

        info!(path = %path.display(), poll_secs = interval.as_secs(), "config watcher started");

        let mut last_mtime = read_mtime(&path);
        *task = Some(tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let current = read_mtime(&path);
                if current.is_none() || current == last_mtime {
                    continue;
                }
                last_mtime = current;
                debug!(path = %path.display(), "config file changed");
                match parse_config(&path, selection.as_ref()) {
                    Ok(new_config) => {
                        let snapshot = handlers.lock().unwrap().clone();
                        for handler in &snapshot {
                            handler.on_reload(&new_config).await;
                        }
                        info!(
                            handlers = snapshot.len(),
                            "configuration change handlers notified"
                        );
                    }
                    Err(e) => error!("config reload failed: {e}"),
                }
            }
        }));

        Ok(())
    }

    async fn stop(&self) -> Result<(), AppError> {
        self.stop_polling();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    struct CountingHandler {
        count: AtomicU32,
    }

    #[async_trait]
    impl OnConfigReload for CountingHandler {
        async fn on_reload(&self, _new_config: &RinfraConfig) {
            self.count.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn test_watcher_name() {
        let w = FileConfigWatcher::new("test.yaml", 1);
        assert_eq!(w.watcher_name(), "file");
    }

    #[tokio::test]
    async fn test_add_handler() {
        let w = FileConfigWatcher::new("test.yaml", 1);
        let h: Arc<dyn OnConfigReload> = Arc::new(CountingHandler {
            count: AtomicU32::new(0),
        });
        w.add_handler(h);
        assert_eq!(w.handlers.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_stop_before_start() {
        let w = FileConfigWatcher::new("test.yaml", 1);
        w.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_detects_file_change() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("rinfra.yaml");

        let initial = RinfraConfig::default();
        let yaml = serde_yaml::to_string(&initial).unwrap();
        std::fs::write(&config_path, &yaml).unwrap();

        let handler = Arc::new(CountingHandler {
            count: AtomicU32::new(0),
        });

        let watcher = FileConfigWatcher::new(&config_path, 1);
        watcher.add_handler(handler.clone());
        watcher.start().await.unwrap();
        watcher.stop().await.unwrap();
        watcher.start().await.unwrap();

        // Wait for the first poll to establish baseline.
        tokio::time::sleep(Duration::from_millis(1500)).await;

        // Touch the file to trigger change.
        std::fs::write(&config_path, &yaml).unwrap();
        tokio::time::sleep(Duration::from_millis(2000)).await;

        assert!(handler.count.load(Ordering::SeqCst) >= 1);

        watcher.stop().await.unwrap();
    }

    #[test]
    fn test_parse_config_valid() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.yaml");
        let cfg = RinfraConfig::default();
        let yaml = serde_yaml::to_string(&cfg).unwrap();
        std::fs::write(&path, &yaml).unwrap();

        let result = parse_config(&path, None);
        assert!(result.is_ok());
    }

    #[test]
    fn reload_uses_the_embedded_host_selection() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("embedded.yaml");
        std::fs::write(
            &path,
            "plugins: {net: {listeners: [{name: bad, protocol: http, bind: ''}]}}",
        )
        .unwrap();
        let config = crate::config::load_from_file(&path).unwrap();
        let selected =
            crate::plugin::select_plugins(&config, vec![], vec![], false, crate::builtin_plugins())
                .unwrap();
        assert!(parse_config(&path, None).is_err());
        let updated = parse_config(&path, Some(&selected.selection)).unwrap();
        assert_eq!(updated.config_path, path.display().to_string());
        std::fs::write(
            &path,
            "plugins: {ratelimit: {memory: {enabled: true, burst_size: 0}}}",
        )
        .unwrap();
        assert!(parse_config(&path, Some(&selected.selection)).is_err());
    }

    #[test]
    fn test_parse_config_invalid() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.yaml");
        std::fs::write(&path, "{{{{invalid yaml").unwrap();

        let result = parse_config(&path, None);
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().code, ErrorCode::ConfigReloadFailed);
    }
}
