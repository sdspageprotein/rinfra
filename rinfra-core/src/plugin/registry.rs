use std::time::Duration;

use tracing::{error, info, warn};

use super::{Plugin, PluginContext, PluginManifest};
use crate::error::{AppError, ErrorCode};

use super::context::ShutdownHookFn;

pub struct PluginRegistry {
    manifests: Vec<PluginManifest>,
    stop_hooks: Vec<Box<dyn FnOnce() + Send>>,
    drain_hooks: Vec<ShutdownHookFn>,
    shutdown_hooks: Vec<ShutdownHookFn>,
}

impl PluginRegistry {
    pub fn new() -> Self {
        Self {
            manifests: Vec::new(),
            stop_hooks: Vec::new(),
            drain_hooks: Vec::new(),
            shutdown_hooks: Vec::new(),
        }
    }

    /// Build borrowed plugins. The owner handles Plugin::shutdown, while
    /// registered context hooks are still managed by this registry.
    pub async fn build_all(
        &mut self,
        plugins: &[Box<dyn Plugin>],
        ctx: &mut PluginContext,
    ) -> Result<(), AppError> {
        for plugin in plugins {
            self.build_one(plugin.as_ref(), ctx).await?;
        }
        ctx.resolve_defaults()
    }

    /// Take ownership so each plugin can shut down before its own resources
    /// and dependencies are released, including on a later startup failure.
    pub async fn build_owned(
        &mut self,
        plugins: Vec<Box<dyn Plugin>>,
        ctx: &mut PluginContext,
    ) -> Result<(), AppError> {
        for plugin in plugins {
            self.build_one(plugin.as_ref(), ctx).await?;
            self.shutdown_hooks.push(Box::new(move || {
                Box::pin(async move { plugin.shutdown().await })
            }));
        }
        ctx.resolve_defaults()
    }

    async fn build_one(
        &mut self,
        plugin: &dyn Plugin,
        ctx: &mut PluginContext,
    ) -> Result<(), AppError> {
        let name = &plugin.manifest().name;
        if self.get(name).is_some() {
            return Err(AppError::new(
                ErrorCode::PluginAlreadyRegistered,
                format!("duplicate plugin '{name}'"),
            ));
        }
        info!(plugin = %name, "building plugin");
        let result = plugin.build(ctx).await;
        self.collect_hooks(ctx);
        result.map_err(|e| {
            error!(plugin = %name, error = %e, "plugin build failed");
            AppError::new(
                ErrorCode::PluginInitFailed,
                format!("plugin '{name}' build failed: {e}"),
            )
        })?;
        self.manifests.push(plugin.manifest().clone());
        Ok(())
    }

    /// Adopt hooks registered by the host before building dependent plugins.
    pub fn collect_hooks(&mut self, ctx: &mut PluginContext) {
        self.stop_hooks.append(&mut ctx.stop_hooks);
        self.drain_hooks.append(&mut ctx.drain_hooks);
        self.shutdown_hooks.append(&mut ctx.shutdown_hooks);
    }

    pub fn list(&self) -> &[PluginManifest] {
        &self.manifests
    }

    pub fn get(&self, name: &str) -> Option<&PluginManifest> {
        self.manifests.iter().find(|m| m.name == name)
    }

    pub fn len(&self) -> usize {
        self.manifests.len()
    }

    pub fn is_empty(&self) -> bool {
        self.manifests.is_empty()
    }

    /// Stop intake alongside network listeners. Safe to call again on cleanup.
    pub fn stop_accepting(&mut self) {
        for stop in self.stop_hooks.drain(..).rev() {
            stop();
        }
    }

    pub async fn shutdown_all(&mut self, deadline: Duration) -> Result<(), AppError> {
        self.stop_accepting();
        info!(
            drain = self.drain_hooks.len(),
            cleanup = self.shutdown_hooks.len(),
            "running shutdown hooks"
        );
        let hooks = self
            .drain_hooks
            .drain(..)
            .rev()
            .chain(self.shutdown_hooks.drain(..).rev());
        let mut first_error = None;
        for hook in hooks {
            match tokio::time::timeout(deadline, hook()).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    error!(error = %e, "shutdown hook failed");
                    first_error.get_or_insert_with(|| {
                        AppError::new(
                            ErrorCode::PluginShutdownFailed,
                            format!("shutdown hook failed: {e}"),
                        )
                    });
                }
                Err(_) => {
                    warn!("shutdown hook timed out");
                    first_error.get_or_insert_with(|| {
                        AppError::new(ErrorCode::PluginShutdownTimeout, "shutdown hook timed out")
                    });
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

impl Default for PluginRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RinfraConfig;
    use crate::plugin::Plugin;
    use async_trait::async_trait;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct DummyPlugin {
        manifest: PluginManifest,
        build_called: Arc<AtomicBool>,
        should_fail: bool,
    }

    impl DummyPlugin {
        fn new(name: &str) -> Self {
            Self {
                manifest: PluginManifest::new(name, "0.1.0", "test"),
                build_called: Arc::new(AtomicBool::new(false)),
                should_fail: false,
            }
        }

        fn failing(name: &str) -> Self {
            Self {
                should_fail: true,
                ..Self::new(name)
            }
        }
    }

    #[async_trait]
    impl Plugin for DummyPlugin {
        fn manifest(&self) -> &PluginManifest {
            &self.manifest
        }

        async fn build(&self, _ctx: &mut PluginContext) -> Result<(), AppError> {
            if self.should_fail {
                return Err(AppError::new(ErrorCode::Internal, "forced failure"));
            }
            self.build_called.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_build_all_calls_build() {
        let mut reg = PluginRegistry::new();
        let p = DummyPlugin::new("alpha");
        let flag = p.build_called.clone();
        let plugins: Vec<Box<dyn Plugin>> = vec![Box::new(p)];
        let mut ctx = PluginContext::new(RinfraConfig::default());
        reg.build_all(&plugins, &mut ctx).await.unwrap();
        assert!(flag.load(Ordering::SeqCst));
        assert_eq!(reg.len(), 1);
        assert!(reg.get("alpha").is_some());
    }

    #[tokio::test]
    async fn test_build_all_returns_error_on_failure() {
        let mut reg = PluginRegistry::new();
        let plugins: Vec<Box<dyn Plugin>> = vec![Box::new(DummyPlugin::failing("bad"))];
        let mut ctx = PluginContext::new(RinfraConfig::default());
        let result = reg.build_all(&plugins, &mut ctx).await;
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().code, ErrorCode::PluginInitFailed);
    }

    #[tokio::test]
    async fn test_shutdown_all_runs_hooks() {
        let called = Arc::new(AtomicBool::new(false));
        let flag = called.clone();
        let mut reg = PluginRegistry::new();
        let plugins: Vec<Box<dyn Plugin>> = vec![Box::new(DummyPlugin::new("alpha"))];
        let mut ctx = PluginContext::new(RinfraConfig::default());
        ctx.add_shutdown_hook(move || {
            let flag = flag.clone();
            async move {
                flag.store(true, Ordering::SeqCst);
                Ok(())
            }
        });
        reg.build_all(&plugins, &mut ctx).await.unwrap();
        reg.shutdown_all(Duration::from_secs(5)).await.unwrap();
        assert!(called.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn failed_build_keeps_hooks_and_cleanup_continues_after_shutdown_error() {
        use std::sync::Mutex;
        struct Recorder(PluginManifest, Arc<Mutex<Vec<String>>>);

        #[async_trait]
        impl Plugin for Recorder {
            fn manifest(&self) -> &PluginManifest {
                &self.0
            }

            async fn build(&self, ctx: &mut PluginContext) -> Result<(), AppError> {
                let name = self.0.name.clone();
                let events = self.1.clone();
                ctx.add_stop_hook(move || events.lock().unwrap().push(format!("stop {name}")));
                let name = self.0.name.clone();
                let events = self.1.clone();
                ctx.add_drain_hook(move || async move {
                    events.lock().unwrap().push(format!("drain {name}"));
                    Ok(())
                });
                let name = self.0.name.clone();
                let events = self.1.clone();
                ctx.add_shutdown_hook(move || async move {
                    events.lock().unwrap().push(format!("hook {name}"));
                    Ok(())
                });
                if self.0.name == "failed" {
                    return Err(AppError::new(ErrorCode::Internal, "build failed"));
                }
                Ok(())
            }

            async fn shutdown(&self) -> Result<(), AppError> {
                self.1
                    .lock()
                    .unwrap()
                    .push(format!("shutdown {}", self.0.name));
                Err(AppError::new(ErrorCode::Internal, "shutdown failed"))
            }
        }

        let events = Arc::new(Mutex::new(vec![]));
        let plugins = ["ready", "failed"]
            .into_iter()
            .map(|name| {
                Box::new(Recorder(PluginManifest::new(name, "1", ""), events.clone()))
                    as Box<dyn Plugin>
            })
            .collect();
        let mut reg = PluginRegistry::new();
        let mut ctx = PluginContext::new(RinfraConfig::default());
        assert!(reg.build_owned(plugins, &mut ctx).await.is_err());
        assert_eq!(
            reg.shutdown_all(Duration::from_secs(1))
                .await
                .unwrap_err()
                .code,
            ErrorCode::PluginShutdownFailed
        );
        reg.shutdown_all(Duration::from_secs(1)).await.unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            [
                "stop failed",
                "stop ready",
                "drain failed",
                "drain ready",
                "hook failed",
                "shutdown ready",
                "hook ready"
            ]
        );
    }

    #[test]
    fn test_empty_registry() {
        let reg = PluginRegistry::new();
        assert!(reg.is_empty());
        assert_eq!(reg.len(), 0);
    }

    #[tokio::test]
    async fn test_list_manifests() {
        let mut reg = PluginRegistry::new();
        let plugins: Vec<Box<dyn Plugin>> = vec![
            Box::new(DummyPlugin::new("a")),
            Box::new(DummyPlugin::new("b")),
        ];
        let mut ctx = PluginContext::new(RinfraConfig::default());
        reg.build_all(&plugins, &mut ctx).await.unwrap();
        assert_eq!(reg.list().len(), 2);
    }
}
