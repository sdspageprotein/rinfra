pub mod builtin;

use rinfra_core::{AppError, ErrorCode, Plugin, RinfraConfig};
use std::collections::HashSet;

/// Shared by startup, built-in dependencies and subsequent config notifications.
/// Do not retain plugin objects or client handles in the file watcher.
#[derive(Default, Clone)]
pub(crate) struct Selection {
    builtins: HashSet<String>,
    application: bool,
}

impl Selection {
    pub(crate) fn contains(&self, name: &str) -> bool {
        self.builtins.contains(name)
    }

    pub(crate) fn validate(&self, cfg: &RinfraConfig) -> Result<(), AppError> {
        rinfra_core::config::validate::validate_selected(
            cfg,
            |name| self.contains(name),
            self.application,
        )
    }
}

#[derive(Default)]
pub(crate) struct SelectedPlugins {
    pub(crate) implementations: Vec<Box<dyn Plugin>>,
    pub(crate) selection: Selection,
}

pub use builtin::JsonCodecPlugin;
pub use builtin::MemoryRateLimiterPlugin;
pub use builtin::builtin_plugins;
pub use builtin::{EnvKeyProviderPlugin, FileKeyProviderPlugin, RotatingKeyProviderPlugin};
pub use builtin::{InMemoryBusPlugin, TrpcPlugin};
#[cfg(feature = "script")]
pub use builtin::{JsScriptPlugin, PythonScriptPlugin, WasmScriptPlugin};

#[cfg(feature = "crypto")]
pub use builtin::AesGcmCryptoPlugin;
#[cfg(feature = "grpc")]
pub use builtin::GrpcPlugin;
#[cfg(feature = "memory-cache")]
pub use builtin::MemoryCachePlugin;
#[cfg(feature = "codec-msgpack")]
pub use builtin::MsgpackCodecPlugin;
#[cfg(all(feature = "memory-cache", feature = "redis"))]
pub use builtin::MultilevelCachePlugin;
#[cfg(feature = "postgres")]
pub use builtin::PostgresStorePlugin;
#[cfg(feature = "codec-protobuf")]
pub use builtin::ProtobufCodecPlugin;
#[cfg(feature = "redis")]
pub use builtin::{RedisCachePlugin, RedisRateLimiterPlugin};

/// Resolve replacements before validating. The CLI and runtime must validate
/// the exact same implementations without building any of their resources.
#[cfg(any(feature = "runtime", test))]
pub(crate) fn configured_plugins(
    config: &RinfraConfig,
    extra_plugins: Vec<Box<dyn Plugin>>,
    replacements: Vec<Box<dyn Plugin>>,
) -> Result<SelectedPlugins, AppError> {
    select_plugins(config, extra_plugins, replacements, true, builtin_plugins())
}

pub(crate) fn select_plugins(
    config: &RinfraConfig,
    extra_plugins: Vec<Box<dyn Plugin>>,
    replacements: Vec<Box<dyn Plugin>>,
    application: bool,
    mut plugins: Vec<Box<dyn Plugin>>,
) -> Result<SelectedPlugins, AppError> {
    let mut replaced = HashSet::new();
    for replacement in replacements {
        let name = &replacement.manifest().name;
        let slot = plugins
            .iter_mut()
            .find(|p| p.manifest().name == *name)
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::PluginNotFound,
                    format!("no built-in plugin named '{name}' in this build"),
                )
            })?;
        if !replaced.insert(name.clone()) {
            return Err(AppError::new(
                ErrorCode::PluginAlreadyRegistered,
                format!("duplicate replacement for '{name}'"),
            ));
        }
        *slot = replacement;
    }
    let selection = Selection {
        builtins: plugins
            .iter()
            .map(|p| &p.manifest().name)
            .filter(|name| !replaced.contains(*name))
            .cloned()
            .collect(),
        application,
    };
    selection.validate(config)?;
    let cfg = &config.plugins;
    for (enabled, name, builtin, slot) in [
        (
            cfg.timer.enabled,
            &cfg.timer.engine,
            "simple",
            "timer.simple",
        ),
        (
            cfg.file_store.enabled,
            &cfg.file_store.backend,
            "local",
            "file_store.local",
        ),
        (cfg.audit.enabled, &cfg.audit.backend, "file", "audit.file"),
    ] {
        if enabled
            && extra_plugins.is_empty()
            && !replaced.contains(slot)
            && (name != builtin || !plugins.iter().any(|p| p.manifest().name == slot))
        {
            return Err(AppError::new(
                ErrorCode::ConfigValidationFailed,
                format!(
                    "no provider for {} '{name}'",
                    slot.split('.').next().unwrap()
                ),
            ));
        }
    }
    if cfg.script.wasm.enabled
        && extra_plugins.is_empty()
        && !plugins.iter().any(|p| p.manifest().name == "script.wasm")
    {
        return Err(AppError::new(
            ErrorCode::ConfigValidationFailed,
            "no WASM provider",
        ));
    }
    for plugin in extra_plugins {
        let name = &plugin.manifest().name;
        if plugins.iter().any(|p| p.manifest().name == *name) {
            return Err(AppError::new(
                ErrorCode::PluginAlreadyRegistered,
                format!("duplicate plugin '{name}', use replace_plugin for built-ins"),
            ));
        }
        plugins.push(plugin);
    }

    for plugin in &plugins {
        plugin.validate(config).map_err(|e| {
            AppError::new(
                ErrorCode::ConfigValidationFailed,
                format!(
                    "plugin '{}' configuration failed: {e}",
                    plugin.manifest().name
                ),
            )
        })?;
    }
    Ok(SelectedPlugins {
        implementations: plugins,
        selection,
    })
}

#[cfg(test)]
mod tests {
    use super::configured_plugins;
    use rinfra_core::{AppError, ErrorCode, Plugin, PluginContext, PluginManifest, RinfraConfig};

    struct CustomLock(PluginManifest);

    #[async_trait::async_trait]
    impl Plugin for CustomLock {
        fn manifest(&self) -> &PluginManifest {
            &self.0
        }

        fn validate(&self, config: &RinfraConfig) -> Result<(), AppError> {
            if config.plugins.lock.backend != "custom" {
                return Err(AppError::new(
                    ErrorCode::InvalidArgument,
                    "custom lock required",
                ));
            }
            Ok(())
        }

        async fn build(&self, _: &mut PluginContext) -> Result<(), AppError> {
            panic!("preflight must not open resources")
        }
    }

    fn replacement(name: &str) -> Box<dyn Plugin> {
        Box::new(CustomLock(PluginManifest::new(name, "1", "test")))
    }

    #[test]
    fn preflight_uses_the_selected_implementation_without_building_it() {
        let mut config = RinfraConfig::default();
        config.plugins.lock.enabled = true;
        config.plugins.lock.backend = "custom".into();
        let check = |cfg: &RinfraConfig, plugins| configured_plugins(cfg, vec![], plugins);
        assert!(check(&config, vec![]).is_err());
        assert!(check(&config, vec![replacement("lock")]).is_ok());
        assert_eq!(
            check(&config, vec![replacement("missing")])
                .err()
                .unwrap()
                .code,
            ErrorCode::PluginNotFound
        );
        assert_eq!(
            check(&config, vec![replacement("lock"), replacement("lock")])
                .err()
                .unwrap()
                .code,
            ErrorCode::PluginAlreadyRegistered
        );
        config.plugins.lock.backend = "memory".into();
        let error = check(&config, vec![replacement("lock")]).err().unwrap();
        assert!(error.message.contains("custom lock required"));
    }

    #[test]
    fn unavailable_builtin_providers_fail_during_preflight() {
        let mut config = RinfraConfig::default();
        config.plugins.crypto.file.enabled = true;
        assert!(configured_plugins(&config, vec![], vec![]).is_err());
        config.plugins.crypto.file.enabled = false;
        config.plugins.script.wasm.enabled = true;
        assert!(configured_plugins(&config, vec![], vec![]).is_err());
    }
}
