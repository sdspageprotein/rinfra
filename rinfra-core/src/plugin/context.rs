use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::appstate::{AppState, HealthCheckerRegistry};
use crate::cache::Cache;
use crate::cluster::NodeRegistry;
use crate::codec::{Codec, CodecRegistry};
use crate::config::{MqBackend, RinfraConfig};
use crate::error::{AppError, ErrorCode};
use crate::instances::NamedInstances;
use crate::mq::MessageBus;
use crate::plugin::HealthCheckable;
use crate::ratelimit::RateLimiter;
use crate::store::{DbConnection, Store, StoreRegistry};

pub type ShutdownHookFn =
    Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = Result<(), AppError>> + Send>> + Send>;

type DeferredBinding = Box<dyn FnOnce(&mut PluginContext) -> Result<(), AppError> + Send>;

/// A route bound explicitly to one listener, independent of listener order.
pub struct ListenerRouter {
    pub listener: String,
    pub router: Box<dyn Any + Send>,
}

/// Build-phase context passed to each plugin's `build()` method.
/// Plugins register components here; the runtime later converts
/// them into `AppState`.
pub struct PluginContext {
    config: RinfraConfig,
    pub(crate) stop_hooks: Vec<Box<dyn FnOnce() + Send>>,
    pub(crate) drain_hooks: Vec<ShutdownHookFn>,
    pub(crate) shutdown_hooks: Vec<ShutdownHookFn>,
    db_bindings: HashMap<TypeId, fn(&mut Self)>,
    deferred: Vec<DeferredBinding>,
    codecs: CodecRegistry,
    routers: Vec<Box<dyn Any + Send>>,
    extensions: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
}

impl PluginContext {
    pub fn new(config: RinfraConfig) -> Self {
        Self {
            config,
            stop_hooks: Vec::new(),
            drain_hooks: Vec::new(),
            shutdown_hooks: Vec::new(),
            db_bindings: HashMap::new(),
            deferred: Vec::new(),
            codecs: CodecRegistry::new(),
            routers: Vec::new(),
            extensions: HashMap::new(),
        }
    }

    pub fn config(&self) -> &RinfraConfig {
        &self.config
    }

    // --- generic type-map ---

    pub fn set<T: Send + Sync + 'static>(&mut self, val: T) {
        self.extensions.insert(TypeId::of::<T>(), Box::new(val));
    }

    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.extensions
            .get(&TypeId::of::<T>())
            .and_then(|b| b.downcast_ref::<T>())
    }

    pub fn get_mut<T: Send + Sync + 'static>(&mut self) -> Option<&mut T> {
        self.extensions
            .get_mut(&TypeId::of::<T>())
            .and_then(|b| b.downcast_mut::<T>())
    }

    /// Remove only the unqualified binding. Named instances stay available.
    pub fn remove<T: Send + Sync + 'static>(&mut self) {
        self.extensions.remove(&TypeId::of::<T>());
    }

    /// Register a typed extension without replacing another plugin's instance.
    /// Use register_db, register_cache or register_ratelimiter for services
    /// that also participate in default selection.
    pub fn register_named<T: Send + Sync + 'static>(
        &mut self,
        name: &str,
        value: T,
    ) -> Result<(), AppError> {
        self.extensions
            .entry(TypeId::of::<NamedInstances<T>>())
            .or_insert_with(|| Box::new(NamedInstances::<T>::new()))
            .downcast_mut::<NamedInstances<T>>()
            .expect("type map entry matches its TypeId")
            .insert(name, value)
    }

    /// Look up a named instance by its exact registered Rust type.
    pub fn get_named<T: Send + Sync + 'static>(&self, name: &str) -> Option<&T> {
        self.get::<NamedInstances<T>>()?.get(name)
    }

    pub fn db_named(&self, name: &str) -> Option<&Arc<dyn DbConnection>> {
        self.get_named(name)
    }

    /// Concrete handle for the resolved default, never another database of this type.
    pub fn default_db_as<T: DbConnection>(&self) -> Option<&Arc<T>> {
        self.get::<StoreRegistry>()?.typed_default(self.get()?)
    }

    pub fn cache_named(&self, name: &str) -> Option<&Arc<dyn Cache>> {
        self.get_named(name)
    }

    pub fn ratelimiter_named(&self, name: &str) -> Option<&Arc<dyn RateLimiter>> {
        self.get_named(name)
    }

    // --- well-known convenience setters/getters ---

    pub fn set_cache(&mut self, cache: Arc<dyn Cache>) {
        self.set(cache);
    }

    pub fn cache(&self) -> Option<&Arc<dyn Cache>> {
        self.get::<Arc<dyn Cache>>()
    }

    pub fn set_store(&mut self, store: Arc<dyn Store>) {
        self.set(store);
    }

    pub fn set_message_bus(&mut self, bus: Arc<dyn MessageBus>) {
        self.set(bus);
    }

    pub fn set_ratelimiter(&mut self, limiter: Arc<dyn RateLimiter>) {
        self.set(limiter);
    }

    pub fn set_node_registry(&mut self, registry: Arc<dyn NodeRegistry>) {
        self.set(registry);
    }

    pub fn set_db(&mut self, db: Arc<dyn DbConnection>) {
        self.set(db);
    }

    /// Named handles are immediately usable during build. Default handles
    /// are published only once all providers have registered.
    pub fn register_db(&mut self, name: &str, db: Arc<dyn DbConnection>) -> Result<(), AppError> {
        self.register_named(name, db)?;
        self.get_mut::<StoreRegistry>()
            .expect("just registered")
            .default_name = None;
        self.remove::<Arc<dyn DbConnection>>();
        self.remove::<Arc<dyn Store>>();
        Ok(())
    }

    /// Register a named database with both generic and concrete access.
    pub fn register_typed_db<T: DbConnection>(
        &mut self,
        name: &str,
        db: Arc<T>,
    ) -> Result<(), AppError> {
        self.register_db(name, db.clone())?;
        self.register_named(name, db)?;
        self.remove::<Arc<T>>();
        self.db_bindings.insert(TypeId::of::<Arc<T>>(), |ctx| {
            let Some(instances) = ctx.get::<NamedInstances<Arc<T>>>() else {
                return;
            };
            // Never substitute a different pool when a default is pinned.
            let selected = if ctx.config.plugins.store.default.is_some() {
                ctx.default_db_as::<T>()
            } else if instances.len() == 1 {
                instances.entries.values().next()
            } else {
                None
            };
            if let Some(store) = selected.cloned() {
                ctx.set(store);
            } else {
                ctx.remove::<Arc<T>>();
            }
        });
        Ok(())
    }

    fn publish_databases(&mut self) {
        let Some(stores) = self.get::<StoreRegistry>() else {
            return;
        };
        let cfg = &self.config.plugins.store;
        let selected = cfg.default.clone().or_else(|| {
            if stores.len() != 1 {
                return None;
            }
            let name = stores.entries.keys().next()?;
            // A failed optional connection must never redirect writes.
            if (cfg.postgres.enabled && name != "postgres")
                || (cfg.mysql.enabled && name != "mysql")
                || (cfg.sqlite.enabled && name != "sqlite")
            {
                return None;
            }
            Some(name.clone())
        });
        let db = selected
            .as_deref()
            .and_then(|name| stores.get(name))
            .cloned();
        let registry = self.get_mut::<StoreRegistry>().expect("registry exists");
        if let Some(db) = db {
            registry.default_name = selected;
            self.set_store(db.clone());
            self.set_db(db);
        } else {
            registry.default_name = None;
            self.remove::<Arc<dyn DbConnection>>();
            self.remove::<Arc<dyn Store>>();
        }
        let bindings = std::mem::take(&mut self.db_bindings);
        for bind in bindings.values() {
            bind(self);
        }
        self.db_bindings = bindings;
    }

    pub fn register_cache(&mut self, name: &str, cache: Arc<dyn Cache>) -> Result<(), AppError> {
        self.register_named(name, cache.clone())?;
        if self.select_default::<Arc<dyn Cache>>(
            name,
            self.config.plugins.cache.default.as_deref(),
            &["multilevel", "redis", "memory"],
        ) {
            self.set_cache(cache);
        }
        Ok(())
    }

    pub fn register_ratelimiter(
        &mut self,
        name: &str,
        limiter: Arc<dyn RateLimiter>,
    ) -> Result<(), AppError> {
        self.register_named(name, limiter.clone())?;
        if self.select_default::<Arc<dyn RateLimiter>>(
            name,
            self.config.plugins.ratelimit.default.as_deref(),
            &["redis", "memory"],
        ) {
            self.set_ratelimiter(limiter);
        }
        Ok(())
    }

    fn select_default<T: Send + Sync + 'static>(
        &self,
        name: &str,
        requested: Option<&str>,
        priority: &[&str],
    ) -> bool {
        if let Some(requested) = requested {
            return requested == name;
        }
        match priority
            .iter()
            .find(|key| self.get_named::<T>(key).is_some())
        {
            Some(preferred) => *preferred == name,
            None => self.get::<T>().is_none(),
        }
    }

    /// Construct a business extension after all providers and default
    /// selections are available. Runs in registration order, before serving.
    /// The returned extension must have its own type. Use a newtype for
    /// business clients and explicit plugin replacement for providers.
    pub fn bind_after_resolve<T: Send + Sync + 'static>(
        &mut self,
        build: impl FnOnce(&PluginContext) -> Result<T, AppError> + Send + 'static,
    ) {
        self.deferred.push(Box::new(move |ctx| {
            let ty = TypeId::of::<T>();
            if ctx.extensions.contains_key(&ty)
                || ctx.db_bindings.contains_key(&ty)
                || ty == TypeId::of::<Arc<dyn DbConnection>>()
                || ty == TypeId::of::<Arc<dyn Store>>()
            {
                return Err(AppError::new(
                    ErrorCode::PluginAlreadyRegistered,
                    format!(
                        "deferred binding cannot replace {}. Use a distinct client type",
                        std::any::type_name::<T>()
                    ),
                ));
            }
            let value = build(ctx)?;
            ctx.set(value);
            Ok(())
        }));
    }

    /// Resolve explicit choices after all custom plugins have registered.
    /// A legacy setter in a later plugin must not silently override a pin.
    pub fn resolve_defaults(&mut self) -> Result<(), AppError> {
        let missing = |kind: &str, name: &str| {
            AppError::new(
                ErrorCode::ConfigValidationFailed,
                format!("plugins.{kind}.default '{name}' is unavailable"),
            )
        };
        self.validate_required_services()?;
        if let Some(name) = &self.config.plugins.store.default
            && self.db_named(name).is_none()
        {
            return Err(missing("store", name));
        }
        self.publish_databases();
        if let Some(name) = &self.config.plugins.cache.default {
            let cache = self
                .cache_named(name)
                .cloned()
                .ok_or_else(|| missing("cache", name))?;
            self.set_cache(cache);
        }
        if let Some(name) = &self.config.plugins.ratelimit.default {
            let limiter = self
                .ratelimiter_named(name)
                .cloned()
                .ok_or_else(|| missing("ratelimit", name))?;
            self.set_ratelimiter(limiter);
        }
        for bind in std::mem::take(&mut self.deferred) {
            bind(self)?;
        }
        Ok(())
    }

    /// Check registered capabilities, including those supplied by custom plugins.
    /// Feature-gated plugins may have been absent from the build entirely.
    fn validate_required_services(&self) -> Result<(), AppError> {
        let cfg = &self.config.plugins;
        let mut missing = Vec::new();
        for (name, enabled, required) in [
            (
                "postgres",
                cfg.store.postgres.enabled,
                cfg.store.postgres.required,
            ),
            ("mysql", cfg.store.mysql.enabled, cfg.store.mysql.required),
            (
                "sqlite",
                cfg.store.sqlite.enabled,
                cfg.store.sqlite.required,
            ),
        ] {
            if enabled && required && self.db_named(name).is_none() {
                missing.push(format!("store.{name}"));
            }
        }
        if cfg.cache.redis.enabled
            && cfg.cache.redis.required
            && self.cache_named("redis").is_none()
        {
            missing.push("cache.redis".into());
        }
        if cfg.ratelimit.redis.enabled
            && cfg.ratelimit.redis.required
            && self.ratelimiter_named("redis").is_none()
        {
            missing.push("ratelimit.redis".into());
        }
        if self.get::<Arc<dyn MessageBus>>().is_none() {
            match cfg.mq.backend {
                MqBackend::Nats => missing.push("mq.nats".into()),
                MqBackend::RedisStreams => missing.push("mq.redis_streams".into()),
                MqBackend::None | MqBackend::Memory => {}
            }
        }
        if cfg.timer.enabled
            && self
                .get::<crate::TimerEngineRegistry>()
                .and_then(|r| r.get(&cfg.timer.engine))
                .is_none()
        {
            missing.push(format!("timer.{}", cfg.timer.engine));
        }
        if cfg.file_store.enabled
            && self
                .get::<Arc<dyn crate::FileStore>>()
                .is_none_or(|s| s.store_name() != cfg.file_store.backend)
        {
            missing.push(format!("file_store.{}", cfg.file_store.backend));
        }
        if cfg.audit.enabled
            && self
                .get::<Arc<dyn crate::AuditLogger>>()
                .is_none_or(|s| s.logger_name() != cfg.audit.backend)
        {
            missing.push(format!("audit.{}", cfg.audit.backend));
        }
        for (name, enabled) in [
            ("python", cfg.script.python.enabled),
            ("js", cfg.script.js.enabled),
            ("wasm", cfg.script.wasm.enabled),
        ] {
            if enabled
                && self
                    .get::<crate::ScriptEngineRegistry>()
                    .and_then(|r| r.get(name))
                    .is_none()
            {
                missing.push(format!("script.{name}"));
            }
        }
        if cfg.http_client.enabled && self.get::<Arc<dyn crate::HttpClient>>().is_none() {
            missing.push("http_client".into());
        }
        if missing.is_empty() {
            return Ok(());
        }
        Err(AppError::new(
            ErrorCode::ConfigValidationFailed,
            format!(
                "missing required services [{}], enable the corresponding features or register a provider",
                missing.join(", ")
            ),
        ))
    }

    // --- health checkers ---

    pub fn add_health_checker(&mut self, checker: Arc<dyn HealthCheckable>) {
        let registry = self.get_mut::<HealthCheckerRegistry>().map(|r| {
            r.register(checker.clone());
        });
        if registry.is_none() {
            let mut reg = HealthCheckerRegistry::new();
            reg.register(checker);
            self.set(reg);
        }
    }

    // --- codecs ---

    pub fn add_codec(&mut self, codec: Box<dyn Codec>) -> Result<(), AppError> {
        self.codecs.register(codec)
    }

    // --- routers (framework-agnostic via type erasure) ---

    /// Register a framework-specific router (e.g. `axum::Router`).
    /// The runtime downcasts to the expected concrete type.
    pub fn add_router<R: Any + Send + 'static>(&mut self, router: R) {
        self.routers.push(Box::new(router));
    }

    /// Target one named HTTP listener. Unqualified routers require a single HTTP listener.
    pub fn add_router_for<R: Any + Send + 'static>(
        &mut self,
        listener: impl Into<String>,
        router: R,
    ) {
        self.add_router(ListenerRouter {
            listener: listener.into(),
            router: Box::new(router),
        });
    }

    // --- shutdown hooks ---

    /// Signal background producers to stop accepting new work. Keep this
    /// synchronous callback nonblocking and leave resources available.
    pub fn add_stop_hook(&mut self, f: impl FnOnce() + Send + 'static) {
        self.stop_hooks.push(Box::new(f));
    }

    /// Wait for in-flight work before any plugin or resource is shut down.
    pub fn add_drain_hook<F, Fut>(&mut self, f: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), AppError>> + Send + 'static,
    {
        self.drain_hooks.push(Box::new(move || Box::pin(f())));
    }

    /// Release resources after all drain hooks have run.
    pub fn add_shutdown_hook<F, Fut>(&mut self, f: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), AppError>> + Send + 'static,
    {
        self.shutdown_hooks.push(Box::new(move || Box::pin(f())));
    }

    /// Consume the context and produce `(AppState, Vec<Box<dyn Any + Send>>)`.
    pub fn into_app_parts(mut self) -> (AppState, Vec<Box<dyn Any + Send>>) {
        // Direct users of PluginContext may assemble state without a registry.
        self.publish_databases();
        let mut state = AppState::new(self.config);

        if !self.codecs.list_names().is_empty() {
            state.set(self.codecs);
        }

        for (k, v) in self.extensions.drain() {
            state.extensions_mut().insert(k, v);
        }

        (state, self.routers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_context_config_access() {
        let mut config = RinfraConfig::default();
        config.app.name = "test".to_string();
        let ctx = PluginContext::new(config);
        assert_eq!(ctx.config().app.name, "test");
    }

    #[test]
    fn test_context_extension_roundtrip() {
        let mut ctx = PluginContext::new(RinfraConfig::default());
        ctx.set::<String>("hello".to_string());
        assert_eq!(ctx.get::<String>(), Some(&"hello".to_string()));
    }

    #[test]
    fn test_context_extension_missing() {
        let ctx = PluginContext::new(RinfraConfig::default());
        assert!(ctx.get::<u64>().is_none());
    }

    #[test]
    fn test_context_defaults_are_empty() {
        let ctx = PluginContext::new(RinfraConfig::default());
        assert!(ctx.cache().is_none());
        assert!(ctx.routers.is_empty());
        assert!(ctx.shutdown_hooks.is_empty());
    }

    #[test]
    fn test_into_app_parts_transfers_extensions() {
        let mut ctx = PluginContext::new(RinfraConfig::default());
        ctx.set::<u64>(42);
        let (state, _routers) = ctx.into_app_parts();
        assert_eq!(state.get::<u64>(), Some(&42));
    }
}
