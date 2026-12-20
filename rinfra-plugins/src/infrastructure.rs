//! Plugin resources for applications that own their runtime and network stack.
use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use rinfra_core::{
    AppError, AppState, DbConnection, Plugin, PluginContext, PluginRegistry, RinfraConfig,
};

type Registration = Box<dyn FnOnce(&mut PluginContext) -> Result<(), AppError> + Send>;

#[derive(Default)]
pub(crate) struct Resources(Vec<Registration>);

impl Resources {
    pub(crate) fn provide<T: Send + Sync + 'static>(&mut self, name: String, value: T) {
        self.0
            .push(Box::new(move |ctx| ctx.register_named(&name, value)));
    }

    pub(crate) fn manage<T, F, Fut>(&mut self, name: String, value: T, release: F)
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce(T) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), AppError>> + Send + 'static,
    {
        self.0.push(Box::new(move |ctx| {
            ctx.register_named(&name, value.clone())?;
            ctx.add_shutdown_hook(move || release(value));
            Ok(())
        }));
    }

    pub(crate) fn store<T: DbConnection>(&mut self, name: String, store: Arc<T>) {
        self.0.push(Box::new(move |ctx| {
            crate::store::register_store(ctx, &name, store)
        }));
    }

    pub(crate) async fn build(
        self,
        registry: &mut PluginRegistry,
        selected: crate::plugin::SelectedPlugins,
        ctx: &mut PluginContext,
    ) -> Result<(), AppError> {
        let result = self.0.into_iter().try_for_each(|register| register(ctx));
        registry.collect_hooks(ctx);
        result?;
        ctx.set(selected.selection);
        let result = registry.build_owned(selected.implementations, ctx).await;
        ctx.remove::<crate::plugin::Selection>();
        result
    }
}

// A cancelled build cannot await asynchronous hooks. Stop the plugins which
// already finished building, just as dropping a running host would.
#[derive(Default)]
struct EmbeddedRegistry(PluginRegistry);

impl Drop for EmbeddedRegistry {
    fn drop(&mut self) {
        self.0.stop_accepting();
    }
}

/// An embedded plugin host. It never binds ports or installs global logging,
/// metrics, telemetry or process signal handlers. Await shutdown for cleanup.
///
/// ```
/// # async fn example() -> Result<(), rinfra_core::AppError> {
/// use rinfra_plugins::Infrastructure;
///
/// let infra = Infrastructure::builder()
///     .without_builtins()
///     .provide("region", String::from("eu"))
///     .build().await?;
/// let state = infra.state();
/// assert_eq!(state.get_named::<String>("region").unwrap(), "eu");
/// infra.shutdown().await
/// # }
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(example()).unwrap();
/// ```
pub struct Infrastructure {
    state: Arc<AppState>,
    registry: EmbeddedRegistry,
    routers: Vec<Box<dyn Any + Send>>,
}

impl Infrastructure {
    pub fn builder() -> InfrastructureBuilder {
        InfrastructureBuilder::default()
    }

    pub fn state(&self) -> Arc<AppState> {
        self.state.clone()
    }

    /// The host decides where to mount routers returned by its plugins.
    pub fn take_routers(&mut self) -> Vec<Box<dyn Any + Send>> {
        std::mem::take(&mut self.routers)
    }

    pub fn stop_accepting(&mut self) {
        self.registry.0.stop_accepting();
    }

    pub async fn shutdown(mut self) -> Result<(), AppError> {
        let timeout = self.state.config.runtime.shutdown.component_timeout_secs;
        self.registry
            .0
            .shutdown_all(Duration::from_secs(timeout))
            .await
    }
}

#[derive(Default)]
pub struct InfrastructureBuilder {
    config: RinfraConfig,
    without_builtins: bool,
    plugins: Vec<Box<dyn Plugin>>,
    replacements: Vec<Box<dyn Plugin>>,
    resources: Resources,
}

impl InfrastructureBuilder {
    pub fn config(mut self, config: RinfraConfig) -> Self {
        self.config = config;
        self
    }

    /// Only build explicitly supplied plugins. No default cache, codecs or message bus.
    pub fn without_builtins(mut self) -> Self {
        self.without_builtins = true;
        self
    }

    pub fn plugin(mut self, plugin: Box<dyn Plugin>) -> Self {
        self.plugins.push(plugin);
        self
    }

    pub fn replace_plugin(mut self, plugin: Box<dyn Plugin>) -> Self {
        self.replacements.push(plugin);
        self
    }

    /// Register a named host-owned value before any plugins run.
    pub fn provide<T: Send + Sync + 'static>(mut self, name: impl Into<String>, value: T) -> Self {
        self.resources.provide(name.into(), value);
        self
    }

    /// Delegate cleanup for a successfully registered value to this host.
    pub fn provide_managed<T, F, Fut>(
        mut self,
        name: impl Into<String>,
        value: T,
        release: F,
    ) -> Self
    where
        T: Clone + Send + Sync + 'static,
        F: FnOnce(T) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), AppError>> + Send + 'static,
    {
        self.resources.manage(name.into(), value, release);
        self
    }

    /// Register an already connected adapter with health checks and disconnect.
    pub fn provide_store<T: DbConnection>(
        mut self,
        name: impl Into<String>,
        store: Arc<T>,
    ) -> Self {
        self.resources.store(name.into(), store);
        self
    }

    pub async fn build(self) -> Result<Infrastructure, AppError> {
        let builtins = if self.without_builtins {
            Vec::new()
        } else {
            crate::builtin_plugins()
        };
        let plugins = crate::plugin::select_plugins(
            &self.config,
            self.plugins,
            self.replacements,
            false,
            builtins,
        )?;
        let timeout = Duration::from_secs(self.config.runtime.shutdown.component_timeout_secs);
        let mut ctx = PluginContext::new(self.config);
        let mut registry = EmbeddedRegistry::default();
        #[cfg(feature = "timer")]
        let ready = crate::timer::startup_gate(&mut ctx);
        if let Err(error) = self
            .resources
            .build(&mut registry.0, plugins, &mut ctx)
            .await
        {
            if let Err(cleanup) = registry.0.shutdown_all(timeout).await {
                tracing::error!(error = %cleanup, "embedded startup cleanup failed");
            }
            return Err(error);
        }
        let (state, routers) = ctx.into_app_parts();
        #[cfg(feature = "timer")]
        ready.send_replace(true);
        Ok(Infrastructure {
            state: Arc::new(state),
            registry,
            routers,
        })
    }
}
